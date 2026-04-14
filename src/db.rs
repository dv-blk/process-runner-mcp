use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::logs::LogStream;

/// A row in the `processes` table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessRow {
    pub name: String,
    pub pid: u32,
    pub owner_pid: u32,
    pub command: String,
    pub cwd: Option<String>,
    pub env: Option<HashMap<String, String>>,
    pub started_at: DateTime<Utc>,
}

/// A row in the `log_lines` table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogLineRow {
    pub id: i64,
    pub process_name: String,
    pub stream: String,
    pub text: String,
    pub timestamp: DateTime<Utc>,
}

/// Thread-safe handle to the SQLite database.
#[derive(Clone)]
pub struct Db {
    conn: Arc<Mutex<Connection>>,
}

/// Helper: acquire the mutex, recovering from poison instead of panicking.
///
/// Mutex poisoning happens when a thread panics while holding the lock.
/// Rather than propagating the panic to every future caller, we recover
/// the inner value — SQLite data is almost certainly still intact.
macro_rules! lock_conn {
    ($self:expr) => {
        $self.conn.lock().unwrap_or_else(|e| {
            tracing::warn!("DB mutex was poisoned; recovering");
            e.into_inner()
        })
    };
}

impl Db {
    /// Open (or create) the database at the given path. Initializes schema and WAL mode.
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        let conn = Connection::open(path)?;

        // WAL mode for concurrent readers + writer
        conn.pragma_update(None, "journal_mode", "wal")?;
        // 5 second busy timeout for concurrent access from multiple instances
        conn.pragma_update(None, "busy_timeout", 5000)?;

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS processes (
                name        TEXT PRIMARY KEY,
                pid         INTEGER NOT NULL,
                owner_pid   INTEGER NOT NULL,
                command     TEXT NOT NULL,
                cwd         TEXT,
                env         TEXT,
                started_at  TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS log_lines (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                process_name  TEXT NOT NULL,
                stream        TEXT NOT NULL,
                text          TEXT NOT NULL,
                timestamp     TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_log_lines_process
                ON log_lines(process_name, id);",
        )?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    // ---- Process CRUD ----

    /// Insert or replace a process entry.
    pub fn upsert_process(&self, row: &ProcessRow) -> anyhow::Result<()> {
        let env_json = row
            .env
            .as_ref()
            .map(|e| serde_json::to_string(e).unwrap_or_default());
        let started = row.started_at.to_rfc3339();

        let conn = lock_conn!(self);
        conn.execute(
            "INSERT OR REPLACE INTO processes (name, pid, owner_pid, command, cwd, env, started_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                row.name,
                row.pid,
                row.owner_pid,
                row.command,
                row.cwd,
                env_json,
                started
            ],
        )?;
        Ok(())
    }

    /// Remove a process entry by name.
    pub fn remove_process(&self, name: &str) -> anyhow::Result<()> {
        let conn = lock_conn!(self);
        conn.execute("DELETE FROM processes WHERE name = ?1", params![name])?;
        Ok(())
    }

    /// List all processes in the DB.
    pub fn list_processes(&self) -> anyhow::Result<Vec<ProcessRow>> {
        let conn = lock_conn!(self);
        let mut stmt = conn
            .prepare("SELECT name, pid, owner_pid, command, cwd, env, started_at FROM processes")?;

        let rows = stmt.query_map([], |row| {
            let env_str: Option<String> = row.get(5)?;
            let env: Option<HashMap<String, String>> =
                env_str.and_then(|s| serde_json::from_str(&s).ok());
            let started_str: String = row.get(6)?;
            let started_at = DateTime::parse_from_rfc3339(&started_str)
                .map(|dt| dt.with_timezone(&Utc))
                .unwrap_or_else(|_| Utc::now());

            Ok(ProcessRow {
                name: row.get(0)?,
                pid: row.get(1)?,
                owner_pid: row.get(2)?,
                command: row.get(3)?,
                cwd: row.get(4)?,
                env,
                started_at,
            })
        })?;

        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    /// Get a single process by name.
    pub fn get_process(&self, name: &str) -> anyhow::Result<Option<ProcessRow>> {
        let conn = lock_conn!(self);
        let mut stmt = conn.prepare(
            "SELECT name, pid, owner_pid, command, cwd, env, started_at FROM processes WHERE name = ?1",
        )?;

        let mut rows = stmt.query_map(params![name], |row| {
            let env_str: Option<String> = row.get(5)?;
            let env: Option<HashMap<String, String>> =
                env_str.and_then(|s| serde_json::from_str(&s).ok());
            let started_str: String = row.get(6)?;
            let started_at = DateTime::parse_from_rfc3339(&started_str)
                .map(|dt| dt.with_timezone(&Utc))
                .unwrap_or_else(|_| Utc::now());

            Ok(ProcessRow {
                name: row.get(0)?,
                pid: row.get(1)?,
                owner_pid: row.get(2)?,
                command: row.get(3)?,
                cwd: row.get(4)?,
                env,
                started_at,
            })
        })?;

        match rows.next() {
            Some(row) => Ok(Some(row?)),
            None => Ok(None),
        }
    }

    // ---- Log lines ----

    /// Insert a log line (synchronous — use `insert_log_line_async` from async contexts).
    pub fn insert_log_line(
        &self,
        process_name: &str,
        stream: LogStream,
        text: &str,
        timestamp: &DateTime<Utc>,
    ) -> anyhow::Result<()> {
        let stream_str = match stream {
            LogStream::Stdout => "stdout",
            LogStream::Stderr => "stderr",
        };
        let ts = timestamp.to_rfc3339();

        let conn = lock_conn!(self);
        conn.execute(
            "INSERT INTO log_lines (process_name, stream, text, timestamp)
             VALUES (?1, ?2, ?3, ?4)",
            params![process_name, stream_str, text, ts],
        )?;
        Ok(())
    }

    /// Insert a log line from an async context via `spawn_blocking`.
    ///
    /// This avoids blocking the tokio executor thread — SQLite writes are
    /// synchronous I/O and must not run directly inside an async task.
    pub async fn insert_log_line_async(
        &self,
        process_name: String,
        stream: LogStream,
        text: String,
        timestamp: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        let db = self.clone();
        tokio::task::spawn_blocking(move || {
            db.insert_log_line(&process_name, stream, &text, &timestamp)
        })
        .await
        .unwrap_or_else(|e| Err(anyhow::anyhow!("spawn_blocking panicked: {e}")))?;
        Ok(())
    }

    /// Read the last `n` log lines for a process, optionally filtered by stream.
    /// Returns lines in chronological order (oldest first).
    pub fn read_last_logs(
        &self,
        process_name: &str,
        n: usize,
        stream_filter: Option<LogStream>,
    ) -> anyhow::Result<Vec<LogLineRow>> {
        let conn = lock_conn!(self);

        let (sql, stream_param): (String, Option<&str>) = match stream_filter {
            Some(LogStream::Stdout) => (
                "SELECT id, process_name, stream, text, timestamp FROM log_lines \
                 WHERE process_name = ?1 AND stream = ?2 \
                 ORDER BY id DESC LIMIT ?3"
                    .to_string(),
                Some("stdout"),
            ),
            Some(LogStream::Stderr) => (
                "SELECT id, process_name, stream, text, timestamp FROM log_lines \
                 WHERE process_name = ?1 AND stream = ?2 \
                 ORDER BY id DESC LIMIT ?3"
                    .to_string(),
                Some("stderr"),
            ),
            None => (
                "SELECT id, process_name, stream, text, timestamp FROM log_lines \
                 WHERE process_name = ?1 \
                 ORDER BY id DESC LIMIT ?2"
                    .to_string(),
                None,
            ),
        };

        let mut rows_vec = Vec::new();

        if let Some(stream_str) = stream_param {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(params![process_name, stream_str, n as i64], |row| {
                let ts_str: String = row.get(4)?;
                let timestamp = DateTime::parse_from_rfc3339(&ts_str)
                    .map(|dt| dt.with_timezone(&Utc))
                    .unwrap_or_else(|_| Utc::now());
                Ok(LogLineRow {
                    id: row.get(0)?,
                    process_name: row.get(1)?,
                    stream: row.get(2)?,
                    text: row.get(3)?,
                    timestamp,
                })
            })?;
            for row in rows {
                rows_vec.push(row?);
            }
        } else {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(params![process_name, n as i64], |row| {
                let ts_str: String = row.get(4)?;
                let timestamp = DateTime::parse_from_rfc3339(&ts_str)
                    .map(|dt| dt.with_timezone(&Utc))
                    .unwrap_or_else(|_| Utc::now());
                Ok(LogLineRow {
                    id: row.get(0)?,
                    process_name: row.get(1)?,
                    stream: row.get(2)?,
                    text: row.get(3)?,
                    timestamp,
                })
            })?;
            for row in rows {
                rows_vec.push(row?);
            }
        }

        // Reverse to chronological order (the query returns DESC)
        rows_vec.reverse();
        Ok(rows_vec)
    }

    /// Delete all log lines for a process.
    pub fn delete_logs(&self, process_name: &str) -> anyhow::Result<()> {
        let conn = lock_conn!(self);
        conn.execute(
            "DELETE FROM log_lines WHERE process_name = ?1",
            params![process_name],
        )?;
        Ok(())
    }

    /// Get all distinct process names that have log entries.
    pub fn processes_with_logs(&self) -> anyhow::Result<Vec<String>> {
        let conn = lock_conn!(self);
        let mut stmt = conn.prepare("SELECT DISTINCT process_name FROM log_lines")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }
}

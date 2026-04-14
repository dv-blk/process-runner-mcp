use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use nix::sys::signal::{self, Signal};
use nix::unistd::{Pid, getpgid};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;

use crate::db::{Db, ProcessRow};
use crate::logs::{LogStream, SharedLogStore};

/// Configuration used to start (and restart) a process.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessConfig {
    pub command: String,
    pub cwd: Option<String>,
    pub env: Option<HashMap<String, String>>,
}

/// Runtime status of a managed process.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status")]
pub enum ProcessStatus {
    #[serde(rename = "running")]
    Running,
    #[serde(rename = "stopped")]
    Stopped { exit_code: Option<i32> },
}

/// Info about a managed process, returned by list_processes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessInfo {
    pub name: String,
    pub pid: Option<u32>,
    pub status: ProcessStatus,
    pub config: ProcessConfig,
    pub started_at: DateTime<Utc>,
}

/// Internal state for a running process.
struct ManagedProcess {
    info: ProcessInfo,
    /// None for recovered/foreign processes (no pipe access).
    child: Option<Child>,
}

/// Manages all spawned processes.
pub struct ProcessManager {
    processes: HashMap<String, ManagedProcess>,
    db: Db,
}

impl ProcessManager {
    pub fn new(db: Db) -> Self {
        Self {
            processes: HashMap::new(),
            db,
        }
    }

    /// Recover processes from the DB on startup.
    /// Probes each PID; re-adopts alive processes, removes dead ones.
    pub async fn recover(
        &mut self,
        log_store: &SharedLogStore,
        log_dir: &PathBuf,
    ) -> anyhow::Result<()> {
        let rows = self.db.list_processes()?;

        for row in rows {
            let pid = Pid::from_raw(row.pid as i32);
            let alive = signal::kill(pid, None).is_ok();

            if alive {
                tracing::info!(
                    "Recovered process '{}' (PID {}), still running",
                    row.name,
                    row.pid
                );

                let info = ProcessInfo {
                    name: row.name.clone(),
                    pid: Some(row.pid),
                    status: ProcessStatus::Running,
                    config: ProcessConfig {
                        command: row.command,
                        cwd: row.cwd,
                        env: row.env,
                    },
                    started_at: row.started_at,
                };

                // Create log store entry so read_logs/SSE endpoints don't 404.
                // Ring buffer will be empty but the DB has the full log history.
                {
                    let mut store = log_store.lock().await;
                    let proc_log_dir = log_dir.join(&row.name);
                    std::fs::create_dir_all(&proc_log_dir).ok();
                    store.create_empty(&row.name, proc_log_dir);
                }

                self.processes.insert(
                    row.name,
                    ManagedProcess {
                        info,
                        child: None, // No pipe -- recovered orphan
                    },
                );
            } else {
                tracing::info!(
                    "Process '{}' (PID {}) is no longer running, removing from DB",
                    row.name,
                    row.pid
                );
                self.db.remove_process(&row.name)?;
            }
        }

        Ok(())
    }

    /// Start a new process. Returns error if name already exists and is running.
    pub async fn start(
        &mut self,
        name: String,
        config: ProcessConfig,
        log_store: &SharedLogStore,
        log_dir: &PathBuf,
    ) -> anyhow::Result<ProcessInfo> {
        // Check for existing running process
        if let Some(existing) = self.processes.get(&name) {
            if matches!(existing.info.status, ProcessStatus::Running) {
                anyhow::bail!("Process '{}' is already running", name);
            }
        }

        // Prepare the log store entry
        {
            let mut store = log_store.lock().await;
            store.create(&name, log_dir)?;
        }

        // Spawn via sh -c
        let mut cmd = Command::new("sh");
        cmd.arg("-c").arg(&config.command);

        if let Some(ref cwd) = config.cwd {
            cmd.current_dir(cwd);
        }

        if let Some(ref env) = config.env {
            for (k, v) in env {
                cmd.env(k, v);
            }
        }

        cmd.stdout(std::process::Stdio::piped());
        cmd.stderr(std::process::Stdio::piped());
        // Explicitly null stdin so the child never inherits fd 0 (the MCP server's
        // stdin).  Without this, tokio's child-process setup calls
        // fcntl(fd0, F_SETFL, O_NONBLOCK) on the inherited fd, which silently
        // sets O_NONBLOCK on the *parent's* stdin too — causing EAGAIN on the
        // next MCP transport read and terminating the connection.
        cmd.stdin(std::process::Stdio::null());

        // Use process group so we can kill the whole tree
        cmd.process_group(0);

        let mut child = cmd.spawn()?;
        let pid = child.id();

        let info = ProcessInfo {
            name: name.clone(),
            pid,
            status: ProcessStatus::Running,
            config: config.clone(),
            started_at: Utc::now(),
        };

        // Persist to DB
        if let Some(pid_val) = pid {
            self.db.upsert_process(&ProcessRow {
                name: name.clone(),
                pid: pid_val,
                owner_pid: std::process::id(),
                command: config.command.clone(),
                cwd: config.cwd.clone(),
                env: config.env.clone(),
                started_at: info.started_at,
            })?;
        }

        // Spawn tasks to read stdout/stderr and push to log store + DB
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();

        if let Some(stdout) = stdout {
            let log_store_clone = log_store.clone();
            let name_clone = name.clone();
            let db_clone = self.db.clone();
            let log_file = {
                let store = log_store.lock().await;
                store.get(&name).map(|l| l.log_file_path(LogStream::Stdout))
            };
            tokio::spawn(async move {
                read_stream_to_logs(
                    stdout,
                    LogStream::Stdout,
                    &name_clone,
                    &log_store_clone,
                    log_file,
                    &db_clone,
                )
                .await;
            });
        }

        if let Some(stderr) = stderr {
            let log_store_clone = log_store.clone();
            let name_clone = name.clone();
            let db_clone = self.db.clone();
            let log_file = {
                let store = log_store.lock().await;
                store.get(&name).map(|l| l.log_file_path(LogStream::Stderr))
            };
            tokio::spawn(async move {
                read_stream_to_logs(
                    stderr,
                    LogStream::Stderr,
                    &name_clone,
                    &log_store_clone,
                    log_file,
                    &db_clone,
                )
                .await;
            });
        }

        self.processes.insert(
            name.clone(),
            ManagedProcess {
                info: info.clone(),
                child: Some(child),
            },
        );

        Ok(info)
    }

    /// Stop a running process. Sends SIGTERM, waits up to 5s, then SIGKILL.
    /// Handles both owned processes (with child handle) and recovered orphans (child: None).
    /// Also handles foreign processes found only in the DB.
    pub async fn stop(&mut self, name: &str) -> anyhow::Result<ProcessInfo> {
        // If not in-memory, check DB and adopt it so we can stop it
        if !self.processes.contains_key(name) {
            if let Ok(Some(row)) = self.db.get_process(name) {
                let alive = signal::kill(Pid::from_raw(row.pid as i32), None).is_ok();
                if alive {
                    let info = ProcessInfo {
                        name: row.name.clone(),
                        pid: Some(row.pid),
                        status: ProcessStatus::Running,
                        config: ProcessConfig {
                            command: row.command,
                            cwd: row.cwd,
                            env: row.env,
                        },
                        started_at: row.started_at,
                    };
                    self.processes
                        .insert(row.name, ManagedProcess { info, child: None });
                } else {
                    self.db.remove_process(name)?;
                    anyhow::bail!("Process '{}' is no longer running", name);
                }
            }
        }

        let managed = self
            .processes
            .get_mut(name)
            .ok_or_else(|| anyhow::anyhow!("Process '{}' not found", name))?;

        if !matches!(managed.info.status, ProcessStatus::Running) {
            anyhow::bail!("Process '{}' is not running", name);
        }

        if let Some(ref mut child) = managed.child {
            // We own this process -- use child handle
            if let Some(pid) = managed.info.pid {
                kill_process_tree(pid, Signal::SIGTERM);

                let wait_result =
                    tokio::time::timeout(std::time::Duration::from_secs(5), child.wait()).await;

                match wait_result {
                    Ok(Ok(status)) => {
                        managed.info.status = ProcessStatus::Stopped {
                            exit_code: status.code(),
                        };
                    }
                    _ => {
                        kill_process_tree(pid, Signal::SIGKILL);
                        let _ = child.wait().await;
                        managed.info.status = ProcessStatus::Stopped { exit_code: None };
                    }
                }
            } else {
                let _ = child.kill().await;
                managed.info.status = ProcessStatus::Stopped { exit_code: None };
            }
        } else if let Some(pid) = managed.info.pid {
            // Recovered/foreign process -- kill by PID directly
            kill_process_tree(pid, Signal::SIGTERM);

            // Wait up to 5 seconds by polling
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                let still_alive = signal::kill(Pid::from_raw(pid as i32), None).is_ok();
                if !still_alive {
                    managed.info.status = ProcessStatus::Stopped { exit_code: None };
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    kill_process_tree(pid, Signal::SIGKILL);
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    managed.info.status = ProcessStatus::Stopped { exit_code: None };
                    break;
                }
            }
        }

        managed.child = None;
        managed.info.pid = None;

        // Remove from DB
        self.db.remove_process(name)?;

        Ok(managed.info.clone())
    }

    /// Restart a process: stop it (if running) and start again with the same config.
    pub async fn restart(
        &mut self,
        name: &str,
        log_store: &SharedLogStore,
        log_dir: &PathBuf,
    ) -> anyhow::Result<ProcessInfo> {
        let config = {
            let managed = self
                .processes
                .get(name)
                .ok_or_else(|| anyhow::anyhow!("Process '{}' not found", name))?;
            managed.info.config.clone()
        };

        // Stop if running
        if let Some(managed) = self.processes.get(name) {
            if matches!(managed.info.status, ProcessStatus::Running) {
                self.stop(name).await?;
            }
        }

        // Remove old log store entry
        {
            let mut store = log_store.lock().await;
            store.remove(name);
        }

        // Clear old logs from DB
        self.db.delete_logs(name)?;

        self.processes.remove(name);
        self.start(name.to_string(), config, log_store, log_dir)
            .await
    }

    /// List all processes with their current status.
    /// Merges in-memory state with DB state (for processes from other instances).
    pub async fn list(&mut self) -> Vec<ProcessInfo> {
        // First, update status of our in-memory processes
        for managed in self.processes.values_mut() {
            if matches!(managed.info.status, ProcessStatus::Running) {
                if let Some(ref mut child) = managed.child {
                    // Owned process -- use try_wait
                    match child.try_wait() {
                        Ok(Some(status)) => {
                            managed.info.status = ProcessStatus::Stopped {
                                exit_code: status.code(),
                            };
                            managed.info.pid = None;
                            let _ = self.db.remove_process(&managed.info.name);
                        }
                        _ => {}
                    }
                } else if let Some(pid) = managed.info.pid {
                    // Recovered/foreign -- probe PID
                    let alive = signal::kill(Pid::from_raw(pid as i32), None).is_ok();
                    if !alive {
                        managed.info.status = ProcessStatus::Stopped { exit_code: None };
                        managed.info.pid = None;
                        let _ = self.db.remove_process(&managed.info.name);
                    }
                }
            }
        }

        // Now also read from DB to pick up processes from other instances
        let mut result: HashMap<String, ProcessInfo> = HashMap::new();

        // Add our in-memory processes first
        for (name, managed) in &self.processes {
            result.insert(name.clone(), managed.info.clone());
        }

        // Merge in DB processes we don't already know about
        if let Ok(db_rows) = self.db.list_processes() {
            for row in db_rows {
                if result.contains_key(&row.name) {
                    continue; // We already have this one in-memory
                }

                // Probe PID liveness
                let alive = signal::kill(Pid::from_raw(row.pid as i32), None).is_ok();
                if alive {
                    result.insert(
                        row.name.clone(),
                        ProcessInfo {
                            name: row.name,
                            pid: Some(row.pid),
                            status: ProcessStatus::Running,
                            config: ProcessConfig {
                                command: row.command,
                                cwd: row.cwd,
                                env: row.env,
                            },
                            started_at: row.started_at,
                        },
                    );
                } else {
                    // Dead process in DB -- clean up
                    let _ = self.db.remove_process(&row.name);
                }
            }
        }

        result.into_values().collect()
    }

    /// Get a single process info.
    #[allow(dead_code)]
    pub async fn get(&mut self, name: &str) -> Option<ProcessInfo> {
        // Check in-memory first
        if let Some(managed) = self.processes.get_mut(name) {
            if matches!(managed.info.status, ProcessStatus::Running) {
                if let Some(ref mut child) = managed.child {
                    if let Ok(Some(status)) = child.try_wait() {
                        managed.info.status = ProcessStatus::Stopped {
                            exit_code: status.code(),
                        };
                        managed.info.pid = None;
                    }
                } else if let Some(pid) = managed.info.pid {
                    let alive = signal::kill(Pid::from_raw(pid as i32), None).is_ok();
                    if !alive {
                        managed.info.status = ProcessStatus::Stopped { exit_code: None };
                        managed.info.pid = None;
                    }
                }
            }
            return Some(managed.info.clone());
        }

        // Check DB for foreign processes
        if let Ok(Some(row)) = self.db.get_process(name) {
            let alive = signal::kill(Pid::from_raw(row.pid as i32), None).is_ok();
            if alive {
                return Some(ProcessInfo {
                    name: row.name,
                    pid: Some(row.pid),
                    status: ProcessStatus::Running,
                    config: ProcessConfig {
                        command: row.command,
                        cwd: row.cwd,
                        env: row.env,
                    },
                    started_at: row.started_at,
                });
            } else {
                let _ = self.db.remove_process(name);
            }
        }

        None
    }

    /// Kill all running processes that THIS instance owns (has child handles for).
    /// Recovered/foreign processes are left alone.
    pub async fn kill_all_owned(&mut self) {
        let names: Vec<String> = self
            .processes
            .iter()
            .filter(|(_, m)| matches!(m.info.status, ProcessStatus::Running) && m.child.is_some())
            .map(|(name, _)| name.clone())
            .collect();

        for name in names {
            if let Err(e) = self.stop(&name).await {
                tracing::warn!("Failed to stop process '{}' during shutdown: {}", name, e);
            }
        }
    }
}

/// Shared process manager handle.
pub type SharedProcessManager = Arc<Mutex<ProcessManager>>;

/// Send a signal to a process and its process group, safely.
///
/// Uses `getpgid` to look up the process's actual process group ID. Only sends
/// the group signal if the PGID differs from our own process group, preventing
/// accidental self-termination if the child's PID was reused by the OS after it
/// died (before we called `setpgid`) or if the child somehow inherited our group.
fn kill_process_tree(pid: u32, sig: Signal) {
    let pid_raw = pid as i32;
    let child_pid = Pid::from_raw(pid_raw);
    let our_pgid = getpgid(None).ok(); // our own process group

    // Send signal to the individual process first
    let _ = signal::kill(child_pid, sig);

    // Now try to kill the whole process group, but only if it's safe
    if let Ok(child_pgid) = getpgid(Some(child_pid)) {
        // Only kill the group if:
        // 1. It's different from pid 0 / pid 1 (safety guard)
        // 2. It's not our own process group
        let pgid_raw = child_pgid.as_raw();
        let is_safe = pgid_raw > 1 && Some(child_pgid) != our_pgid;
        if is_safe {
            let _ = signal::kill(Pid::from_raw(-pgid_raw), sig);
        }
    }
    // If getpgid fails (process already dead), that's fine -- the direct kill above
    // already ran (and likely failed harmlessly too).
}

/// Read lines from an async reader and push them to the log store + disk file + DB.
async fn read_stream_to_logs<R: tokio::io::AsyncRead + Unpin>(
    reader: R,
    stream: LogStream,
    process_name: &str,
    log_store: &SharedLogStore,
    log_file: Option<PathBuf>,
    db: &Db,
) {
    use tokio::io::AsyncWriteExt;

    let buf_reader = BufReader::new(reader);
    let mut lines = buf_reader.lines();

    // Open the log file for appending
    let mut file = if let Some(ref path) = log_file {
        tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .await
            .ok()
    } else {
        None
    };

    while let Ok(Some(line)) = lines.next_line().await {
        let timestamp = Utc::now();

        // Write to disk file
        if let Some(ref mut f) = file {
            let _ = f.write_all(line.as_bytes()).await;
            let _ = f.write_all(b"\n").await;
            let _ = f.flush().await;
        }

        // Write to DB via spawn_blocking to avoid blocking the tokio executor
        let _ = db
            .insert_log_line_async(process_name.to_string(), stream, line.clone(), timestamp)
            .await;

        // Push to in-memory log store (ring buffer + broadcast)
        let mut store = log_store.lock().await;
        if let Some(proc_logs) = store.get_mut(process_name) {
            proc_logs.push(stream, line);
        }
    }
}

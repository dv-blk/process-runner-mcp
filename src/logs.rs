use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, broadcast};

/// Maximum number of log lines kept in the in-memory ring buffer per process.
pub const MAX_LOG_LINES: usize = 10_000;

/// A single log line with metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogLine {
    pub timestamp: DateTime<Utc>,
    pub stream: LogStream,
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogStream {
    Stdout,
    Stderr,
}

impl std::fmt::Display for LogStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LogStream::Stdout => write!(f, "stdout"),
            LogStream::Stderr => write!(f, "stderr"),
        }
    }
}

/// Per-process log storage: ring buffer + broadcast for live subscribers.
pub struct ProcessLogs {
    pub lines: VecDeque<LogLine>,
    pub sender: broadcast::Sender<LogLine>,
    pub log_dir: PathBuf,
}

impl ProcessLogs {
    pub fn new(log_dir: PathBuf) -> Self {
        let (sender, _) = broadcast::channel(1024);
        Self {
            lines: VecDeque::with_capacity(MAX_LOG_LINES),
            sender,
            log_dir,
        }
    }

    /// Push a log line into the ring buffer, broadcast to subscribers, and append to disk.
    pub fn push(&mut self, stream: LogStream, text: String) {
        let line = LogLine {
            timestamp: Utc::now(),
            stream,
            text,
        };

        // Ring buffer
        if self.lines.len() >= MAX_LOG_LINES {
            self.lines.pop_front();
        }
        self.lines.push_back(line.clone());

        // Broadcast to live subscribers (ignore if no receivers)
        let _ = self.sender.send(line);
    }

    /// Read the last `n` lines, optionally filtered by stream.
    pub fn read_last(&self, n: usize, stream_filter: Option<LogStream>) -> Vec<&LogLine> {
        self.lines
            .iter()
            .filter(|l| stream_filter.is_none() || Some(l.stream) == stream_filter)
            .rev()
            .take(n)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect()
    }

    /// Subscribe to live log lines.
    pub fn subscribe(&self) -> broadcast::Receiver<LogLine> {
        self.sender.subscribe()
    }

    /// Get the disk log file path for a given stream.
    pub fn log_file_path(&self, stream: LogStream) -> PathBuf {
        match stream {
            LogStream::Stdout => self.log_dir.join("stdout.log"),
            LogStream::Stderr => self.log_dir.join("stderr.log"),
        }
    }
}

/// Central log store holding logs for all processes.
pub struct LogStore {
    pub processes: HashMap<String, ProcessLogs>,
}

impl LogStore {
    pub fn new() -> Self {
        Self {
            processes: HashMap::new(),
        }
    }

    /// Create a new log entry for a process. Creates the log directory on disk.
    pub fn create(&mut self, name: &str, base_log_dir: &PathBuf) -> anyhow::Result<()> {
        let log_dir = base_log_dir.join(name);
        std::fs::create_dir_all(&log_dir)?;
        self.processes
            .insert(name.to_string(), ProcessLogs::new(log_dir));
        Ok(())
    }

    /// Create a log entry for a recovered process. The ring buffer starts empty;
    /// logs are read from the DB on demand. The broadcast channel is set up so
    /// SSE endpoints don't 404.
    pub fn create_empty(&mut self, name: &str, log_dir: PathBuf) {
        self.processes
            .insert(name.to_string(), ProcessLogs::new(log_dir));
    }

    /// Remove log entry for a process (does not delete disk files).
    pub fn remove(&mut self, name: &str) {
        self.processes.remove(name);
    }

    pub fn get(&self, name: &str) -> Option<&ProcessLogs> {
        self.processes.get(name)
    }

    pub fn get_mut(&mut self, name: &str) -> Option<&mut ProcessLogs> {
        self.processes.get_mut(name)
    }
}

/// Thread-safe handle to the log store.
pub type SharedLogStore = Arc<Mutex<LogStore>>;

pub fn new_shared_log_store() -> SharedLogStore {
    Arc::new(Mutex::new(LogStore::new()))
}

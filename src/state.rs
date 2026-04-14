use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::db::Db;
use crate::logs::SharedLogStore;
use crate::process::SharedProcessManager;

/// Server state file written to disk so the CLI can discover the running server.
#[derive(Debug, Serialize, Deserialize)]
pub struct ServerStateFile {
    pub port: u16,
    pub pid: u32,
}

/// Shared application state passed to MCP handler and HTTP server.
#[derive(Clone)]
pub struct AppState {
    pub process_manager: SharedProcessManager,
    pub log_store: SharedLogStore,
    pub db: Db,
    pub http_port: u16,
    pub runtime_dir: PathBuf,
    pub log_dir: PathBuf,
}

impl AppState {
    pub fn new(http_port: u16) -> anyhow::Result<Self> {
        let runtime_dir = runtime_directory();
        let log_dir = runtime_dir.join("logs");
        std::fs::create_dir_all(&log_dir)?;

        let db_path = runtime_dir.join("process-runner.db");
        let db = Db::open(&db_path)?;

        Ok(Self {
            process_manager: Arc::new(tokio::sync::Mutex::new(
                crate::process::ProcessManager::new(db.clone()),
            )),
            log_store: crate::logs::new_shared_log_store(),
            db,
            http_port,
            runtime_dir,
            log_dir,
        })
    }

    /// Write the state file so CLI subcommands can find the running server.
    pub fn write_state_file(&self) -> anyhow::Result<()> {
        let state = ServerStateFile {
            port: self.http_port,
            pid: std::process::id(),
        };
        let path = self.runtime_dir.join("server.json");
        let contents = serde_json::to_string_pretty(&state)?;
        std::fs::write(&path, contents)?;
        tracing::info!("State file written to {}", path.display());
        Ok(())
    }

    /// Remove the state file on shutdown.
    pub fn remove_state_file(&self) {
        let path = self.runtime_dir.join("server.json");
        let _ = std::fs::remove_file(&path);
    }
}

/// Read the state file from the default runtime directory.
pub fn read_state_file() -> anyhow::Result<ServerStateFile> {
    let path = runtime_directory().join("server.json");
    let contents = std::fs::read_to_string(&path)
        .map_err(|e| anyhow::anyhow!("Cannot read state file at {}: {e}", path.display()))?;
    let state: ServerStateFile = serde_json::from_str(&contents)?;
    Ok(state)
}

/// Determine the runtime directory for process-runner-mcp.
fn runtime_directory() -> PathBuf {
    // Prefer XDG_RUNTIME_DIR, fall back to /tmp
    if let Ok(xdg) = std::env::var("XDG_RUNTIME_DIR") {
        PathBuf::from(xdg).join("process-runner-mcp")
    } else if let Some(dir) = dirs::runtime_dir() {
        dir.join("process-runner-mcp")
    } else {
        PathBuf::from("/tmp").join("process-runner-mcp")
    }
}

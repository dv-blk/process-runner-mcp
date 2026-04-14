use std::collections::HashMap;

use rmcp::{
    ErrorData as McpError, ServerHandler, handler::server::router::tool::ToolRouter, model::*,
    schemars, tool, tool_handler, tool_router,
};
use serde::Deserialize;

use crate::logs::LogStream;
use crate::process::ProcessConfig;
use crate::state::AppState;

// -- Tool parameter types --

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct StartProcessParams {
    /// A unique name for this process (e.g. "frontend", "api-server")
    pub name: String,
    /// The shell command to run (executed via sh -c)
    pub command: String,
    /// Working directory for the process (optional)
    #[serde(default)]
    pub cwd: Option<String>,
    /// Additional environment variables (optional)
    #[serde(default)]
    pub env: Option<HashMap<String, String>>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct StopProcessParams {
    /// The name of the process to stop
    pub name: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct RestartProcessParams {
    /// The name of the process to restart
    pub name: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ReadLogsParams {
    /// The name of the process to read logs from
    pub name: String,
    /// Number of recent lines to return (default: 100)
    #[serde(default = "default_lines")]
    pub lines: usize,
    /// Filter by stream: "stdout", "stderr", or "all" (default: "all")
    #[serde(default = "default_stream_filter")]
    pub stream: String,
}

fn default_lines() -> usize {
    100
}

fn default_stream_filter() -> String {
    "all".to_string()
}

// -- MCP Server Handler --

#[derive(Clone)]
pub struct ProcessRunnerServer {
    state: AppState,
    tool_router: ToolRouter<Self>,
}

#[tool_router]
impl ProcessRunnerServer {
    pub fn new(state: AppState) -> Self {
        Self {
            state,
            tool_router: Self::tool_router(),
        }
    }

    /// Start a new development server process. The command is run via `sh -c`.
    /// Give each process a unique name so you can refer to it later.
    /// Example: start_process(name: "frontend", command: "npm run dev", cwd: "/path/to/project")
    #[tool(
        name = "start_process",
        description = "Start a new development server process. The command is run via sh -c. Give each process a unique name."
    )]
    async fn start_process(
        &self,
        rmcp::handler::server::wrapper::Parameters(params): rmcp::handler::server::wrapper::Parameters<StartProcessParams>,
    ) -> Result<CallToolResult, McpError> {
        let config = ProcessConfig {
            command: params.command,
            cwd: params.cwd,
            env: params.env,
        };

        let mut pm = self.state.process_manager.lock().await;
        match pm
            .start(
                params.name,
                config,
                &self.state.log_store,
                &self.state.log_dir,
            )
            .await
        {
            Ok(info) => {
                let json = serde_json::to_string_pretty(&info).unwrap_or_default();
                let port = self.state.http_port;
                let msg = format!(
                    "Process started successfully.\n\n{}\n\nView logs in browser: http://localhost:{}",
                    json, port
                );
                Ok(CallToolResult::success(vec![Content::text(msg)]))
            }
            Err(e) => Ok(CallToolResult::error(vec![Content::text(format!(
                "Failed to start process: {}",
                e
            ))])),
        }
    }

    /// Stop a running process by name. Sends SIGTERM, waits 5 seconds, then SIGKILL.
    #[tool(
        name = "stop_process",
        description = "Stop a running process by name. Sends SIGTERM and waits for graceful shutdown."
    )]
    async fn stop_process(
        &self,
        rmcp::handler::server::wrapper::Parameters(params): rmcp::handler::server::wrapper::Parameters<StopProcessParams>,
    ) -> Result<CallToolResult, McpError> {
        let mut pm = self.state.process_manager.lock().await;
        match pm.stop(&params.name).await {
            Ok(info) => {
                let json = serde_json::to_string_pretty(&info).unwrap_or_default();
                Ok(CallToolResult::success(vec![Content::text(format!(
                    "Process stopped.\n\n{}",
                    json
                ))]))
            }
            Err(e) => Ok(CallToolResult::error(vec![Content::text(format!(
                "Failed to stop process: {}",
                e
            ))])),
        }
    }

    /// Restart a process: stops it (if running) then starts it again with the same configuration.
    #[tool(
        name = "restart_process",
        description = "Restart a process by name. Stops it if running, then starts it again with the same configuration."
    )]
    async fn restart_process(
        &self,
        rmcp::handler::server::wrapper::Parameters(params): rmcp::handler::server::wrapper::Parameters<RestartProcessParams>,
    ) -> Result<CallToolResult, McpError> {
        let mut pm = self.state.process_manager.lock().await;
        match pm
            .restart(&params.name, &self.state.log_store, &self.state.log_dir)
            .await
        {
            Ok(info) => {
                let json = serde_json::to_string_pretty(&info).unwrap_or_default();
                Ok(CallToolResult::success(vec![Content::text(format!(
                    "Process restarted.\n\n{}",
                    json
                ))]))
            }
            Err(e) => Ok(CallToolResult::error(vec![Content::text(format!(
                "Failed to restart process: {}",
                e
            ))])),
        }
    }

    /// List all managed processes and their current status.
    #[tool(
        name = "list_processes",
        description = "List all managed processes with their current status, PID, and uptime."
    )]
    async fn list_processes(&self) -> Result<CallToolResult, McpError> {
        let mut pm = self.state.process_manager.lock().await;
        let processes = pm.list().await;
        if processes.is_empty() {
            Ok(CallToolResult::success(vec![Content::text(
                "No processes are currently managed.",
            )]))
        } else {
            let json = serde_json::to_string_pretty(&processes).unwrap_or_default();
            Ok(CallToolResult::success(vec![Content::text(json)]))
        }
    }

    /// Read recent log output from a process.
    #[tool(
        name = "read_logs",
        description = "Read recent log output from a named process. Returns the last N lines (default 100). Filter by stream: stdout, stderr, or all."
    )]
    async fn read_logs(
        &self,
        rmcp::handler::server::wrapper::Parameters(params): rmcp::handler::server::wrapper::Parameters<ReadLogsParams>,
    ) -> Result<CallToolResult, McpError> {
        let stream_filter = match params.stream.as_str() {
            "stdout" => Some(LogStream::Stdout),
            "stderr" => Some(LogStream::Stderr),
            _ => None,
        };

        // Try in-memory ring buffer first
        {
            let store = self.state.log_store.lock().await;
            if let Some(proc_logs) = store.get(&params.name) {
                let lines = proc_logs.read_last(params.lines, stream_filter);
                if !lines.is_empty() {
                    let output: String = lines
                        .iter()
                        .map(|l| {
                            format!(
                                "[{}] [{}] {}",
                                l.timestamp.format("%H:%M:%S%.3f"),
                                l.stream,
                                l.text
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    return Ok(CallToolResult::success(vec![Content::text(output)]));
                }
            }
        }

        // Fall back to DB (for foreign processes or empty ring buffers)
        match self
            .state
            .db
            .read_last_logs(&params.name, params.lines, stream_filter)
        {
            Ok(db_lines) if !db_lines.is_empty() => {
                let output: String = db_lines
                    .iter()
                    .map(|l| {
                        format!(
                            "[{}] [{}] {}",
                            l.timestamp.format("%H:%M:%S%.3f"),
                            l.stream,
                            l.text
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                Ok(CallToolResult::success(vec![Content::text(output)]))
            }
            _ => {
                let exists = self
                    .state
                    .db
                    .get_process(&params.name)
                    .ok()
                    .flatten()
                    .is_some();
                if exists {
                    Ok(CallToolResult::success(vec![Content::text(format!(
                        "No log output yet for process '{}'.",
                        params.name
                    ))]))
                } else {
                    Ok(CallToolResult::error(vec![Content::text(format!(
                        "Process '{}' not found. Use list_processes to see available processes.",
                        params.name
                    ))]))
                }
            }
        }
    }
}

#[tool_handler]
impl ServerHandler for ProcessRunnerServer {
    fn get_info(&self) -> ServerInfo {
        ServerInfo {
            protocol_version: ProtocolVersion::default(),
            capabilities: ServerCapabilities::builder().enable_tools().build(),
            server_info: Implementation {
                name: "process-runner-mcp".to_string(),
                title: Some("Process Runner".to_string()),
                version: env!("CARGO_PKG_VERSION").to_string(),
                description: Some("MCP server for managing development server processes".to_string()),
                icons: None,
                website_url: None,
            },
            instructions: Some(
                "This MCP server manages development server processes. You can start, stop, restart \
                 processes and read their log output. Each process is identified by a unique name. \
                 Commands are executed via sh -c, so you can use shell syntax like pipes and redirects. \
                 Tools: start_process, stop_process, restart_process, list_processes, read_logs."
                    .to_string(),
            ),
        }
    }
}

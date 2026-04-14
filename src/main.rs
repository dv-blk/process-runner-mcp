mod cli;
mod db;
mod http;
mod logs;
mod mcp;
mod process;
mod state;

use clap::{Parser, Subcommand};
use rmcp::ServiceExt;
use tracing_subscriber::EnvFilter;

/// Default HTTP port for the log viewer / CLI backend.
const DEFAULT_PORT: u16 = 3834;

#[derive(Parser)]
#[command(
    name = "process-runner-mcp",
    version,
    about = "MCP server for managing development server processes"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Run the MCP server (default when no subcommand given)
    Serve {
        /// HTTP port for the log viewer and API
        #[arg(short, long, env = "PROCESS_RUNNER_PORT")]
        port: Option<u16>,
    },
    /// List all managed processes
    List,
    /// Read logs from a process
    Logs {
        /// Process name
        name: String,
        /// Number of lines to show
        #[arg(short = 'n', long, default_value = "100")]
        lines: usize,
        /// Follow log output (like tail -f)
        #[arg(short, long)]
        follow: bool,
    },
    /// Stop a running process
    Stop {
        /// Process name
        name: String,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    match cli.command {
        None | Some(Commands::Serve { .. }) => {
            let port = match &cli.command {
                Some(Commands::Serve { port }) => port.unwrap_or(DEFAULT_PORT),
                _ => std::env::var("PROCESS_RUNNER_PORT")
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(DEFAULT_PORT),
            };
            run_server(port).await
        }
        Some(Commands::List) => cli::cmd_list().await,
        Some(Commands::Logs {
            name,
            lines,
            follow,
        }) => cli::cmd_logs(&name, lines, follow).await,
        Some(Commands::Stop { name }) => cli::cmd_stop(&name).await,
    }
}

async fn run_server(port: u16) -> anyhow::Result<()> {
    // Determine the log file path.  OpenCode redirects our stderr to /dev/null,
    // so we log to a file in the runtime directory instead.
    // stdout is reserved for MCP stdio JSON-RPC — never write there.
    let runtime_dir = if let Ok(xdg) = std::env::var("XDG_RUNTIME_DIR") {
        std::path::PathBuf::from(xdg).join("process-runner-mcp")
    } else {
        std::path::PathBuf::from("/tmp").join("process-runner-mcp")
    };
    let _ = std::fs::create_dir_all(&runtime_dir);
    let log_path = runtime_dir.join("server.log");

    // Open the log file for appending.
    let log_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path);

    // Initialise tracing — prefer the file, fall back to stderr.
    match log_file {
        Ok(file) => {
            // Wrap in Arc<Mutex> so it can be cloned for the writer closure.
            let file = std::sync::Arc::new(std::sync::Mutex::new(file));
            tracing_subscriber::fmt()
                .with_env_filter(
                    EnvFilter::from_default_env().add_directive(tracing::Level::INFO.into()),
                )
                .with_writer(move || {
                    use std::io::Write;
                    // Return a writer that flushes to the file.
                    // If the lock is poisoned we fall back to a null sink.
                    struct FileWriter(std::sync::Arc<std::sync::Mutex<std::fs::File>>);
                    impl Write for FileWriter {
                        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                            if let Ok(mut f) = self.0.lock() {
                                f.write(buf)
                            } else {
                                Ok(buf.len())
                            }
                        }
                        fn flush(&mut self) -> std::io::Result<()> {
                            if let Ok(mut f) = self.0.lock() {
                                f.flush()
                            } else {
                                Ok(())
                            }
                        }
                    }
                    FileWriter(file.clone())
                })
                .with_ansi(false)
                .init();
        }
        Err(_) => {
            tracing_subscriber::fmt()
                .with_env_filter(
                    EnvFilter::from_default_env().add_directive(tracing::Level::INFO.into()),
                )
                .with_writer(std::io::stderr)
                .with_ansi(false)
                .init();
        }
    }

    // Install a panic hook that logs the panic via tracing before the default
    // handler runs.  This ensures panics appear in server.log even when
    // stderr is /dev/null.
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let msg = if let Some(s) = info.payload().downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = info.payload().downcast_ref::<String>() {
            s.clone()
        } else {
            "(unknown panic payload)".to_string()
        };
        let location = info
            .location()
            .map(|l| format!("{}:{}", l.file(), l.line()))
            .unwrap_or_else(|| "unknown location".to_string());
        tracing::error!("PANIC at {location}: {msg}");
        default_hook(info);
    }));

    tracing::info!(
        "Starting process-runner-mcp server (log: {})",
        log_path.display()
    );

    // Create shared state
    let app_state = state::AppState::new(port)?;
    app_state.write_state_file()?;

    // Recover processes from previous sessions / other instances
    {
        let mut pm = app_state.process_manager.lock().await;
        if let Err(e) = pm.recover(&app_state.log_store, &app_state.log_dir).await {
            tracing::warn!("Failed to recover processes: {}", e);
        }
    }

    // Ensure state file cleanup on shutdown
    let state_for_cleanup = app_state.clone();

    // Start the HTTP server in the background
    let state_for_http = app_state.clone();
    let http_handle = tokio::spawn(async move {
        if let Err(e) = http::start_http_server(state_for_http).await {
            tracing::error!("HTTP server error: {}", e);
        }
    });

    // Create the MCP service and serve over stdio
    let mcp_service = mcp::ProcessRunnerServer::new(app_state.clone());
    let transport = rmcp::transport::stdio();

    tracing::info!("MCP server ready on stdio, HTTP on port {}", port);

    let server = mcp_service.serve(transport).await.inspect_err(|e| {
        tracing::error!("MCP serve error: {:?}", e);
    })?;

    // Wait for the MCP connection to end
    let quit_reason = server.waiting().await;
    tracing::info!("MCP server shutting down: {:?}", quit_reason);

    // Cleanup: stop processes this instance owns (leave foreign/recovered processes running)
    {
        let mut pm = state_for_cleanup.process_manager.lock().await;
        pm.kill_all_owned().await;
    }
    state_for_cleanup.remove_state_file();

    // Abort the HTTP server
    http_handle.abort();

    Ok(())
}

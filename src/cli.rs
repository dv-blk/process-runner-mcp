use crate::state::read_state_file;

/// Discover the running server's base URL from the state file.
fn base_url() -> anyhow::Result<String> {
    let state = read_state_file()?;
    Ok(format!("http://127.0.0.1:{}", state.port))
}

/// List all processes.
pub async fn cmd_list() -> anyhow::Result<()> {
    let url = format!("{}/api/processes", base_url()?);
    let resp = reqwest::get(&url).await?;
    let processes: Vec<serde_json::Value> = resp.json().await?;

    if processes.is_empty() {
        println!("No processes managed.");
        return Ok(());
    }

    println!(
        "{:<20} {:<10} {:<10} {}",
        "NAME", "STATUS", "PID", "COMMAND"
    );
    println!("{}", "-".repeat(70));

    for p in &processes {
        let name = p["name"].as_str().unwrap_or("?");
        let status = if p["status"].is_string() {
            p["status"].as_str().unwrap_or("?").to_string()
        } else {
            p["status"]["status"].as_str().unwrap_or("?").to_string()
        };
        let pid = p["pid"]
            .as_u64()
            .map(|p| p.to_string())
            .unwrap_or_else(|| "-".to_string());
        let cmd = p["config"]["command"].as_str().unwrap_or("?");
        println!("{:<20} {:<10} {:<10} {}", name, status, pid, cmd);
    }

    Ok(())
}

/// Read logs for a process.
pub async fn cmd_logs(name: &str, lines: usize, follow: bool) -> anyhow::Result<()> {
    let base = base_url()?;

    // Fetch existing logs
    let url = format!(
        "{}/api/processes/{}/logs?lines={}",
        base,
        urlencoding(name),
        lines
    );
    let resp = reqwest::get(&url).await?;

    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        anyhow::bail!("Process '{}' not found", name);
    }

    let data: serde_json::Value = resp.json().await?;
    if let Some(log_lines) = data["lines"].as_array() {
        for l in log_lines {
            print_log_line(l);
        }
    }

    if !follow {
        return Ok(());
    }

    // Follow mode: use SSE
    println!("--- following logs (Ctrl+C to stop) ---");
    let stream_url = format!("{}/api/processes/{}/logs/stream", base, urlencoding(name));

    let client = reqwest::Client::new();
    let mut resp = client.get(&stream_url).send().await?;

    // Read SSE events line by line
    let mut buffer = String::new();
    while let Some(chunk) = resp.chunk().await? {
        let text = String::from_utf8_lossy(&chunk);
        buffer.push_str(&text);

        // Process complete SSE events
        while let Some(pos) = buffer.find("\n\n") {
            let event = buffer[..pos].to_string();
            buffer = buffer[pos + 2..].to_string();

            for line in event.lines() {
                if let Some(data) = line.strip_prefix("data:") {
                    let data = data.trim();
                    if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(data) {
                        print_log_line(&parsed);
                    }
                }
            }
        }
    }

    Ok(())
}

/// Stop a process.
pub async fn cmd_stop(name: &str) -> anyhow::Result<()> {
    let url = format!("{}/api/processes/{}/stop", base_url()?, urlencoding(name));
    let client = reqwest::Client::new();
    let resp = client.post(&url).send().await?;
    let data: serde_json::Value = resp.json().await?;

    if data["ok"].as_bool() == Some(true) {
        println!("Process '{}' stopped.", name);
    } else {
        let err = data["error"].as_str().unwrap_or("Unknown error");
        anyhow::bail!("Failed to stop '{}': {}", name, err);
    }

    Ok(())
}

fn print_log_line(l: &serde_json::Value) {
    let ts = l["timestamp"].as_str().unwrap_or("");
    let stream = l["stream"].as_str().unwrap_or("?");
    let text = l["text"].as_str().unwrap_or("");

    // Format timestamp to just time portion
    let time = if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(ts) {
        dt.format("%H:%M:%S%.3f").to_string()
    } else {
        ts.to_string()
    };

    println!("[{}] [{}] {}", time, stream, text);
}

/// Simple URL encoding for path segments.
fn urlencoding(s: &str) -> String {
    s.replace('%', "%25")
        .replace(' ', "%20")
        .replace('/', "%2F")
        .replace('?', "%3F")
        .replace('#', "%23")
        .replace('&', "%26")
}

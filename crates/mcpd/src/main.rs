use std::collections::BTreeSet;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use agent_host::runs::{RunRecord, RunState};
use clap::{Parser, Subcommand};
use mcp::{Access, McpEndpoint};
use mcpd::api::{ProposalsResponse, RunsResponse, StatusResponse};
use mcpd::config::{
    BoxError, DEFAULT_CDP_PORT, apply_policy_kv, effective_port, format_policy, load_policy,
    open_store, resolve_data_dir,
};
use mcpd::daemon::{BrowserMode, ServeOptions, run_login, run_serve};
use mcpd::install_client::{ClientTarget, install_for_target};
use serde_json::json;

#[derive(Parser)]
#[command(
    name = "rusty-teams-mcpd",
    about = "Standalone headless Microsoft Teams MCP server and review daemon"
)]
struct Cli {
    /// Isolated data directory (defaults to user data dir / rusty-teams-mcpd)
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,

    /// MCP + Review HTTP port (defaults to policy port or 40616)
    #[arg(long, global = true)]
    port: Option<u16>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the headless MCP server, sync loop, and /review UI
    Serve {
        /// Browser mode: "launch" (default), "attach=http://127.0.0.1:9222", or "none"
        #[arg(long, default_value = "launch")]
        browser: String,
        /// Remote debugging port when --browser=launch
        #[arg(long, default_value_t = DEFAULT_CDP_PORT)]
        cdp_port: u16,
        /// Optional shell command to run when a proposal needs review
        #[arg(long)]
        notify_command: Option<String>,
        /// Sidebar refresh interval in seconds
        #[arg(long, default_value_t = 120)]
        sync_interval_secs: u64,
    },
    /// Open a visible sign-in browser once to authenticate the daemon's profile
    Login {
        #[arg(long, default_value_t = DEFAULT_CDP_PORT)]
        cdp_port: u16,
    },
    /// Show daemon status, session state, and pending proposal counts
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Show or update MCP policy settings
    Policy {
        #[command(subcommand)]
        action: PolicyAction,
    },
    /// Allow specific chat or channel conversation IDs (adds to Selected scope)
    Allow {
        #[arg(long, default_value = "chat")]
        kind: String,
        #[arg(required = true)]
        conversations: Vec<String>,
    },
    /// List pending message, reaction, and meeting proposals
    Pending {
        #[arg(long)]
        json: bool,
    },
    /// Approve and send a pending proposal by ID
    Approve {
        id: String,
        /// Optional edited text (for message proposals)
        #[arg(long)]
        text: Option<String>,
        /// Optional free-writing window to grant in minutes
        #[arg(long)]
        grant_free_writing_minutes: Option<u32>,
    },
    /// Edit and send a pending message proposal by ID
    Edit {
        id: String,
        #[arg(long)]
        text: String,
    },
    /// Discard a pending proposal by ID
    Discard { id: String },
    /// Show or rotate the MCP bearer token
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// Register rusty-teams-mcpd in Claude Code, Gemini/Antigravity, Codex, or Cursor
    Install {
        /// Target client: claude, gemini, codex, cursor, or all
        #[arg(long, default_value = "all")]
        target: String,
        /// Server name in mcpServers config (default: teams)
        #[arg(long, default_value = "teams")]
        name: String,
    },
    /// Run a headless agent action against a Teams message (or resume an existing session)
    Run {
        /// Action name: answer, build, or a custom label (default: answer)
        #[arg(default_value = "answer")]
        action: String,
        /// Target message as <conversation_id>/<message_id>
        #[arg(long)]
        message: Option<String>,
        /// Resume an existing session ID instead of starting a new run
        #[arg(long)]
        resume: Option<String>,
        /// Agent CLI profile: claude, copilot, codex, cursor, agy
        #[arg(long)]
        agent: Option<String>,
        /// Extra instructions or resume prompt
        #[arg(long)]
        prompt: Option<String>,
        /// Working directory override
        #[arg(long)]
        working_dir: Option<String>,
        /// Wait for the run to finish and print its output
        #[arg(long)]
        wait: bool,
    },
    /// List recent agent runs and scheduled wakeups
    Runs {
        #[arg(long)]
        json: bool,
    },
    /// Show full details and output of a run by ID
    RunShow {
        id: String,
        #[arg(long)]
        json: bool,
    },
    /// Cancel a running agent run by ID
    RunCancel { id: String },
}

#[derive(Subcommand)]
enum PolicyAction {
    Show,
    Set {
        #[arg(required = true)]
        pairs: Vec<String>,
    },
}

#[derive(Subcommand)]
enum TokenAction {
    Show,
    Rotate,
}

fn parse_browser_mode(raw: &str, cdp_port: u16) -> Result<BrowserMode, String> {
    if raw.eq_ignore_ascii_case("launch") {
        Ok(BrowserMode::Launch { cdp_port })
    } else if raw.eq_ignore_ascii_case("none") {
        Ok(BrowserMode::None)
    } else if let Some(url) = raw.strip_prefix("attach=") {
        if url.is_empty() {
            return Err("attach= requires a CDP URL, e.g. attach=http://127.0.0.1:9222".to_owned());
        }
        Ok(BrowserMode::Attach(url.to_owned()))
    } else {
        Err(format!(
            "invalid --browser value {raw:?} (expected launch, attach=URL, or none)"
        ))
    }
}

fn api_client(token: &str) -> Result<reqwest::Client, BoxError> {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::AUTHORIZATION,
        reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))?,
    );
    Ok(reqwest::Client::builder()
        .default_headers(headers)
        .timeout(Duration::from_secs(30))
        .build()?)
}

async fn try_reload_daemon(port: u16, token: &str) {
    if let Ok(client) = api_client(token) {
        let _ = client
            .post(format!("http://127.0.0.1:{port}/api/policy/reload"))
            .send()
            .await;
    }
}

async fn run(cli: Cli) -> Result<(), BoxError> {
    let data_dir = resolve_data_dir(cli.data_dir)?;

    match cli.command {
        Command::Serve {
            browser,
            cdp_port,
            notify_command,
            sync_interval_secs,
        } => {
            let mode = parse_browser_mode(&browser, cdp_port)?;
            run_serve(ServeOptions {
                data_dir,
                port: cli.port,
                browser: mode,
                notify_command,
                sync_interval: Duration::from_secs(sync_interval_secs),
            })
            .await
        }
        Command::Login { cdp_port } => run_login(cdp_port).await,
        Command::Status { json: as_json } => {
            let store = open_store(&data_dir)?;
            let policy = load_policy(&store);
            let port = effective_port(cli.port, &policy);
            let token = mcp::load_or_create_token(&store)?;
            let client = api_client(&token)?;
            let url = format!("http://127.0.0.1:{port}/api/status");
            match client.get(&url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    let status: StatusResponse = resp.json().await?;
                    if as_json {
                        println!("{}", serde_json::to_string_pretty(&status)?);
                    } else {
                        println!("daemon:    running on http://127.0.0.1:{}", status.port);
                        println!(
                            "session:   {} (connected={})",
                            status.session_phase, status.connected
                        );
                        if let Some(name) = status.me_name {
                            println!("user:      {name}");
                        }
                        if let Some(synced) = status.last_sync_at {
                            println!("last_sync: {}", synced.to_rfc3339());
                        }
                        if let Some(err) = status.last_error {
                            println!("error:     {err}");
                        }
                        println!(
                            "pending:   {} messages, {} reactions, {} meetings",
                            status.pending_messages,
                            status.pending_reactions,
                            status.pending_meetings
                        );
                        println!(
                            "runs:      {} active, {} scheduled wakeups",
                            status.active_runs, status.scheduled_wakeups
                        );
                        println!(
                            "policy:    enabled={}, write={}, review={}",
                            status.policy_enabled, status.write_enabled, status.review_required
                        );
                    }
                }
                _ => {
                    if as_json {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&json!({
                                "ok": false,
                                "running": false,
                                "port": port,
                                "data_dir": data_dir,
                            }))?
                        );
                    } else {
                        println!("daemon:   not running on 127.0.0.1:{port}");
                        println!("data-dir: {}", data_dir.display());
                    }
                }
            }
            Ok(())
        }
        Command::Policy { action } => {
            let store = open_store(&data_dir)?;
            let mut policy = load_policy(&store);
            match action {
                PolicyAction::Show => {
                    println!("{}", format_policy(&policy));
                }
                PolicyAction::Set { pairs } => {
                    for pair in &pairs {
                        apply_policy_kv(&mut policy, pair)?;
                    }
                    mcp::save_policy(&store, &policy);
                    let port = effective_port(cli.port, &policy);
                    if let Ok(token) = mcp::load_or_create_token(&store) {
                        try_reload_daemon(port, &token).await;
                    }
                    println!("{}", format_policy(&policy));
                }
            }
            Ok(())
        }
        Command::Allow {
            kind,
            conversations,
        } => {
            let store = open_store(&data_dir)?;
            let mut policy = load_policy(&store);
            let slot = match kind.to_ascii_lowercase().as_str() {
                "chat" | "chats" => &mut policy.chats,
                "channel" | "channels" => &mut policy.channels,
                other => {
                    return Err(
                        format!("unknown --kind {other:?} (expected chat or channel)").into(),
                    );
                }
            };
            let mut set = match slot {
                Access::Selected(existing) => existing.clone(),
                _ => BTreeSet::new(),
            };
            for id in conversations {
                set.insert(id);
            }
            *slot = Access::Selected(set);
            mcp::save_policy(&store, &policy);
            let port = effective_port(cli.port, &policy);
            if let Ok(token) = mcp::load_or_create_token(&store) {
                try_reload_daemon(port, &token).await;
            }
            println!("{}", format_policy(&policy));
            Ok(())
        }
        Command::Pending { json: as_json } => {
            let store = open_store(&data_dir)?;
            let policy = load_policy(&store);
            let port = effective_port(cli.port, &policy);
            let token = mcp::load_or_create_token(&store)?;
            let client = api_client(&token)?;
            let resp = client
                .get(format!("http://127.0.0.1:{port}/api/proposals"))
                .send()
                .await?;
            if !resp.status().is_success() {
                return Err(format!("daemon returned HTTP {}", resp.status()).into());
            }
            let proposals: ProposalsResponse = resp.json().await?;
            if as_json {
                println!("{}", serde_json::to_string_pretty(&proposals)?);
            } else {
                let total =
                    proposals.messages.len() + proposals.reactions.len() + proposals.meetings.len();
                if total == 0 {
                    println!("No pending proposals.");
                } else {
                    for p in proposals
                        .messages
                        .into_iter()
                        .chain(proposals.reactions)
                        .chain(proposals.meetings)
                    {
                        let title = p.conversation_title.as_deref().unwrap_or(&p.conversation_id);
                        println!("[{}] {} ({}) :: {}", p.kind, p.id, title, p.text);
                    }
                }
            }
            Ok(())
        }
        Command::Approve {
            id,
            text,
            grant_free_writing_minutes,
        } => {
            send_approve(&data_dir, cli.port, &id, text, grant_free_writing_minutes).await
        }
        Command::Edit { id, text } => {
            send_approve(&data_dir, cli.port, &id, Some(text), None).await
        }
        Command::Discard { id } => {
            let store = open_store(&data_dir)?;
            let policy = load_policy(&store);
            let port = effective_port(cli.port, &policy);
            let token = mcp::load_or_create_token(&store)?;
            let client = api_client(&token)?;
            let resp = client
                .post(format!("http://127.0.0.1:{port}/api/proposals/{id}/discard"))
                .send()
                .await?;
            let status = resp.status();
            let text = resp.text().await?;
            if !status.is_success() {
                return Err(format!("discard failed ({status}): {text}").into());
            }
            println!("{text}");
            Ok(())
        }
        Command::Token { action } => {
            let store = open_store(&data_dir)?;
            match action {
                TokenAction::Show => {
                    println!("{}", mcp::load_or_create_token(&store)?);
                }
                TokenAction::Rotate => {
                    let token = mcp::regenerate_token(&store)?;
                    println!("{token}");
                }
            }
            Ok(())
        }
        Command::Install { target, name } => {
            let target = ClientTarget::parse(&target)?;
            let store = open_store(&data_dir)?;
            let policy = load_policy(&store);
            let port = effective_port(cli.port, &policy);
            let token = mcp::load_or_create_token(&store)?;
            let endpoint = McpEndpoint {
                url: format!("http://127.0.0.1:{port}/mcp"),
                token,
            };
            let installed = install_for_target(target, &name, &endpoint)?;
            for line in installed {
                println!("Installed {line} -> {}", endpoint.url);
            }
            Ok(())
        }
        Command::Run {
            action,
            message,
            resume,
            agent,
            prompt,
            working_dir,
            wait,
        } => {
            let store = open_store(&data_dir)?;
            let policy = load_policy(&store);
            let port = effective_port(cli.port, &policy);
            let token = mcp::load_or_create_token(&store)?;
            let client = api_client(&token)?;
            let body = if let Some(session_id) = resume {
                json!({
                    "resume_session_id": session_id,
                    "prompt": prompt.unwrap_or_default(),
                    "reason": "cli resume",
                })
            } else {
                let raw = message
                    .ok_or("pass --message <conversation_id>/<message_id> or --resume <session_id>")?;
                let (conversation_id, message_id) = raw.rsplit_once('/').ok_or(
                    "--message must be formatted as <conversation_id>/<message_id>",
                )?;
                json!({
                    "action": action,
                    "conversation_id": conversation_id,
                    "message_id": message_id,
                    "agent": agent,
                    "extra_instructions": prompt,
                    "working_dir": working_dir,
                })
            };
            let resp = client
                .post(format!("http://127.0.0.1:{port}/api/runs"))
                .json(&body)
                .send()
                .await?;
            let status = resp.status();
            if !status.is_success() {
                let text = resp.text().await?;
                return Err(format!("run failed ({status}): {text}").into());
            }
            let mut record: RunRecord = resp.json().await?;
            if wait {
                loop {
                    if record.state != RunState::Running {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let poll = client
                        .get(format!("http://127.0.0.1:{port}/api/runs/{}", record.id))
                        .send()
                        .await?;
                    if poll.status().is_success() {
                        record = poll.json().await?;
                    }
                }
            }
            println!(
                "run {} (session {}, state={:?}, agent={})",
                record.id, record.session_id, record.state, record.agent_id
            );
            if !record.output.is_empty() {
                println!("\n{}", record.output);
            }
            if let Some(err) = record.error {
                eprintln!("error: {err}");
            }
            Ok(())
        }
        Command::Runs { json: as_json } => {
            let store = open_store(&data_dir)?;
            let policy = load_policy(&store);
            let port = effective_port(cli.port, &policy);
            let token = mcp::load_or_create_token(&store)?;
            let client = api_client(&token)?;
            let resp = client
                .get(format!("http://127.0.0.1:{port}/api/runs"))
                .send()
                .await?;
            if !resp.status().is_success() {
                return Err(format!("daemon returned HTTP {}", resp.status()).into());
            }
            let data: RunsResponse = resp.json().await?;
            if as_json {
                println!("{}", serde_json::to_string_pretty(&data)?);
            } else {
                if data.runs.is_empty() {
                    println!("No recorded runs.");
                } else {
                    for run in &data.runs {
                        println!(
                            "{}  {:?}  {}  {}  session={}",
                            run.id, run.state, run.action_id, run.agent_id, run.session_id
                        );
                    }
                }
                if !data.wakeups.is_empty() {
                    println!("\nScheduled wakeups:");
                    for w in &data.wakeups {
                        println!(
                            "  {}  session={}  reason={}",
                            w.due_at.to_rfc3339(),
                            w.session_id,
                            w.reason
                        );
                    }
                }
            }
            Ok(())
        }
        Command::RunShow { id, json: as_json } => {
            let store = open_store(&data_dir)?;
            let policy = load_policy(&store);
            let port = effective_port(cli.port, &policy);
            let token = mcp::load_or_create_token(&store)?;
            let client = api_client(&token)?;
            let resp = client
                .get(format!("http://127.0.0.1:{port}/api/runs/{id}"))
                .send()
                .await?;
            let status = resp.status();
            if !status.is_success() {
                let text = resp.text().await?;
                return Err(format!("run-show failed ({status}): {text}").into());
            }
            let record: RunRecord = resp.json().await?;
            if as_json {
                println!("{}", serde_json::to_string_pretty(&record)?);
            } else {
                println!("id:      {}", record.id);
                println!("session: {}", record.session_id);
                println!("action:  {}", record.action_id);
                println!("agent:   {}", record.agent_id);
                println!("state:   {:?}", record.state);
                if let Some(code) = record.exit_code {
                    println!("exit:    {code}");
                }
                if !record.output.is_empty() {
                    println!("\n{}", record.output);
                }
                if let Some(err) = record.error {
                    println!("\nerror:\n{err}");
                }
            }
            Ok(())
        }
        Command::RunCancel { id } => {
            let store = open_store(&data_dir)?;
            let policy = load_policy(&store);
            let port = effective_port(cli.port, &policy);
            let token = mcp::load_or_create_token(&store)?;
            let client = api_client(&token)?;
            let resp = client
                .post(format!("http://127.0.0.1:{port}/api/runs/{id}/cancel"))
                .send()
                .await?;
            let status = resp.status();
            let text = resp.text().await?;
            if !status.is_success() {
                return Err(format!("run-cancel failed ({status}): {text}").into());
            }
            println!("{text}");
            Ok(())
        }
    }
}

async fn send_approve(
    data_dir: &PathBuf,
    explicit_port: Option<u16>,
    id: &str,
    text: Option<String>,
    grant_free_writing_minutes: Option<u32>,
) -> Result<(), BoxError> {
    let store = open_store(data_dir)?;
    let policy = load_policy(&store);
    let port = effective_port(explicit_port, &policy);
    let token = mcp::load_or_create_token(&store)?;
    let client = api_client(&token)?;
    let resp = client
        .post(format!("http://127.0.0.1:{port}/api/proposals/{id}/approve"))
        .json(&json!({
            "text": text,
            "grant_free_writing_minutes": grant_free_writing_minutes,
        }))
        .send()
        .await?;
    let status = resp.status();
    let body = resp.text().await?;
    if !status.is_success() {
        return Err(format!("approve failed ({status}): {body}").into());
    }
    println!("{body}");
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_host::executor::spawn_ui_consumer;
use agent_host::watch::spawn_message_watch;
use agent_host::{Engine, HostSource, RunManager};
use browser::{Browser, Config as BrowserConfig};
use chrono::Utc;
use graph::Graph;
use mcp::{AgentHub, ServerHandle};
use session::Session;
use store::Store;
use teams_core::SyncEngine;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::api::{self, ApiState, SessionState};
use crate::config::{
    BoxError, CHROME_PROFILE_NAME, FIREFOX_PROFILE_NAME, load_policy, open_store,
};
use crate::review;

const CONNECT_RETRY: Duration = Duration::from_secs(8);
const LOGIN_POLL: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
pub enum BrowserMode {
    Launch { cdp_port: u16 },
    Attach(String),
    None,
}

#[derive(Debug, Clone)]
pub struct ServeOptions {
    pub data_dir: PathBuf,
    pub port: Option<u16>,
    pub browser: BrowserMode,
    pub notify_command: Option<String>,
    pub sync_interval: Duration,
}

pub struct RunningServer {
    pub addr: SocketAddr,
    pub token: String,
    pub hub: Arc<AgentHub>,
    pub source: Arc<HostSource>,
    pub runs: Arc<RunManager>,
    pub store: Arc<Store>,
    pub session_state: Arc<Mutex<SessionState>>,
    server: ServerHandle,
    ui_task: tokio::task::JoinHandle<()>,
    wakeup_task: tokio::task::JoinHandle<()>,
}

impl RunningServer {
    pub async fn shutdown(self) {
        self.server.shutdown().await;
        self.ui_task.abort();
        self.wakeup_task.abort();
    }
}

/// Starts the HTTP server (`/mcp`, `/healthz`, `/review`, `/api/*`) against the given `Store`.
/// Used by both `rusty-teams-mcpd serve` and integration tests.
pub async fn start_server(
    store: Arc<Store>,
    port: u16,
    notify_command: Option<String>,
) -> Result<RunningServer, BoxError> {
    let policy = load_policy(&store);
    let token = mcp::load_or_create_token(&store)?;
    let (ui_tx, ui_rx) = mpsc::unbounded_channel();
    let hub = AgentHub::new(store.clone(), policy, ui_tx);
    hub.restore_pending()?;
    let source = Arc::new(HostSource::new(store.clone()));
    let mcp_config_dir = std::env::temp_dir().join("rusty-teams-mcpd-mcp");
    let _ = std::fs::create_dir_all(&mcp_config_dir);
    let runs = RunManager::new(
        store.clone(),
        hub.clone(),
        format!("http://127.0.0.1:{port}/mcp"),
        token.clone(),
        mcp_config_dir,
    );
    let session_state = Arc::new(Mutex::new(SessionState {
        phase: "starting".to_owned(),
        ..SessionState::default()
    }));

    let api_state = ApiState {
        hub: hub.clone(),
        source: source.clone(),
        runs: runs.clone(),
        store: store.clone(),
        port,
        session: session_state.clone(),
    };
    let server = mcp::start_with_extras(
        hub.clone(),
        source.clone(),
        port,
        token.clone(),
        api::router(api_state),
        review::router(),
    )
    .await?;

    let ui_task = spawn_ui_consumer(
        hub.clone(),
        source.clone(),
        Some(runs.clone()),
        ui_rx,
        notify_command,
    );
    let wakeup_task = runs.clone().spawn_wakeup_loop();

    Ok(RunningServer {
        addr: server.addr,
        token,
        hub,
        source,
        runs,
        store,
        session_state,
        server,
        ui_task,
        wakeup_task,
    })
}

fn set_phase(state: &Arc<Mutex<SessionState>>, phase: &str, error: Option<String>) {
    if let Ok(mut guard) = state.lock() {
        guard.phase = phase.to_owned();
        guard.last_error = error;
    }
}

fn mark_synced(state: &Arc<Mutex<SessionState>>) {
    if let Ok(mut guard) = state.lock() {
        guard.last_sync_at = Some(Utc::now());
        guard.last_error = None;
    }
}

fn build_browser(cdp_port: u16) -> Result<Browser, BoxError> {
    let config =
        BrowserConfig::detect_with_profile_names(CHROME_PROFILE_NAME, FIREFOX_PROFILE_NAME)?
            .with_port(cdp_port);
    Ok(Browser::new(config))
}

pub async fn run_login(cdp_port: u16) -> Result<(), BoxError> {
    let browser = build_browser(cdp_port)?;
    eprintln!(
        "Launching sign-in browser (profile: {}, CDP port: {})...",
        CHROME_PROFILE_NAME, cdp_port
    );
    browser.login_window().await?;
    eprintln!("Complete Microsoft Teams sign-in in the browser window. Waiting...");

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                eprintln!("Cancelled. Stopping browser...");
                let _ = browser.stop_or_kill().await;
                return Ok(());
            }
            _ = tokio::time::sleep(LOGIN_POLL) => {
                if browser.teams_sign_in_ready().await {
                    eprintln!("Signed in to Teams! Saving profile and closing login window...");
                    let _ = browser.stop().await;
                    println!("Sign-in complete. You can now run: rusty-teams-mcpd serve");
                    return Ok(());
                }
            }
        }
    }
}

pub async fn run_serve(options: ServeOptions) -> Result<(), BoxError> {
    let store = open_store(&options.data_dir)?;
    let policy = load_policy(&store);
    let port = crate::config::effective_port(options.port, &policy);

    let running = start_server(store.clone(), port, options.notify_command.clone()).await?;
    eprintln!(
        "rusty-teams-mcpd listening on http://{} (MCP: /mcp, Review: /review, Health: /healthz)",
        running.addr
    );
    eprintln!("data-dir: {}", options.data_dir.display());

    let shutdown = CancellationToken::new();
    let mut managed_browser: Option<Browser> = None;

    let session_task = match options.browser {
        BrowserMode::None => {
            set_phase(&running.session_state, "offline", None);
            None
        }
        BrowserMode::Attach(endpoint) => {
            if let Ok(mut guard) = running.session_state.lock() {
                guard.browser_endpoint = Some(endpoint.clone());
            }
            Some(spawn_session_loop(
                endpoint,
                running.store.clone(),
                running.hub.clone(),
                running.source.clone(),
                running.session_state.clone(),
                options.sync_interval,
                shutdown.clone(),
            ))
        }
        BrowserMode::Launch { cdp_port } => {
            let browser = build_browser(cdp_port)?;
            let endpoint = format!("http://127.0.0.1:{cdp_port}");
            if let Ok(mut guard) = running.session_state.lock() {
                guard.browser_endpoint = Some(endpoint.clone());
            }
            set_phase(&running.session_state, "launching-browser", None);
            if let Err(error) = browser.headless().await {
                set_phase(
                    &running.session_state,
                    "browser-error",
                    Some(error.to_string()),
                );
                eprintln!("warning: headless browser launch failed: {error}");
                eprintln!("hint: run `rusty-teams-mcpd login` first to sign in.");
            }
            managed_browser = Some(browser);
            Some(spawn_session_loop(
                endpoint,
                running.store.clone(),
                running.hub.clone(),
                running.source.clone(),
                running.session_state.clone(),
                options.sync_interval,
                shutdown.clone(),
            ))
        }
    };

    tokio::signal::ctrl_c().await?;
    eprintln!("Shutting down rusty-teams-mcpd...");
    shutdown.cancel();
    if let Some(task) = session_task {
        task.abort();
    }
    running.shutdown().await;
    if let Some(browser) = managed_browser {
        let _ = browser.stop_or_kill().await;
    }
    Ok(())
}

fn spawn_session_loop(
    endpoint: String,
    store: Arc<Store>,
    hub: Arc<AgentHub>,
    source: Arc<HostSource>,
    session_state: Arc<Mutex<SessionState>>,
    sync_interval: Duration,
    shutdown: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut engine_connected = false;
        let mut connected_engine: Option<Arc<Engine>> = None;
        let mut watch_handles = None;

        loop {
            if shutdown.is_cancelled() {
                break;
            }
            if !engine_connected {
                set_phase(&session_state, "connecting", None);
                match Session::connect(&endpoint).await {
                    Ok(session) => {
                        let graph = Graph::new(session);
                        match graph.me().await {
                            Ok(me) => {
                                let _ = store.set_meta("me_user_id", &me.id);
                                if let Some(name) = me.display_name.as_deref() {
                                    let _ = store.set_meta("me_display_name", name);
                                }
                                let engine = Arc::new(SyncEngine::new(graph, store.clone()));
                                source.set_engine(engine.clone());
                                watch_handles = Some(spawn_message_watch(
                                    engine.clone(),
                                    hub.clone(),
                                    source.clone(),
                                ));
                                connected_engine = Some(engine);
                                engine_connected = true;
                                set_phase(&session_state, "connected", None);
                                eprintln!(
                                    "Connected to Teams as {} ({})",
                                    me.display_name.as_deref().unwrap_or("?"),
                                    me.id
                                );
                            }
                            Err(error) => {
                                set_phase(
                                    &session_state,
                                    "auth-needed",
                                    Some(error.to_string()),
                                );
                                eprintln!("Teams session not ready: {error}");
                                tokio::select! {
                                    _ = shutdown.cancelled() => break,
                                    _ = tokio::time::sleep(CONNECT_RETRY) => continue,
                                }
                            }
                        }
                    }
                    Err(error) => {
                        set_phase(&session_state, "reconnecting", Some(error.to_string()));
                        tokio::select! {
                            _ = shutdown.cancelled() => break,
                            _ = tokio::time::sleep(CONNECT_RETRY) => continue,
                        }
                    }
                }
            }

            if let Some(engine) = &connected_engine {
                match engine.refresh_sidebar().await {
                    Ok(summary) => {
                        mark_synced(&session_state);
                        eprintln!(
                            "Synced sidebar: {} chats ({} pages), {} teams, {} channels",
                            summary.chats, summary.chat_pages, summary.teams, summary.channels
                        );
                    }
                    Err(error) => {
                        set_phase(&session_state, "sync-error", Some(error.to_string()));
                        eprintln!("Sidebar sync failed: {error}");
                    }
                }
            }

            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tokio::time::sleep(sync_interval) => {}
            }
        }

        if let Some(handles) = watch_handles {
            handles.abort();
        }
    })
}

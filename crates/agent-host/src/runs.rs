use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agents::{
    AgentAction, AgentProfile, McpEndpoint as AgentMcpEndpoint, MessageContext, RunStatus,
    RunUpdate, ThreadMessage, build_invocation, build_prompt, new_session_id, resume_invocation,
    run as execute_agent_run, supports_resume,
};
use chrono::{DateTime, Utc};
use mcp::{AgentHub, Wakeup};
use serde::{Deserialize, Serialize};
use store::Store;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;

const RUNS_META_KEY: &str = "mcpd_agent_runs";
const WAKEUPS_META_KEY: &str = "mcpd_agent_wakeups";
const MAX_STORED_RUNS: usize = 50;
const THREAD_CONTEXT_LIMIT: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Running,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunRecord {
    pub id: String,
    pub session_id: String,
    pub action_id: String,
    pub agent_id: String,
    pub conversation_id: String,
    pub message_id: String,
    pub working_dir: String,
    pub prompt: String,
    pub state: RunState,
    pub output: String,
    pub error: Option<String>,
    pub exit_code: Option<i32>,
    pub pid: Option<u32>,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScheduledWakeup {
    pub session_id: String,
    pub due_at: DateTime<Utc>,
    pub prompt: String,
    pub reason: String,
}

impl From<Wakeup> for ScheduledWakeup {
    fn from(wakeup: Wakeup) -> Self {
        Self {
            session_id: wakeup.session_id,
            due_at: wakeup.due_at,
            prompt: wakeup.prompt,
            reason: wakeup.reason,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct StartRunRequest {
    pub action: String,
    pub conversation_id: String,
    pub message_id: String,
    pub agent: Option<String>,
    pub extra_instructions: Option<String>,
    pub working_dir: Option<String>,
}

pub struct RunManager {
    store: Arc<Store>,
    hub: Arc<AgentHub>,
    mcp_endpoint: AgentMcpEndpoint,
    mcp_config_dir: PathBuf,
    runs: Mutex<Vec<RunRecord>>,
    wakeups: Mutex<Vec<ScheduledWakeup>>,
    stops: Mutex<HashMap<String, oneshot::Sender<()>>>,
    wakeup_notify: Notify,
    run_done_notify: Notify,
}

impl RunManager {
    pub fn new(
        store: Arc<Store>,
        hub: Arc<AgentHub>,
        mcp_url: String,
        mcp_token: String,
        mcp_config_dir: PathBuf,
    ) -> Arc<Self> {
        let mut runs: Vec<RunRecord> = store
            .meta(RUNS_META_KEY)
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default();

        // Any run marked Running from a previous process died when the daemon exited.
        let mut changed = false;
        let now = Utc::now();
        for record in &mut runs {
            if record.state == RunState::Running {
                record.state = RunState::Failed;
                record.error = Some("daemon restarted while run was in progress".to_owned());
                record.finished_at = Some(now);
                changed = true;
            }
        }
        if changed {
            if let Ok(json) = serde_json::to_string(&runs) {
                let _ = store.set_meta(RUNS_META_KEY, &json);
            }
        }

        let wakeups: Vec<ScheduledWakeup> = store
            .meta(WAKEUPS_META_KEY)
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default();

        let manager = Arc::new(Self {
            store,
            hub,
            mcp_endpoint: AgentMcpEndpoint {
                url: mcp_url,
                token: mcp_token,
            },
            mcp_config_dir,
            runs: Mutex::new(runs),
            wakeups: Mutex::new(wakeups),
            stops: Mutex::new(HashMap::new()),
            wakeup_notify: Notify::new(),
            run_done_notify: Notify::new(),
        });
        manager.sync_app_sessions();
        manager
    }

    fn sync_app_sessions(&self) {
        let sessions: HashSet<String> = self
            .runs
            .lock()
            .map(|guard| guard.iter().map(|r| r.session_id.clone()).collect())
            .unwrap_or_default();
        self.hub.set_app_sessions(sessions);
    }

    fn persist_runs(&self, runs: &[RunRecord]) {
        if let Ok(json) = serde_json::to_string(runs) {
            let _ = self.store.set_meta(RUNS_META_KEY, &json);
        }
    }

    fn persist_wakeups(&self, wakeups: &[ScheduledWakeup]) {
        if let Ok(json) = serde_json::to_string(wakeups) {
            let _ = self.store.set_meta(WAKEUPS_META_KEY, &json);
        }
    }

    pub fn list_runs(&self) -> Vec<RunRecord> {
        self.runs
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_default()
    }

    pub fn get_run(&self, run_id: &str) -> Option<RunRecord> {
        self.runs
            .lock()
            .ok()
            .and_then(|guard| guard.iter().find(|r| r.id == run_id).cloned())
    }

    pub fn list_wakeups(&self) -> Vec<ScheduledWakeup> {
        self.wakeups
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_default()
    }

    pub fn schedule_wakeup(&self, wakeup: Wakeup) {
        let entry = ScheduledWakeup::from(wakeup);
        if let Ok(mut guard) = self.wakeups.lock() {
            guard.retain(|existing| existing.session_id != entry.session_id);
            guard.push(entry);
            guard.sort_by_key(|w| w.due_at);
            self.persist_wakeups(&guard);
        }
        self.wakeup_notify.notify_one();
    }

    pub fn cancel_run(&self, run_id: &str) -> bool {
        let tx = self
            .stops
            .lock()
            .ok()
            .and_then(|mut guard| guard.remove(run_id));
        if let Some(stop) = tx {
            let _ = stop.send(());
            true
        } else {
            false
        }
    }

    pub async fn wait_run(&self, run_id: &str, timeout: Duration) -> Option<RunRecord> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(record) = self.get_run(run_id) {
                if record.state != RunState::Running {
                    return Some(record);
                }
            } else {
                return None;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return self.get_run(run_id);
            }
            let _ = tokio::time::timeout(remaining, self.run_done_notify.notified()).await;
        }
    }

    pub fn start_run(self: &Arc<Self>, request: StartRunRequest) -> Result<RunRecord, String> {
        let profile = resolve_profile(request.agent.as_deref().unwrap_or("claude"))?;
        let mut action = resolve_action(&request.action, &profile.id);
        if let Some(dir) = request.working_dir.filter(|d| !d.trim().is_empty()) {
            action.working_dir = dir;
        }
        let context = self.build_message_context(&request.conversation_id, &request.message_id)?;
        let session_id = new_session_id();
        let extra = request.extra_instructions.as_deref().unwrap_or("");
        let prompt = build_prompt(&action, &context, extra, &session_id, &profile.id);
        let plan = build_invocation(
            &profile,
            &action,
            &prompt,
            &session_id,
            Some(&self.mcp_endpoint),
            Some(&self.mcp_config_dir),
        )
        .map_err(|error| error.to_string())?;

        let record = RunRecord {
            id: uuid::Uuid::new_v4().to_string(),
            session_id,
            action_id: action.id.clone(),
            agent_id: profile.id.clone(),
            conversation_id: request.conversation_id,
            message_id: request.message_id,
            working_dir: action.working_dir.clone(),
            prompt,
            state: RunState::Running,
            output: String::new(),
            error: None,
            exit_code: None,
            pid: None,
            started_at: Utc::now(),
            finished_at: None,
        };

        self.spawn_planned_run(record, plan, profile.output)
    }

    pub fn resume_session(
        self: &Arc<Self>,
        session_id: &str,
        prompt: &str,
        reason: &str,
    ) -> Result<RunRecord, String> {
        let previous = self
            .runs
            .lock()
            .ok()
            .and_then(|guard| {
                guard
                    .iter()
                    .find(|record| record.session_id == session_id)
                    .cloned()
            })
            .ok_or_else(|| format!("unknown session_id {session_id}"))?;

        let profile = resolve_profile(&previous.agent_id)?;
        if !supports_resume(&profile) {
            return Err(format!("agent {} does not support resume", profile.id));
        }
        let mut action = resolve_action(&previous.action_id, &profile.id);
        if !previous.working_dir.is_empty() {
            action.working_dir = previous.working_dir.clone();
        }
        let full_prompt = if reason.trim().is_empty() {
            prompt.to_owned()
        } else {
            format!("[Scheduled wakeup: {reason}]\n\n{prompt}")
        };
        let plan = resume_invocation(
            &profile,
            &action,
            &full_prompt,
            session_id,
            Some(&self.mcp_endpoint),
            Some(&self.mcp_config_dir),
        )
        .map_err(|error| error.to_string())?;

        let record = RunRecord {
            id: uuid::Uuid::new_v4().to_string(),
            session_id: session_id.to_owned(),
            action_id: format!("resume:{}", previous.action_id),
            agent_id: profile.id.clone(),
            conversation_id: previous.conversation_id,
            message_id: previous.message_id,
            working_dir: action.working_dir,
            prompt: full_prompt,
            state: RunState::Running,
            output: String::new(),
            error: None,
            exit_code: None,
            pid: None,
            started_at: Utc::now(),
            finished_at: None,
        };

        self.spawn_planned_run(record, plan, profile.output)
    }

    fn spawn_planned_run(
        self: &Arc<Self>,
        record: RunRecord,
        plan: agents::RunPlan,
        format: agents::OutputFormat,
    ) -> Result<RunRecord, String> {
        let run_id = record.id.clone();
        if let Ok(mut guard) = self.runs.lock() {
            guard.insert(0, record.clone());
            guard.truncate(MAX_STORED_RUNS);
            self.persist_runs(&guard);
        }
        self.sync_app_sessions();

        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (stop_tx, stop_rx) = oneshot::channel();
        if let Ok(mut stops) = self.stops.lock() {
            stops.insert(run_id.clone(), stop_tx);
        }

        let manager = Arc::clone(self);
        let run_id_for_events = run_id.clone();
        tokio::spawn(async move {
            while let Some(update) = events_rx.recv().await {
                if let RunUpdate::Started(pid) = update {
                    if let Ok(mut guard) = manager.runs.lock() {
                        if let Some(entry) = guard.iter_mut().find(|r| r.id == run_id_for_events) {
                            entry.pid = Some(pid);
                            manager.persist_runs(&guard);
                        }
                    }
                }
            }
        });

        let manager = Arc::clone(self);
        tokio::spawn(async move {
            let outcome = execute_agent_run(plan, format, events_tx, stop_rx).await;
            if let Ok(mut stops) = manager.stops.lock() {
                stops.remove(&run_id);
            }
            if let Ok(mut guard) = manager.runs.lock() {
                if let Some(entry) = guard.iter_mut().find(|r| r.id == run_id) {
                    entry.exit_code = outcome.exit_code;
                    entry.finished_at = Some(Utc::now());
                    match outcome.status {
                        RunStatus::Completed { final_text } => {
                            entry.state = RunState::Completed;
                            entry.output = final_text;
                        }
                        RunStatus::Failed {
                            message,
                            stderr_tail,
                        } => {
                            entry.state = RunState::Failed;
                            entry.error = Some(if stderr_tail.is_empty() {
                                message
                            } else {
                                format!("{message}\n{}", stderr_tail.join("\n"))
                            });
                        }
                        RunStatus::Stopped => {
                            entry.state = RunState::Cancelled;
                        }
                    }
                }
                manager.persist_runs(&guard);
            }
            manager.run_done_notify.notify_waiters();
        });

        Ok(record)
    }

    pub fn spawn_wakeup_loop(self: Arc<Self>) -> JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                let next_due = self
                    .wakeups
                    .lock()
                    .ok()
                    .and_then(|guard| guard.iter().map(|w| w.due_at).min());

                match next_due {
                    None => {
                        self.wakeup_notify.notified().await;
                    }
                    Some(due_at) => {
                        let now = Utc::now();
                        if due_at > now {
                            let wait = (due_at - now)
                                .to_std()
                                .unwrap_or(Duration::from_millis(50));
                            tokio::select! {
                                _ = tokio::time::sleep(wait) => {}
                                _ = self.wakeup_notify.notified() => continue,
                            }
                        }
                        let due = self.pop_due_wakeups(Utc::now());
                        for wakeup in due {
                            if let Err(error) = self.resume_session(
                                &wakeup.session_id,
                                &wakeup.prompt,
                                &wakeup.reason,
                            ) {
                                log::warn!(
                                    "wakeup resume for session {} failed: {error}",
                                    wakeup.session_id
                                );
                            }
                        }
                    }
                }
            }
        })
    }

    fn pop_due_wakeups(&self, now: DateTime<Utc>) -> Vec<ScheduledWakeup> {
        let mut due = Vec::new();
        if let Ok(mut guard) = self.wakeups.lock() {
            let mut remaining = Vec::with_capacity(guard.len());
            for wakeup in guard.drain(..) {
                if wakeup.due_at <= now {
                    due.push(wakeup);
                } else {
                    remaining.push(wakeup);
                }
            }
            *guard = remaining;
            self.persist_wakeups(&guard);
        }
        due
    }

    fn build_message_context(
        &self,
        conversation_id: &str,
        message_id: &str,
    ) -> Result<MessageContext, String> {
        let chat_title = self
            .store
            .chat(conversation_id)
            .ok()
            .flatten()
            .map(|c| c.title)
            .or_else(|| {
                self.store
                    .channel(conversation_id)
                    .ok()
                    .flatten()
                    .map(|c| c.name)
            })
            .unwrap_or_else(|| conversation_id.to_owned());

        let target = self
            .store
            .messages_by_id(conversation_id, &[message_id.to_owned()])
            .map_err(|error| error.to_string())?
            .remove(message_id)
            .ok_or_else(|| format!("message {message_id} not found in {conversation_id}"))?;

        let recent = self
            .store
            .messages(conversation_id, Some(target.created_at), THREAD_CONTEXT_LIMIT)
            .unwrap_or_default();
        let mut thread: Vec<ThreadMessage> = recent
            .into_iter()
            .filter(|m| m.message_id != message_id && !m.deleted)
            .map(|m| ThreadMessage {
                sender: m
                    .sender_name
                    .unwrap_or_else(|| m.sender_id.unwrap_or_else(|| "Unknown".to_owned())),
                text: store::plain_text(&m.body_html),
                time: m.created_at.format("%Y-%m-%d %H:%M UTC").to_string(),
            })
            .collect();
        thread.reverse();

        Ok(MessageContext {
            sender: target
                .sender_name
                .unwrap_or_else(|| target.sender_id.unwrap_or_else(|| "Unknown".to_owned())),
            chat: chat_title,
            conversation_id: conversation_id.to_owned(),
            message_id: message_id.to_owned(),
            message: store::plain_text(&target.body_html),
            thread,
        })
    }
}

pub fn resolve_profile(name: &str) -> Result<AgentProfile, String> {
    match name.to_ascii_lowercase().as_str() {
        "claude" | "claude-host" | "claude-code" => Ok(AgentProfile::claude_host()),
        "copilot" | "copilot-host" => Ok(AgentProfile::copilot_host()),
        "codex" => Ok(AgentProfile::codex_host()),
        "cursor" => Ok(AgentProfile::cursor_host()),
        "agy" | "antigravity" => Ok(AgentProfile::agy_host()),
        other => Err(format!(
            "unknown agent {other:?} (valid: claude, copilot, codex, cursor, agy)"
        )),
    }
}

pub fn resolve_action(name: &str, agent_id: &str) -> AgentAction {
    match name.to_ascii_lowercase().as_str() {
        "answer" | "answer-this" => AgentAction::answer_this(agent_id),
        "build" | "build-this" => AgentAction::build_this(agent_id),
        other => AgentAction {
            id: other.to_owned(),
            label: other.to_owned(),
            agent_id: agent_id.to_owned(),
            working_dir: agents::ANSWER_WORKING_DIR.to_owned(),
            prompt_template: AgentAction::answer_this(agent_id).prompt_template,
            ask_extra_instructions: true,
            extra_args: AgentAction::answer_this(agent_id).extra_args,
        },
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::{Duration as ChronoDuration, Utc};
    use mcp::{AgentHub, AgentPolicy, Wakeup};
    use store::Store;
    use tokio::sync::mpsc;

    use super::{RunManager, RunRecord, RunState, resolve_action, resolve_profile};

    #[test]
    fn resolves_known_profiles_and_actions() {
        assert_eq!(resolve_profile("claude").unwrap().id, "claude-host");
        assert_eq!(resolve_profile("copilot").unwrap().id, "copilot-host");
        assert_eq!(resolve_profile("codex").unwrap().id, "codex");
        assert_eq!(resolve_profile("agy").unwrap().id, "agy");
        assert!(resolve_profile("unknown-agent").is_err());

        assert_eq!(resolve_action("answer", "claude-host").id, "answer-this");
        assert_eq!(resolve_action("build", "claude-host").id, "build-this");
        assert_eq!(resolve_action("triage", "claude-host").id, "triage");
    }

    #[test]
    fn wakeup_persists_across_manager_restart_and_pops_when_due() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let (tx, _rx) = mpsc::unbounded_channel();
        let hub = AgentHub::new(store.clone(), AgentPolicy::default(), tx);
        let dir = tempfile::tempdir().unwrap();

        let mgr = RunManager::new(
            store.clone(),
            hub.clone(),
            "http://127.0.0.1:40616/mcp".to_owned(),
            "tok".to_owned(),
            dir.path().to_path_buf(),
        );
        let past = Utc::now() - ChronoDuration::seconds(5);
        let future = Utc::now() + ChronoDuration::minutes(10);
        mgr.schedule_wakeup(Wakeup {
            session_id: "sess-1".to_owned(),
            due_at: past,
            prompt: "check ci".to_owned(),
            reason: "waiting on PR".to_owned(),
        });
        mgr.schedule_wakeup(Wakeup {
            session_id: "sess-2".to_owned(),
            due_at: future,
            prompt: "later".to_owned(),
            reason: "later".to_owned(),
        });
        assert_eq!(mgr.list_wakeups().len(), 2);

        // Recreate RunManager against the same store to verify persistence.
        let mgr2 = RunManager::new(
            store.clone(),
            hub,
            "http://127.0.0.1:40616/mcp".to_owned(),
            "tok".to_owned(),
            dir.path().to_path_buf(),
        );
        assert_eq!(mgr2.list_wakeups().len(), 2);

        let due = mgr2.pop_due_wakeups(Utc::now());
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].session_id, "sess-1");
        assert_eq!(mgr2.list_wakeups().len(), 1);
        assert_eq!(mgr2.list_wakeups()[0].session_id, "sess-2");
    }

    #[test]
    fn running_record_from_previous_process_marks_failed_on_restart() {
        let store = Arc::new(Store::open_in_memory().unwrap());
        let stale = vec![RunRecord {
            id: "r1".to_owned(),
            session_id: "s1".to_owned(),
            action_id: "answer-this".to_owned(),
            agent_id: "claude-host".to_owned(),
            conversation_id: "c1".to_owned(),
            message_id: "m1".to_owned(),
            working_dir: "~/.rusty-teams/answer".to_owned(),
            prompt: "hi".to_owned(),
            state: RunState::Running,
            output: String::new(),
            error: None,
            exit_code: None,
            pid: Some(1234),
            started_at: Utc::now(),
            finished_at: None,
        }];
        store
            .set_meta("mcpd_agent_runs", &serde_json::to_string(&stale).unwrap())
            .unwrap();
        let (tx, _rx) = mpsc::unbounded_channel();
        let hub = AgentHub::new(store.clone(), AgentPolicy::default(), tx);
        let dir = tempfile::tempdir().unwrap();

        let mgr = RunManager::new(
            store,
            hub,
            "http://127.0.0.1:40616/mcp".to_owned(),
            "tok".to_owned(),
            dir.path().to_path_buf(),
        );
        let runs = mgr.list_runs();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].state, RunState::Failed);
        assert!(runs[0].finished_at.is_some());
    }
}

use std::sync::{Arc, Mutex};

use agent_host::executor::{
    ExecuteError, approve_meeting, approve_proposal, approve_reaction, discard_meeting,
    discard_proposal, discard_reaction,
};
use agent_host::runs::{RunRecord, RunState, ScheduledWakeup, StartRunRequest};
use agent_host::{HostSource, RunManager};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use mcp::{AgentHub, TeamsSource};
use serde::{Deserialize, Serialize};
use store::Store;

#[derive(Clone, Default)]
pub struct SessionState {
    pub phase: String,
    pub last_sync_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub browser_endpoint: Option<String>,
}

#[derive(Clone)]
pub struct ApiState {
    pub hub: Arc<AgentHub>,
    pub source: Arc<HostSource>,
    pub runs: Arc<RunManager>,
    pub store: Arc<Store>,
    pub port: u16,
    pub session: Arc<Mutex<SessionState>>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct StatusResponse {
    pub ok: bool,
    pub port: u16,
    pub connected: bool,
    pub session_phase: String,
    pub last_sync_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub me_id: Option<String>,
    pub me_name: Option<String>,
    pub pending_messages: usize,
    pub pending_reactions: usize,
    pub pending_meetings: usize,
    #[serde(default)]
    pub active_runs: usize,
    #[serde(default)]
    pub scheduled_wakeups: usize,
    pub policy_enabled: bool,
    pub write_enabled: bool,
    pub review_required: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RunsResponse {
    pub runs: Vec<RunRecord>,
    pub wakeups: Vec<ScheduledWakeup>,
}

#[derive(Debug, Deserialize)]
pub struct StartOrResumeRunRequest {
    pub action: Option<String>,
    pub conversation_id: Option<String>,
    pub message_id: Option<String>,
    pub agent: Option<String>,
    pub extra_instructions: Option<String>,
    pub working_dir: Option<String>,
    pub resume_session_id: Option<String>,
    pub prompt: Option<String>,
    pub reason: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProposalSummary {
    pub id: String,
    pub kind: String,
    pub conversation_id: String,
    pub conversation_title: Option<String>,
    pub text: String,
    pub subject: Option<String>,
    pub reply_to_message_id: Option<String>,
    pub message_id: Option<String>,
    pub emoji: Option<String>,
    pub image_count: usize,
    pub mention_count: usize,
    pub agent: Option<String>,
    pub created_at: DateTime<Utc>,
    pub free_writing_ask_minutes: Option<u32>,
    pub free_writing_ask_reason: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProposalsResponse {
    pub messages: Vec<ProposalSummary>,
    pub reactions: Vec<ProposalSummary>,
    pub meetings: Vec<ProposalSummary>,
}

#[derive(Debug, Deserialize, Default)]
pub struct ApproveRequest {
    pub text: Option<String>,
    pub grant_free_writing_minutes: Option<u32>,
}

#[derive(Debug, Serialize)]
pub struct ActionResponse {
    pub ok: bool,
    pub id: String,
    pub outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub join_url: Option<String>,
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    (
        status,
        Json(ErrorResponse {
            error: message.into(),
        }),
    )
        .into_response()
}

fn execute_error_response(error: ExecuteError) -> Response {
    let status = match &error {
        ExecuteError::NotFound(_) => StatusCode::NOT_FOUND,
        ExecuteError::NotConnected => StatusCode::SERVICE_UNAVAILABLE,
        ExecuteError::Unsupported(_) => StatusCode::BAD_REQUEST,
        ExecuteError::Failed(_) => StatusCode::BAD_GATEWAY,
    };
    error_response(status, error.to_string())
}

pub fn router(state: ApiState) -> Router {
    Router::new()
        .route("/api/status", get(get_status))
        .route("/api/proposals", get(list_proposals))
        .route("/api/proposals/{id}/approve", post(post_approve))
        .route("/api/proposals/{id}/discard", post(post_discard))
        .route("/api/policy/reload", post(post_reload_policy))
        .route("/api/runs", get(list_runs).post(post_start_run))
        .route("/api/runs/{id}", get(get_run))
        .route("/api/runs/{id}/cancel", post(post_cancel_run))
        .route("/api/wakeups", get(list_wakeups))
        .with_state(state)
}

fn conversation_title(store: &Store, conversation_id: &str) -> Option<String> {
    if let Ok(Some(chat)) = store.chat(conversation_id) {
        return Some(chat.title);
    }
    if let Ok(Some(channel)) = store.channel(conversation_id) {
        return Some(channel.name);
    }
    None
}

async fn get_status(State(state): State<ApiState>) -> Json<StatusResponse> {
    let session = state
        .session
        .lock()
        .map(|guard| guard.clone())
        .unwrap_or_default();
    let policy = state.hub.policy();
    let me_id = state.source.me_id();
    let me_name = state.store.meta("me_display_name").ok().flatten();
    let active_runs = state
        .runs
        .list_runs()
        .iter()
        .filter(|r| r.state == RunState::Running)
        .count();
    let scheduled_wakeups = state.runs.list_wakeups().len();
    Json(StatusResponse {
        ok: true,
        port: state.port,
        connected: state.source.is_connected(),
        session_phase: session.phase,
        last_sync_at: session.last_sync_at,
        last_error: session.last_error,
        me_id,
        me_name,
        pending_messages: state.hub.all_pending_proposals().len(),
        pending_reactions: state.hub.all_pending_reactions().len(),
        pending_meetings: state.hub.pending_meetings().len(),
        active_runs,
        scheduled_wakeups,
        policy_enabled: policy.enabled,
        write_enabled: policy.write,
        review_required: policy.review,
    })
}

async fn list_proposals(State(state): State<ApiState>) -> Json<ProposalsResponse> {
    let messages = state
        .hub
        .all_pending_proposals()
        .into_iter()
        .map(|proposal| ProposalSummary {
            conversation_title: conversation_title(&state.store, &proposal.conversation_id),
            id: proposal.id,
            kind: "message".to_owned(),
            conversation_id: proposal.conversation_id,
            text: proposal.text,
            subject: proposal.subject,
            reply_to_message_id: proposal.reply_to_message_id,
            message_id: None,
            emoji: None,
            image_count: proposal.images.len(),
            mention_count: proposal.mentions.len(),
            agent: proposal.agent,
            created_at: proposal.created_at,
            free_writing_ask_minutes: proposal.free_writing_ask.as_ref().map(|a| a.minutes),
            free_writing_ask_reason: proposal.free_writing_ask.as_ref().map(|a| a.reason.clone()),
        })
        .collect();

    let reactions = state
        .hub
        .all_pending_reactions()
        .into_iter()
        .map(|reaction| ProposalSummary {
            conversation_title: conversation_title(&state.store, &reaction.conversation_id),
            id: reaction.id,
            kind: "reaction".to_owned(),
            conversation_id: reaction.conversation_id,
            text: format!("React {} on {}", reaction.emoji, reaction.message_id),
            subject: None,
            reply_to_message_id: None,
            message_id: Some(reaction.message_id),
            emoji: Some(reaction.emoji),
            image_count: 0,
            mention_count: 0,
            agent: reaction.agent,
            created_at: reaction.created_at,
            free_writing_ask_minutes: None,
            free_writing_ask_reason: None,
        })
        .collect();

    let meetings = state
        .hub
        .pending_meetings()
        .into_iter()
        .map(|meeting| ProposalSummary {
            id: meeting.id,
            kind: "meeting".to_owned(),
            conversation_id: String::new(),
            conversation_title: None,
            text: format!(
                "{} ({} - {}, {} attendees)",
                meeting.draft.subject,
                meeting.draft.start.format("%Y-%m-%d %H:%M UTC"),
                meeting.draft.end.format("%H:%M UTC"),
                meeting.draft.attendees.len(),
            ),
            subject: Some(meeting.draft.subject),
            reply_to_message_id: None,
            message_id: None,
            emoji: None,
            image_count: 0,
            mention_count: 0,
            agent: meeting.agent,
            created_at: meeting.created_at,
            free_writing_ask_minutes: None,
            free_writing_ask_reason: None,
        })
        .collect();

    Json(ProposalsResponse {
        messages,
        reactions,
        meetings,
    })
}

async fn post_approve(
    State(state): State<ApiState>,
    Path(id): Path<String>,
    body: Option<Json<ApproveRequest>>,
) -> Response {
    let request = body.map(|json| json.0).unwrap_or_default();

    if let Some(proposal) = state.hub.pending_proposal_by_id(&id) {
        if let Some(minutes) = request.grant_free_writing_minutes {
            let until = Utc::now() + chrono::TimeDelta::minutes(i64::from(minutes));
            state
                .hub
                .grant_free_writing(&proposal.conversation_id, until, proposal.agent.clone());
        }
        return match approve_proposal(&state.hub, &state.source, &id, request.text.as_deref()).await
        {
            Ok(record) => Json(ActionResponse {
                ok: true,
                id,
                outcome: if request.text.is_some() {
                    "edited".to_owned()
                } else {
                    "sent".to_owned()
                },
                message_id: Some(record.message_id),
                join_url: None,
            })
            .into_response(),
            Err(error) => execute_error_response(error),
        };
    }

    if state.hub.pending_reaction_by_id(&id).is_some() {
        return match approve_reaction(&state.hub, &state.source, &id).await {
            Ok(()) => Json(ActionResponse {
                ok: true,
                id,
                outcome: "accepted".to_owned(),
                message_id: None,
                join_url: None,
            })
            .into_response(),
            Err(error) => execute_error_response(error),
        };
    }

    if state.hub.pending_meetings().iter().any(|m| m.id == id) {
        return match approve_meeting(&state.hub, &state.source, &id).await {
            Ok(created) => Json(ActionResponse {
                ok: true,
                id,
                outcome: "created".to_owned(),
                message_id: None,
                join_url: created.join_url,
            })
            .into_response(),
            Err(error) => execute_error_response(error),
        };
    }

    error_response(StatusCode::NOT_FOUND, format!("proposal {id} is not pending"))
}

async fn post_discard(State(state): State<ApiState>, Path(id): Path<String>) -> Response {
    if discard_proposal(&state.hub, &id)
        || discard_reaction(&state.hub, &id)
        || discard_meeting(&state.hub, &id)
    {
        return Json(ActionResponse {
            ok: true,
            id,
            outcome: "discarded".to_owned(),
            message_id: None,
            join_url: None,
        })
        .into_response();
    }
    error_response(StatusCode::NOT_FOUND, format!("proposal {id} is not pending"))
}

async fn post_reload_policy(State(state): State<ApiState>) -> Response {
    let policy = crate::config::load_policy(&state.store);
    state.hub.set_policy(policy);
    Json(serde_json::json!({ "ok": true })).into_response()
}

async fn list_runs(State(state): State<ApiState>) -> Json<RunsResponse> {
    Json(RunsResponse {
        runs: state.runs.list_runs(),
        wakeups: state.runs.list_wakeups(),
    })
}

async fn get_run(State(state): State<ApiState>, Path(id): Path<String>) -> Response {
    match state.runs.get_run(&id) {
        Some(record) => Json(record).into_response(),
        None => error_response(StatusCode::NOT_FOUND, format!("run {id} not found")),
    }
}

async fn post_start_run(
    State(state): State<ApiState>,
    Json(req): Json<StartOrResumeRunRequest>,
) -> Response {
    let result = if let Some(session_id) = req.resume_session_id {
        let prompt = req.prompt.unwrap_or_default();
        let reason = req.reason.unwrap_or_default();
        state.runs.resume_session(&session_id, &prompt, &reason)
    } else {
        let (Some(conversation_id), Some(message_id)) = (req.conversation_id, req.message_id)
        else {
            return error_response(
                StatusCode::BAD_REQUEST,
                "conversation_id and message_id (or resume_session_id) are required",
            );
        };
        state.runs.start_run(StartRunRequest {
            action: req.action.unwrap_or_else(|| "answer".to_owned()),
            conversation_id,
            message_id,
            agent: req.agent,
            extra_instructions: req.extra_instructions.or(req.prompt),
            working_dir: req.working_dir,
        })
    };
    match result {
        Ok(record) => (StatusCode::ACCEPTED, Json(record)).into_response(),
        Err(error) => error_response(StatusCode::BAD_REQUEST, error),
    }
}

async fn post_cancel_run(State(state): State<ApiState>, Path(id): Path<String>) -> Response {
    if state.runs.cancel_run(&id) {
        Json(serde_json::json!({ "ok": true, "id": id, "outcome": "cancelling" })).into_response()
    } else {
        error_response(StatusCode::NOT_FOUND, format!("run {id} is not running"))
    }
}

async fn list_wakeups(State(state): State<ApiState>) -> Json<Vec<ScheduledWakeup>> {
    Json(state.runs.list_wakeups())
}

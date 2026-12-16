use std::sync::Arc;

use mcp::{
    AgentHub, CreatedMeeting, MeetingOutcome, Outcome, Proposal, ReactionOutcome, ReactionProposal,
    SourceError, TeamsSource, UiEvent,
};
use store::MessageRecord;
use teams_core::{Draft, HostedImage, MentionInput, MessageExtras};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinHandle;

use crate::runs::RunManager;
use crate::source::{Engine, HostSource};

#[derive(Debug)]
pub enum ExecuteError {
    NotFound(String),
    NotConnected,
    Unsupported(String),
    Failed(String),
}

impl std::fmt::Display for ExecuteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExecuteError::NotFound(id) => write!(f, "proposal {id} is not pending"),
            ExecuteError::NotConnected => write!(f, "not connected to Teams"),
            ExecuteError::Unsupported(reason) => write!(f, "{reason}"),
            ExecuteError::Failed(reason) => write!(f, "{reason}"),
        }
    }
}

impl std::error::Error for ExecuteError {}

impl From<SourceError> for ExecuteError {
    fn from(error: SourceError) -> Self {
        match error {
            SourceError::NotConnected => ExecuteError::NotConnected,
            SourceError::Unsupported(reason) => ExecuteError::Unsupported(reason.to_owned()),
            SourceError::Failed(reason) => ExecuteError::Failed(reason),
        }
    }
}

pub fn build_proposal_payload(
    proposal: &Proposal,
    edited_text: Option<&str>,
) -> (String, Vec<MentionInput>, MessageExtras) {
    let body = edited_text.unwrap_or(&proposal.text).trim();
    let html = Draft::from_markdown(body).to_html();
    let mentions: Vec<MentionInput> = proposal
        .mentions
        .iter()
        .map(|mention| MentionInput::user(&mention.user_id, &mention.name))
        .collect();
    let extras = MessageExtras {
        images: proposal
            .images
            .iter()
            .map(|image| HostedImage {
                content_type: image.mime_type.clone(),
                bytes: image.bytes.clone(),
            })
            .collect(),
        ..MessageExtras::default()
    };
    (html, mentions, extras)
}

pub async fn send_proposal(
    engine: &Engine,
    proposal: &Proposal,
    edited_text: Option<&str>,
) -> Result<MessageRecord, ExecuteError> {
    let (html, mentions, extras) = build_proposal_payload(proposal, edited_text);
    let is_channel = engine
        .store()
        .channel(&proposal.conversation_id)
        .ok()
        .flatten()
        .is_some();

    let sent = if let Some(reply_id) = proposal.reply_to_message_id.as_deref() {
        engine
            .reply_in_thread_with_extras(
                &proposal.conversation_id,
                reply_id,
                None,
                &html,
                &mentions,
                &extras,
            )
            .await
    } else if is_channel {
        engine
            .post_to_channel_with_extras(
                &proposal.conversation_id,
                &html,
                proposal.subject.as_deref(),
                &mentions,
                &extras,
            )
            .await
    } else {
        engine
            .send_message_with_extras(&proposal.conversation_id, &html, None, &mentions, &extras)
            .await
    };

    sent.map_err(|error| ExecuteError::Failed(error.to_string()))
}

pub async fn send_reaction(
    engine: &Engine,
    proposal: &ReactionProposal,
) -> Result<(), ExecuteError> {
    let key = chatsvc::emotion_key(&proposal.emoji).ok_or_else(|| {
        ExecuteError::Unsupported(format!("unsupported reaction emoji: {}", proposal.emoji))
    })?;
    engine
        .set_reaction(&proposal.conversation_id, &proposal.message_id, key)
        .await
        .map_err(|error| ExecuteError::Failed(error.to_string()))
}

pub async fn approve_proposal(
    hub: &AgentHub,
    source: &HostSource,
    proposal_id: &str,
    edited_text: Option<&str>,
) -> Result<MessageRecord, ExecuteError> {
    let proposal = hub
        .pending_proposal_by_id(proposal_id)
        .ok_or_else(|| ExecuteError::NotFound(proposal_id.to_owned()))?;
    let engine = source.engine()?;
    let record = send_proposal(engine, &proposal, edited_text).await?;
    let outcome = if edited_text.is_some() {
        Outcome::Edited
    } else {
        Outcome::Sent
    };
    hub.resolve(&proposal.id, outcome);
    Ok(record)
}

pub fn discard_proposal(hub: &AgentHub, proposal_id: &str) -> bool {
    hub.resolve(proposal_id, Outcome::Discarded)
}

pub async fn approve_reaction(
    hub: &AgentHub,
    source: &HostSource,
    reaction_id: &str,
) -> Result<(), ExecuteError> {
    let proposal = hub
        .pending_reaction_by_id(reaction_id)
        .ok_or_else(|| ExecuteError::NotFound(reaction_id.to_owned()))?;
    let engine = source.engine()?;
    send_reaction(engine, &proposal).await?;
    hub.resolve_reaction(&proposal.id, ReactionOutcome::Accepted);
    Ok(())
}

pub fn discard_reaction(hub: &AgentHub, reaction_id: &str) -> bool {
    hub.resolve_reaction(reaction_id, ReactionOutcome::Discarded)
}

pub async fn approve_meeting(
    hub: &AgentHub,
    source: &HostSource,
    meeting_id: &str,
) -> Result<CreatedMeeting, ExecuteError> {
    let proposal = hub
        .take_meeting(meeting_id)
        .ok_or_else(|| ExecuteError::NotFound(meeting_id.to_owned()))?;
    if !hub.policy().can_organize_meetings() {
        hub.resolve_meeting(&proposal.id, MeetingOutcome::Discarded, None);
        return Err(ExecuteError::Unsupported(
            "meeting organization is disabled in policy".to_owned(),
        ));
    }
    match source.create_meeting(proposal.draft.clone()).await {
        Ok(created) => {
            hub.resolve_meeting(
                &proposal.id,
                MeetingOutcome::Created,
                created.join_url.clone(),
            );
            Ok(created)
        }
        Err(error) => {
            hub.resolve_meeting(&proposal.id, MeetingOutcome::Failed, None);
            Err(error.into())
        }
    }
}

pub fn discard_meeting(hub: &AgentHub, meeting_id: &str) -> bool {
    if hub.take_meeting(meeting_id).is_none() {
        return false;
    }
    hub.resolve_meeting(meeting_id, MeetingOutcome::Discarded, None);
    true
}

/// Consumes `UiEvent`s from `AgentHub` in headless mode:
/// - Auto-sends proposals/reactions marked `direct == true` (when review is off or free-writing is active).
/// - Runs `notify_command` (if configured) when a proposal waits for human review.
pub fn spawn_ui_consumer(
    hub: Arc<AgentHub>,
    source: Arc<HostSource>,
    runs: Option<Arc<RunManager>>,
    mut receiver: UnboundedReceiver<UiEvent>,
    notify_command: Option<String>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(event) = receiver.recv().await {
            match event {
                UiEvent::ProposalChanged(proposal) => {
                    if proposal.direct {
                        let hub = hub.clone();
                        let source = source.clone();
                        tokio::spawn(async move {
                            match source.engine() {
                                Ok(engine) => match send_proposal(engine, &proposal, None).await {
                                    Ok(_) => {
                                        hub.resolve(&proposal.id, Outcome::Sent);
                                    }
                                    Err(error) => {
                                        log::warn!(
                                            "direct proposal {} failed: {error}",
                                            proposal.id
                                        );
                                    }
                                },
                                Err(error) => {
                                    log::warn!(
                                        "direct proposal {} waiting: {error}",
                                        proposal.id
                                    );
                                }
                            }
                        });
                    } else if let Some(cmd) = notify_command.as_deref() {
                        run_notify(cmd, "proposal", &proposal.id);
                    }
                }
                UiEvent::ReactionProposalChanged(reaction) => {
                    if reaction.direct {
                        let hub = hub.clone();
                        let source = source.clone();
                        tokio::spawn(async move {
                            match source.engine() {
                                Ok(engine) => match send_reaction(engine, &reaction).await {
                                    Ok(()) => {
                                        hub.resolve_reaction(
                                            &reaction.id,
                                            ReactionOutcome::Accepted,
                                        );
                                    }
                                    Err(error) => {
                                        log::warn!(
                                            "direct reaction {} failed: {error}",
                                            reaction.id
                                        );
                                    }
                                },
                                Err(error) => {
                                    log::warn!(
                                        "direct reaction {} waiting: {error}",
                                        reaction.id
                                    );
                                }
                            }
                        });
                    } else if let Some(cmd) = notify_command.as_deref() {
                        run_notify(cmd, "reaction", &reaction.id);
                    }
                }
                UiEvent::MeetingProposalsChanged => {
                    if let Some(cmd) = notify_command.as_deref() {
                        run_notify(cmd, "meeting", "");
                    }
                }
                UiEvent::WakeupScheduled(wakeup) => {
                    if let Some(manager) = &runs {
                        manager.schedule_wakeup(wakeup);
                    }
                }
                UiEvent::ProposalStale(_)
                | UiEvent::ProposalRemoved { .. }
                | UiEvent::ReactionProposalRemoved { .. } => {}
            }
        }
    })
}

fn run_notify(command: &str, kind: &str, id: &str) {
    let command = command.to_owned();
    let kind = kind.to_owned();
    let id = id.to_owned();
    tokio::spawn(async move {
        let status = tokio::process::Command::new("sh")
            .arg("-c")
            .arg(&command)
            .env("MCPD_EVENT_KIND", &kind)
            .env("MCPD_PROPOSAL_ID", &id)
            .status()
            .await;
        if let Err(error) = status {
            log::warn!("notify command failed: {error}");
        }
    });
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::Utc;
    use mcp::{Proposal, ProposalImage, ProposalMention};

    use super::build_proposal_payload;

    #[test]
    fn payload_renders_markdown_mentions_and_images() {
        let proposal = Proposal {
            id: "p1".to_owned(),
            conversation_id: "19:c@thread.v2".to_owned(),
            reply_to_message_id: None,
            subject: None,
            text: "**Hello** @Ada".to_owned(),
            mentions: vec![ProposalMention {
                user_id: "u1".to_owned(),
                name: "Ada".to_owned(),
            }],
            images: vec![ProposalImage {
                name: "chart.png".to_owned(),
                mime_type: "image/png".to_owned(),
                bytes: Arc::new(vec![1, 2, 3]),
            }],
            free_writing_ask: None,
            agent: Some("claude".to_owned()),
            session_id: None,
            created_at: Utc::now(),
            direct: false,
        };
        let (html, mentions, extras) = build_proposal_payload(&proposal, None);
        assert!(html.contains("<b>Hello</b>"), "{html}");
        assert_eq!(mentions.len(), 1);
        assert_eq!(mentions[0].text, "Ada");
        assert_eq!(extras.images.len(), 1);
        assert_eq!(extras.images[0].content_type, "image/png");

        let (edited_html, _, _) = build_proposal_payload(&proposal, Some("Edited text"));
        assert!(edited_html.contains("Edited text"), "{edited_html}");
        assert!(!edited_html.contains("Hello"), "{edited_html}");
    }
}

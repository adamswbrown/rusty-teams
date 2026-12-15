use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use mcp::{AgentHub, AgentPolicy, ReactionOutcome, ReactionProposal, TeamsSource};
use store::{MessageRecord, Store};
use teams_core::CoreEvent;
use tokio::task::JoinHandle;

use crate::extras::message_extras;
use crate::source::{Engine, HostSource};

const PREVIEW_CHARACTERS: usize = 200;
const NEW_MESSAGE_BATCH: usize = 50;
const CLOCK_SKEW_ALLOWANCE: chrono::TimeDelta = chrono::TimeDelta::minutes(2);
const REACTION_WATCH_WINDOW: usize = 50;
const SEED_RETRY: Duration = Duration::from_secs(5);

#[derive(Default)]
struct ReactionWatch {
    by_conversation: HashMap<String, HashMap<String, u64>>,
}

type SharedWatch = Mutex<ReactionWatch>;

pub struct WatchHandles {
    pub seeder: JoinHandle<()>,
    pub events: JoinHandle<()>,
}

impl WatchHandles {
    pub fn abort(self) {
        self.seeder.abort();
        self.events.abort();
    }
}

fn reactions_hash(message: &MessageRecord, my_user_id: Option<&str>) -> u64 {
    let mut hasher = DefaultHasher::new();
    for reaction in message_extras(message, my_user_id).reactions {
        reaction.emoji.hash(&mut hasher);
        reaction.count.hash(&mut hasher);
        reaction.mine.hash(&mut hasher);
    }
    hasher.finish()
}

fn seed_conversation(
    watch: &SharedWatch,
    store: &Store,
    conversation_id: &str,
    my_user_id: Option<&str>,
) {
    let Ok(messages) = store.messages(conversation_id, None, REACTION_WATCH_WINDOW) else {
        return;
    };
    let hashes: HashMap<String, u64> = messages
        .iter()
        .map(|message| {
            (
                message.message_id.clone(),
                reactions_hash(message, my_user_id),
            )
        })
        .collect();
    if let Ok(mut guard) = watch.lock() {
        guard
            .by_conversation
            .insert(conversation_id.to_owned(), hashes);
    }
}

fn publish_reaction_changes(
    watch: &SharedWatch,
    hub: &AgentHub,
    store: &Store,
    conversation_id: &str,
    my_user_id: Option<&str>,
) {
    let Some(my_user_id) = my_user_id else {
        return;
    };
    let Ok(messages) = store.messages(conversation_id, None, REACTION_WATCH_WINDOW) else {
        return;
    };
    let mut changed = Vec::new();
    if let Ok(mut guard) = watch.lock() {
        let Some(known) = guard.by_conversation.get_mut(conversation_id) else {
            return;
        };
        for message in &messages {
            let hash = reactions_hash(message, Some(my_user_id));
            match known.get_mut(&message.message_id) {
                Some(previous) if *previous != hash => {
                    *previous = hash;
                    changed.push(message.message_id.clone());
                }
                None => {
                    known.insert(message.message_id.clone(), hash);
                }
                _ => {}
            }
        }
    }
    if changed.is_empty() {
        return;
    }
    let Ok(found) = store.messages_by_id(conversation_id, &changed) else {
        return;
    };
    for message_id in changed {
        if let Some(message) = found.get(&message_id) {
            hub.reaction_changed(
                conversation_id,
                &message_id,
                message_extras(message, Some(my_user_id)).reactions,
            );
        }
    }
}

fn reaction_key_norm(value: &str) -> String {
    chatsvc::emotion_key(value)
        .unwrap_or(value)
        .to_ascii_lowercase()
}

fn own_reaction_outcome(
    message: &MessageRecord,
    proposal: &ReactionProposal,
    my_user_id: Option<&str>,
) -> Option<ReactionOutcome> {
    let wanted = reaction_key_norm(&proposal.emoji);
    let own: Vec<_> = teams_core::reactions(message)
        .into_iter()
        .filter(|reaction| {
            my_user_id.is_some()
                && reaction.user_id.as_deref() == my_user_id
                && reaction_key_norm(&reaction.reaction_type) == wanted
        })
        .collect();
    if own.is_empty() {
        return None;
    }
    let after = own.iter().any(|reaction| {
        reaction
            .created_at
            .is_some_and(|at| at >= proposal.created_at - CLOCK_SKEW_ALLOWANCE)
    });
    Some(if after {
        ReactionOutcome::Accepted
    } else {
        ReactionOutcome::Stale
    })
}

fn expire_reaction_proposals(
    hub: &AgentHub,
    store: &Store,
    conversation_id: &str,
    my_user_id: Option<&str>,
) {
    for reaction in hub.pending_reactions(conversation_id) {
        let message = store
            .messages_by_id(conversation_id, std::slice::from_ref(&reaction.message_id))
            .ok()
            .and_then(|mut found| found.remove(&reaction.message_id));
        let outcome = match message {
            None => Some(ReactionOutcome::Stale),
            Some(message) if message.deleted => Some(ReactionOutcome::Stale),
            Some(message) => own_reaction_outcome(&message, &reaction, my_user_id),
        };
        if let Some(outcome) = outcome {
            hub.resolve_reaction(&reaction.id, outcome);
        }
    }
}

fn readable_conversations(store: &Store, policy: &AgentPolicy) -> Vec<String> {
    if !policy.enabled {
        return Vec::new();
    }
    let mut ids = Vec::new();
    if let Ok(sidebar) = store.sidebar() {
        for chat in sidebar.chats {
            if policy.can_read_any_kind(&chat.id) {
                ids.push(chat.id);
            }
        }
        for team in sidebar.teams {
            for channel in team.channels {
                if policy.can_read_any_kind(&channel.id) {
                    ids.push(channel.id);
                }
            }
        }
    }
    ids.sort();
    ids.dedup();
    ids
}

/// Subscribes to `SyncEngine` events and forwards new messages and reaction changes to `AgentHub`.
pub fn spawn_message_watch(
    engine: Arc<Engine>,
    hub: Arc<AgentHub>,
    source: Arc<HostSource>,
) -> WatchHandles {
    let started_at = Utc::now() - CLOCK_SKEW_ALLOWANCE;
    let watch: Arc<SharedWatch> = Arc::default();
    let rescan = Arc::new(AtomicBool::new(false));
    let wake = Arc::new(tokio::sync::Notify::new());

    let seeder = tokio::spawn({
        let (watch, hub, source, rescan, wake) = (
            watch.clone(),
            hub.clone(),
            source.clone(),
            rescan.clone(),
            wake.clone(),
        );
        async move {
            let mut seeded_policy: Option<AgentPolicy> = None;
            let mut ticker = tokio::time::interval(SEED_RETRY);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {}
                    _ = wake.notified() => {}
                }
                let policy = hub.policy();
                let needs_seed = seeded_policy.as_ref() != Some(&policy);
                let needs_rescan = rescan.swap(false, Ordering::SeqCst);
                if !needs_seed && !needs_rescan {
                    continue;
                }
                let Ok(store) = source.store() else {
                    continue;
                };
                let my_id = source.me_id();
                if needs_seed {
                    let (watch, store, policy_clone, my_id_clone) =
                        (watch.clone(), store.clone(), policy.clone(), my_id.clone());
                    let _ = tokio::task::spawn_blocking(move || {
                        let ids = readable_conversations(&store, &policy_clone);
                        let wanted: HashSet<String> = ids.iter().cloned().collect();
                        if let Ok(mut guard) = watch.lock() {
                            guard.by_conversation.retain(|id, _| wanted.contains(id));
                        }
                        for id in ids {
                            seed_conversation(&watch, &store, &id, my_id_clone.as_deref());
                        }
                    })
                    .await;
                    seeded_policy = Some(policy);
                }
                if needs_rescan {
                    let (watch, hub, store, my_id) = (watch.clone(), hub.clone(), store, my_id);
                    let _ = tokio::task::spawn_blocking(move || {
                        let ids: Vec<String> = watch
                            .lock()
                            .map(|guard| guard.by_conversation.keys().cloned().collect())
                            .unwrap_or_default();
                        for id in ids {
                            publish_reaction_changes(&watch, &hub, &store, &id, my_id.as_deref());
                            expire_reaction_proposals(&hub, &store, &id, my_id.as_deref());
                        }
                    })
                    .await;
                }
            }
        }
    });

    let events = tokio::spawn(async move {
        let mut receiver = engine.subscribe();
        let mut watermarks: HashMap<String, DateTime<Utc>> = HashMap::new();
        let mut stored_late: HashMap<String, HashSet<String>> = HashMap::new();
        loop {
            let conversation_id = match receiver.recv().await {
                Ok(CoreEvent::MessagesChanged { conversation_id }) => conversation_id,
                Ok(CoreEvent::MessagesStoredLate {
                    conversation_id,
                    message_ids,
                }) => {
                    stored_late
                        .entry(conversation_id)
                        .or_default()
                        .extend(message_ids);
                    continue;
                }
                Ok(_) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    rescan.store(true, Ordering::SeqCst);
                    wake.notify_one();
                    continue;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
            };
            let Ok(store) = source.store() else {
                continue;
            };
            let my_id = source.me_id();
            let watermark = watermarks
                .entry(conversation_id.clone())
                .or_insert(started_at);
            let late = stored_late.remove(&conversation_id).unwrap_or_default();
            loop {
                let Ok(messages) =
                    store.messages_after(&conversation_id, *watermark, NEW_MESSAGE_BATCH)
                else {
                    break;
                };
                let batch_full = messages.len() == NEW_MESSAGE_BATCH;
                for message in messages {
                    *watermark = (*watermark).max(message.created_at);
                    if message.deleted || late.contains(&message.message_id) {
                        continue;
                    }
                    let sender_is_me = my_id.is_some() && message.sender_id == my_id;
                    let preview: String = store::plain_text(&message.body_html)
                        .chars()
                        .take(PREVIEW_CHARACTERS)
                        .collect();
                    hub.message_arrived(
                        &conversation_id,
                        &message.message_id,
                        sender_is_me,
                        message.created_at,
                        message.sender_name,
                        &preview,
                    );
                }
                if !batch_full {
                    break;
                }
            }
            let (watch, hub, store, conversation_id) = (
                watch.clone(),
                hub.clone(),
                store.clone(),
                conversation_id.clone(),
            );
            let _ = tokio::task::spawn_blocking(move || {
                publish_reaction_changes(&watch, &hub, &store, &conversation_id, my_id.as_deref());
                expire_reaction_proposals(&hub, &store, &conversation_id, my_id.as_deref());
            })
            .await;
        }
    });

    WatchHandles { seeder, events }
}

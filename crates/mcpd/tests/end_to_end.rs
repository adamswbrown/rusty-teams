use std::sync::Arc;

use chrono::{TimeZone, Utc};
use mcp::{Access, AgentPolicy, McpEndpoint, ToolSession};
use mcpd::api::{ProposalsResponse, RunsResponse, StatusResponse};
use mcpd::daemon::start_server;
use serde_json::{Value, json};
use store::{ChannelRecord, ChatRecord, MessageRecord, Store, TeamRecord};

const CHAT_ID: &str = "19:project-sync@thread.v2";
const TEAM_ID: &str = "team-engineering";
const CHANNEL_ID: &str = "19:general@thread.tacv2";

fn fixture_store() -> Arc<Store> {
    let store = Store::open_in_memory().unwrap();
    store.set_meta("me_user_id", "user-adam").unwrap();
    store.set_meta("me_display_name", "Adam Example").unwrap();

    let policy = AgentPolicy {
        enabled: true,
        port: 0,
        chats: Access::All,
        channels: Access::All,
        write: true,
        review: true,
        calendar: false,
        transcripts: false,
        meetings: false,
    };
    mcp::save_policy(&store, &policy);

    let now = Utc.with_ymd_and_hms(2026, 12, 15, 10, 0, 0).unwrap();
    store
        .upsert_chats(&[ChatRecord {
            id: CHAT_ID.to_owned(),
            title: "Project Sync".to_owned(),
            kind: "group".to_owned(),
            last_message_at: Some(now),
            ..ChatRecord::default()
        }])
        .unwrap();
    store
        .upsert_teams(&[TeamRecord {
            id: TEAM_ID.to_owned(),
            name: "Engineering".to_owned(),
        }])
        .unwrap();
    store
        .upsert_channels(&[ChannelRecord {
            id: CHANNEL_ID.to_owned(),
            team_id: TEAM_ID.to_owned(),
            name: "General".to_owned(),
            membership_type: None,
            last_message_at: Some(now),
            unread: false,
        }])
        .unwrap();
    store
        .upsert_messages(&[
            MessageRecord {
                conversation_id: CHAT_ID.to_owned(),
                message_id: "m1".to_owned(),
                sender_id: Some("user-sandra".to_owned()),
                sender_name: Some("Sandra Example".to_owned()),
                created_at: now,
                body_html: "<p>Can we confirm the release window?</p>".to_owned(),
                ..MessageRecord::default()
            },
            MessageRecord {
                conversation_id: CHANNEL_ID.to_owned(),
                message_id: "c1".to_owned(),
                sender_id: Some("user-sandra".to_owned()),
                sender_name: Some("Sandra Example".to_owned()),
                created_at: now,
                body_html: "<p>Channel announcement: v6.1 planning</p>".to_owned(),
                ..MessageRecord::default()
            },
        ])
        .unwrap();

    Arc::new(store)
}

#[tokio::test]
async fn mcpd_serves_mcp_tools_review_ui_and_proposal_api_end_to_end() {
    let store = fixture_store();
    let server = start_server(store.clone(), 0, None).await.unwrap();
    let base = format!("http://{}", server.addr);
    let http = reqwest::Client::new();

    // 1. Public healthz and /review HTML shell work without auth header.
    let health = http.get(format!("{base}/healthz")).send().await.unwrap();
    assert_eq!(health.status(), 200);
    assert_eq!(health.text().await.unwrap(), "ok");

    let review = http.get(format!("{base}/review")).send().await.unwrap();
    assert_eq!(review.status(), 200);
    assert!(review.text().await.unwrap().contains("rusty-teams-mcpd review"));

    // 2. /api/status requires bearer auth.
    let unauth = http.get(format!("{base}/api/status")).send().await.unwrap();
    assert_eq!(unauth.status(), 401);

    let status: StatusResponse = http
        .get(format!("{base}/api/status"))
        .bearer_auth(&server.token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(status.ok);
    assert!(status.policy_enabled);
    assert_eq!(status.me_name.as_deref(), Some("Adam Example"));
    assert_eq!(status.pending_messages, 0);

    // 3. Connect real MCP Streamable HTTP client and exercise tools.
    let endpoint = McpEndpoint {
        url: format!("{base}/mcp"),
        token: server.token.clone(),
    };
    let mcp_client = ToolSession::connect(&endpoint).await.unwrap();
    let tools = mcp_client.tools().await.unwrap();
    let tool_names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
    assert!(tool_names.contains(&"list_chats"), "{tool_names:?}");
    assert!(tool_names.contains(&"list_channels"), "{tool_names:?}");
    assert!(tool_names.contains(&"read_messages"), "{tool_names:?}");
    assert!(tool_names.contains(&"search_messages"), "{tool_names:?}");
    assert!(tool_names.contains(&"write_message"), "{tool_names:?}");

    let chats_text = mcp_client.call("list_chats", "{}").await.unwrap();
    assert!(chats_text.contains("Project Sync"), "{chats_text}");

    let channels_text = mcp_client.call("list_channels", "{}").await.unwrap();
    assert!(channels_text.contains("General"), "{channels_text}");

    let messages_text = mcp_client
        .call(
            "read_messages",
            &json!({ "conversation_id": CHAT_ID }).to_string(),
        )
        .await
        .unwrap();
    assert!(
        messages_text.contains("release window"),
        "{messages_text}"
    );

    let search_text = mcp_client
        .call("search_messages", &json!({ "query": "v6.1" }).to_string())
        .await
        .unwrap();
    assert!(search_text.contains("v6.1 planning"), "{search_text}");

    // 4. Write with review=true queues a pending proposal, visible via /api/proposals, discardable.
    let write_result = mcp_client
        .call(
            "write_message",
            &json!({
                "conversation_id": CHAT_ID,
                "text": "Confirmed for Thursday 14:00 UTC."
            })
            .to_string(),
        )
        .await
        .unwrap();
    let write_json: Value = serde_json::from_str(&write_result).unwrap();
    assert_eq!(write_json["state"], "pending", "{write_json}");
    let proposal_id = write_json["proposal_id"].as_str().unwrap().to_owned();

    let pending: ProposalsResponse = http
        .get(format!("{base}/api/proposals"))
        .bearer_auth(&server.token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pending.messages.len(), 1);
    assert_eq!(pending.messages[0].id, proposal_id);
    assert_eq!(
        pending.messages[0].conversation_title.as_deref(),
        Some("Project Sync")
    );

    let discard = http
        .post(format!("{base}/api/proposals/{proposal_id}/discard"))
        .bearer_auth(&server.token)
        .send()
        .await
        .unwrap();
    assert_eq!(discard.status(), 200);

    let after_discard: ProposalsResponse = http
        .get(format!("{base}/api/proposals"))
        .bearer_auth(&server.token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(after_discard.messages.is_empty());

    // 5. Policy reload picks up store changes live.
    let mut disabled = mcp::load_policy(&store);
    disabled.enabled = false;
    mcp::save_policy(&store, &disabled);
    let reload = http
        .post(format!("{base}/api/policy/reload"))
        .bearer_auth(&server.token)
        .send()
        .await
        .unwrap();
    assert_eq!(reload.status(), 200);
    assert!(!server.hub.policy().enabled);

    server.shutdown().await;
}

#[tokio::test]
async fn mcpd_schedules_wakeup_via_mcp_and_exposes_runs_api() {
    let store = fixture_store();
    let server = start_server(store.clone(), 0, None).await.unwrap();
    let base = format!("http://{}", server.addr);
    let http = reqwest::Client::new();

    // Register a managed session so `schedule_wakeup` accepts it.
    let session_id = "managed-session-1";
    server
        .hub
        .set_app_sessions(std::collections::HashSet::from([session_id.to_owned()]));

    let endpoint = McpEndpoint {
        url: format!("{base}/mcp"),
        token: server.token.clone(),
    };
    let mcp_client = ToolSession::connect(&endpoint).await.unwrap();
    let res = mcp_client
        .call(
            "schedule_wakeup",
            &json!({
                "session_id": session_id,
                "delay_seconds": 300,
                "prompt": "Check CI status on PR #3",
                "reason": "waiting for CI"
            })
            .to_string(),
        )
        .await
        .unwrap();
    assert!(res.contains("scheduled") || res.contains("due_at"), "{res}");

    // Give the async UiEvent consumer a brief moment to persist the wakeup.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let runs_resp: RunsResponse = http
        .get(format!("{base}/api/runs"))
        .bearer_auth(&server.token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(runs_resp.wakeups.len(), 1);
    assert_eq!(runs_resp.wakeups[0].session_id, session_id);
    assert_eq!(runs_resp.wakeups[0].reason, "waiting for CI");

    let status: StatusResponse = http
        .get(format!("{base}/api/status"))
        .bearer_auth(&server.token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status.scheduled_wakeups, 1);

    server.shutdown().await;
}

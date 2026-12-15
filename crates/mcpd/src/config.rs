use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use mcp::{Access, AgentPolicy};
use store::Store;

pub const DEFAULT_MCPD_PORT: u16 = 40616;
pub const DEFAULT_CDP_PORT: u16 = 9224;
pub const CHROME_PROFILE_NAME: &str = "rusty-teams-mcpd-chrome";
pub const FIREFOX_PROFILE_NAME: &str = "rusty-teams-mcpd-firefox";

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Returns the isolated data directory for `rusty-teams-mcpd`.
/// Never falls back to the desktop app's `rusty-teams` directory.
pub fn default_data_dir() -> Result<PathBuf, BoxError> {
    if let Some(dir) = std::env::var_os("RUSTY_TEAMS_MCPD_DATA_DIR") {
        return Ok(PathBuf::from(dir));
    }
    let dirs = directories::BaseDirs::new()
        .ok_or("cannot determine user data directory; pass --data-dir")?;
    Ok(dirs.data_local_dir().join("rusty-teams-mcpd"))
}

pub fn resolve_data_dir(explicit: Option<PathBuf>) -> Result<PathBuf, BoxError> {
    let dir = match explicit {
        Some(path) => path,
        None => default_data_dir()?,
    };
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

pub fn store_path(data_dir: &Path) -> PathBuf {
    data_dir.join("cache.db")
}

pub fn open_store(data_dir: &Path) -> Result<Arc<Store>, BoxError> {
    std::fs::create_dir_all(data_dir)?;
    let store = Store::open(&store_path(data_dir))?;
    Ok(Arc::new(store))
}

/// Loads policy from the store, defaulting fresh `mcpd` stores to port 40616.
pub fn load_policy(store: &Store) -> AgentPolicy {
    let mut policy = mcp::load_policy(store);
    if store.meta("mcp_policy").ok().flatten().is_none() {
        policy.port = DEFAULT_MCPD_PORT;
    }
    policy
}

pub fn effective_port(explicit: Option<u16>, policy: &AgentPolicy) -> u16 {
    explicit.unwrap_or(policy.port)
}

pub fn parse_bool(value: &str) -> Result<bool, String> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(format!("invalid boolean value {value:?} (expected true/false)")),
    }
}

pub fn parse_access(value: &str, existing: &Access) -> Result<Access, String> {
    match value.to_ascii_lowercase().as_str() {
        "none" => Ok(Access::None),
        "all" => Ok(Access::All),
        "selected" => Ok(match existing {
            Access::Selected(ids) => Access::Selected(ids.clone()),
            _ => Access::Selected(BTreeSet::new()),
        }),
        _ => Err(format!(
            "invalid access level {value:?} (expected none, selected, or all)"
        )),
    }
}

pub fn apply_policy_kv(policy: &mut AgentPolicy, pair: &str) -> Result<(), String> {
    let (key, value) = pair
        .split_once('=')
        .ok_or_else(|| format!("expected key=value, got {pair:?}"))?;
    match key.trim() {
        "enabled" => policy.enabled = parse_bool(value.trim())?,
        "port" => {
            policy.port = value
                .trim()
                .parse::<u16>()
                .map_err(|_| format!("invalid port {value:?}"))?;
        }
        "chats" => policy.chats = parse_access(value.trim(), &policy.chats)?,
        "channels" => policy.channels = parse_access(value.trim(), &policy.channels)?,
        "write" => policy.write = parse_bool(value.trim())?,
        "review" => policy.review = parse_bool(value.trim())?,
        "calendar" => policy.calendar = parse_bool(value.trim())?,
        "transcripts" => policy.transcripts = parse_bool(value.trim())?,
        "meetings" => policy.meetings = parse_bool(value.trim())?,
        other => {
            return Err(format!(
                "unknown policy key {other:?} (valid: enabled, port, chats, channels, write, review, calendar, transcripts, meetings)"
            ));
        }
    }
    Ok(())
}

pub fn access_label(access: &Access) -> String {
    match access {
        Access::None => "none".to_owned(),
        Access::All => "all".to_owned(),
        Access::Selected(ids) => format!("selected ({})", ids.len()),
    }
}

pub fn format_policy(policy: &AgentPolicy) -> String {
    format!(
        "enabled={}\nport={}\nchats={}\nchannels={}\nwrite={}\nreview={}\ncalendar={}\ntranscripts={}\nmeetings={}",
        policy.enabled,
        policy.port,
        access_label(&policy.chats),
        access_label(&policy.channels),
        policy.write,
        policy.review,
        policy.calendar,
        policy.transcripts,
        policy.meetings,
    )
}

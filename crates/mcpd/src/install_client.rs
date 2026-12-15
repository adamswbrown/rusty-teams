use std::path::{Path, PathBuf};

use mcp::McpEndpoint;
use mcp::install::{Homes, Target};
use serde_json::{Map, Value, json};

use crate::config::BoxError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientTarget {
    Claude,
    Gemini,
    Codex,
    Cursor,
    All,
}

impl ClientTarget {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value.to_ascii_lowercase().as_str() {
            "claude" | "claude-code" => Ok(ClientTarget::Claude),
            "gemini" | "antigravity" => Ok(ClientTarget::Gemini),
            "codex" => Ok(ClientTarget::Codex),
            "cursor" => Ok(ClientTarget::Cursor),
            "all" => Ok(ClientTarget::All),
            other => Err(format!(
                "unknown install target {other:?} (valid: claude, gemini, codex, cursor, all)"
            )),
        }
    }
}

pub fn install_for_target(
    target: ClientTarget,
    server_name: &str,
    endpoint: &McpEndpoint,
) -> Result<Vec<String>, BoxError> {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .ok_or("HOME environment variable is not set")?;
    let mut results = Vec::new();
    match target {
        ClientTarget::Claude => {
            let path = home.join(".claude.json");
            write_http_json_entry(&path, server_name, endpoint, true)?;
            results.push(format!("Claude Code: {}", path.display()));
        }
        ClientTarget::Gemini => {
            let path = home.join(".gemini/config/mcp_config.json");
            write_http_json_entry(&path, server_name, endpoint, false)?;
            results.push(format!("Gemini / Antigravity: {}", path.display()));
        }
        ClientTarget::Codex => {
            let homes = Homes::detect();
            mcp::install::install(Target::Codex, endpoint, &homes)?;
            results.push("Codex CLI: ~/.codex/config.toml".to_owned());
        }
        ClientTarget::Cursor => {
            let homes = Homes::detect();
            mcp::install::install(Target::Cursor, endpoint, &homes)?;
            results.push("Cursor: ~/.cursor/mcp.json".to_owned());
        }
        ClientTarget::All => {
            results.extend(install_for_target(
                ClientTarget::Claude,
                server_name,
                endpoint,
            )?);
            results.extend(install_for_target(
                ClientTarget::Gemini,
                server_name,
                endpoint,
            )?);
        }
    }
    Ok(results)
}

/// Inserts or updates `mcpServers.<server_name>` in a JSON config file, preserving all other keys.
pub fn write_http_json_entry(
    path: &Path,
    server_name: &str,
    endpoint: &McpEndpoint,
    include_type_http: bool,
) -> Result<(), BoxError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut root: Value = if path.exists() {
        let raw = std::fs::read_to_string(path)?;
        let parsed: Value = serde_json::from_str(&raw)
            .map_err(|error| format!("{} is not valid JSON: {error}", path.display()))?;
        if !parsed.is_object() {
            return Err(format!("{} root must be a JSON object", path.display()).into());
        }
        let backup = path.with_extension("json.mcpd-bak");
        if !backup.exists() {
            std::fs::copy(path, &backup)?;
        }
        parsed
    } else {
        Value::Object(Map::new())
    };

    let obj = root
        .as_object_mut()
        .ok_or("root JSON value is not an object")?;
    let servers = obj
        .entry("mcpServers")
        .or_insert_with(|| Value::Object(Map::new()));
    let servers_map = servers
        .as_object_mut()
        .ok_or("mcpServers must be a JSON object")?;

    let entry = if include_type_http {
        json!({
            "type": "http",
            "url": endpoint.url,
            "headers": {
                "Authorization": format!("Bearer {}", endpoint.token)
            }
        })
    } else {
        json!({
            "url": endpoint.url,
            "headers": {
                "Authorization": format!("Bearer {}", endpoint.token)
            }
        })
    };

    servers_map.insert(server_name.to_owned(), entry);
    let formatted = serde_json::to_string_pretty(&root)?;
    let tmp = path.with_extension("json.mcpd-tmp");
    std::fs::write(&tmp, format!("{formatted}\n"))?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_http_json_entry_preserves_other_keys_and_servers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcp_config.json");
        std::fs::write(
            &path,
            r#"{"theme":"dark","mcpServers":{"other":{"command":"foo"}}}"#,
        )
        .unwrap();
        let endpoint = McpEndpoint {
            url: "http://127.0.0.1:40616/mcp".to_owned(),
            token: "tok-123".to_owned(),
        };
        write_http_json_entry(&path, "teams", &endpoint, true).unwrap();
        let written: Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(written["theme"], "dark");
        assert_eq!(written["mcpServers"]["other"]["command"], "foo");
        assert_eq!(
            written["mcpServers"]["teams"]["url"],
            "http://127.0.0.1:40616/mcp"
        );
        assert_eq!(written["mcpServers"]["teams"]["type"], "http");
        assert_eq!(
            written["mcpServers"]["teams"]["headers"]["Authorization"],
            "Bearer tok-123"
        );
    }
}

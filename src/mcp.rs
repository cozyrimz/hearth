use crate::store;
use rusqlite::Connection;
use serde_json::{json, Value};

pub fn server_info() -> Value {
    json!({
        "protocolVersion": "2025-03-26",
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": { "name": "hearthbeat", "version": "0.1.0" }
    })
}

pub fn tools() -> Value {
    json!({
        "tools": [
            {
                "name": "get_summary",
                "description": "Counts, top repeating error groups, hosts, and short hints for a time window. Call this before query_logs.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "from": { "type": "string", "description": "RFC3339 start. Defaults to 24 hours ago." },
                        "to": { "type": "string", "description": "RFC3339 end. Defaults to now." }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "query_logs",
                "description": "Return matching log lines. Always bounded. Prefer get_summary when you only need the shape of a problem.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": { "type": "string", "description": "Substring matched against message, host, and service." },
                        "level": { "type": "string", "description": "error, warn, info, or debug." },
                        "host": { "type": "string" },
                        "service": { "type": "string" },
                        "limit": { "type": "integer", "description": "1 to 200. Default 50." }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "list_sources",
                "description": "Hosts and services that have sent lines in the default 24 hour window.",
                "inputSchema": { "type": "object", "properties": {}, "additionalProperties": false }
            },
            {
                "name": "get_error_group",
                "description": "One repeating warning or error: counts, the sample line, and a handful of recent examples. Pass the fingerprint from get_summary.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "fingerprint": { "type": "string" }
                    },
                    "required": ["fingerprint"],
                    "additionalProperties": false
                }
            },
            {
                "name": "explain_error_group",
                "description": "Summarize one error group and suggest checks. Uses a configured LLM when HEARTH_LLM_BASE_URL is set, otherwise a local heuristic. Does not send the full log store.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "fingerprint": { "type": "string" }
                    },
                    "required": ["fingerprint"],
                    "additionalProperties": false
                }
            }
        ]
    })
}

pub fn call_data(conn: &Connection, name: &str, args: &Value) -> Result<Value, String> {
    match name {
        "get_summary" => {
            let (default_from, default_to) = store::default_window();
            let from = arg_str(args, "from").unwrap_or(default_from);
            let to = arg_str(args, "to").unwrap_or(default_to);
            let summary = store::summary(conn, &from, &to).map_err(|err| err.to_string())?;
            Ok(serde_json::to_value(summary).map_err(|err| err.to_string())?)
        }
        "query_logs" => {
            let limit = arg_limit(args, 50, 200);
            let rows = store::search(
                conn,
                &arg_str(args, "query").unwrap_or_default(),
                &normalize_filter_level(&arg_str(args, "level").unwrap_or_default()),
                &arg_str(args, "host").unwrap_or_default(),
                &arg_str(args, "service").unwrap_or_default(),
                limit,
            )
            .map_err(|err| err.to_string())?;
            let total_returned = rows.len();
            Ok(json!({
                "lines": rows,
                "returned": total_returned,
                "truncated": total_returned as i64 == limit,
                "hint": "If truncated is true, narrow the query instead of raising the limit."
            }))
        }
        "list_sources" => {
            let (from, to) = store::default_window();
            let summary = store::summary(conn, &from, &to).map_err(|err| err.to_string())?;
            Ok(json!({
                "hosts": summary.hosts,
                "services": summary.services,
                "window_from": summary.window_from,
                "window_to": summary.window_to
            }))
        }
        "get_error_group" => group_payload(conn, args),
        "explain_error_group" => group_payload(conn, args),
        other => Err(format!(
            "unknown tool {other}. Use get_summary, query_logs, list_sources, get_error_group, or explain_error_group."
        )),
    }
}

pub fn group_payload(conn: &Connection, args: &Value) -> Result<Value, String> {
    let fp = arg_str(args, "fingerprint").ok_or_else(|| "fingerprint is required".to_string())?;
    if !valid_fingerprint(&fp) {
        return Err("fingerprint must be 24 hex characters from get_summary".into());
    }
    let group = store::group_by_fingerprint(conn, &fp)
        .map_err(|err| err.to_string())?
        .ok_or_else(|| "no error group with that fingerprint".to_string())?;
    let samples = store::samples_for(conn, &fp, 12).map_err(|err| err.to_string())?;
    Ok(json!({ "group": group, "samples": samples }))
}

fn arg_str(args: &Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(|value| value.as_str())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| value.to_string())
}

fn arg_limit(args: &Value, default: i64, max: i64) -> i64 {
    args.get("limit")
        .and_then(|value| value.as_i64())
        .unwrap_or(default)
        .clamp(1, max)
}

fn normalize_filter_level(level: &str) -> String {
    if level.is_empty() {
        String::new()
    } else {
        crate::fingerprint::normalize_level(level)
    }
}

pub fn valid_fingerprint(fp: &str) -> bool {
    fp.len() == 24 && fp.chars().all(|ch| ch.is_ascii_hexdigit())
}

pub fn tool_result(value: Value, is_error: bool) -> Value {
    json!({
        "content": [{ "type": "text", "text": serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".into()) }],
        "isError": is_error
    })
}

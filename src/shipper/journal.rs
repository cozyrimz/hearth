use chrono::{DateTime, Datelike, SecondsFormat, Utc};
use serde::Serialize;
use serde_json::Value;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::process::{ChildStdout, Command};

use super::{spool::Entry, Result, MSG_LIMIT_BYTES};

const RAW_LIMIT: usize = 1024 * 1024;
const READ_LINES: usize = 50;
const READ_BYTES: usize = 256 * 1024;
const FIELDS: &str = "MESSAGE,PRIORITY,_SYSTEMD_UNIT,SYSLOG_IDENTIFIER,_COMM,_TRANSPORT";

pub(super) struct Window {
    pub entries: Vec<Entry>,
    pub issue: Result<()>,
}

pub(super) async fn read(host: &str, cursor: Option<&str>) -> Result<Window> {
    tokio::time::timeout(Duration::from_secs(10), read_window(host, cursor))
        .await
        .map_err(|_| "journalctl did not produce a read window in 10 seconds")?
}

async fn read_window(host: &str, cursor: Option<&str>) -> Result<Window> {
    let mut command = Command::new("journalctl");
    command
        .args([
            "--system",
            "--no-pager",
            "--no-tail",
            "--output=json",
            "--all",
            &format!("--output-fields={FIELDS}"),
        ])
        .env_remove("HEARTH_TOKEN")
        .stdout(Stdio::piped())
        .stdin(Stdio::null())
        .kill_on_drop(true);
    if let Some(cursor) = cursor {
        command.arg(format!("--cursor={cursor}"));
    }
    let mut child = command
        .spawn()
        .map_err(|err| format!("could not start journalctl: {err}"))?;
    let mut out = BufReader::new(child.stdout.take().expect("piped journal stdout"));
    let mut entries = Vec::new();
    let mut raw = Vec::new();
    let mut bytes = 0;
    let mut verify = cursor;
    let issue = loop {
        let value = match frame(&mut out, &mut raw).await {
            Ok(Some(value)) => value,
            Ok(None) => {
                let status = child.wait().await?;
                break if !status.success() {
                    Err(format!("journalctl exited with {status}").into())
                } else if let Some(expected) = verify {
                    Err(gap(expected, None))
                } else {
                    Ok(())
                };
            }
            Err(err) => break Err(err),
        };
        let position = match position(&value) {
            Ok(position) => position,
            Err(err) => break Err(err),
        };
        // --cursor is inclusive and may seek to a nearby entry if the exact
        // entry has disappeared. Never skip that gap or replay from a guess.
        if let Some(expected) = verify.take() {
            if position != expected {
                break Err(gap(expected, Some(position)));
            }
            continue;
        }
        let entry = match encode(host, position, &value) {
            Ok(entry) => entry,
            Err(err) => break Err(format!("journal entry at {position}: {err}").into()),
        };
        if bytes + entry.payload.len() > READ_BYTES {
            // This entry was not admitted; the next read will see it again.
            break Ok(());
        }
        bytes += entry.payload.len();
        entries.push(entry);
        if entries.len() == READ_LINES {
            break Ok(());
        }
    };
    // Reap the bounded read even when the journal has more entries.
    drop(out);
    if child.try_wait()?.is_none() {
        child.kill().await?;
    }
    Ok(Window { entries, issue })
}

async fn frame(out: &mut BufReader<ChildStdout>, raw: &mut Vec<u8>) -> Result<Option<Value>> {
    raw.clear();
    if out
        .take((RAW_LIMIT + 1) as u64)
        .read_until(b'\n', raw)
        .await?
        == 0
    {
        return Ok(None);
    }
    if raw.len() > RAW_LIMIT {
        return Err("journal frame exceeds 1 MiB; source paused at the last safe cursor".into());
    }
    if raw.last() != Some(&b'\n') {
        return Err("incomplete journal frame; source paused at the last safe cursor".into());
    }
    serde_json::from_slice(raw)
        .map(Some)
        .map_err(|err| format!("invalid journal JSON at the last safe cursor: {err}").into())
}

fn position(value: &Value) -> Result<&str> {
    value["__CURSOR"]
        .as_str()
        .filter(|cursor| {
            !cursor.is_empty()
                && cursor.len() <= 1024
                && cursor.bytes().all(|byte| byte.is_ascii_graphic())
        })
        .ok_or_else(|| "journal entry has no usable cursor".into())
}

fn gap(expected: &str, found: Option<&str>) -> super::Error {
    format!(
        "journal source gap: expected checkpoint {expected}, found {}; capture paused",
        found.unwrap_or("no entry")
    )
    .into()
}

#[derive(Serialize)]
struct Log<'a> {
    timestamp: String,
    host: &'a str,
    service: String,
    level: &'static str,
    message: String,
}

fn encode(host: &str, cursor: &str, value: &Value) -> Result<Entry> {
    let timestamp = value["__REALTIME_TIMESTAMP"]
        .as_str()
        .and_then(|micros| micros.parse::<i64>().ok())
        .and_then(DateTime::<Utc>::from_timestamp_micros)
        // The current hub's ingest only preserves supplied timestamps
        // starting with '2'; don't silently substitute the hub's clock.
        .filter(|time| (2000..=2999).contains(&time.year()))
        .ok_or("missing or unsupported realtime timestamp")?
        .to_rfc3339_opts(SecondsFormat::Secs, true);
    let service = ["_SYSTEMD_UNIT", "SYSLOG_IDENTIFIER", "_COMM", "_TRANSPORT"]
        .iter()
        .find_map(|key| {
            let value = text(&value[key])?;
            let value = clipped(&value, 128);
            (!value.is_empty()).then_some(value)
        })
        .unwrap_or_else(|| "journald".into());
    let message = text(&value["MESSAGE"])
        .map(|message| clipped(&message, 8000))
        .filter(|message| !message.is_empty())
        .unwrap_or_else(|| "[journald entry without a message]".into());
    let level = match text(&value["PRIORITY"]).as_deref() {
        Some("0" | "1" | "2" | "3") => "error",
        Some("4") => "warn",
        Some("7") => "debug",
        _ => "info",
    };
    let payload = serde_json::to_vec(&Log {
        timestamp,
        host,
        service,
        level,
        message,
    })?;
    if payload.len() > MSG_LIMIT_BYTES {
        return Err("encoded entry exceeds the spool record limit".into());
    }
    Ok(Entry {
        cursor: cursor.into(),
        payload,
    })
}

pub(super) fn clipped(text: &str, max_chars: usize) -> String {
    text.trim().chars().take(max_chars).collect()
}

fn text(value: &Value) -> Option<String> {
    if let Some(text) = value.as_str() {
        return Some(text.into());
    }
    // journalctl encodes non-UTF-8 fields as byte arrays and repeated fields
    // as arrays of values. Use the first occurrence of a repeated field.
    let array = value.as_array()?;
    match array.first()? {
        Value::Array(_) | Value::String(_) => text(&array[0]),
        Value::Number(_) => {
            let bytes: Vec<u8> = array
                .iter()
                .map(|item| u8::try_from(item.as_u64()?).ok())
                .collect::<Option<_>>()?;
            Some(String::from_utf8_lossy(&bytes).into_owned())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn normalizes_binary_and_multiline_journal_fields() {
        let value = json!({
            "__REALTIME_TIMESTAMP": "1796718000123456",
            "SYSLOG_IDENTIFIER": " backup ",
            "PRIORITY": ["3", "7"],
            "MESSAGE": [0xff, 0x0a, 0x22],
        });
        let row: Value =
            serde_json::from_slice(&encode("pi", "cursor", &value).unwrap().payload).unwrap();
        assert_eq!(
            row,
            json!({
                "timestamp": "2026-12-08T08:20:00Z",
                "host": "pi",
                "service": "backup",
                "level": "error",
                "message": "\u{fffd}\n\""
            })
        );
    }

    #[test]
    fn preserves_nonempty_representable_payloads() {
        let mut value = json!({
            "__REALTIME_TIMESTAMP": "1796718000123456",
            "_TRANSPORT": "kernel",
            "PRIORITY": "7",
        });
        let row: Value =
            serde_json::from_slice(&encode("pi", "cursor", &value).unwrap().payload).unwrap();
        assert_eq!(row["service"], "kernel");
        assert_eq!(row["level"], "debug");
        assert_eq!(row["message"], "[journald entry without a message]");

        value["MESSAGE"] = json!("🪵".repeat(9000));
        let row: Value =
            serde_json::from_slice(&encode("pi", "cursor", &value).unwrap().payload).unwrap();
        assert_eq!(row["message"].as_str().unwrap().chars().count(), 8000);
    }
}

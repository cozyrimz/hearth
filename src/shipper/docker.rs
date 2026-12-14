use chrono::{DateTime, Datelike, SecondsFormat, Utc};
use serde::Serialize;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

use super::journal::clipped;
use super::spool::{docker_source, Entry};
use super::{Result, MSG_LIMIT_BYTES};

const READ_LINES: usize = 50;
const READ_BYTES: usize = 256 * 1024;

pub(super) struct ContainerWindow {
    pub entries: Vec<Entry>,
    pub issue: Result<()>,
}

pub(super) async fn collect(
    host: &str,
    cursor: Option<&str>,
    container: &str,
) -> Result<ContainerWindow> {
    let source = docker_source(container);
    tokio::time::timeout(
        Duration::from_secs(10),
        read_container(host, container, &source, cursor),
    )
    .await
    .map_err(|_| format!("docker logs for {container:?} did not finish in 10 seconds"))?
}

async fn read_container(
    host: &str,
    container: &str,
    source: &str,
    cursor: Option<&str>,
) -> Result<ContainerWindow> {
    let mut command = Command::new("docker");
    command
        .args(["logs", "--timestamps"])
        .arg(container)
        .env_remove("HEARTH_TOKEN")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(Stdio::null())
        .kill_on_drop(true);
    if let Some(since) = cursor.filter(|value| !value.is_empty()) {
        command.arg(format!("--since={since}"));
    }
    let mut child = command
        .spawn()
        .map_err(|err| format!("could not start docker logs for {container}: {err}"))?;
    let mut stdout = BufReader::new(child.stdout.take().expect("piped docker stdout"));
    let mut stderr = BufReader::new(child.stderr.take().expect("piped docker stderr"));
    let service = clipped(container, 128);
    let mut entries = Vec::new();
    let mut bytes = 0usize;
    let mut issue = Ok(());
    loop {
        let mut line = String::new();
        let read = stdout.read_line(&mut line).await?;
        if read == 0 {
            break;
        }
        match encode_line(host, &service, source, line.trim_end()) {
            Ok(Some(entry)) => {
                if bytes + entry.payload.len() > READ_BYTES {
                    break;
                }
                bytes += entry.payload.len();
                entries.push(entry);
                if entries.len() == READ_LINES {
                    break;
                }
            }
            Ok(None) => {}
            Err(err) => {
                issue = Err(err);
                break;
            }
        }
    }
    while stderr.read_line(&mut String::new()).await? != 0 {}
    let status = child.wait().await?;
    if !status.success() {
        issue = Err(format!("docker logs for {container} exited with {status}").into());
    }
    Ok(ContainerWindow { entries, issue })
}

fn encode_line(host: &str, service: &str, source: &str, line: &str) -> Result<Option<Entry>> {
    let parsed = split_timestamp(line)?;
    let Some((timestamp, cursor, message)) = parsed else {
        return Ok(None);
    };
    let _ = source;
    let payload = serde_json::to_vec(&Log {
        timestamp,
        host,
        service: service.to_string(),
        level: "info",
        message,
    })?;
    if payload.len() > MSG_LIMIT_BYTES {
        return Err("encoded docker entry exceeds the spool record limit".into());
    }
    Ok(Some(Entry { cursor, payload }))
}

fn split_timestamp(line: &str) -> Result<Option<(String, String, String)>> {
    let Some((prefix, message)) = line.split_once(' ') else {
        return Ok(None);
    };
    let Some(parsed) = prefix
        .parse::<DateTime<Utc>>()
        .or_else(|_| DateTime::parse_from_rfc3339(prefix).map(|value| value.with_timezone(&Utc)))
        .ok()
        .filter(|value| (2000..=2999).contains(&value.year()))
    else {
        return Ok(None);
    };
    let timestamp = parsed.to_rfc3339_opts(SecondsFormat::Secs, true);
    // Keep docker's timestamp text for --since; reformatting time zones can replay lines.
    let cursor = prefix.to_string();
    let message = clipped(message, 8000);
    if message.is_empty() {
        return Ok(None);
    }
    Ok(Some((timestamp, cursor, message)))
}

#[derive(Serialize)]
struct Log<'a> {
    timestamp: String,
    host: &'a str,
    service: String,
    level: &'static str,
    message: String,
}

pub(super) async fn list_containers() -> Result<Vec<String>> {
    let output = tokio::time::timeout(
        Duration::from_secs(5),
        Command::new("docker")
            .args(["ps", "-a", "--format", "{{.Names}}"])
            .env_remove("HEARTH_TOKEN")
            .output(),
    )
    .await
    .map_err(|_| "docker ps did not finish in 5 seconds")??;
    if !output.status.success() {
        return Err(format!("docker ps exited with {}", output.status).into());
    }
    let mut names = Vec::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let name = clipped(line, 128);
        if !name.is_empty() {
            names.push(name);
        }
    }
    names.sort();
    names.dedup();
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_docker_timestamp_prefix() {
        let (ts, cursor, msg) = split_timestamp("2026-12-08T08:20:00.123456789Z hello world")
            .unwrap()
            .unwrap();
        assert_eq!(ts, "2026-12-08T08:20:00Z");
        assert!(cursor.contains("2026-12-08T08:20:00"));
        assert_eq!(msg, "hello world");
    }
}

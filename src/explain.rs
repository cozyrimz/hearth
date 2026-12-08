use crate::store::{ErrorGroup, LogLine};
use serde::Deserialize;
use serde_json::json;

#[derive(Clone, Debug)]
pub struct LlmConfig {
    pub base_url: Option<String>,
    pub api_key: Option<String>,
    pub model: String,
}

impl LlmConfig {
    pub fn from_env() -> Self {
        let base_url = std::env::var("HEARTH_LLM_BASE_URL")
            .ok()
            .map(|value| value.trim().trim_end_matches('/').to_string())
            .filter(|value| value.starts_with("http://") || value.starts_with("https://"));
        let api_key = std::env::var("HEARTH_LLM_API_KEY")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        if std::env::var("HEARTH_LLM_BASE_URL").is_ok() && base_url.is_none() {
            eprintln!("HEARTH_LLM_BASE_URL must start with http:// or https://. Explanations will use heuristics.");
        }
        let model = std::env::var("HEARTH_LLM_MODEL")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "llama3.1".into());
        Self {
            base_url,
            api_key,
            model,
        }
    }

    pub fn enabled(&self) -> bool {
        self.base_url.is_some()
    }
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct Explanation {
    pub source: String,
    pub summary: String,
    pub checks: Vec<String>,
}

pub fn heuristic(group: &ErrorGroup, samples: &[LogLine]) -> Explanation {
    let blob = samples
        .iter()
        .map(|line| line.message.as_str())
        .chain(std::iter::once(group.sample.as_str()))
        .collect::<Vec<_>>()
        .join("\n")
        .to_ascii_lowercase();

    let (summary, checks) = if blob.contains("no space left")
        || blob.contains("disk full")
        || blob.contains("filesystem")
    {
        (
            format!(
                "{} on {} is running out of disk. The same warning has shown up {} times.",
                group.service, group_host(samples), group.count
            ),
            vec![
                "Check `df -h` on the host that emitted this, especially the volume that holds Docker or SQLite.".into(),
                "Shorten log retention or move the data directory onto a USB SSD. SD cards fill up and then wear out.".into(),
                "Prune unused images and old container logs if this box is also running Docker.".into(),
            ],
        )
    } else if blob.contains("oom") || blob.contains("out of memory") || blob.contains("killed") {
        (
            format!(
                "{} looks memory-starved. The kernel or runtime killed it, or it failed an allocation. {} occurrences.",
                group.service, group.count
            ),
            vec![
                "See whether the container or service has a memory limit that is smaller than its working set.".into(),
                "On a Pi, move heavier neighbors (browsers, Elasticsearch, local LLMs) off this board.".into(),
                "If it restart-loops, check the unit or compose file for `restart: always` hiding a crash.".into(),
            ],
        )
    } else if blob.contains("connection refused")
        || blob.contains("econnrefused")
        || blob.contains("connect: connection")
    {
        (
            format!(
                "{} is failing to open a connection. The peer is down, firewalled, or listening on a different port. {} times since it started.",
                group.service, group.count
            ),
            vec![
                "Confirm the dependency process is running and listening on the port in the message.".into(),
                "From this host, try the same address the app uses. Docker service names do not resolve on the host network.".into(),
                "If this started after a reboot, the dependency may be starting later than the client.".into(),
            ],
        )
    } else if blob.contains("502")
        || blob.contains("bad gateway")
        || blob.contains("upstream")
        || blob.contains("no such container")
    {
        (
            format!(
                "{} is failing in front of an upstream. The proxy is up, and the app behind it is not answering. Seen {} times.",
                group.service, group.count
            ),
            vec![
                "Check that the upstream container or unit is running, not just the proxy.".into(),
                "Compare the proxy's upstream address with the app's published port.".into(),
                "Look at the upstream's own logs for a crash just before these lines.".into(),
            ],
        )
    } else if blob.contains("permission denied")
        || blob.contains("eacces")
        || blob.contains("read-only file system")
    {
        (
            format!(
                "{} hit a filesystem permission error. {} occurrences of the same shape.",
                group.service, group.count
            ),
            vec![
                "Check the user the service runs as, and the owner of the path in the message.".into(),
                "On Docker, a bind mount from the host often has a uid that does not exist in the container.".into(),
                "A read-only root is normal on some images. Point writable state at a volume.".into(),
            ],
        )
    } else if blob.contains("auth")
        || blob.contains("password")
        || blob.contains("not authorized")
        || blob.contains("invalid user")
    {
        (
            format!(
                "{} is rejecting credentials or an identity check. The same failure repeated {} times.",
                group.service, group.count
            ),
            vec![
                "Confirm the username and secret the client is actually sending. A restarted container can lose an env var.".into(),
                "Look for a clock skew if the service uses time-limited tokens.".into(),
                "Rate-limit or ban noise if this is coming from outside the house.".into(),
            ],
        )
    } else {
        (
            format!(
                "{} reported {level} {count} times, from {first} to {last}. The lines share one fingerprint, so this is one repeating problem, not {count} different ones.",
                group.service,
                level = group.level,
                count = group.count,
                first = group.first_seen,
                last = group.last_seen,
            ),
            vec![
                "Read the newest sample below and fix the first concrete noun in it: host, port, path, or container.".into(),
                "If the count is still climbing, the process is retrying. Fix the cause or it will fill the disk.".into(),
                format!("Scope a search to service `{}` around the last-seen time.", group.service),
            ],
        )
    };

    Explanation {
        source: "heuristic".into(),
        summary,
        checks,
    }
}

fn group_host(samples: &[LogLine]) -> String {
    samples
        .last()
        .map(|line| line.host.clone())
        .unwrap_or_else(|| "the host".into())
}

pub fn digest(group: &ErrorGroup, samples: &[LogLine]) -> String {
    let lines: Vec<String> = samples
        .iter()
        .take(12)
        .map(|line| {
            let message: String = line.message.chars().take(500).collect();
            format!(
                "{} {} {} [{}] {}",
                line.ts, line.host, line.service, line.level, message
            )
        })
        .collect();
    format!(
        "service: {}\nlevel: {}\ncount: {}\nfirst_seen: {}\nlast_seen: {}\nsample: {}\nrecent lines:\n{}",
        group.service,
        group.level,
        group.count,
        group.first_seen,
        group.last_seen,
        group.sample.chars().take(500).collect::<String>(),
        lines.join("\n")
    )
}

#[derive(Deserialize)]
struct ChatResponse {
    choices: Vec<ChatChoice>,
}

#[derive(Deserialize)]
struct ChatChoice {
    message: ChatMessage,
}

#[derive(Deserialize)]
struct ChatMessage {
    content: String,
}

#[derive(Deserialize)]
struct ModelJson {
    summary: String,
    checks: Vec<String>,
}

pub async fn explain_with_llm(
    client: &reqwest::Client,
    config: &LlmConfig,
    group: &ErrorGroup,
    samples: &[LogLine],
) -> Result<Explanation, String> {
    let base = config
        .base_url
        .as_deref()
        .ok_or_else(|| "llm disabled".to_string())?;
    let url = format!("{base}/chat/completions");
    let body = json!({
        "model": config.model,
        "temperature": 0.2,
        "messages": [
            {
                "role": "system",
                "content": "You explain one repeating homelab log group for someone who can SSH and restart containers. Reply with JSON only: {\"summary\":\"one or two sentences\",\"checks\":[\"concrete step\",\"concrete step\"]}. Use only the digest. Do not invent metrics, hostnames, or causes that are not suggested by the lines. 2 to 4 checks."
            },
            {
                "role": "user",
                "content": digest(group, samples)
            }
        ]
    });
    let mut request = client.post(url);
    if let Some(key) = &config.api_key {
        request = request.bearer_auth(key);
    }
    let response = request
        .json(&body)
        .send()
        .await
        .map_err(|err| format!("llm request failed: {err}"))?;
    if !response.status().is_success() {
        return Err(format!("llm returned {}", response.status()));
    }
    let parsed: ChatResponse = response
        .json()
        .await
        .map_err(|err| format!("llm response was not chat JSON: {err}"))?;
    let content = parsed
        .choices
        .into_iter()
        .next()
        .map(|choice| choice.message.content)
        .unwrap_or_default();
    parse_model_json(&content).or_else(|_| {
        Ok(Explanation {
            source: "llm".into(),
            summary: content.trim().chars().take(1200).collect(),
            checks: Vec::new(),
        })
    })
}

fn parse_model_json(content: &str) -> Result<Explanation, ()> {
    let trimmed = content.trim();
    let json_text = trimmed
        .strip_prefix("```json")
        .or_else(|| trimmed.strip_prefix("```"))
        .unwrap_or(trimmed)
        .trim()
        .trim_end_matches("```")
        .trim();
    let start = json_text.find('{').ok_or(())?;
    let end = json_text.rfind('}').ok_or(())?;
    let model: ModelJson = serde_json::from_str(&json_text[start..=end]).map_err(|_| ())?;
    if model.summary.trim().is_empty() {
        return Err(());
    }
    Ok(Explanation {
        source: "llm".into(),
        summary: model.summary.trim().chars().take(1200).collect(),
        checks: model
            .checks
            .into_iter()
            .map(|item| item.trim().to_string())
            .filter(|item| !item.is_empty())
            .take(6)
            .collect(),
    })
}

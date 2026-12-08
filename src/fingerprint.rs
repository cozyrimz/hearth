use regex::Regex;
use sha2::{Digest, Sha256};
use std::sync::OnceLock;

fn uuid_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b").unwrap()
    })
}

fn ip_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b").unwrap())
}

fn hex_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\b[0-9a-f]{12,}\b").unwrap())
}

fn num_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\b\d+\b").unwrap())
}

pub fn normalize_level(level: &str) -> String {
    match level.trim().to_ascii_lowercase().as_str() {
        "warn" | "warning" => "warn".into(),
        "error" | "err" | "fatal" | "critical" | "panic" | "crit" => "error".into(),
        "debug" | "trace" => "debug".into(),
        "info" | "information" | "notice" => "info".into(),
        other if other.is_empty() => "info".into(),
        other => other.chars().take(32).collect(),
    }
}

pub fn normalize_message(message: &str) -> String {
    let lower = message.to_ascii_lowercase();
    let step = uuid_re().replace_all(&lower, "{uuid}");
    let step = ip_re().replace_all(&step, "{ip}");
    let step = hex_re().replace_all(&step, "{hex}");
    let step = num_re().replace_all(&step, "{n}");
    let mut collapsed = String::with_capacity(step.len());
    let mut prev_space = false;
    for ch in step.chars() {
        if ch.is_whitespace() {
            if !prev_space {
                collapsed.push(' ');
                prev_space = true;
            }
        } else {
            collapsed.push(ch);
            prev_space = false;
        }
    }
    collapsed.trim().to_string()
}

pub fn is_issue_level(level: &str) -> bool {
    matches!(level, "warn" | "error")
}

pub fn fingerprint(level: &str, service: &str, message: &str) -> String {
    let material = format!(
        "{}|{}|{}",
        level,
        service.trim().to_ascii_lowercase(),
        normalize_message(message)
    );
    let digest = Sha256::digest(material.as_bytes());
    hex::encode(&digest[..12])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn similar_errors_share_a_fingerprint() {
        let a = fingerprint(
            "error",
            "postgres",
            "connection refused to 10.0.0.5:5432 after 3 retries",
        );
        let b = fingerprint(
            "error",
            "Postgres",
            "connection refused to 10.1.4.8:5432 after 12 retries",
        );
        assert_eq!(a, b);
    }

    #[test]
    fn different_services_do_not_merge() {
        let a = fingerprint("error", "postgres", "connection refused to 10.0.0.5:5432");
        let b = fingerprint("error", "redis", "connection refused to 10.0.0.5:6379");
        assert_ne!(a, b);
    }

    #[test]
    fn levels_normalize() {
        assert_eq!(normalize_level("WARNING"), "warn");
        assert_eq!(normalize_level("FATAL"), "error");
        assert_eq!(normalize_level("info"), "info");
    }
}

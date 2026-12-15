mod docker;
mod journal;
mod spool;

use reqwest::header::{HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, Url};
use serde::Deserialize;
use spool::{Batch, Spool};
use std::env;
use std::path::PathBuf;
use std::time::Duration;
use tokio::time::Instant;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

const MSG_LIMIT_BYTES: usize = 64 * 1024;
const IDLE: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(30);
const MIB: u64 = 1024 * 1024;

pub(super) async fn run() -> Result<()> {
    if !cfg!(target_os = "linux") {
        return Err("the shipper requires a Linux host with journalctl and optional docker".into());
    }
    let host = match env::var("HEARTH_SHIPPER_HOST") {
        Ok(host) => host,
        Err(env::VarError::NotPresent) => {
            std::fs::read_to_string("/etc/hostname").map_err(|err| {
                format!("could not read /etc/hostname; set HEARTH_SHIPPER_HOST: {err}")
            })?
        }
        Err(err) => return Err(format!("invalid HEARTH_SHIPPER_HOST: {err}").into()),
    };
    let host = journal::clipped(&host, 128);
    if host.is_empty() {
        return Err("HEARTH_SHIPPER_HOST must not be blank".into());
    }
    let cap_mib: u32 = env::var("HEARTH_SPOOL_MAX_MIB")
        .unwrap_or_else(|_| "64".into())
        .parse()
        .ok()
        .filter(|value| *value != 0)
        .ok_or("HEARTH_SPOOL_MAX_MIB must be a positive integer")?;
    let dir = env::var_os("HEARTH_SPOOL_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("shipper-data"));
    let hub = env::var("HEARTH_HUB_URL").unwrap_or_else(|_| "http://127.0.0.1:9471".into());
    let token =
        env::var("HEARTH_TOKEN").map_err(|_| "set HEARTH_TOKEN to the hub's ingest token")?;
    let delivery = Delivery::new(&hub, token.trim())?;
    let mut spool = Spool::open(&dir, u64::from(cap_mib) * MIB)
        .map_err(|err| format!("could not open spool in {}: {err}", dir.display()))?;
    let journal = journal_enabled();
    let docker = docker_enabled();
    if !journal && !docker {
        return Err("enable journald and/or docker collection with HEARTH_SHIPPER_JOURNALD and HEARTH_SHIPPER_DOCKER".into());
    }
    eprintln!(
        "hearthbeat shipper: host {host:?}, sources journald={journal} docker={docker}, spool {} (database cap {cap_mib} MiB)",
        dir.display()
    );

    let mut capture = Retry::new();
    let mut upload = Retry::new();
    let mut pending = None;
    let mut acknowledged = false;
    let mut held = false;
    loop {
        if !held && upload.due() {
            if pending.is_none() {
                pending = spool.next_batch()?;
            }
            if let Some(batch) = &pending {
                if !acknowledged {
                    match delivery.send(batch).await {
                        Outcome::Complete => acknowledged = true,
                        Outcome::Retry(reason) => upload.defer("delivery", &reason),
                        Outcome::Hold(reason) => {
                            held = true;
                            eprintln!("hearthbeat shipper: delivery held; queue preserved: {reason}; fix the cause and restart");
                        }
                    }
                }
                if acknowledged {
                    match spool.retire(batch.through) {
                        Ok(()) => {
                            pending = None;
                            acknowledged = false;
                            upload.reset(Duration::ZERO);
                        }
                        Err(err) => upload.defer("local acknowledgment", &err.to_string()),
                    }
                }
            } else {
                upload.reset(IDLE);
            }
        }

        if capture.due() {
            match capture_sources(&host, &mut spool, journal, docker).await {
                Ok(active) if active && pending.is_none() && !held => {
                    upload.reset(Duration::ZERO);
                    capture.reset(Duration::ZERO);
                }
                Ok(true) => capture.reset(Duration::ZERO),
                Ok(false) => capture.reset(IDLE),
                Err(err) => capture.defer("capture", &err.to_string()),
            }
        }
        let next = if held {
            capture.at
        } else {
            capture.at.min(upload.at)
        };
        tokio::time::sleep_until(next).await;
    }
}

fn journal_enabled() -> bool {
    env::var("HEARTH_SHIPPER_JOURNALD")
        .map(|value| {
            let value = value.trim().to_ascii_lowercase();
            value != "0" && value != "false" && !value.is_empty()
        })
        .unwrap_or(true)
}

fn docker_enabled() -> bool {
    env::var("HEARTH_SHIPPER_DOCKER")
        .map(|value| {
            let value = value.trim().to_ascii_lowercase();
            value != "0" && value != "false" && !value.is_empty()
        })
        .unwrap_or(true)
}

async fn capture_sources(
    host: &str,
    spool: &mut Spool,
    journal: bool,
    docker_on: bool,
) -> Result<bool> {
    let mut active = false;
    let mut failures = Vec::new();
    if journal {
        match capture_journal(host, spool).await {
            Ok(entries) => active |= entries,
            Err(err) => failures.push(err.to_string()),
        }
    }
    if docker_on {
        match capture_docker(host, spool).await {
            Ok(entries) => active |= entries,
            Err(err) => failures.push(err.to_string()),
        }
    }
    if failures.is_empty() {
        Ok(active)
    } else {
        Err(failures.join("; ").into())
    }
}

async fn capture_journal(host: &str, spool: &mut Spool) -> Result<bool> {
    let cursor = spool.cursor(spool::JOURNAL_SOURCE)?;
    let window = journal::read(host, cursor.as_deref()).await?;
    let active = !window.entries.is_empty();
    if active {
        spool
            .admit(spool::JOURNAL_SOURCE, &window.entries)
            .map_err(|err| {
                format!("spool admission failed (capacity or disk error); journald checkpoint not advanced: {err}")
            })?;
    }
    window.issue?;
    Ok(active)
}

async fn capture_docker(host: &str, spool: &mut Spool) -> Result<bool> {
    let names = docker::list_containers().await?;
    let mut active = false;
    for name in names {
        let source = spool::docker_source(&name);
        let cursor = spool.cursor(&source)?;
        let window = docker::collect(host, cursor.as_deref(), &name).await?;
        let has_entries = !window.entries.is_empty();
        if has_entries {
            spool.admit(&source, &window.entries).map_err(|err| {
                format!("spool admission failed (capacity or disk error); docker checkpoint for {name} not advanced: {err}")
            })?;
        }
        window.issue?;
        active |= has_entries;
    }
    Ok(active)
}

struct Retry {
    at: Instant,
    delay: Duration,
}

impl Retry {
    fn new() -> Self {
        Self {
            at: Instant::now(),
            delay: IDLE,
        }
    }

    fn due(&self) -> bool {
        Instant::now() >= self.at
    }

    fn reset(&mut self, wait: Duration) {
        self.delay = IDLE;
        self.at = Instant::now() + wait;
    }

    fn defer(&mut self, stage: &str, reason: &str) {
        eprintln!(
            "hearthbeat shipper: {stage} paused: {reason}; retry in {}s",
            self.delay.as_secs()
        );
        self.at = Instant::now() + self.delay;
        self.delay = (self.delay * 2).min(MAX_RETRY);
    }
}

struct Delivery {
    client: Client,
    url: Url,
    auth: HeaderValue,
}

#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Complete,
    Retry(String),
    Hold(String),
}

#[derive(Deserialize)]
struct Ack {
    accepted: usize,
}

impl Delivery {
    fn new(hub: &str, token: &str) -> Result<Self> {
        let mut url = Url::parse(hub).map_err(|_| "HEARTH_HUB_URL must be an HTTP(S) base URL")?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.has_host()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("HEARTH_HUB_URL must be an HTTP(S) base URL without credentials, query, or fragment".into());
        }
        url.set_path(&format!(
            "{}/api/v1/ingest",
            url.path().trim_end_matches('/')
        ));
        if token.is_empty() {
            return Err("HEARTH_TOKEN must not be blank".into());
        }
        let mut auth: HeaderValue = format!("Bearer {token}")
            .parse()
            .map_err(|_| "HEARTH_TOKEN is not a valid bearer header value")?;
        auth.set_sensitive(true);
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self { client, url, auth })
    }

    async fn send(&self, batch: &Batch) -> Outcome {
        let response = self
            .client
            .post(self.url.clone())
            .header(AUTHORIZATION, self.auth.clone())
            .header(CONTENT_TYPE, "application/json")
            .body(batch.body.clone())
            .send()
            .await;
        let mut response = match response {
            Ok(response) => response,
            Err(err) => return Outcome::Retry(format!("POST failed: {}", err.without_url())),
        };
        let status = response.status();
        if !status.is_success() {
            let reason = format!("hub returned HTTP {status}");
            return if status.is_server_error() || matches!(status.as_u16(), 408 | 429) {
                Outcome::Retry(reason)
            } else {
                Outcome::Hold(reason)
            };
        }

        let mut body = Vec::new();
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) if body.len() + chunk.len() <= 1024 => {
                    body.extend_from_slice(&chunk);
                }
                Ok(Some(_)) => return Outcome::Hold("hub acknowledgment exceeds 1 KiB".into()),
                Ok(None) => break,
                Err(err) => {
                    return Outcome::Retry(format!(
                        "acknowledgment interrupted: {}",
                        err.without_url()
                    ));
                }
            }
        }
        match serde_json::from_slice::<Ack>(&body) {
            Ok(ack) if ack.accepted == batch.count => Outcome::Complete,
            Ok(ack) => Outcome::Hold(format!(
                "hub accepted {} of {} lines (expected a full acknowledgment)",
                ack.accepted, batch.count
            )),
            Err(_) => Outcome::Hold("hub acknowledgment was not valid accepted-count JSON".into()),
        }
    }
}

#![cfg(target_os = "linux")]

use axum::body::{Body, Bytes};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{routing::post, Router};
use rusqlite::Connection;
use serde_json::{json, Value};
use std::fs::{self, OpenOptions};
use std::net::{SocketAddr, TcpListener};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const TOKEN: &str = "shipper-test-token";
const TS: &str = "2026-12-08T08:20:00Z";
const JOURNAL: &str = r#"#!/bin/sh
set -eu
cursor=''
for arg in "$@"; do
    case "$arg" in --cursor=*) cursor=${arg#--cursor=};; esac
done
printf '%s\n' "$cursor" >> "$TEST_TRACE"
if [ -z "$cursor" ]; then
    exec cat "$TEST_JOURNAL"
fi
exec awk -v cursor="$cursor" '
    index($0, "\"__CURSOR\":\"" cursor "\"") { found=1 }
    found { print }
' "$TEST_JOURNAL"
"#;

#[tokio::test]
async fn unavailable_hub_and_shipper_restart_drain_without_loss() {
    let fixture = Fixture::new();
    fixture.journal(&["before outage"]);
    let addr = spare_addr();
    let hub = fixture.hub(addr).await;
    let shipper = fixture.shipper(addr);
    fixture.wait_cursor(1, 0).await;
    assert_eq!(fixture.messages(), ["before outage"]);
    drop(hub);

    fixture.journal(&["before outage", "buffered A", "buffered B"]);
    wait_until("outage attempt", || {
        fixture
            .shipper_log()
            .contains("delivery paused: POST failed")
    })
    .await;
    drop(shipper);
    // Reopen the spool after SIGKILL to prove that admission and the resume
    // cursor survived together. The unavailable hub never saw these rows.
    assert_eq!(
        fixture.spool(),
        (cursor(3), vec!["buffered A".into(), "buffered B".into()])
    );
    assert_eq!(fixture.messages(), ["before outage"]);

    // Two distinct cursors deliberately stand for the same visible record.
    fixture.journal(&[
        "before outage",
        "buffered A",
        "buffered B",
        "identical",
        "identical",
    ]);
    let _hub = fixture.hub(addr).await;
    assert_eq!(fixture.messages(), ["before outage"]);
    let shipper = fixture.shipper(addr);
    fixture.wait_cursor(5, 0).await;
    drop(shipper);
    assert_eq!(fixture.spool(), (cursor(5), vec![]));
    assert_eq!(
        fixture.logs(),
        [
            "before outage",
            "buffered A",
            "buffered B",
            "identical",
            "identical"
        ]
        .map(|message| (
            TS.into(),
            "test-pi".into(),
            "fixture.service".into(),
            "warn".into(),
            message.into()
        ))
    );
    fixture.assert_integrity();
}

#[tokio::test]
async fn lost_full_ack_replays_once_and_retirement_survives_restart() {
    let fixture = Fixture::new();
    fixture.journal(&["committed without a response"]);
    let hub = spare_addr();
    let _hub = fixture.hub(hub).await;
    let proxy = Proxy::start(hub, Fault::LoseFirstResponse).await;
    let shipper = fixture.shipper(proxy.addr);

    wait_until("two delivery attempts", || proxy.attempts().len() >= 2).await;
    let reads_before = fixture.cursor_reads(1);
    fixture.wait_cursor(1, reads_before).await;
    drop(shipper);
    assert_eq!(fixture.spool(), (cursor(1), vec![]));
    assert_eq!(fixture.messages(), ["committed without a response"; 2]);
    let attempts = proxy.attempts();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0], attempts[1]);

    let reads_before = fixture.cursor_reads(1);
    let shipper = fixture.shipper(proxy.addr);
    fixture.wait_cursor(1, reads_before).await;
    drop(shipper);
    assert_eq!(proxy.attempts().len(), 2);
    assert_eq!(fixture.messages(), ["committed without a response"; 2]);
}

#[tokio::test]
async fn short_ack_keeps_full_batch_and_does_not_repeat_partial_commit() {
    let fixture = Fixture::new();
    fixture.journal(&["committed row", "skipped row"]);
    let hub = spare_addr();
    let _hub = fixture.hub(hub).await;
    let proxy = Proxy::start(hub, Fault::ShortAccept).await;
    let shipper = fixture.shipper(proxy.addr);
    wait_until("short acknowledgment", || {
        fixture.shipper_log().contains("hub accepted 1 of 2 lines")
    })
    .await;
    let reads_before = fixture.cursor_reads(2);
    fixture.wait_cursor(2, reads_before + 1).await;
    drop(shipper);
    assert_eq!(proxy.attempts().len(), 1);
    assert_eq!(fixture.messages(), ["committed row"]);
    assert_eq!(
        fixture.spool(),
        (
            cursor(2),
            vec!["committed row".into(), "skipped row".into()]
        )
    );
}

#[tokio::test]
async fn missing_cursor_reports_gap_and_preserves_checkpoint() {
    let fixture = Fixture::new();
    fixture.journal(&["before rotation"]);
    let addr = spare_addr();
    let _hub = fixture.hub(addr).await;
    let shipper = fixture.shipper(addr);
    fixture.wait_cursor(1, 0).await;
    drop(shipper);
    fixture.journal_from(2, &["after rotation"]);

    let shipper = fixture.shipper(addr);
    wait_until("source gap", || {
        fixture
            .shipper_log()
            .contains("journal source gap: expected checkpoint fixture:1")
    })
    .await;
    drop(shipper);
    assert_eq!(fixture.spool(), (cursor(1), vec![]));
    assert_eq!(fixture.messages(), ["before rotation"]);
}

#[derive(Clone, Copy)]
enum Fault {
    LoseFirstResponse,
    ShortAccept,
}

struct Proxy {
    addr: SocketAddr,
    seen: Arc<Mutex<Vec<Bytes>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Proxy {
    async fn start(hub: SocketAddr, fault: Fault) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = seen.clone();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let app = Router::new().route(
            "/api/v1/ingest",
            post(move |headers: HeaderMap, body: Bytes| {
                let record = record.clone();
                let client = client.clone();
                async move {
                    let auth = headers.get(header::AUTHORIZATION).unwrap();
                    assert_eq!(auth, &format!("Bearer {TOKEN}"));
                    let first = {
                        let mut record = record.lock().unwrap();
                        record.push(body.clone());
                        record.len() == 1
                    };
                    let upstream_body = if matches!(fault, Fault::ShortAccept) {
                        let mut logs: Vec<Value> = serde_json::from_slice(&body).unwrap();
                        logs[1]["message"] = json!(" ");
                        Bytes::from(serde_json::to_vec(&logs).unwrap())
                    } else {
                        body
                    };
                    let upstream = client
                        .post(format!("http://{hub}/api/v1/ingest"))
                        .header(header::AUTHORIZATION, auth.clone())
                        .body(upstream_body)
                        .send()
                        .await
                        .unwrap();
                    let status = upstream.status();
                    let ack = upstream.bytes().await.unwrap();
                    assert_eq!(status, StatusCode::OK);
                    assert_eq!(&ack[..], br#"{"accepted":1}"#);
                    if first && matches!(fault, Fault::LoseFirstResponse) {
                        // The real hub committed. Abort the downstream body
                        // instead of giving the shipper that acknowledgment.
                        let broken = tokio_stream::iter([Err::<Bytes, _>(std::io::Error::other(
                            "intentionally lost acknowledgment",
                        ))]);
                        return Response::new(Body::from_stream(broken));
                    }
                    (status, ack).into_response()
                }
            }),
        );
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { addr, seen, task }
    }

    fn attempts(&self) -> Vec<Bytes> {
        self.seen.lock().unwrap().clone()
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Fixture(PathBuf);
type Stored = (String, String, String, String, String);

impl Fixture {
    fn new() -> Self {
        let mut nonce = [0; 8];
        getrandom::getrandom(&mut nonce).unwrap();
        let dir = std::env::temp_dir().join(format!("hearth-shipper-{}", hex::encode(nonce)));
        fs::create_dir(&dir).unwrap();
        let script = dir.join("journalctl");
        fs::write(&script, JOURNAL).unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
        Self(dir)
    }

    fn journal(&self, messages: &[&str]) {
        self.journal_from(1, messages);
    }

    fn journal_from(&self, first: usize, messages: &[&str]) {
        let records = messages
            .iter()
            .enumerate()
            .map(|(i, message)| {
                format!(
                    "{}\n",
                    json!({
                        "__CURSOR": cursor(first + i),
                        "__REALTIME_TIMESTAMP": "1796718000123456",
                        "_SYSTEMD_UNIT": "fixture.service",
                        "SYSLOG_IDENTIFIER": "ignored",
                        "_HOSTNAME": "ignored",
                        "PRIORITY": "4",
                        "MESSAGE": message,
                    })
                )
            })
            .collect::<String>();
        fs::write(self.0.join("journal-tmp"), records).unwrap();
        fs::rename(self.0.join("journal-tmp"), self.0.join("journal")).unwrap();
    }

    async fn hub(&self, addr: SocketAddr) -> Process {
        let hub = self.spawn(
            Command::new(env!("CARGO_BIN_EXE_hearthbeat"))
                .env("HEARTH_PORT", addr.port().to_string())
                .env("HEARTH_BIND", "127.0.0.1")
                .env("HEARTH_TOKEN", TOKEN)
                .env("HEARTH_DATA", self.0.join("hub"))
                .env_remove("HEARTH_LLM_BASE_URL"),
            "hub.log",
        );
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(1))
            .build()
            .unwrap();
        let url = format!("http://{addr}/api/v1/health");
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if client
                    .get(&url)
                    .send()
                    .await
                    .is_ok_and(|r| r.status().is_success())
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("hub did not start: {}", self.read("hub.log")));
        hub
    }

    fn shipper(&self, addr: SocketAddr) -> Process {
        let paths = std::env::var_os("PATH").unwrap_or_default();
        self.spawn(
            Command::new(env!("CARGO_BIN_EXE_hearthbeat"))
                .arg("shipper")
                .env(
                    "PATH",
                    std::env::join_paths(
                        std::iter::once(self.0.clone()).chain(std::env::split_paths(&paths)),
                    )
                    .unwrap(),
                )
                .env("TEST_JOURNAL", self.0.join("journal"))
                .env("TEST_TRACE", self.0.join("trace"))
                .env("HEARTH_TOKEN", TOKEN)
                .env("HEARTH_SHIPPER_HOST", "test-pi")
                .env("HEARTH_SHIPPER_JOURNALD", "1")
                .env("HEARTH_SHIPPER_DOCKER", "0")
                .env("HEARTH_HUB_URL", format!("http://{addr}"))
                .env("HEARTH_SPOOL_DIR", self.0.join("spool"))
                .env("HEARTH_SPOOL_MAX_MIB", "1")
                .env_remove("HTTP_PROXY")
                .env_remove("http_proxy")
                .env_remove("ALL_PROXY")
                .env_remove("all_proxy"),
            "shipper.log",
        )
    }

    fn spawn(&self, command: &mut Command, log: &str) -> Process {
        let stderr = OpenOptions::new()
            .append(true)
            .create(true)
            .open(self.0.join(log))
            .unwrap();
        Process(
            command
                .stdout(Stdio::null())
                .stderr(stderr)
                .spawn()
                .unwrap(),
        )
    }

    fn read(&self, name: &str) -> String {
        fs::read_to_string(self.0.join(name)).unwrap_or_default()
    }

    fn shipper_log(&self) -> String {
        self.read("shipper.log")
    }

    fn cursor_reads(&self, index: usize) -> usize {
        let cursor = cursor(index);
        self.read("trace")
            .lines()
            .filter(|line| *line == cursor)
            .count()
    }

    async fn wait_cursor(&self, index: usize, after: usize) {
        wait_until(
            &format!("resume at {}: {}", cursor(index), self.0.display()),
            || self.cursor_reads(index) > after,
        )
        .await;
    }

    fn database(&self) -> Connection {
        Connection::open_with_flags(
            self.0.join("hub/hearth.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
    }

    fn logs(&self) -> Vec<Stored> {
        let db = self.database();
        let mut stmt = db
            .prepare(
                "SELECT ts, host, service, level, message FROM logs WHERE sample = 0 ORDER BY id",
            )
            .unwrap();
        stmt.query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    }

    fn messages(&self) -> Vec<String> {
        self.logs().into_iter().map(|row| row.4).collect()
    }

    fn assert_integrity(&self) {
        let db = self.database();
        let integrity: String = db
            .pragma_query_value(None, "integrity_check", |r| r.get(0))
            .unwrap();
        assert_eq!(integrity, "ok");
        let counts: i64 = db
            .query_row(
                "SELECT SUM(count) FROM groups WHERE service = 'fixture.service'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(counts as usize, self.logs().len());
    }

    fn spool(&self) -> (String, Vec<String>) {
        let db = Connection::open(self.0.join("spool/spool.db")).unwrap();
        let checkpoint = db
            .query_row(
                "SELECT cursor FROM checkpoint WHERE source = 'journald'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let mut stmt = db
            .prepare("SELECT payload FROM queue ORDER BY seq")
            .unwrap();
        let messages = stmt
            .query_map([], |r| r.get::<_, Vec<u8>>(0))
            .unwrap()
            .map(|payload| {
                serde_json::from_slice::<Value>(&payload.unwrap()).unwrap()["message"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();
        (checkpoint, messages)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn wait_until(label: &str, check: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(12), async {
        while !check() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {label}"));
}

fn cursor(n: usize) -> String {
    format!("fixture:{n}")
}

fn spare_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

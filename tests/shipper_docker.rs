#![cfg(target_os = "linux")]

use rusqlite::Connection;
use std::fs::{self, OpenOptions};
use std::net::{SocketAddr, TcpListener};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

const TOKEN: &str = "docker-shipper-token";
const DOCKER: &str = r#"#!/bin/sh
set -eu
case "$1" in
ps)
    shift
    while [ $# -gt 0 ]; do
        case "$1" in
            -a|--all) shift ;;
            --format) shift 2 ;;
            *) shift ;;
        esac
    done
    cat "$TEST_DOCKER_PS"
    ;;
logs)
    shift
    container=''
    since=''
    while [ $# -gt 0 ]; do
        case "$1" in
            --timestamps) shift ;;
            --since=*) since=${1#--since=}; shift ;;
            --since) since=$2; shift 2 ;;
            *) container=$1; shift ;;
        esac
    done
    awk -v since="$since" -F ' ' '
        NF < 2 { next }
        $0 ~ /^[0-9]{4}-/ {
            if (since != "" && $1 <= since) next
            print
        }
    ' "$TEST_DOCKER_LOGS/$container"
    ;;
*)
    echo "unsupported docker mock: $*" >&2
    exit 1
    ;;
esac
"#;

#[tokio::test]
async fn docker_logs_use_container_name_and_share_the_spool() {
    let fixture = Fixture::new();
    fixture.logs("traefik", &["2026-12-08T08:20:00.123456789Z router up"]);
    let addr = spare_addr();
    let _hub = fixture.hub(addr).await;
    let shipper = fixture.shipper(addr);
    fixture.wait_drained().await;
    drop(shipper);
    let kept = fixture.messages();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].2, "traefik");
    assert_eq!(kept[0].4, "router up");
    assert_eq!(fixture.queue_rows(), 0);
}

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let mut nonce = [0; 8];
        getrandom::getrandom(&mut nonce).unwrap();
        let dir =
            std::env::temp_dir().join(format!("hearth-docker-shipper-{}", hex::encode(nonce)));
        fs::create_dir(&dir).unwrap();
        let script = dir.join("docker");
        fs::write(&script, DOCKER).unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
        fs::create_dir(dir.join("logs")).unwrap();
        fs::write(dir.join("ps"), "traefik\n").unwrap();
        Self(dir)
    }

    fn logs(&self, container: &str, lines: &[&str]) {
        fs::write(
            self.0.join("logs").join(container),
            format!("{}\n", lines.join("\n")),
        )
        .unwrap();
    }

    async fn hub(&self, addr: SocketAddr) -> Process {
        let hub = self.spawn(
            Command::new(env!("CARGO_BIN_EXE_hearthbeat"))
                .env("HEARTH_PORT", addr.port().to_string())
                .env("HEARTH_BIND", "127.0.0.1")
                .env("HEARTH_TOKEN", TOKEN)
                .env("HEARTH_DATA", self.0.join("hub")),
            "hub.log",
        );
        wait_health(addr).await;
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
                .env("TEST_DOCKER_PS", self.0.join("ps"))
                .env("TEST_DOCKER_LOGS", self.0.join("logs"))
                .env("HEARTH_TOKEN", TOKEN)
                .env("HEARTH_SHIPPER_HOST", "docker-pi")
                .env("HEARTH_SHIPPER_JOURNALD", "0")
                .env("HEARTH_SHIPPER_DOCKER", "1")
                .env("HEARTH_HUB_URL", format!("http://{addr}"))
                .env("HEARTH_SPOOL_DIR", self.0.join("spool")),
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

    async fn wait_drained(&self) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if self.messages().len() == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("docker shipper did not drain");
    }

    fn messages(&self) -> Vec<(String, String, String, String, String)> {
        let db = Connection::open(self.0.join("hub/hearth.db")).unwrap();
        let mut stmt = db
            .prepare(
                "SELECT ts, host, service, level, message FROM logs WHERE sample = 0 ORDER BY id",
            )
            .unwrap();
        stmt.query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
    }

    fn queue_rows(&self) -> i64 {
        Connection::open(self.0.join("spool/spool.db"))
            .unwrap()
            .query_row("SELECT COUNT(*) FROM queue", [], |row| row.get(0))
            .unwrap()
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

async fn wait_health(addr: SocketAddr) {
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
                .is_ok_and(|response| response.status().is_success())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
}

fn spare_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

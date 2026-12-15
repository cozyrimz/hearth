# AGENTS.md

Hearthbeat is a self-hosted log hub for a home machine. The product, the crate, and the binary are `hearthbeat`. The GitHub repository is `cozyrimz/hearth`. Environment variables stay `HEARTH_*`.

Supported hosts are Linux and macOS, each on arm64 and x86_64. A Raspberry Pi running 64-bit Linux and a Mac Mini are the two setups this is built for. The binary in `src/` stays portable across those two. Linux-only process setup stays in `docker/`. Do not add a crate or API that compiles on only one of them.

Read [docs/plan.md](docs/plan.md) before adding a feature. That file is the plan. This file is how to change the code without breaking it.

## Run

Infra, cross-machine dev, and build checks use Docker. The `Dockerfile` is the build. Do not add a second toolchain, a Nix shell, or a host-specific install path for those checks.

```bash
docker compose --profile test run --rm test
docker compose up -d --build
docker compose --profile smoke run --rm smoke
```

`test` runs `cargo test` in the Rust image. `up` builds `hearthbeat:dev` and serves it on `127.0.0.1:9471`. `smoke` checks health, a missing token, and a cross-site write. The UI token is in the `hearth-data` volume at `/data/token`.

The same Dockerfile builds `linux/amd64` and `linux/arm64`:

```bash
docker buildx build --platform linux/amd64,linux/arm64 -t hearthbeat:dev .
```

On a Mac Mini, Docker Desktop runs that same Linux image. The native Mac build is `cargo test` and `cargo run` on darwin. A container does not prove the Mac binary.

`cargo run` on a machine that already has Rust 1.85 or newer is the tight edit loop. SQLite is bundled through `rusqlite`. The process listens on `127.0.0.1:9471` unless `HEARTH_BIND` and `HEARTH_PORT` say otherwise. Inside the image, bind is `0.0.0.0` and data is `/data`.

GitHub Actions runs `cargo test` on `ubuntu-latest` and `macos-latest`, and runs the Docker smoke check on Linux. That is the required matrix.

## Layout

| Path | Role |
| --- | --- |
| `src/main.rs` | HTTP routes, auth, live tail, startup |
| `src/store.rs` | SQLite schema, ingest, search, groups, summary |
| `src/fingerprint.rs` | Level normalization and error grouping |
| `src/explain.rs` | Local rules, and an optional OpenAI-compatible model |
| `src/mcp.rs` | MCP tool list and query tools |
| `src/security.rs` | Token compare and cross-site write check |
| `static/index.html` | The whole UI, compiled into the binary with `include_str!` |
| `Dockerfile` | The infra build. One file for laptop, CI, and Pi. |
| `compose.yaml` | App, `test` profile, and `smoke` profile. |
| `docker/smoke.sh` | Health, auth, and cross-site checks against the running container. |

A UI change needs a rebuild. The page is not served from disk at runtime.

## Invariants

- One process owns ingest, storage, the UI, and MCP. Do not add Postgres, Elasticsearch, or a second service for the Pi build.
- Warnings and errors are grouped. Info lines are stored and are not issues.
- Fingerprints hash `level + service + normalized message`. Normalization strips UUIDs, IPs, long hex, and numbers so retries of the same failure share a group.
- Every SQL parameter is bound. Do not format visitor input into SQL text.
- The model, when configured, receives one group digest. It does not receive the log store.
- `HEARTH_LLM_BASE_URL` comes from the environment. A request must not choose the model URL.
- Writes that send `Sec-Fetch-Site` are allowed only for `same-origin` and `none`. A cookie-bearing write that omits that header is refused when `Origin` is missing or `null`. Do not compare `Origin` with `Host`.
- Data routes require the bearer token or the `hearth_token` cookie. `GET /`, `GET /api/v1/health`, and `POST /api/v1/session` stay open.
- Explain calls are capped at 30 per hour in the process.
- Log text is rendered with `textContent`. Do not assign log fields to `innerHTML`.

## MCP

`POST /mcp` is stateless JSON-RPC. Tools, in the order an agent should call them:

1. `get_summary`
2. `query_logs` (limit at most 200)
3. `list_sources`
4. `get_error_group`
5. `explain_error_group`

Keep summary and query as separate tools. A new tool that returns an unbounded line dump is a bug.

## Environment

| Variable | Role |
| --- | --- |
| `HEARTH_BIND` | Listen address. Default `127.0.0.1`. |
| `HEARTH_PORT` | Listen port. Default `9471`. |
| `HEARTH_DATA` | Database and token directory. Default `data`. |
| `HEARTH_TOKEN` | When set, this is the token and `data/token` is not created. |
| `HEARTH_LLM_BASE_URL` | OpenAI-compatible base URL. Unset means local rules only. |
| `HEARTH_LLM_API_KEY` | Bearer token for that API. Ollama accepts any non-empty string. |
| `HEARTH_LLM_MODEL` | Model name. Default `llama3.1`. |
| `HEARTH_RETENTION_DAYS` | Hub log retention in days. Default `7`. `0` disables sweeps. |
| `HEARTH_RETENTION_SWEEP_SECS` | Hub retention sweep interval. Default `3600`. |
| `HEARTH_SHIPPER_JOURNALD` / `HEARTH_SHIPPER_DOCKER` | Linux shipper sources. Both default on. |
| `HEARTH_HUB_URL` / `HEARTH_SPOOL_*` / `HEARTH_SHIPPER_HOST` | Linux shipper delivery and spool. See `docs/shipper.md`. |

Missing `HEARTH_TOKEN` and `HEARTH_LLM_API_KEY` is a supported mode. Generate the local token file. Explain with the rules in `explain.rs`.

## What to build next

Follow the phase order in [docs/plan.md](docs/plan.md). Phase 0.2 ships journald, Docker logs, and hub retention; next is 0.3 (hosts page and syslog UDP). Do not start with Parquet, traces, or a chat box over the whole store.

## Checks before you finish

- `cargo test` is the check for the host you are on. Linux infra is still `docker compose --profile test run --rm test`, then `docker compose up -d --build` and `docker compose --profile smoke run --rm smoke` until it prints `smoke-ok`.
- A change that compiles only on Linux or only on macOS is a bug. CI covers both.
- A fresh data directory seeds the sample homelab and the UI labels it as sample data.
- `get_summary` over MCP returns counts and groups, not a full log dump.

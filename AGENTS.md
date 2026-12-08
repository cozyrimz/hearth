# AGENTS.md

Hearthbeat is a self-hosted log hub for a Raspberry Pi. The product, the crate, and the binary are `hearthbeat`. The GitHub repository is `cozyrimz/hearth`. Environment variables stay `HEARTH_*`.

Read [docs/plan.md](docs/plan.md) before adding a feature. That file is the plan. This file is how to change the code without breaking it.

## Run

```bash
cargo run
```

The process listens on `127.0.0.1:9471` unless `HEARTH_BIND` and `HEARTH_PORT` say otherwise. The UI asks for the token in `data/token`, or `HEARTH_TOKEN` when that variable is set. `data/` is gitignored.

```bash
cargo test
```

Rust 1.85 or newer. SQLite is bundled through `rusqlite`.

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

Missing `HEARTH_TOKEN` and `HEARTH_LLM_API_KEY` is a supported mode. Generate the local token file. Explain with the rules in `explain.rs`.

## What to build next

Follow the phase order in [docs/plan.md](docs/plan.md). The next slice is a shipper that reads journald and Docker logs on the Pi and posts them to `/api/v1/ingest`, with a disk buffer when Hearthbeat is down. Do not start with Parquet, traces, or a chat box over the whole store.

## Checks before you finish

- `cargo test` passes.
- A fresh `data/` directory seeds the sample homelab and the UI labels it as sample data.
- Ingest without a token returns 401. A write with `Sec-Fetch-Site: cross-site` returns 403.
- `get_summary` over MCP returns counts and groups, not a full log dump.

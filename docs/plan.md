# Hearthbeat plan

Hearthbeat is the log hearth for a small machine. You run the `hearthbeat` binary on a Raspberry Pi, open the UI in a browser, and read what the house is doing. An editor can ask the same store through MCP.

The repository on GitHub is [cozyrimz/hearth](https://github.com/cozyrimz/hearth). The product, the binary, and the crate are Hearthbeat. Environment variables stay `HEARTH_*`.

## Goal

One box on the LAN stores logs from the homelab, shows a live tail, folds repeating failures into issues, and explains an issue when someone asks. The Pi stays the host. A Mac Mini is for long retention and a local model on the same machine, not a requirement to start.

Hardware for this shape: a Pi 4 or Pi 5 with 4 GB of RAM, a 64-bit OS, and a USB SSD for the SQLite file. Retention stays short. The SD card is not the log disk.

## What already ships

Version 0.1 is the slice in this repo.

- `POST /api/v1/ingest` takes one JSON object or a batch of up to 200.
- Lines land in SQLite and appear on the Live tab over server-sent events.
- Warnings and errors share a fingerprint. The Issues tab shows the count, a sample, and recent lines.
- Summarize runs local rules. `HEARTH_LLM_BASE_URL` switches that button to an OpenAI-compatible chat call on the group digest, and falls back to the rules if the call fails.
- `POST /mcp` exposes `get_summary`, `query_logs`, `list_sources`, `get_error_group`, and `explain_error_group`.
- The first empty database loads a sample homelab so the screens are not blank. The banner says so.

## Architecture

```
shippers (later) ── JSON ingest / syslog (later)
        │
        ▼
hearth (one process)
  ingest ──► SQLite logs + groups
  live bus ──► SSE tail
  query ──► search and summary
  explain ──► rules, or one digest to a model
  UI ──► static/index.html inside the binary
  MCP ──► the same query and explain functions
```

Storage is one SQLite file in `HEARTH_DATA` (`data/hearth.db` by default). WAL mode. A single mutex guards the connection. Explain and model calls copy the rows out and drop the lock before they wait on the network.

### Tables

`logs`: `id`, `ts`, `host`, `service`, `level`, `message`, `fingerprint`, `sample`.

`groups`: `fingerprint`, `level`, `service`, `sample`, `count`, `first_seen`, `last_seen`, `explanation`, `explained_at`.

`ts` is UTC `YYYY-MM-DDTHH:MM:SSZ` so text order matches time order. Levels stored on disk are `error`, `warn`, `info`, and `debug`. `warning`, `fatal`, `critical`, and `panic` normalize on the way in.

A fingerprint is the first 12 bytes of SHA-256 over `level|service|normalized message`, hex-encoded to 24 characters. Normalization lowercases the message, replaces UUIDs, IP addresses, long hex, and numbers, then collapses whitespace.

## Explain

Two layers, in this order:

1. Group and count on ingest. This works with no model and no API key.
2. On Summarize, or on the MCP tool `explain_error_group`, build a digest of at most 12 lines, 500 characters each. Local rules match phrases such as connection refused, out of memory, disk full, bad gateway, permission denied, and auth failure. A configured model may replace that text. The result is cached on the group as JSON.

The model URL is an environment variable. Callers do not pass a URL.

## MCP

Agents start with `get_summary`. That returns counts, hosts, services, the top groups, and short hints for a window that defaults to the last 24 hours. `query_logs` is the bounded read. `explain_error_group` spends one of the 30 hourly explain slots.

Auth is `Authorization: Bearer <token>` on `/mcp` and on ingest.

## Phases

### 0.1 — done

Ingest, SQLite, live tail, issues, heuristic explain, optional model, MCP, token, sample homelab.

### 0.2 — shipper

A small program on each machine reads journald and Docker container logs and POSTs batches to `/api/v1/ingest`. It keeps a disk buffer when the hub is unreachable. Defaults: a stable `host` field, the systemd unit or container name as `service`, and a short retention on the hub.

### 0.3 — arrival

The UI gains a hosts page: last line time per host, and a quiet host called out when it stops sending. Syslog UDP joins HTTP ingest for devices that cannot run the shipper.

### 0.4 — homelab views

Saved filters for the labels people already have: Compose project, reverse-proxy status, Home Assistant, restart loops. Filters stay on the existing query parameters. No new query language.

### Later

Cold storage can move aged groups to Parquet when a USB disk fills the SQLite file. Alert rules wait until a human can approve them. A chat box over the whole store waits until summary, group, and digest are the only paths into the model.

## Out of scope

Metrics, traces, a cluster, and an Elasticsearch-compatible API are other products. Hearthbeat stays a single binary a Pi can run beside the rest of the house.

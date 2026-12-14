# Hearthbeat

A small log hearth for the two machines people actually leave on at home: a Linux box such as a Raspberry Pi, and a Mac such as a Mac Mini. One Rust binary, `hearthbeat`, ingests logs, tails them in a browser, folds repeating warnings and errors into issues, and explains a group when you ask. The same store answers an MCP client, so an editor can summarize before it pulls raw lines.

Hearthbeat is the lightweight slice of a longer idea: self-hosted logs on a small board, a web UI, optional local or cloud explanations, and MCP tools that stay cheap on tokens. The repository is [cozyrimz/hearth](https://github.com/cozyrimz/hearth). The product and the binary are Hearthbeat.

## What this version does

- `POST /api/v1/ingest` accepts one JSON log or a batch of up to 200.
- Lines land in a SQLite file and show up on the Live tab.
- Warnings and errors are fingerprinted. IPs, UUIDs, and numbers are stripped so the same failure groups together.
- Issues shows the group, a few samples, and **Summarize**.
- Summaries use a local heuristic. If `HEARTH_LLM_BASE_URL` is set, Hearthbeat sends that group’s digest to an OpenAI-compatible API and falls back to the heuristic if the model is down.
- MCP at `POST /mcp` exposes `get_summary`, `query_logs`, `list_sources`, `get_error_group`, and `explain_error_group`.
- The UI and the write APIs require a token. The first run writes it to `data/token`.

A Pi 4 with 4 GB of RAM and a USB SSD holds a homelab’s logs. A Mac Mini runs the same binary natively, or runs the Linux image in Docker Desktop, and has room for longer retention and a local model.

## Run it

Infra and cross-machine runs use Docker:

```bash
docker compose up -d --build
docker compose --profile test run --rm test
docker compose --profile smoke run --rm smoke
```

The UI is on `http://127.0.0.1:9471`. The token is in the `hearth-data` volume:

```bash
docker compose exec hearthbeat cat /data/token
```

`cargo run` still works when Rust is already installed. Docker is the build you use on another machine.

```bash
cargo run
```

Open `http://127.0.0.1:9471` and paste the token from `data/token`.

The first launch loads a sample homelab (Traefik, Home Assistant, Postgres, Node-RED, Mosquitto) so the screens are not empty. Clear it from the banner when you send real logs.

```bash
cargo build --release
./target/release/hearthbeat
```

| Variable | Default | Role |
| --- | --- | --- |
| `HEARTH_BIND` | `127.0.0.1` | Listen address. Use `0.0.0.0` on the Pi. |
| `HEARTH_PORT` | `9471` | Listen port. |
| `HEARTH_DATA` | `data` | SQLite database and token file. |
| `HEARTH_TOKEN` | generated file | If set, this value is the token and `data/token` is not created. |
| `HEARTH_LLM_BASE_URL` | unset | OpenAI-compatible base, for example `http://127.0.0.1:11434/v1`. |
| `HEARTH_LLM_API_KEY` | unset | Bearer token for that API. Ollama accepts any non-empty string. |
| `HEARTH_LLM_MODEL` | `llama3.1` | Model name sent with the chat request. |

Put the model on another machine if the Pi is small. Point `HEARTH_LLM_BASE_URL` at it over the LAN or Tailscale. Only the group digest is sent, not the whole database.

## Send a log

```bash
curl -X POST http://127.0.0.1:9471/api/v1/ingest \
  -H "Authorization: Bearer $(cat data/token)" \
  -H "Content-Type: application/json" \
  -d '{"host":"oven","service":"api","level":"error","message":"connection refused to 10.0.0.5:5432"}'
```

A batch is a JSON array of the same objects. `timestamp` is optional RFC3339. `msg` is accepted as an alias for `message`.

On a Pi or other Linux host, `hearthbeat shipper` collects journald and Docker container logs and buffers them on disk when the hub is down. The hub trims logs older than `HEARTH_RETENTION_DAYS` (default 7). See [shipper setup and delivery semantics](docs/shipper.md).

## MCP

Hearthbeat speaks streamable HTTP MCP on `/mcp`. Summary first, then a bounded query.

```json
{
  "mcpServers": {
    "hearth": {
      "url": "http://127.0.0.1:9471/mcp",
      "headers": {
        "Authorization": "Bearer PASTE_THE_TOKEN"
      }
    }
  }
}
```

`get_summary` returns counts, hosts, and the top groups. `query_logs` returns at most 200 lines. `explain_error_group` summarizes one fingerprint.

## Plan

Product name, architecture, and the build order are in [docs/plan.md](docs/plan.md). Agents working in this repo start at [AGENTS.md](AGENTS.md).

## License

MIT. See [LICENSE](LICENSE).

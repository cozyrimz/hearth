# Ship the Linux system journal

Run `hearthbeat shipper` on a Raspberry Pi or another Linux host with `journalctl`. It sends the system journal to the existing `POST /api/v1/ingest` route. The hub can run on Linux or macOS; its command and configuration are unchanged.

On the Linux host, build or use the `hearthbeat` binary for its architecture. Run it as a user that can read the system journal (typically a member of `systemd-journal`). Give it a private, persistent, writable directory for its spool, separate from the hub database. Run one shipper per spool and keep that directory across service restarts and upgrades.

```bash
cargo build --release
export HEARTH_TOKEN="$(cat /path/to/private/hub-token)"
HEARTH_HUB_URL=https://hearth.example.lan \
HEARTH_SPOOL_DIR="$HOME/.local/state/hearthbeat-shipper" \
  ./target/release/hearthbeat shipper
```

`HEARTH_TOKEN` is the hub's token, not a token generated on the collector. Keep it in a private file or use your service manager's environment configuration. Use HTTPS when sending over a network that is not already private and encrypted. For unattended use, run the command under a service manager with restart on failure, journal read access, and the same persistent spool directory. Shipper diagnostics go to stderr.

| Variable | Default | Role |
| --- | --- | --- |
| `HEARTH_HUB_URL` | `http://127.0.0.1:9471` | Hub HTTP(S) base URL. The shipper appends `/api/v1/ingest`. |
| `HEARTH_TOKEN` | required | Bearer token for the hub. |
| `HEARTH_SHIPPER_HOST` | `/etc/hostname` | Stable host label. Override it if the hostname can change or is shared with another machine. |
| `HEARTH_SPOOL_DIR` | `shipper-data` in the working directory | Persistent directory for `journald.db`. |
| `HEARTH_SPOOL_MAX_MIB` | `64` | Positive integer cap on the SQLite database in MiB, including its tables and free pages. Leave room for the rollback journal (up to approximately another database's worth of pages plus journal headers). Keep the spool on a local filesystem. |

On first run the shipper reads from the oldest available entry in the system journal. It resumes after the last durably queued cursor on later runs. Source timestamps are recorded in UTC to the second; the current hub accepts shipper timestamps in years 2000–2999. The service label is the systemd unit, then the syslog identifier, process name, journal transport, or `journald`. Priorities 0–3 map to `error`, 4 to `warn`, 7 to `debug`, and the rest to `info`. The shipper clips labels to 128 characters and messages to 8,000 characters, decodes binary message bytes with UTF‑8 replacement, and uses a placeholder for a missing or blank message. Invalid cursor/timestamp data or a journal JSON frame above 1 MiB pauses capture at the last safe position and is reported on stderr. The standalone Docker collector and hub retention are not part of this slice.

## What survives a failure

- **Admission:** A SQLite transaction commits queued payloads and the source cursor together. If the spool fills or a write fails, capture backs off without advancing the cursor for that window. Existing queued entries are not evicted. Once capacity returns, unread entries can still be recovered if journald retained them. The file may stay at its high-water size after drain; SQLite reuses its free pages.
- **Delivery:** An ordered prefix is posted in batches of at most 200 lines and 1 MiB of encoded JSON. A successful response must contain `{"accepted": N}` with `N` exactly equal to the sent count before that prefix is durably removed. Transport failures, HTTP 408/429, and server errors retry with exponential backoff from 1 to 30 seconds. Other HTTP failures, malformed acknowledgments, and short accepts hold the queued batch; inspect stderr and fix the endpoint, token, or input before restarting. A short acceptance can already have committed part of the batch.
- **Recovery:** Delivery is at least once for durably queued events when the spool remains readable and failures recover. If the hub committed but the response or shipper's local retirement was lost, replay can create duplicates. Distinct journal entries are not deduplicated by timestamp or message. This is not a guarantee against storage damage, sudden power loss, or journald dropping entries before the shipper reads them.
- **Source gaps:** If the saved cursor can no longer be found, capture pauses and reports the gap; the already queued prefix can still drain. Restore the journal segment containing the cursor if available. If it is gone, retain the old spool, let its queued entries drain, and start with a new spool directory only after deciding how to handle the loss. A new spool reads the retained journal from the beginning and can replay previously delivered entries.
- **Spool damage:** If the shipper detects spool corruption, it reports the error and stops instead of skipping entries. Preserve the spool for recovery.

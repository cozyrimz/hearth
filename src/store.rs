use crate::fingerprint::{fingerprint, is_issue_level, normalize_level};
use chrono::{Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LogLine {
    pub id: i64,
    pub ts: String,
    pub host: String,
    pub service: String,
    pub level: String,
    pub message: String,
    pub fingerprint: Option<String>,
    pub sample: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ErrorGroup {
    pub fingerprint: String,
    pub level: String,
    pub service: String,
    pub sample: String,
    pub count: i64,
    pub first_seen: String,
    pub last_seen: String,
    pub explanation: Option<String>,
    pub explained_at: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Incoming {
    pub ts: Option<String>,
    pub host: String,
    pub service: String,
    pub level: String,
    pub message: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct Summary {
    pub total: i64,
    pub by_level: LevelCounts,
    pub hosts: Vec<String>,
    pub services: Vec<String>,
    pub top_groups: Vec<ErrorGroup>,
    pub hints: Vec<String>,
    pub sample_rows: i64,
    pub window_from: String,
    pub window_to: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct LevelCounts {
    pub error: i64,
    pub warn: i64,
    pub info: i64,
    pub debug: i64,
    pub other: i64,
}

pub fn open(path: &str) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(std::time::Duration::from_secs(3))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    Ok(conn)
}

pub fn migrate(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS logs (
            id INTEGER PRIMARY KEY,
            ts TEXT NOT NULL,
            host TEXT NOT NULL,
            service TEXT NOT NULL,
            level TEXT NOT NULL,
            message TEXT NOT NULL,
            fingerprint TEXT,
            sample INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_logs_ts ON logs(ts);
        CREATE INDEX IF NOT EXISTS idx_logs_fp ON logs(fingerprint);
        CREATE INDEX IF NOT EXISTS idx_logs_host ON logs(host);
        CREATE TABLE IF NOT EXISTS groups (
            fingerprint TEXT PRIMARY KEY,
            level TEXT NOT NULL,
            service TEXT NOT NULL,
            sample TEXT NOT NULL,
            count INTEGER NOT NULL,
            first_seen TEXT NOT NULL,
            last_seen TEXT NOT NULL,
            explanation TEXT,
            explained_at TEXT
        );
        ",
    )
}

pub fn seed_if_empty(conn: &Connection) -> rusqlite::Result<bool> {
    let count: i64 = conn.query_row("SELECT COUNT(*) FROM logs", [], |row| row.get(0))?;
    if count > 0 {
        return Ok(false);
    }
    let now = Utc::now();
    let stamp = |mins: i64| {
        (now - Duration::minutes(mins))
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string()
    };
    let mut rows: Vec<(&str, &str, &str, &str, i64)> = vec![
        (
            "oven",
            "traefik",
            "info",
            "router homeassistant configured for oven.local",
            180,
        ),
        ("oven", "homeassistant", "info", "core started in 14s", 170),
        (
            "oven",
            "backup",
            "info",
            "nightly archive finished, 1.2 GB written to the SSD",
            160,
        ),
    ];
    for mins in [40, 36, 33, 28, 22, 18, 14, 9, 6, 3, 1] {
        rows.push((
            "oven",
            "traefik",
            "error",
            "502 bad gateway for homeassistant upstream http://10.0.0.20:8123",
            mins,
        ));
    }
    for mins in [50, 44, 31, 20, 11, 4] {
        rows.push((
            "oven",
            "postgres",
            "error",
            "connection refused to 10.0.0.12:5432 after 3 retries",
            mins,
        ));
    }
    for mins in [26, 16, 7] {
        rows.push((
            "oven",
            "nodered",
            "error",
            "container killed, out of memory, limit 256MB",
            mins,
        ));
    }
    for mins in [55, 48, 24, 12] {
        rows.push((
            "nas",
            "mosquitto",
            "warn",
            "not authorized for client client-4f2c on topic house/sensors",
            mins,
        ));
    }
    rows.push((
        "oven",
        "kernel",
        "warn",
        "disk usage on /var is 91 percent, no space left soon",
        8,
    ));
    rows.push((
        "oven",
        "kernel",
        "warn",
        "disk usage on /var is 93 percent, no space left soon",
        2,
    ));

    let tx = conn.unchecked_transaction()?;
    for (host, service, level, message, mins) in rows {
        insert_one(
            &tx,
            &Incoming {
                ts: Some(stamp(mins)),
                host: host.into(),
                service: service.into(),
                level: level.into(),
                message: message.into(),
            },
            true,
        )?;
    }
    tx.commit()?;
    Ok(true)
}

pub fn insert_many(
    conn: &Connection,
    rows: &[Incoming],
    sample: bool,
) -> rusqlite::Result<Vec<LogLine>> {
    let tx = conn.unchecked_transaction()?;
    let mut stored = Vec::with_capacity(rows.len());
    for row in rows {
        if let Some(line) = insert_one(&tx, row, sample)? {
            stored.push(line);
        }
    }
    tx.commit()?;
    Ok(stored)
}

fn insert_one(
    conn: &Connection,
    row: &Incoming,
    sample: bool,
) -> rusqlite::Result<Option<LogLine>> {
    let host = clip(&row.host, 128);
    let service = clip(&row.service, 128);
    let message = clip(row.message.trim(), 8000);
    if host.is_empty() || service.is_empty() || message.is_empty() {
        return Ok(None);
    }
    let level = normalize_level(&row.level);
    let ts = row
        .ts
        .as_deref()
        .map(str::trim)
        .filter(|value| looks_like_time(value))
        .map(|value| value.to_string())
        .unwrap_or_else(now_stamp);
    let fp = if is_issue_level(&level) {
        Some(fingerprint(&level, &service, &message))
    } else {
        None
    };
    conn.execute(
        "INSERT INTO logs (ts, host, service, level, message, fingerprint, sample) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![ts, host, service, level, message, fp, sample as i64],
    )?;
    let id = conn.last_insert_rowid();
    if let Some(fp) = &fp {
        conn.execute(
            "INSERT INTO groups (fingerprint, level, service, sample, count, first_seen, last_seen)
             VALUES (?1, ?2, ?3, ?4, 1, ?5, ?5)
             ON CONFLICT(fingerprint) DO UPDATE SET
               count = count + 1,
               last_seen = excluded.last_seen,
               sample = excluded.sample,
               level = excluded.level,
               service = excluded.service",
            params![fp, level, service, message, ts],
        )?;
    }
    Ok(Some(LogLine {
        id,
        ts,
        host,
        service,
        level,
        message,
        fingerprint: fp,
        sample,
    }))
}

pub fn search(
    conn: &Connection,
    query: &str,
    level: &str,
    host: &str,
    service: &str,
    limit: i64,
) -> rusqlite::Result<Vec<LogLine>> {
    let like = like_contains(query);
    let mut stmt = conn.prepare(
        "SELECT id, ts, host, service, level, message, fingerprint, sample
         FROM logs
         WHERE (?1 = '' OR message LIKE ?1 ESCAPE '\\' OR service LIKE ?1 ESCAPE '\\' OR host LIKE ?1 ESCAPE '\\')
           AND (?2 = '' OR level = ?2)
           AND (?3 = '' OR host = ?3)
           AND (?4 = '' OR service = ?4)
         ORDER BY id DESC
         LIMIT ?5",
    )?;
    let rows = stmt.query_map(params![like, level, host, service, limit], map_log)?;
    rows.collect()
}

pub fn list_groups(conn: &Connection, limit: i64) -> rusqlite::Result<Vec<ErrorGroup>> {
    let mut stmt = conn.prepare(
        "SELECT fingerprint, level, service, sample, count, first_seen, last_seen, explanation, explained_at
         FROM groups
         ORDER BY CASE level WHEN 'error' THEN 0 WHEN 'warn' THEN 1 ELSE 2 END, count DESC, last_seen DESC
         LIMIT ?1",
    )?;
    let rows = stmt.query_map(params![limit], map_group)?;
    rows.collect()
}

pub fn group_by_fingerprint(conn: &Connection, fp: &str) -> rusqlite::Result<Option<ErrorGroup>> {
    conn.query_row(
        "SELECT fingerprint, level, service, sample, count, first_seen, last_seen, explanation, explained_at
         FROM groups WHERE fingerprint = ?1",
        params![fp],
        map_group,
    )
    .optional()
}

pub fn samples_for(conn: &Connection, fp: &str, limit: i64) -> rusqlite::Result<Vec<LogLine>> {
    let mut stmt = conn.prepare(
        "SELECT id, ts, host, service, level, message, fingerprint, sample
         FROM logs WHERE fingerprint = ?1 ORDER BY id DESC LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![fp, limit], map_log)?;
    let mut lines: Vec<LogLine> = rows.collect::<Result<Vec<_>, _>>()?;
    lines.reverse();
    Ok(lines)
}

pub fn save_explanation(conn: &Connection, fp: &str, explanation: &str) -> rusqlite::Result<()> {
    let now = now_stamp();
    conn.execute(
        "UPDATE groups SET explanation = ?1, explained_at = ?2 WHERE fingerprint = ?3",
        params![explanation, now, fp],
    )?;
    Ok(())
}

pub fn summary(conn: &Connection, from: &str, to: &str) -> rusqlite::Result<Summary> {
    let total: i64 = conn.query_row(
        "SELECT COUNT(*) FROM logs WHERE ts >= ?1 AND ts <= ?2",
        params![from, to],
        |row| row.get(0),
    )?;
    let count_level = |level: &str| -> rusqlite::Result<i64> {
        conn.query_row(
            "SELECT COUNT(*) FROM logs WHERE ts >= ?1 AND ts <= ?2 AND level = ?3",
            params![from, to, level],
            |row| row.get(0),
        )
    };
    let error = count_level("error")?;
    let warn = count_level("warn")?;
    let info = count_level("info")?;
    let debug = count_level("debug")?;
    let other = total - error - warn - info - debug;
    let hosts = distinct(conn, "host", from, to)?;
    let services = distinct(conn, "service", from, to)?;
    let mut stmt = conn.prepare(
        "SELECT fingerprint, level, service, sample, count, first_seen, last_seen, explanation, explained_at
         FROM groups
         WHERE last_seen >= ?1 AND first_seen <= ?2
         ORDER BY count DESC
         LIMIT 5",
    )?;
    let top_groups = stmt
        .query_map(params![from, to], map_group)?
        .collect::<Result<Vec<_>, _>>()?;
    let sample_rows: i64 =
        conn.query_row("SELECT COUNT(*) FROM logs WHERE sample = 1", [], |row| {
            row.get(0)
        })?;
    let mut hints = Vec::new();
    if total == 0 {
        hints.push(
            "No lines in this window. The shipper may be quiet, or pointed at the wrong host."
                .into(),
        );
    } else if error > 0 {
        let rate = (error as f64) / (total as f64) * 100.0;
        hints.push(format!(
            "{error} error lines out of {total} ({rate:.1}%). Start with the largest error group, not the raw tail."
        ));
    } else if warn > 0 {
        hints.push(format!("{warn} warnings in this window, and no errors."));
    } else {
        hints.push("No warnings or errors in this window.".into());
    }
    if sample_rows > 0 {
        hints.push(
            "Some rows are sample homelab lines shipped with Hearthbeat, not from your machines."
                .into(),
        );
    }
    Ok(Summary {
        total,
        by_level: LevelCounts {
            error,
            warn,
            info,
            debug,
            other,
        },
        hosts,
        services,
        top_groups,
        hints,
        sample_rows,
        window_from: from.into(),
        window_to: to.into(),
    })
}

#[derive(Debug, Default, Clone, Serialize)]
pub struct SweepResult {
    pub removed_logs: u64,
    pub groups: i64,
}

pub fn retention_days_from_env() -> u32 {
    std::env::var("HEARTH_RETENTION_DAYS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(7)
}

pub fn retention_sweep_secs_from_env() -> u64 {
    std::env::var("HEARTH_RETENTION_SWEEP_SECS")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(3600)
}

pub fn retention_cutoff(days: u32) -> String {
    let edge = Utc::now() - Duration::days(i64::from(days));
    edge.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

pub fn sweep_logs_before(conn: &Connection, cutoff: &str) -> rusqlite::Result<SweepResult> {
    let tx = conn.unchecked_transaction()?;
    let removed = tx.execute(
        "DELETE FROM logs WHERE sample = 0 AND ts < ?1",
        params![cutoff],
    )? as u64;
    rebuild_groups(&tx)?;
    let groups: i64 = tx.query_row("SELECT COUNT(*) FROM groups", [], |row| row.get(0))?;
    tx.commit()?;
    Ok(SweepResult {
        removed_logs: removed,
        groups,
    })
}

pub fn clear_sample(conn: &Connection) -> rusqlite::Result<u64> {
    let tx = conn.unchecked_transaction()?;
    let removed = tx.execute("DELETE FROM logs WHERE sample = 1", [])? as u64;
    rebuild_groups(&tx)?;
    tx.commit()?;
    Ok(removed)
}

fn rebuild_groups(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM groups", [])?;
    let mut stmt = conn.prepare(
        "SELECT level, service, message, ts FROM logs WHERE fingerprint IS NOT NULL ORDER BY id ASC",
    )?;
    let rows: Vec<(String, String, String, String)> = stmt
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    for (level, service, message, ts) in rows {
        let fp = fingerprint(&level, &service, &message);
        conn.execute(
            "INSERT INTO groups (fingerprint, level, service, sample, count, first_seen, last_seen)
             VALUES (?1, ?2, ?3, ?4, 1, ?5, ?5)
             ON CONFLICT(fingerprint) DO UPDATE SET
               count = count + 1,
               last_seen = excluded.last_seen,
               sample = excluded.sample",
            params![fp, level, service, message, ts],
        )?;
        conn.execute(
            "UPDATE logs SET fingerprint = ?1 WHERE ts = ?2 AND service = ?3 AND message = ?4 AND fingerprint IS NOT NULL",
            params![fp, ts, service, message],
        )?;
    }
    Ok(())
}

fn distinct(
    conn: &Connection,
    column: &str,
    from: &str,
    to: &str,
) -> rusqlite::Result<Vec<String>> {
    let sql = match column {
        "host" => "SELECT DISTINCT host FROM logs WHERE ts >= ?1 AND ts <= ?2 ORDER BY host LIMIT 50",
        "service" => "SELECT DISTINCT service FROM logs WHERE ts >= ?1 AND ts <= ?2 ORDER BY service LIMIT 50",
        _ => return Ok(Vec::new()),
    };
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map(params![from, to], |row| row.get(0))?;
    rows.collect()
}

fn map_log(row: &rusqlite::Row<'_>) -> rusqlite::Result<LogLine> {
    Ok(LogLine {
        id: row.get(0)?,
        ts: row.get(1)?,
        host: row.get(2)?,
        service: row.get(3)?,
        level: row.get(4)?,
        message: row.get(5)?,
        fingerprint: row.get(6)?,
        sample: row.get::<_, i64>(7)? != 0,
    })
}

fn map_group(row: &rusqlite::Row<'_>) -> rusqlite::Result<ErrorGroup> {
    Ok(ErrorGroup {
        fingerprint: row.get(0)?,
        level: row.get(1)?,
        service: row.get(2)?,
        sample: row.get(3)?,
        count: row.get(4)?,
        first_seen: row.get(5)?,
        last_seen: row.get(6)?,
        explanation: row.get(7)?,
        explained_at: row.get(8)?,
    })
}

fn like_contains(query: &str) -> String {
    if query.trim().is_empty() {
        return String::new();
    }
    let mut out = String::from("%");
    for ch in query.chars().take(200) {
        if ch == '%' || ch == '_' || ch == '\\' {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('%');
    out
}

fn clip(value: &str, max: usize) -> String {
    value.trim().chars().take(max).collect()
}

pub fn now_stamp() -> String {
    Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

pub fn default_window() -> (String, String) {
    let to = Utc::now();
    let from = to - Duration::hours(24);
    (
        from.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        to.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    )
}

fn looks_like_time(value: &str) -> bool {
    value.len() >= 10 && value.len() <= 40 && value.as_bytes().first() == Some(&b'2')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retention_sweep_drops_old_rows_and_rebuilds_groups() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        let cutoff = "2026-12-08T12:00:00Z";
        let rows = vec![
            Incoming {
                ts: Some("2026-12-08T11:59:59Z".into()),
                host: "oven".into(),
                service: "api".into(),
                level: "error".into(),
                message: "before cutoff".into(),
            },
            Incoming {
                ts: Some("2026-12-08T12:00:00Z".into()),
                host: "oven".into(),
                service: "api".into(),
                level: "error".into(),
                message: "on cutoff".into(),
            },
            Incoming {
                ts: Some("2026-12-08T12:00:01Z".into()),
                host: "oven".into(),
                service: "api".into(),
                level: "info".into(),
                message: "after cutoff".into(),
            },
        ];
        insert_many(&conn, &rows, false).unwrap();
        let sample = Incoming {
            ts: Some("2026-12-08T00:00:00Z".into()),
            host: "oven".into(),
            service: "demo".into(),
            level: "info".into(),
            message: "sample row".into(),
        };
        insert_many(&conn, &[sample], true).unwrap();
        let sweep = sweep_logs_before(&conn, cutoff).unwrap();
        assert_eq!(sweep.removed_logs, 1);
        let kept: Vec<String> = conn
            .prepare("SELECT message FROM logs WHERE sample = 0 ORDER BY ts")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(kept, vec!["on cutoff", "after cutoff"]);
        let sample_rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM logs WHERE sample = 1", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(sample_rows, 1);
        let groups = list_groups(&conn, 10).unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].count, 1);
        assert_eq!(groups[0].sample, "on cutoff");
    }

    #[test]
    fn groups_repeated_errors() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        let rows = vec![
            Incoming {
                ts: Some("2026-12-08T00:00:00Z".into()),
                host: "oven".into(),
                service: "postgres".into(),
                level: "error".into(),
                message: "connection refused to 10.0.0.5:5432 after 2 retries".into(),
            },
            Incoming {
                ts: Some("2026-12-08T00:05:00Z".into()),
                host: "oven".into(),
                service: "postgres".into(),
                level: "ERROR".into(),
                message: "connection refused to 10.0.0.9:5432 after 8 retries".into(),
            },
        ];
        let stored = insert_many(&conn, &rows, false).unwrap();
        assert_eq!(stored.len(), 2);
        assert_eq!(stored[0].fingerprint, stored[1].fingerprint);
        let groups = list_groups(&conn, 10).unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].count, 2);
    }
}

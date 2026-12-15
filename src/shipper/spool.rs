use crate::{MAX_BATCH, MAX_REQUEST_BYTES};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use sha2::{Digest, Sha256};
use std::os::unix::fs::DirBuilderExt;
use std::path::Path;
use std::time::Duration;

use super::{Result, MSG_LIMIT_BYTES};

pub(super) struct Entry {
    pub cursor: String,
    pub payload: Vec<u8>,
}

pub(super) struct Batch {
    pub through: i64,
    pub count: usize,
    pub body: Vec<u8>,
}

pub(super) struct Spool(Connection);

impl Spool {
    pub fn open(dir: &Path, max_bytes: u64) -> Result<Self> {
        std::fs::DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(dir)?;
        let db_path = dir.join("spool.db");
        let legacy = dir.join("journald.db");
        if !db_path.exists() && legacy.exists() {
            std::fs::rename(&legacy, &db_path)?;
        }
        let mut db = Connection::open(&db_path)?;
        // One owner per journal/spool. A second process must not ingest or move
        // the cursor concurrently. Keep the lock for the connection's lifetime.
        db.busy_timeout(Duration::ZERO)?;
        db.pragma_update(None, "locking_mode", "EXCLUSIVE")?;
        db.pragma_update(None, "journal_mode", "DELETE")?;
        db.pragma_update(None, "synchronous", "EXTRA")?;
        let page_size: u64 = db.pragma_query_value(None, "page_size", |r| r.get(0))?;
        let pages = max_bytes / page_size;
        let applied: u64 =
            db.pragma_update_and_check(None, "max_page_count", pages, |r| r.get(0))?;
        if pages < applied {
            return Err("HEARTH_SPOOL_MAX_MIB is smaller than the existing spool database".into());
        }
        let tx = db.transaction_with_behavior(TransactionBehavior::Exclusive)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS queue (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                payload BLOB NOT NULL,
                digest BLOB NOT NULL
             );
             CREATE TABLE IF NOT EXISTS checkpoint (
                source TEXT PRIMARY KEY,
                cursor TEXT NOT NULL
             );",
        )?;
        migrate_legacy_checkpoint(&tx)?;
        tx.commit()?;
        let check: String = db.pragma_query_value(None, "quick_check", |r| r.get(0))?;
        if check != "ok" {
            return Err(format!("spool integrity check failed: {check}").into());
        }
        Ok(Self(db))
    }

    pub fn cursor(&self, source: &str) -> Result<Option<String>> {
        Ok(self
            .0
            .query_row(
                "SELECT cursor FROM checkpoint WHERE source = ?1",
                [source],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn admit(&mut self, source: &str, entries: &[Entry]) -> Result<()> {
        let Some(last) = entries.last() else {
            return Ok(());
        };
        // A source cursor advances only when that source's payloads are durable.
        let tx = self.0.transaction()?;
        {
            let mut insert =
                tx.prepare_cached("INSERT INTO queue (payload, digest) VALUES (?1, ?2)")?;
            for entry in entries {
                let digest = Sha256::digest(&entry.payload);
                insert.execute(params![entry.payload, &digest[..]])?;
            }
        }
        tx.execute(
            "INSERT INTO checkpoint (source, cursor) VALUES (?1, ?2)
             ON CONFLICT(source) DO UPDATE SET cursor = excluded.cursor",
            params![source, last.cursor],
        )?;
        Ok(tx.commit()?)
    }

    pub fn next_batch(&self) -> Result<Option<Batch>> {
        let mut query = self
            .0
            .prepare_cached("SELECT seq, payload, digest FROM queue ORDER BY seq LIMIT ?1")?;
        let mut rows = query.query([MAX_BATCH])?;
        let mut batch = Batch {
            through: 0,
            count: 0,
            body: vec![b'['],
        };
        while let Some(row) = rows.next()? {
            let seq: i64 = row.get(0)?;
            let payload = row.get_ref(1)?.as_blob()?;
            let digest = row.get_ref(2)?.as_blob()?;
            if payload.is_empty()
                || payload.len() > MSG_LIMIT_BYTES
                || Sha256::digest(payload)[..] != *digest
            {
                return Err(format!("corrupt spool entry {seq}; preserving queue").into());
            }
            let separator = usize::from(batch.count > 0);
            if batch.body.len() + separator + payload.len() + 1 > MAX_REQUEST_BYTES {
                break;
            }
            if separator != 0 {
                batch.body.push(b',');
            }
            batch.body.extend_from_slice(payload);
            batch.count += 1;
            batch.through = seq;
        }
        batch.body.push(b']');
        Ok((batch.count != 0).then_some(batch))
    }

    pub fn retire(&mut self, through: i64) -> Result<()> {
        // The DELETE itself is the durable ack record. Sequence numbers are
        // never reused, so retrying the local DELETE is safe after an I/O error.
        self.0
            .execute("DELETE FROM queue WHERE seq <= ?1", [through])?;
        Ok(())
    }
}

fn migrate_legacy_checkpoint(conn: &Connection) -> rusqlite::Result<()> {
    let mut stmt = conn.prepare("PRAGMA table_info(checkpoint)")?;
    let columns = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !columns.iter().any(|name| name == "id") {
        return Ok(());
    }
    conn.execute_batch(
        "ALTER TABLE checkpoint RENAME TO checkpoint_legacy;
         CREATE TABLE checkpoint (
            source TEXT PRIMARY KEY,
            cursor TEXT NOT NULL
         );
         INSERT INTO checkpoint (source, cursor)
            SELECT 'journald', cursor FROM checkpoint_legacy WHERE id = 1;
         DROP TABLE checkpoint_legacy;",
    )?;
    Ok(())
}

pub(super) const JOURNAL_SOURCE: &str = "journald";

pub(super) fn docker_source(name: &str) -> String {
    format!("docker:{name}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shipper::MIB;
    use rusqlite::ErrorCode;
    use std::path::PathBuf;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            let mut nonce = [0; 8];
            getrandom::getrandom(&mut nonce).unwrap();
            Self(std::env::temp_dir().join(format!("hearth-spool-{}", hex::encode(nonce))))
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    // Length here is the encoded JSON length before array framing.
    fn entry(seq: usize, len: usize) -> Entry {
        Entry {
            cursor: format!("entry:{seq}"),
            payload: serde_json::to_vec(&"x".repeat(len - 2)).unwrap(),
        }
    }

    #[test]
    fn full_database_does_not_checkpoint_an_unadmitted_window() {
        let dir = Scratch::new();
        let mut spool = Spool::open(&dir.0, MIB).unwrap();
        assert!(
            Spool::open(&dir.0, MIB).is_err(),
            "spool must have a single owner"
        );
        let mut admitted = 0;
        let failed = (0..10)
            .find_map(|window| {
                let entries: Vec<_> = (0..4).map(|i| entry(window * 4 + i, 50_000)).collect();
                if let Err(err) = spool.admit(JOURNAL_SOURCE, &entries) {
                    let err = err.downcast_ref::<rusqlite::Error>().unwrap();
                    assert_eq!(err.sqlite_error_code(), Some(ErrorCode::DiskFull));
                    Some(entries)
                } else {
                    admitted += entries.len();
                    None
                }
            })
            .expect("database cap should stop growth");
        assert!(admitted > 0);
        drop(spool);

        assert!(dir.0.join("spool.db").metadata().unwrap().len() <= MIB);
        let mut spool = Spool::open(&dir.0, MIB).unwrap();
        assert_eq!(
            spool.cursor(JOURNAL_SOURCE).unwrap().unwrap(),
            format!("entry:{}", admitted - 1)
        );
        let batch = spool.next_batch().unwrap().unwrap();
        assert_eq!(batch.count, admitted);
        spool.retire(batch.through).unwrap();
        spool.admit(JOURNAL_SOURCE, &failed).unwrap();
        assert_eq!(
            spool.cursor(JOURNAL_SOURCE).unwrap(),
            Some(failed.last().unwrap().cursor.clone())
        );
        assert_eq!(spool.next_batch().unwrap().unwrap().count, failed.len());
    }

    #[test]
    fn batches_include_json_framing_in_the_byte_and_line_limits() {
        let dir = Scratch::new();
        let mut spool = Spool::open(&dir.0, 4 * MIB).unwrap();
        let entries: Vec<_> = (0..201).map(|i| entry(i, 8)).collect();
        spool.admit(JOURNAL_SOURCE, &entries).unwrap();
        let batch = spool.next_batch().unwrap().unwrap();
        assert_eq!(batch.count, 200);
        spool.retire(batch.through).unwrap();
        let batch = spool.next_batch().unwrap().unwrap();
        assert_eq!(batch.count, 1);
        spool.retire(batch.through).unwrap();

        let mut entries: Vec<_> = (0..15).map(|i| entry(i, 65_535)).collect();
        entries.push(entry(15, 65_534));
        entries.push(entry(16, 8));
        spool.admit(JOURNAL_SOURCE, &entries).unwrap();
        let batch = spool.next_batch().unwrap().unwrap();
        assert_eq!(batch.count, 16);
        assert_eq!(batch.body.len(), MAX_REQUEST_BYTES);
        assert_eq!(
            serde_json::from_slice::<Vec<String>>(&batch.body)
                .unwrap()
                .len(),
            16
        );
        spool.retire(batch.through).unwrap();
        assert_eq!(spool.next_batch().unwrap().unwrap().count, 1);
    }

    #[test]
    fn corrupt_payload_is_detected_without_retiring() {
        let dir = Scratch::new();
        let mut spool = Spool::open(&dir.0, MIB).unwrap();
        spool.admit(JOURNAL_SOURCE, &[entry(1, 10)]).unwrap();
        spool
            .0
            .execute(
                "UPDATE queue SET payload = ?1",
                [b"\"different\"".as_slice()],
            )
            .unwrap();
        drop(spool);

        let spool = Spool::open(&dir.0, MIB).unwrap();
        assert!(spool
            .next_batch()
            .err()
            .unwrap()
            .to_string()
            .contains("corrupt spool entry"));
        assert_eq!(
            spool.cursor(JOURNAL_SOURCE).unwrap().as_deref(),
            Some("entry:1")
        );
        assert_eq!(
            spool
                .0
                .query_row("SELECT COUNT(*) FROM queue", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
}

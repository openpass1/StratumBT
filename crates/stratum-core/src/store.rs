//! One row per queue position. The serialized data contains durable intent,
//! never a worker handle or an in-flight stop. A single statement checkpoints
//! progress; priority changes and settings changes commit as one unit.

use std::{collections::HashSet, path::Path, time::Duration};

use rusqlite::{Connection, TransactionBehavior, params};

use crate::{Entry, Error, Intent, Job, Settings, scheduler::State};

const SCHEMA: i64 = 1;

pub(crate) struct Store(Connection);

impl Store {
    pub fn open(path: &Path) -> Result<(Self, State), Error> {
        let mut db = Connection::open(path)?;
        // A second scheduler must not start transfers in this profile.
        db.busy_timeout(Duration::ZERO)?;
        db.pragma_update(None, "locking_mode", "EXCLUSIVE")?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.pragma_update(None, "synchronous", "FULL")?;

        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
        match version {
            0 => {
                tx.execute_batch(
                    "CREATE TABLE profile (
                         id INTEGER PRIMARY KEY CHECK (id = 1),
                         session INTEGER NOT NULL,
                         settings TEXT NOT NULL
                     ) STRICT;
                     CREATE TABLE queue (
                         position INTEGER PRIMARY KEY,
                         job TEXT NOT NULL
                     ) STRICT;",
                )?;
                tx.execute(
                    "INSERT INTO profile VALUES (1, 0, ?1)",
                    [serde_json::to_string(&Settings::default())?],
                )?;
                tx.pragma_update(None, "user_version", SCHEMA)?;
            }
            SCHEMA => (),
            _ => return Err(Error::Schema(version)),
        }
        let (session, json): (i64, String) = tx.query_row(
            "UPDATE profile SET session = session + 1 WHERE id = 1 RETURNING session, settings",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let settings: Settings = serde_json::from_str(&json)?;
        settings.validate()?;

        let mut entries = Vec::new();
        {
            let mut keys = HashSet::new();
            let mut query = tx.prepare("SELECT position, job FROM queue ORDER BY position")?;
            let mut rows = query.query([])?;
            while let Some(row) = rows.next()? {
                if row.get::<_, i64>(0)? != entries.len() as i64 {
                    return Err(Error::Invalid("inconsistent queue positions"));
                }
                let mut job: Job = serde_json::from_str(&row.get::<_, String>(1)?)?;
                job.torrent.validate()?;
                // Older profiles kept only the scoped count while repairing.
                // Do not count those bytes twice or infer a whole-torrent total.
                if job.repair_file.is_some() {
                    // A scoped attempt cannot authorize seeding on restart,
                    // even if an inconsistent profile marked it complete.
                    job.complete = false;
                    if job.repair_downloaded.is_none() {
                        job.repair_downloaded = Some(std::mem::take(&mut job.downloaded));
                    }
                } else {
                    job.repair_downloaded = None;
                }
                if !keys.insert(job.torrent.key.clone()) {
                    return Err(Error::Duplicate);
                }
                if job.complete && matches!(job.intent, Intent::RetryAt(_)) {
                    return Err(Error::Invalid(
                        "completed task cannot wait for download retry",
                    ));
                }
                entries.push(Entry { job, run: None });
            }
        }
        tx.commit()?;
        Ok((
            Self(db),
            State {
                settings,
                entries,
                session,
                sequence: 0,
            },
        ))
    }

    pub fn save_progress(&mut self, index: usize, job: &Job) -> Result<(), Error> {
        self.0
            .prepare_cached("UPDATE queue SET job = ?1 WHERE position = ?2")?
            .execute(params![serde_json::to_string(job)?, index as i64])?;
        Ok(())
    }

    pub fn save(&mut self, old: &State, next: &State) -> Result<(), Error> {
        let mut changed = next
            .entries
            .iter()
            .enumerate()
            .filter(|(index, entry)| {
                old.entries
                    .get(*index)
                    .is_none_or(|old| old.job != entry.job)
            })
            .peekable();
        let shrink = next.entries.len() < old.entries.len();
        if !shrink && next.settings == old.settings && changed.peek().is_none() {
            return Ok(());
        }
        let tx = self.0.transaction()?;
        if next.settings != old.settings {
            tx.execute(
                "UPDATE profile SET settings = ?1 WHERE id = 1",
                [serde_json::to_string(&next.settings)?],
            )?;
        }
        if shrink {
            tx.execute(
                "DELETE FROM queue WHERE position >= ?1",
                [next.entries.len() as i64],
            )?;
        }
        {
            let mut write = tx.prepare_cached(
                "INSERT INTO queue (position, job) VALUES (?1, ?2)
                 ON CONFLICT(position) DO UPDATE SET job = excluded.job",
            )?;
            for (index, entry) in changed {
                write.execute(params![index as i64, serde_json::to_string(&entry.job)?])?;
            }
        }
        tx.commit()?;
        Ok(())
    }
}

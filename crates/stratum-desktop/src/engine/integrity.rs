use std::{
    collections::{BTreeSet, HashMap},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use stratum_core::{Input, Status, Torrent};
use tokio::task::JoinHandle;

use super::Engine;
use crate::{
    files::{self, Audit},
    metainfo::Meta,
};

struct Check {
    seed: bool,
    cancel: Arc<AtomicBool>,
    task: JoinHandle<Result<Audit>>,
}

impl Drop for Check {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
    }
}

type Probe = Vec<(Arc<Meta>, BTreeSet<u32>)>;

#[derive(Default)]
pub(super) struct Integrity {
    reports: HashMap<String, Audit>,
    checks: HashMap<String, Check>,
    probe: Option<JoinHandle<Probe>>,
    next_probe: Option<Instant>,
}

impl Integrity {
    pub(super) async fn before_command(&mut self, input: &Input) -> Result<()> {
        match input {
            Input::Stop(key) => {
                if let Some(mut check) = self.checks.remove(key) {
                    check.cancel.store(true, Ordering::Relaxed);
                    let _ = (&mut check.task).await;
                }
            }
            Input::Resume(key) => {
                ensure!(
                    !self.checks.contains_key(key),
                    "Дождитесь окончания проверки"
                );
                ensure!(
                    !self.reports.get(key).is_some_and(|r| r.problem().is_some()),
                    "Проверьте файлы или выберите «Восстановить»"
                );
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn clear(&mut self, key: &str) {
        self.reports.remove(key);
        self.next_probe = None;
    }
}

impl Engine {
    fn transfer(&self, key: &str) -> Result<Torrent> {
        self.queue
            .entries()
            .iter()
            .find(|e| e.torrent().key == key)
            .map(|e| e.torrent().clone())
            .context("Торрент уже удалён")
    }

    pub fn checking(&self, key: &str) -> bool {
        self.integrity.checks.contains_key(key)
    }

    pub fn audit(&self, key: &str) -> Option<&Audit> {
        self.integrity.reports.get(key)
    }

    pub async fn verify(&mut self, key: String) -> Result<()> {
        let seed = self
            .queue
            .entries()
            .iter()
            .any(|e| e.torrent().key == key && e.status() == Status::Seeding);
        self.begin_check(key, seed).await
    }

    pub(super) async fn begin_check(&mut self, key: String, seed: bool) -> Result<()> {
        ensure!(!self.checking(&key), "Проверка уже запущена");
        self.apply(Input::Stop(key.clone())).await?;
        let t = self.transfer(&key)?;
        let cache = self.cache.clone();
        let cancel = Arc::new(AtomicBool::new(false));
        let flag = cancel.clone();
        let task = tokio::task::spawn_blocking(move || files::verify(&t, &cache, &flag));
        self.integrity
            .checks
            .insert(key, Check { seed, cancel, task });
        Ok(())
    }

    pub async fn repair(&mut self, key: String, file: Option<u32>) -> Result<()> {
        ensure!(!self.checking(&key), "Дождитесь окончания проверки");
        let t = self.transfer(&key)?;
        files::check_source(&t, &self.cache)?;
        let (meta, bytes) = Meta::load(&t)?;
        if matches!(self.backend, super::Backend::Shardis(_)) {
            super::shardis::validated(&meta, &bytes)?;
        }
        let file = if let Some(id) = file {
            ensure!(
                files::selected(&t.files, id) && meta.files.iter().any(|f| f.id == id),
                "Файл не выбран для загрузки"
            );
            if meta.files.len() > 1 && t.files.len() != 1 {
                Some(id)
            } else {
                None
            }
        } else {
            None
        };
        self.apply(Input::Stop(key.clone())).await?;
        let mut guard = files::reserve_repair(&t, &meta, file)?;
        // Repeating the file menu command resumes the previous selection
        // unless we just had to create a new, empty file on disk.
        let command = if file.is_some()
            && !guard.created_files()
            && self
                .queue
                .entries()
                .iter()
                .any(|entry| entry.torrent().key == key && entry.repair_file() == file)
        {
            Input::Resume(key.clone())
        } else {
            Input::Repair {
                key: key.clone(),
                file,
            }
        };
        let effects = self.queue.apply(super::now(), command)?;
        guard.committed = true;
        self.integrity.clear(&key);
        // Existing scans refer to the old reservations.
        self.meta.insert(key, Arc::new(meta));
        self.effects(effects).await?;
        self.drain().await
    }

    async fn publish_check(&mut self, key: String, audit: Audit, seed: bool) -> Result<()> {
        let problem = audit.problem();
        let name = self.meta.get(&key).map_or(key.as_str(), |m| &m.name);
        self.record(format!(
            "{} · {name}",
            problem.as_deref().unwrap_or("Проверено, расхождений нет")
        ));
        let downloaded = audit.verified;
        self.integrity.reports.insert(key.clone(), audit);
        // The check worker is gone. Keep its result until SQLite commits
        // it, just as we do for a terminated transfer.
        self.pending.push_back(Input::Checked {
            key,
            downloaded,
            problem,
            seed,
        });
        self.drain().await
    }

    pub(super) async fn poll_integrity(&mut self) -> Result<()> {
        let ready: Vec<_> = self
            .integrity
            .checks
            .iter()
            .filter(|(_, job)| job.task.is_finished())
            .map(|(key, _)| key.clone())
            .collect();
        for key in ready {
            let mut check = self.integrity.checks.remove(&key).unwrap();
            match (&mut check.task)
                .await
                .context("Сбой задачи проверки")
                .and_then(|r| r)
            {
                Ok(result) => self.publish_check(key, result, check.seed).await?,
                Err(error) => {
                    let reason = format!("Проверка не удалась · {error:#}");
                    self.record(reason.clone());
                    self.pending.push_back(Input::CheckFailed { key, reason });
                    self.drain().await?;
                }
            }
        }
        if self
            .integrity
            .probe
            .as_ref()
            .is_some_and(|p| p.is_finished())
        {
            let results = self.integrity.probe.take().unwrap().await?;
            for (meta, missing) in results {
                let key = &meta.key;
                if self.checking(key) || !self.meta.get(key).is_some_and(|m| Arc::ptr_eq(&meta, m))
                {
                    continue;
                }
                let Some(entry) = self
                    .queue
                    .entries()
                    .iter()
                    .find(|e| e.torrent().key == *key)
                else {
                    continue;
                };
                if entry.repair_file().is_some() {
                    continue;
                }
                let t = entry.torrent();
                // Confirm disappearance before stopping a live job. A disk
                // access error is not proof that a file has been deleted.
                if files::missing(t, &meta) != missing {
                    continue;
                }
                let remaining = meta
                    .files
                    .iter()
                    .filter(|f| files::selected(&t.files, f.id) && !missing.contains(&f.id))
                    .map(|f| f.size)
                    .sum::<u64>();
                let verified = entry.downloaded().min(remaining);
                let mut report = self.integrity.reports.remove(key).unwrap_or_default();
                // Files returned from outside have unknown contents until rechecked.
                report
                    .mismatched
                    .extend(report.missing.difference(&missing).copied());
                report.missing = missing;
                report.verified = verified;
                self.apply(Input::Stop(key.clone())).await?;
                self.publish_check(key.clone(), report, false).await?;
            }
        }
        if self.integrity.probe.is_none()
            && self
                .integrity
                .next_probe
                .is_none_or(|at| Instant::now() >= at)
        {
            let tasks: Vec<_> = self
                .queue
                .entries()
                .iter()
                .filter_map(|entry| {
                    let t = entry.torrent();
                    if self.checking(&t.key) || entry.repair_file().is_some() {
                        return None;
                    }
                    let prior = self
                        .audit(&t.key)
                        .map(|a| a.missing.clone())
                        .unwrap_or_default();
                    Some((t.clone(), self.meta.get(&t.key)?.clone(), prior))
                })
                .collect();
            self.integrity.next_probe = Some(Instant::now() + Duration::from_secs(3));
            if !tasks.is_empty() {
                self.integrity.probe = Some(tokio::task::spawn_blocking(move || {
                    tasks
                        .into_iter()
                        .filter_map(|(t, meta, prior)| {
                            let missing = files::missing(&t, &meta);
                            (missing != prior).then_some((meta, missing))
                        })
                        .collect()
                }));
            }
        }
        Ok(())
    }
}

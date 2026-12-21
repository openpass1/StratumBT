use std::time::Duration;

use crate::{
    Direction, Effect, Entry, Error, Input, Intent, Job, Report, Run, RunId, Settings, Transfer,
};

#[derive(Clone)]
pub(crate) struct State {
    pub settings: Settings,
    pub entries: Vec<Entry>,
    pub session: i64,
    pub sequence: u64,
}

impl Entry {
    fn eligible(&self) -> bool {
        !self.job.complete && self.job.intent == Intent::Enabled
    }

    fn due(&self, now: u64, smart: bool) -> bool {
        matches!(self.job.intent, Intent::RetryAt(at) if !smart || now >= at)
    }
}

impl State {
    fn index(&self, key: &str) -> Result<usize, Error> {
        self.entries
            .iter()
            .position(|e| e.torrent().key == key)
            .ok_or(Error::NotFound)
    }

    fn limit(&self) -> usize {
        self.settings
            .max_downloads
            .map_or(usize::MAX, |n| n.get() as usize)
    }

    pub fn progress(&self, id: RunId, downloaded: u64, now: u64) -> Option<(usize, Entry)> {
        let i = self.entries.iter().position(|e| e.run_id() == Some(id))?;
        let current = &self.entries[i];
        if current.job.complete || downloaded <= current.transfer_downloaded() {
            return None;
        }
        let mut next = current.clone();
        *next.job.transfer_counter() = downloaded;
        next.run.as_mut()?.idle_since = Duration::from_secs(now);
        Some((i, next))
    }

    pub fn step(&mut self, now: u64, input: Input) -> Result<Vec<Effect>, Error> {
        let check_stalls = matches!(input, Input::Tick);
        match input {
            Input::AddAt {
                torrent,
                parent,
                subfolder,
            } => {
                self.settings.default_directory = Some(parent);
                self.settings.create_subfolder = Some(subfolder);
                self.settings.validate()?;
                return self.step(now, Input::Add(torrent));
            }
            Input::Add(mut torrent) => {
                torrent.validate()?;
                if self.index(&torrent.key).is_ok() {
                    return Err(Error::Duplicate);
                }
                if torrent.directory.is_none() {
                    torrent
                        .directory
                        .clone_from(&self.settings.default_directory);
                }
                torrent.files.sort_unstable();
                torrent.files.dedup();
                self.entries.push(Entry {
                    job: Job {
                        torrent: torrent.into(),
                        downloaded: 0,
                        repair_file: None,
                        repair_downloaded: None,
                        complete: false,
                        intent: if self.settings.auto_start {
                            Intent::Enabled
                        } else {
                            Intent::Stopped
                        },
                    },
                    run: None,
                });
            }
            Input::Reorder { key, target } => {
                let from = self.index(&key)?;
                let to = self.index(&target)?;
                if self.entries[from].eligible() && self.entries[to].eligible() {
                    let mut pos = from;
                    while pos != to {
                        let next = if pos < to {
                            (pos + 1..=to).find(|&n| self.entries[n].eligible())
                        } else {
                            (to..pos).rev().find(|&n| self.entries[n].eligible())
                        }
                        .expect("eligible target");
                        self.entries.swap(pos, next);
                        pos = next;
                    }
                }
            }
            Input::Checked {
                key,
                downloaded,
                problem,
                seed,
            } => {
                let i = self.index(&key)?;
                let entry = &mut self.entries[i];
                if entry.run.is_some() {
                    return Err(Error::Busy);
                }
                entry.job.repair_file = None;
                entry.job.repair_downloaded = None;
                entry.job.downloaded = downloaded;
                entry.job.complete = problem.is_none();
                entry.job.intent = match problem {
                    Some(reason) => Intent::Failed(reason),
                    None if seed => Intent::Enabled,
                    None => Intent::Stopped,
                };
            }
            Input::CheckFailed { key, reason } => {
                let i = self.index(&key)?;
                let entry = &mut self.entries[i];
                if entry.run.is_some() {
                    return Err(Error::Busy);
                }
                entry.job.complete = false;
                entry.job.intent = Intent::Failed(reason);
            }
            Input::Repair { key, file } => {
                let i = self.index(&key)?;
                let entry = &mut self.entries[i];
                if entry.run.is_some() {
                    return Err(Error::Busy);
                }
                let selected = &entry.torrent().files;
                if !selected.is_empty() && file.is_some_and(|id| !selected.contains(&id)) {
                    return Err(Error::Invalid("repair file is outside the selection"));
                }
                entry.job.repair_file = file;
                entry.job.repair_downloaded = file.map(|_| 0);
                entry.job.complete = false;
                if file.is_none() {
                    entry.job.downloaded = 0;
                }
                entry.job.intent = Intent::Enabled;
            }
            Input::Stop(key) => {
                let i = self.index(&key)?;
                self.entries[i].job.intent = Intent::Stopped;
            }
            Input::Resume(key) => {
                let i = self.index(&key)?;
                if self.entries[i].job.intent != Intent::Enabled {
                    let mut entry = self.entries.remove(i);
                    entry.job.intent = Intent::Enabled;
                    self.entries.push(entry);
                }
            }
            Input::Move(key, direction) => {
                let i = self.index(&key)?;
                if self.entries[i].eligible() {
                    let adjacent = match direction {
                        Direction::Up => (0..i).rev().find(|&j| self.entries[j].eligible()),
                        Direction::Down => {
                            (i + 1..self.entries.len()).find(|&j| self.entries[j].eligible())
                        }
                    };
                    if let Some(j) = adjacent {
                        self.entries.swap(i, j);
                    }
                }
            }
            Input::Forget(key) => {
                let i = self.index(&key)?;
                if self.entries[i].run.is_some() {
                    return Err(Error::Busy);
                }
                self.entries.remove(i);
            }
            Input::Configure(settings) => {
                settings.validate()?;
                self.settings = settings;
            }
            Input::Report(id, report) => {
                let Some(entry) = self.entries.iter_mut().find(|e| e.run_id() == Some(id)) else {
                    return Ok(vec![]); // Old run or duplicate acknowledgement.
                };
                let run = entry.run.as_mut().expect("matched an existing run");
                // A final checkpoint is valid only for a real termination.
                // A seed's counter was committed by the completion report.
                let report = if let Report::Interrupted {
                    downloaded,
                    failure,
                } = report
                {
                    if !run.stopping && failure.is_none() {
                        return Ok(vec![]);
                    }
                    if run.transfer == Transfer::Download && !entry.job.complete {
                        *entry.job.transfer_counter() = downloaded;
                    }
                    failure.map_or(Report::Stopped, Report::Failed)
                } else {
                    report
                };
                match report {
                    Report::Checking if !run.stopping => run.idle_since = Duration::from_secs(now),
                    Report::VerifiedIncomplete { downloaded } if !run.stopping => {
                        entry.job.complete = false;
                        *entry.job.transfer_counter() = downloaded;
                        run.idle_since = Duration::from_secs(now);
                        // A former seed needs a download slot before it can
                        // connect to peers again. Reconcile will restart it.
                    }
                    Report::Stopped if run.stopping => entry.run = None,
                    Report::Invalidated(reason) => {
                        entry.job.complete = false;
                        *entry.job.transfer_counter() = 0;
                        // An explicit Stop takes priority, but it must not
                        // restore a stale completion flag or byte count.
                        if entry.job.intent != Intent::Stopped {
                            entry.job.intent = Intent::Failed(reason);
                        }
                        entry.run = None;
                    }
                    Report::Failed(reason) => {
                        if !run.stopping {
                            entry.job.intent = Intent::Failed(reason);
                        }
                        entry.run = None;
                    }
                    Report::Completed { downloaded } if entry.job.repair_file.is_some() => {
                        // Only a check of the original selection can complete the job.
                        entry.job.repair_downloaded = Some(downloaded);
                        if !run.stopping {
                            entry.job.intent = Intent::Stopped;
                        }
                    }
                    Report::Completed { downloaded } if !entry.job.complete => {
                        entry.job.complete = true;
                        entry.job.downloaded = downloaded;
                        // A racing completion must not undo the user's Stop.
                        if !self.settings.seed_after_completion {
                            entry.job.intent = Intent::Stopped;
                        } else if entry.job.intent != Intent::Stopped {
                            entry.job.intent = Intent::Enabled;
                            if !run.stopping {
                                run.transfer = Transfer::Seed;
                            }
                        }
                    }
                    // Duplicate completion, unsolicited acknowledgement or
                    // progress (handled separately by Queue::apply).
                    _ => return Ok(vec![]),
                }
            }
            Input::Tick => {}
        }

        self.release_retries(now);
        if check_stalls && self.settings.smart_queue {
            self.defer_idle(now);
        }
        Ok(self.reconcile(now))
    }

    fn release_retries(&mut self, now: u64) {
        let due = |entry: &Entry| entry.due(now, self.settings.smart_queue);
        if self.entries.iter().any(due) {
            // Stable partition: a retry joins the tail, never preempts a
            // healthy transfer that started during its cooldown.
            self.entries.sort_by_key(due);
            for entry in self.entries.iter_mut().rev().take_while(|e| due(e)) {
                entry.job.intent = Intent::Enabled;
            }
        }
    }

    fn defer_idle(&mut self, now: u64) {
        let limit = self.limit();
        let mut replacements = self
            .entries
            .iter()
            .filter(|e| e.eligible())
            .count()
            .saturating_sub(limit);
        if replacements == 0
            || self
                .entries
                .iter()
                .any(|e| e.run.is_some_and(|r| r.stopping))
        {
            return;
        }
        let idle = Duration::from_secs(self.settings.idle_secs.get().into());
        let current = Duration::from_secs(now);
        let retry = now.saturating_add(u64::from(self.settings.retry_secs.get()));
        // Rotate at most one stalled run per actual waiting replacement.
        for entry in self.entries.iter_mut().filter(|e| e.eligible()).take(limit) {
            if let Some(run) = entry.run
                && current.saturating_sub(run.idle_since) >= idle
            {
                entry.job.intent = Intent::RetryAt(retry);
                replacements -= 1;
                if replacements == 0 {
                    break;
                }
            }
        }
    }

    fn reconcile(&mut self, now: u64) -> Vec<Effect> {
        let mut effects = vec![];
        let mut starts = vec![];
        let mut remaining = self.limit();
        let mut stopping_download = false;
        for (index, entry) in self.entries.iter_mut().enumerate() {
            let wanted = match entry.job.intent {
                Intent::Enabled if entry.job.complete => Some(Transfer::Seed),
                Intent::Enabled if remaining > 0 => {
                    remaining -= 1;
                    Some(Transfer::Download)
                }
                _ => None,
            };
            if let Some(run) = &mut entry.run {
                if !run.stopping && Some(run.transfer) != wanted {
                    run.stopping = true;
                    effects.push(Effect::Stop { run: run.id });
                }
                stopping_download |= run.stopping && run.transfer == Transfer::Download;
            } else if let Some(transfer) = wanted {
                starts.push((index, transfer));
            }
        }

        for (index, transfer) in starts {
            // A stop request doesn't release a slot. Wait for the backend
            // to drain pending writes and acknowledge all outgoing downloads.
            if stopping_download && transfer == Transfer::Download {
                continue;
            }
            let entry = &mut self.entries[index];
            self.sequence += 1;
            let id = RunId {
                session: self.session,
                sequence: self.sequence,
            };
            entry.run = Some(Run {
                id,
                transfer,
                idle_since: Duration::from_secs(now),
                stopping: false,
            });
            effects.push(Effect::Start {
                run: id,
                torrent: entry.job.torrent.clone(),
                transfer,
            });
        }
        effects
    }
}

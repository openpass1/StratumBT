mod peers;
#[cfg(test)]
mod repair;

use std::{borrow::Cow, collections::VecDeque, num::NonZeroU32, path::Path};

use anyhow::{Context, Result, ensure};
use shardis::engine::{Engine, Phase, now};
use slint::{Model, ModelRc, SharedString, VecModel};
use stratum_core::{
    EngineKind, Entry, Palette, Settings, Status, Theme, UpdateChannel, UploadLimit,
};

use crate::{App, EngineChoice, Line, Options, Row, Sample, UploadMode};

pub fn model<T: Clone + 'static>(rows: Vec<T>) -> ModelRc<T> {
    ModelRc::new(VecModel::from(rows))
}

fn num(n: Option<NonZeroU32>) -> i32 {
    n.map_or(0, |n| n.get() as i32)
}

impl From<EngineKind> for EngineChoice {
    fn from(value: EngineKind) -> Self {
        match value {
            EngineKind::Libtorrent => Self::Libtorrent,
            EngineKind::Rqbit => Self::Rqbit,
            EngineKind::Shardis => Self::Shardis,
        }
    }
}

impl From<EngineChoice> for EngineKind {
    fn from(value: EngineChoice) -> Self {
        match value {
            EngineChoice::Libtorrent => Self::Libtorrent,
            EngineChoice::Rqbit => Self::Rqbit,
            EngineChoice::Shardis => Self::Shardis,
        }
    }
}

pub fn prefs(s: &Settings) -> Options {
    let (upload_mode, upload_mbps, legacy_kib) = match s.upload {
        UploadLimit::Auto => (UploadMode::Auto, 10, String::new()),
        UploadLimit::Unlimited => (UploadMode::Unlimited, 10, String::new()),
        UploadLimit::Mbps(n) => (UploadMode::Manual, n.get() as i32, String::new()),
        // Keep the original value even when it is below 1 Mbit/s or larger
        // than Slint's signed integer range.
        UploadLimit::LegacyKib(n) => (UploadMode::Legacy, 10, n.to_string()),
    };
    Options {
        limit: num(s.max_downloads),
        smart: s.smart_queue,
        idle: s.idle_secs.get() as i32,
        retry: s.retry_secs.get() as i32,
        start: s.auto_start,
        seed: s.seed_after_completion,
        download: num(s.download_kib_per_sec),
        engine: s.engine.into(),
        upload_mode,
        upload_mbps,
        legacy_kib: legacy_kib.into(),
        folder: s.default_directory.as_deref().unwrap_or_default().into(),
        theme: match s.theme {
            Theme::System => 0,
            Theme::Light => 1,
            Theme::Dark => 2,
        },
        accent: s.palette as i32,
        motion: s.animations,
        map: s.piece_map,
        card: s.show_card,
        tray: s.minimize_to_tray,
        preview: s.update_channel == UpdateChannel::PreRelease,
        automatic: s.check_updates,
    }
}

pub fn settings(p: Options) -> Result<Settings> {
    ensure!(
        Path::new(p.folder.as_str()).is_absolute() && Path::new(p.folder.as_str()).is_dir(),
        "Выберите существующую папку загрузок"
    );
    ensure!(
        p.download == 0 || (16..=4194303).contains(&p.download),
        "Допустимый лимит приёма от 16 до 4 194 303 КиБ/с или 0"
    );
    let upload = match p.upload_mode {
        UploadMode::Auto => UploadLimit::Auto,
        UploadMode::Unlimited => UploadLimit::Unlimited,
        UploadMode::Manual => {
            ensure!(
                (1..=UploadLimit::MAX_MBPS as i32).contains(&p.upload_mbps),
                "Лимит отдачи от 1 до {} Мбит/с",
                UploadLimit::MAX_MBPS
            );
            UploadLimit::Mbps(NonZeroU32::new(p.upload_mbps as u32).unwrap())
        }
        UploadMode::Legacy => UploadLimit::LegacyKib(
            p.legacy_kib
                .parse()
                .context("Некорректный прежний лимит отдачи")?,
        ),
    };
    let mut s = Settings {
        max_downloads: NonZeroU32::new(p.limit as u32),
        smart_queue: p.smart,
        auto_start: p.start,
        seed_after_completion: p.seed,
        download_kib_per_sec: NonZeroU32::new(p.download as u32),
        engine: p.engine.into(),
        upload,
        default_directory: Some(p.folder.to_string()),
        theme: match p.theme {
            1 => Theme::Light,
            2 => Theme::Dark,
            _ => Theme::System,
        },
        palette: match p.accent {
            1 => Palette::Graphite,
            2 => Palette::Emerald,
            3 => Palette::Indigo,
            4 => Palette::Neutral,
            _ => Palette::Ocean,
        },
        animations: p.motion,
        piece_map: p.map,
        show_card: p.card,
        minimize_to_tray: p.tray,
        update_channel: if p.preview {
            UpdateChannel::PreRelease
        } else {
            UpdateChannel::Stable
        },
        check_updates: p.automatic,
        ..Default::default()
    };
    s.idle_secs = NonZeroU32::new(p.idle.max(1) as u32).unwrap();
    s.retry_secs = NonZeroU32::new(p.retry.max(1) as u32).unwrap();
    Ok(s)
}

pub fn upload_label(rate: Option<NonZeroU32>) -> SharedString {
    match rate.map(NonZeroU32::get) {
        None => "без ограничений".into(),
        Some(rate) if rate.is_multiple_of(125_000) => format!("{} Мбит/с", rate / 125_000).into(),
        Some(rate) if rate.is_multiple_of(1024) => format!("{} КиБ/с", rate / 1024).into(),
        Some(rate) => format!("{} Б/с", rate).into(),
    }
}

pub fn bytes(n: u64) -> String {
    let mut v = n as f64;
    let mut units = ["Б", "КБ", "МБ", "ГБ", "ТБ", "ПБ"].into_iter();
    let mut unit = units.next().unwrap();
    while v >= 1024.0
        && let Some(next) = units.next()
    {
        v /= 1024.;
        unit = next;
    }
    if v >= 100. || v.fract() < 0.05 {
        format!("{v:.0} {unit}")
    } else {
        format!("{v:.1} {unit}").replace('.', ",")
    }
}

fn speed(n: u64) -> SharedString {
    if n == 0 {
        "—".into()
    } else {
        format!("{}/с", bytes(n)).into()
    }
}

fn time(n: u64) -> String {
    if n >= 3600 {
        format!("{} ч {} м", n / 3600, n % 3600 / 60)
    } else if n >= 60 {
        format!("{} м {} с", n / 60, n % 60)
    } else {
        format!("{n} с")
    }
}

// The queue keeps the last whole-selection result during a file repair.
// Only the remaining bytes of the active selection contribute to the ETA.
fn remaining_time(entry: &Entry, total: u64, repair_size: Option<u64>, rate: u64) -> Option<u64> {
    if rate == 0 || entry.status() != Status::Downloading {
        return None;
    }
    let size = if entry.repair_file().is_some() {
        repair_size?
    } else {
        total
    };
    Some(
        size.saturating_sub(entry.transfer_downloaded())
            .div_ceil(rate),
    )
}

#[derive(Default)]
pub struct View {
    pub key: String,
    pub filter: i32,
    pub tab: i32,
    column: i32,
    descending: bool,
    history: VecDeque<(u64, u64)>,
}

struct Snapshot {
    rows: Vec<Row>,
    current: Row,
    counts: Vec<i32>,
    lines: Vec<Line>,
    pieces: Vec<f32>,
    down: u64,
    up: u64,
    space: String,
    summary: String,
    history: Vec<Sample>,
}

fn line(name: impl Into<SharedString>, value: impl Into<SharedString>) -> Line {
    Line {
        name: name.into(),
        value: value.into(),
        ..Default::default()
    }
}

// Do not infer completion from addresses returned by DHT.
fn member_count(active: Option<u32>, total: Option<u64>) -> SharedString {
    match (active, total) {
        (None, None) => "—".into(),
        (Some(n), None) => format!("{n} (—)").into(),
        (Some(active), Some(total)) => format!("{active} ({total})").into(),
        (None, Some(total)) => format!("— ({total})").into(),
    }
}

#[derive(PartialOrd, Ord, PartialEq, Eq)]
enum SortValue {
    Text(String),
    Number(u128),
    Members(Option<u32>, Option<u64>),
}

fn measured<T: Ord>(a: &Option<T>, b: &Option<T>, descending: bool) -> std::cmp::Ordering {
    match (a, b) {
        (Some(a), Some(b)) if descending => b.cmp(a),
        (Some(a), Some(b)) => a.cmp(b),
        _ => b.is_some().cmp(&a.is_some()),
    }
}

impl View {
    // IDs correspond to the headers in table.slint. Unknown times and
    // populations always follow measured values, in either direction.
    pub fn sort(&mut self, column: i32) {
        self.descending = self.column == column && !self.descending;
        self.column = column;
    }

    fn sorted(&self, mut items: Vec<(Option<SortValue>, Row)>) -> Vec<Row> {
        items.sort_by(|(a, _), (b, _)| match (a, b) {
            (Some(SortValue::Members(a, a_total)), Some(SortValue::Members(b, b_total))) => {
                measured(a, b, self.descending)
                    .then_with(|| measured(a_total, b_total, self.descending))
            }
            _ => measured(a, b, self.descending),
        });
        items.into_iter().map(|(_, row)| row).collect()
    }

    fn snapshot(&mut self, engine: &Engine, sample: bool) -> Snapshot {
        let s = engine.queue.settings();
        let mut counts = vec![0; 6];
        let (mut down, mut up) = (0, 0);
        let mut rows = vec![];
        let entries = engine.queue.entries();
        let eligible =
            |e: &&stratum_core::Entry| matches!(e.status(), Status::Downloading | Status::Queued);
        let first = entries.iter().find(eligible).map(|e| &e.torrent().key);
        let last = entries.iter().rfind(eligible).map(|e| &e.torrent().key);
        for (index, entry) in entries.iter().enumerate() {
            let t = entry.torrent();
            let status = entry.status();
            let meta = engine.meta.get(&t.key);
            let total = meta.map_or(0, |m| m.selected_size(&t.files));
            let stats = entry.run_id().and_then(|id| engine.snapshot(id));
            let auditing = engine.checking(&t.key);
            let audit = engine.audit(&t.key);
            let missing = audit.is_some_and(|a| !a.missing.is_empty());
            let mismatch = audit.is_some_and(|a| !a.mismatched.is_empty());
            let checking = auditing || stats.is_some_and(|s| s.phase != Phase::Live);
            let live = stats.filter(|s| s.phase == Phase::Live);
            let d = live.map_or(0, |s| s.download_bps);
            let u = live.map_or(0, |s| s.upload_bps);
            let seeds = live.map_or(0, |s| s.seeds);
            let peers = live.map_or(0, |s| s.peers);
            let connected = seeds + peers;
            let totals = peers::estimates(engine, &t.key, stats);
            down += d;
            up += u;
            let (state, label) = match status {
                Status::Downloading => (1, "Загрузка"),
                Status::Queued => (2, "В очереди"),
                Status::RetryAt(_) => (2, "Ожидание"),
                Status::Seeding => (3, "Раздача"),
                Status::Stopping => (4, "Остановка"),
                Status::Stopped => (
                    4,
                    if entry.complete() {
                        "Готово"
                    } else {
                        "Остановлено"
                    },
                ),
                Status::Failed(_) if missing && audit.is_some_and(|a| a.missing.len() == 1) => {
                    (5, "Нет файла")
                }
                Status::Failed(_) if missing => (5, "Нет файлов"),
                Status::Failed(_) if mismatch => (5, "Расхождение"),
                Status::Failed(_) => (5, "Ошибка"),
            };
            counts[0] += 1;
            counts[state] += 1;
            if self.filter != 0 && self.filter != state as i32 {
                continue;
            }
            let stored = entry.downloaded().min(total);
            // Padding entries are absent from the file list. Look up the
            // original torrent ID, not the visible row number.
            let repair_size = entry.repair_file().and_then(|id| {
                let files = &meta?.files;
                let index = files.binary_search_by_key(&id, |f| f.id).ok()?;
                Some(files[index].size)
            });
            let eta = remaining_time(entry, total, repair_size, d);
            let path = t.directory.as_deref().unwrap_or_default();
            let label = if checking {
                "Проверка"
            } else if entry.repair_file().is_some() && state == 1 {
                "Докачка"
            } else {
                label
            };
            let mut note = match status {
                Status::RetryAt(at) => format!(
                    "Нет новых данных. Возврат в очередь через {}",
                    time(at.saturating_sub(now()))
                ),
                Status::Failed(msg) => msg.to_string(),
                _ if checking => "Проверяем файлы на диске".into(),
                _ if entry.complete() && audit.is_some() => {
                    "Проверено · все выбранные файлы совпадают".into()
                }
                Status::Queued => "Ожидает свободного места в очереди".into(),
                Status::Downloading
                    if connected == 0
                        || live
                            .is_some_and(|x| x.sources.is_some_and(|s| s.retry_in.is_some())) =>
                {
                    peers::status(status, live, now())
                }
                _ if entry.repair_file().is_some() => label.into(),
                _ => format!("Папка загрузки   ·   {path}"),
            };
            if let (Some(n), Some(size)) = (entry.repair_downloaded(), repair_size) {
                note.push_str(&format!(
                    " · выбранный файл {} из {}",
                    bytes(n.min(size)),
                    bytes(size)
                ));
            }
            let progress = if total > 0 {
                stored as f64 / total as f64
            } else {
                0.0
            };
            let movable = eligible(&entry);
            let name = meta.map_or(t.key.as_str(), |m| m.name.as_str());
            let rank = match self.column {
                1 => Some(SortValue::Text(name.to_lowercase())),
                2 => Some(SortValue::Number(total.into())),
                3 => Some(SortValue::Number(
                    ((stored as u128) << 64) / u128::from(total.max(1)),
                )),
                4 => Some(SortValue::Text(label.to_lowercase())),
                5 => (live.is_some() || totals.seeds.is_some())
                    .then_some(SortValue::Members(live.map(|_| seeds), totals.seeds)),
                6 => (live.is_some() || totals.peers.is_some())
                    .then_some(SortValue::Members(live.map(|_| peers), totals.peers)),
                7 => Some(SortValue::Number(d.into())),
                8 => Some(SortValue::Number(u.into())),
                9 => eta.map(|seconds| SortValue::Number(seconds.into())),
                10 => Some(SortValue::Number(stored.into())),
                _ => Some(SortValue::Number(index as u128)),
            };
            rows.push((
                rank,
                Row {
                    number: (index + 1) as i32,
                    auditing,
                    key: t.key.as_str().into(),
                    name: name.into(),
                    size: bytes(total).into(),
                    downloaded: bytes(stored).into(),
                    progress: if entry.repair_file().is_some() {
                        progress.min(0.99) as f32
                    } else {
                        progress as f32
                    },
                    percent: format!(
                        "{}%",
                        if entry.complete() {
                            100
                        } else {
                            (progress * 100.).floor().min(99.) as u32
                        }
                    )
                    .into(),
                    state: state as i32,
                    status: label.into(),
                    down: speed(d),
                    up: speed(u),
                    eta: eta.map_or_else(|| "—".into(), |seconds| time(seconds).into()),
                    path: path.into(),
                    note: note.into(),
                    seeds: member_count(live.map(|_| seeds), totals.seeds),
                    peers: member_count(live.map(|_| peers), totals.peers),
                    magnet: meta.map(|m| m.magnet().into()).unwrap_or_default(),
                    file_count: meta.map_or(0, |m| {
                        if t.files.is_empty() {
                            m.files.len()
                        } else {
                            t.files.len()
                        }
                    }) as i32,
                    resume: !auditing
                        && !missing
                        && !mismatch
                        && matches!(
                            status,
                            Status::Stopped | Status::RetryAt(_) | Status::Failed(_)
                        ),
                    stop: auditing
                        || matches!(
                            status,
                            Status::Downloading
                                | Status::Queued
                                | Status::RetryAt(_)
                                | Status::Seeding
                        ),

                    raise: movable && first != Some(&t.key),
                    lower: movable && last != Some(&t.key),
                    ..Default::default()
                },
            ));
        }
        let rows = self.sorted(rows);
        let mut current = rows
            .iter()
            .find(|r| r.key.as_str() == self.key)
            .or_else(|| rows.first())
            .cloned()
            .unwrap_or_default();
        self.key = current.key.to_string();
        let mut pieces = vec![];
        let mut lines = vec![];
        if self.tab == 4 {
            lines.extend(engine.log.iter().map(|msg| line(msg.as_str(), "")));
        } else if let Some(entry) = entries.iter().find(|e| e.torrent().key == self.key) {
            let run = entry.run_id();
            let stats = run.and_then(|id| engine.snapshot(id));
            let t = entry.torrent();
            let meta = engine.meta.get(&self.key);
            match self.tab {
                0 if s.piece_map => {
                    if let Some(id) = run
                        && let Ok(bits) = engine.pieces(id)
                    {
                        let step = bits.len().div_ceil(320).max(1);
                        pieces = bits
                            .chunks(step)
                            .map(|b| b.iter().filter(|v| **v).count() as f32 / b.len() as f32)
                            .collect();
                    }
                }
                1 => {
                    if let Some(m) = meta {
                        for file in &m.files {
                            let selected =
                                t.files.is_empty() || t.files.binary_search(&file.id).is_ok();
                            let count = match entry.repair_file() {
                                Some(id) if id == file.id => entry.repair_downloaded(),
                                Some(_) => None,
                                None => stats
                                    .and_then(|s| s.file_progress.get(file.id as usize))
                                    .copied(),
                            };
                            let report = engine.audit(&self.key);
                            let missing = report.is_some_and(|a| a.missing.contains(&file.id));
                            let mismatch = report.is_some_and(|a| a.mismatched.contains(&file.id));
                            let in_scope = entry.repair_file().is_none_or(|id| id == file.id);
                            let done = selected
                                && entry.repair_file().is_none()
                                && !missing
                                && !mismatch
                                && (entry.complete() || count == Some(file.size));
                            let status = if !selected {
                                "Пропущен"
                            } else if current.auditing {
                                "Проверка"
                            } else if missing {
                                "Отсутствует"
                            } else if mismatch {
                                "Расхождение"
                            } else if done {
                                "Готово"
                            } else if !in_scope {
                                "Ожидает"
                            } else {
                                current.status.as_str()
                            };
                            let mut item = line(file.name.as_str(), status);
                            item.id = file.id as i32;
                            item.missing = missing;
                            item.problem = missing || mismatch;
                            item.size = bytes(file.size).into();
                            item.progress = if !selected || missing {
                                "—".into()
                            } else if done {
                                "100%".into()
                            } else if let Some(n) = count {
                                format!("{}%", (n.saturating_mul(100) / file.size.max(1)).min(99))
                                    .into()
                            } else {
                                "—".into()
                            };
                            item.file = true;
                            item.selected = selected;
                            item.path = Path::new(current.path.as_str())
                                .join(file.name.replace('/', std::path::MAIN_SEPARATOR_STR))
                                .to_string_lossy()
                                .as_ref()
                                .into();
                            lines.push(item);
                        }
                    }
                }
                2 => {
                    peers::describe(
                        &mut current,
                        entry.status(),
                        stats,
                        peers::estimates(engine, &t.key, stats),
                        engine.running_engine(),
                        now(),
                    );
                    if let Some(id) = run
                        && stats.is_some_and(|s| s.phase == Phase::Live)
                    {
                        let rows = stats.and_then(|s| s.peer_rows.as_deref()).map_or_else(
                            || engine.connected_peers(id).map(Cow::Owned),
                            |rows| Ok(Cow::Borrowed(rows)),
                        );
                        match rows {
                            Ok(peers) => {
                                for peer in peers.iter() {
                                    lines.push(line(
                                        format!(
                                            "{}    {}",
                                            peer.address,
                                            peers::client(&peer.client)
                                        ),
                                        format!(
                                            "↓ {}     ↑ {}",
                                            bytes(peer.downloaded),
                                            bytes(peer.uploaded)
                                        ),
                                    ));
                                }
                                lines.sort_by(|a, b| a.name.as_str().cmp(b.name.as_str()));
                            }
                            Err(_) => lines.push(line("Список подключений недоступен", "")),
                        }
                    }
                }
                3 => {
                    if let Some(m) = meta {
                        lines.extend(m.trackers.iter().map(|host| line(host.as_str(), "")));
                    }
                }
                _ => (),
            }
        }
        if self.tab != 0 && lines.is_empty() {
            lines.push(line(
                match self.tab {
                    2 => "Нет подключённых пиров",
                    3 => "Трекеры не указаны",
                    4 => "Событий пока нет",
                    _ => "Метаданные недоступны",
                },
                "",
            ));
        }
        if sample || self.history.is_empty() {
            self.history.push_back((down, up));
            if self.history.len() > 60 {
                self.history.pop_front();
            }
        }
        let scale = self
            .history
            .iter()
            .map(|&(d, u)| d.max(u))
            .max()
            .unwrap_or(1)
            .max(1) as f32;
        let mut history = vec![Sample::default(); 60 - self.history.len()];
        history.extend(self.history.iter().map(|&(d, u)| Sample {
            down: d as f32 / scale,
            up: u as f32 / scale,
        }));
        let folder = if current.path.is_empty() {
            s.default_directory.as_deref().unwrap_or_default()
        } else {
            current.path.as_str()
        };
        let space = fs2::available_space(folder)
            .map(bytes)
            .unwrap_or_else(|_| "—".into());
        let limit = s
            .max_downloads
            .map_or_else(|| "∞".into(), |n| n.to_string());
        let hint = if self.column != 0 && self.tab != 1 {
            "Для перетаскивания нажмите «№»   ·   "
        } else {
            ""
        };
        let summary = format!("{hint}Активных загрузок   {} из {limit}", counts[1]);
        Snapshot {
            rows,
            current,
            counts,
            lines,
            pieces,
            down,
            up,
            space,
            summary,
            history,
        }
    }

    pub fn render(&mut self, engine: &Engine, ui: &slint::Weak<App>, sample: bool) {
        let snap = self.snapshot(engine, sample);
        let options = prefs(engine.queue.settings());
        let running_engine = engine.running_engine().into();
        let active_upload = upload_label(engine.upload_limit_bps());
        let columns = engine.queue.settings().columns;
        let (filter, tab) = (self.filter, self.tab);
        let (column, descending) = (self.column, self.descending);
        let _ = ui.upgrade_in_event_loop(move |app| {
            if app.get_prefs() != options {
                app.set_prefs(options);
            }
            app.set_running_engine(running_engine);
            app.set_active_upload(active_upload);
            if !app.get_columns().iter().eq(columns) {
                app.set_columns(model(columns.to_vec()));
            }
            if app.get_dragging() {
                return;
            }
            app.set_sort_column(column);
            app.set_descending(descending);
            app.set_filter(filter);
            app.set_tab(tab);
            app.set_current(snap.current);
            let rows = app.get_rows();
            if rows.row_count() != snap.rows.len() {
                app.set_rows(model(snap.rows));
            } else {
                for (idx, row) in snap.rows.into_iter().enumerate() {
                    if rows.row_data(idx).as_ref() != Some(&row) {
                        rows.set_row_data(idx, row);
                    }
                }
            }
            if !app.get_lines().iter().eq(snap.lines.iter().cloned()) {
                app.set_lines(model(snap.lines));
            }
            if !app.get_pieces().iter().eq(snap.pieces.iter().copied()) {
                app.set_pieces(model(snap.pieces));
            }
            app.set_counts(model(snap.counts));
            app.set_history(model(snap.history));
            app.set_down(format!("{}/с", bytes(snap.down)).into());
            app.set_up(format!("{}/с", bytes(snap.up)).into());
            app.set_space(snap.space.into());
            app.set_summary(snap.summary.into());
        });
    }
}

pub fn graph(history: ModelRc<Sample>, down: slint::Color, up: slint::Color) -> slint::Image {
    use std::fmt::Write;
    let mut svg =
        String::from(r#"<svg xmlns="http://www.w3.org/2000/svg" width="153" height="58">"#);
    for (upload, color) in [(false, down), (true, up)] {
        let mut points = String::new();
        for (i, s) in history.iter().enumerate() {
            let v = if upload { s.up } else { s.down };
            let _ = write!(points, "{:.2},{:.2} ", i as f32 * 153. / 59., 56. - v * 52.);
        }
        let hex = format!(
            "#{:02x}{:02x}{:02x}",
            color.red(),
            color.green(),
            color.blue()
        );
        let _ = write!(
            svg,
            r#"<polygon points="0,58 {points}153,58" fill="{hex}" opacity="0.09"/><polyline points="{points}" stroke="{hex}" stroke-width="1.6" stroke-linejoin="round" fill="none"/>"#
        );
    }
    svg.push_str("</svg>");
    slint::Image::load_from_svg_data(svg.as_bytes()).unwrap_or_default()
}

#[test]
fn active_and_estimated_counts_are_distinct() {
    assert_eq!(member_count(Some(3), Some(120)).as_str(), "3 (120)");
    assert_eq!(member_count(Some(3), Some(2)).as_str(), "3 (2)");
    assert_eq!(member_count(Some(3), Some(0)).as_str(), "3 (0)");
    assert_eq!(member_count(None, Some(5)).as_str(), "— (5)");
    assert_eq!(member_count(Some(0), Some(0)).as_str(), "0 (0)");
    assert_eq!(member_count(Some(2), None).as_str(), "2 (—)");
    assert_eq!(member_count(None, None).as_str(), "—");
}

#[test]
fn sort_is_numeric_stable_and_keeps_unknown_values_last() {
    let mut view = View::default();
    let rows = || {
        [(1, Some(1024)), (2, None), (3, Some(950)), (4, Some(950))]
            .into_iter()
            .map(|(number, bytes)| {
                (
                    bytes.map(SortValue::Number),
                    Row {
                        number,
                        ..Default::default()
                    },
                )
            })
            .collect()
    };
    let numbers = |v: &View| {
        v.sorted(rows())
            .into_iter()
            .map(|row| row.number)
            .collect::<Vec<_>>()
    };
    view.sort(2);
    assert_eq!(numbers(&view), [3, 4, 1, 2]);
    view.sort(2);
    assert_eq!(numbers(&view), [1, 3, 4, 2]);
    view.sort(0);
    assert!(!view.descending);
}

#[test]
fn member_sort_preserves_unknown_counts_in_both_directions() {
    let mut view = View::default();
    let sorted = |view: &View| {
        let rows = [
            (1, Some(SortValue::Members(None, Some(15)))),
            (2, Some(SortValue::Members(Some(0), Some(2)))),
            (3, Some(SortValue::Members(Some(0), None))),
            (4, Some(SortValue::Members(Some(3), Some(5)))),
            (5, None),
            (6, Some(SortValue::Members(Some(0), Some(4)))),
        ]
        .into_iter()
        .map(|(number, rank)| {
            (
                rank,
                Row {
                    number,
                    ..Default::default()
                },
            )
        })
        .collect();
        view.sorted(rows)
            .into_iter()
            .map(|row| row.number)
            .collect::<Vec<_>>()
    };
    view.sort(5);
    assert_eq!(sorted(&view), [2, 6, 3, 4, 1, 5]);
    view.sort(5);
    assert_eq!(sorted(&view), [4, 6, 2, 3, 1, 5]);
}

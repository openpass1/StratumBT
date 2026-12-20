//! A deterministic backend simulation. No peer connections or real files.
use std::collections::VecDeque;
use std::num::NonZeroU32;

use stratum_core::{Effect, Input, Queue, Report, RunId, Settings, Status, Torrent};

fn show(q: &Queue, caption: &str) {
    println!("\n{caption}");
    for entry in q.entries() {
        let state = match entry.status() {
            Status::Downloading => "скачивается".into(),
            Status::Seeding => "раздаётся".into(),
            Status::Stopping => "останавливается".into(),
            Status::Stopped => "остановлен".into(),
            Status::Queued => "в очереди".into(),
            Status::RetryAt(t) => format!("повтор с {t} с"),
            Status::Failed(reason) => format!("ошибка — {reason}"),
        };
        println!(
            "  {}   {:>3}%   {state}",
            entry.torrent().key,
            entry.downloaded()
        );
    }
}

fn send(q: &mut Queue, now: u64, input: Input) -> Result<(), stratum_core::Error> {
    let mut effects = VecDeque::from(q.apply(now, input)?);
    while let Some(effect) = effects.pop_front() {
        if let Effect::Stop { run } = effect {
            // Simulate the worker acknowledging a stop after draining writes.
            effects.extend(q.apply(now, Input::Report(run, Report::Stopped))?);
        }
    }
    Ok(())
}

fn active(q: &Queue) -> RunId {
    q.entries()
        .iter()
        .find(|e| e.status() == Status::Downloading)
        .and_then(|e| e.run_id())
        .expect("demo needs an active download")
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("demo.sqlite");
    let mut q = Queue::open(&path)?;
    // Every simulated torrent is exactly 100 bytes.
    for key in ["A", "B", "C", "D", "E"] {
        send(
            &mut q,
            0,
            Input::Add(Torrent::new(key, format!("{key}.torrent"))),
        )?;
    }
    let a = active(&q);
    send(
        &mut q,
        1,
        Input::Report(a, Report::Progress { downloaded: 87 }),
    )?;
    show(&q, "Лимит 1. Загрузка A остановилась на 87%.");
    send(&mut q, 121, Input::Tick)?;
    show(&q, "Две минуты без данных. Слот перешёл к B.");
    let b = active(&q);
    send(
        &mut q,
        420,
        Input::Report(b, Report::Completed { downloaded: 100 }),
    )?;
    send(&mut q, 421, Input::Tick)?;
    show(&q, "B раздаётся. A вернулась в конец очереди.");
    send(&mut q, 422, Input::Stop("C".into()))?;
    drop(q);

    let mut q = Queue::open(&path)?;
    send(&mut q, 430, Input::Tick)?;
    show(&q, "Перезапуск после ручного стопа C. Загружается D.");
    let settings = Settings {
        max_downloads: NonZeroU32::new(5),
        ..q.settings().clone()
    };
    send(&mut q, 431, Input::Configure(settings))?;
    show(&q, "Лимит 5. A продолжает с 87%, C остаётся остановленной.");
    Ok(())
}

//! Exercise the view model without starting a transfer or opening a window.
use super::*;
use shardis::metainfo::{File, Meta};
use stratum_core::{Input, Queue, Report, Torrent};

const KEY: &str = "test";

fn queue(path: &Path, downloaded: u64) -> Result<Queue> {
    let mut q = Queue::open(path)?;
    q.apply(
        0,
        Input::Configure(Settings {
            engine: EngineKind::Shardis,
            auto_start: false,
            ..Default::default()
        }),
    )?;
    let mut torrent = Torrent::new(KEY, "fixture.torrent");
    torrent.files = vec![0, 2];
    q.apply(0, Input::Add(torrent))?;
    q.apply(
        0,
        Input::Checked {
            key: KEY.into(),
            downloaded,
            problem: None,
            seed: false,
        },
    )?;
    q.apply(
        0,
        Input::Repair {
            key: KEY.into(),
            file: Some(2),
        },
    )?;
    Ok(q)
}

#[test]
fn eta_uses_only_the_current_transfer_and_requires_a_known_size() -> Result<()> {
    let mut q = queue(Path::new(":memory:"), 300)?;
    let run = q.entries()[0].run_id().unwrap();
    q.apply(1, Input::Report(run, Report::Progress { downloaded: 60 }))?;
    let entry = &q.entries()[0];
    assert_eq!(remaining_time(entry, 500, Some(200), 30), Some(5));
    assert_eq!(remaining_time(entry, 500, Some(200), 0), None);
    assert_eq!(remaining_time(entry, 500, None, 30), None);

    q.apply(2, Input::Stop(KEY.into()))?;
    q.apply(2, Input::Report(run, Report::Stopped))?;
    q.apply(
        2,
        Input::Repair {
            key: KEY.into(),
            file: None,
        },
    )?;
    let run = q.entries()[0].run_id().unwrap();
    q.apply(3, Input::Report(run, Report::Progress { downloaded: 60 }))?;
    assert_eq!(remaining_time(&q.entries()[0], 500, None, 30), Some(15));
    Ok(())
}

#[tokio::test]
async fn stopped_and_failed_repairs_display_file_progress_after_reopening() -> Result<()> {
    for (failure, count, percent) in [(None, 50, "25%"), (Some("Нет места"), 200, "99%")] {
        let profile = tempfile::tempdir()?;
        let db = profile.path().join("queue.sqlite");
        let mut q = queue(&db, 500)?;
        let run = q.entries()[0].run_id().unwrap();
        if failure.is_none() {
            q.apply(1, Input::Stop(KEY.into()))?;
        }
        q.apply(
            1,
            Input::Report(
                run,
                Report::Interrupted {
                    downloaded: count,
                    failure: failure.map(str::to_owned),
                },
            ),
        )?;
        drop(q);
        let mut engine = Engine::open(Queue::open(db)?, profile.path()).await?;
        // File 1 is padding and not listed. File 3 was skipped by the user.
        let files = [(0, 300), (2, 200), (3, 400)]
            .into_iter()
            .map(|(id, size)| File {
                id,
                size,
                name: format!("file-{id}"),
            })
            .collect();
        engine.meta.insert(
            KEY.into(),
            Meta {
                key: KEY.into(),
                name: "fixture".into(),
                files,
                trackers: vec![],
                multi: true,
            }
            .into(),
        );
        let mut view = View {
            tab: 1,
            ..Default::default()
        };
        let snapshot = view.snapshot(&engine, false);
        let row = &snapshot.current;
        assert_eq!(row.size, "500 Б");
        assert_eq!(row.downloaded, "500 Б");
        assert_eq!(row.percent, "99%");
        assert!(row.progress < 1.0);
        assert_eq!(row.eta, "—");
        assert!(row.note.starts_with(failure.unwrap_or("Остановлено")));
        assert!(row.note.ends_with(&format!("{count} Б из 200 Б")));
        let lines = &snapshot.lines;
        assert_eq!(lines[0].value, "Ожидает");
        assert_eq!(lines[0].progress, "—");
        assert_eq!(lines[1].id, 2);
        assert_eq!(lines[1].progress, percent);
        assert_eq!(lines[1].value, row.status);
        assert_eq!(lines[2].value, "Пропущен");

        engine.queue.apply(
            2,
            Input::Checked {
                key: KEY.into(),
                downloaded: 500,
                problem: None,
                seed: false,
            },
        )?;
        let checked = view.snapshot(&engine, false);
        assert_eq!(checked.current.percent, "100%");
        assert_eq!(checked.lines[1].value, "Готово");
        assert_eq!(checked.lines[2].value, "Пропущен");
    }
    Ok(())
}

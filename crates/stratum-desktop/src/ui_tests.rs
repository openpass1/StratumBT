use super::*;
use i_slint_backend_testing::{TestingBackend, TestingBackendOptions};
use slint::LogicalSize;

fn capture(app: &impl ComponentHandle, name: &str) -> Result<()> {
    slint::platform::update_timers_and_animations();
    let buffer = app.window().take_snapshot()?;
    assert!(buffer.width() >= 930 && buffer.height() >= 600);
    if let Some(directory) = std::env::var_os("STRATUM_SCREENSHOTS") {
        let path = std::path::Path::new(&directory).join(format!("{name}.png"));
        let mut png = png::Encoder::new(
            std::fs::File::create(path)?,
            buffer.width(),
            buffer.height(),
        );
        png.set_color(png::ColorType::Rgba);
        png.set_depth(png::BitDepth::Eight);
        png.write_header()?.write_image_data(buffer.as_bytes())?;
    }
    Ok(())
}

fn click(app: &App, x: f32, y: f32) {
    pointer(app, x, y, slint::platform::PointerEventButton::Left);
}

fn right(app: &App, x: f32, y: f32) {
    pointer(app, x, y, slint::platform::PointerEventButton::Right);
}

fn pointer(app: &App, x: f32, y: f32, button: slint::platform::PointerEventButton) {
    use slint::platform::WindowEvent;
    let position = slint::LogicalPosition::new(x, y);
    for event in [
        WindowEvent::PointerMoved { position },
        WindowEvent::PointerPressed { position, button },
        WindowEvent::PointerReleased { position, button },
    ] {
        app.window().dispatch_event(event);
    }
    slint::platform::update_timers_and_animations();
}

fn drag(app: &App, from: f32, to: f32) {
    use slint::platform::{PointerEventButton, WindowEvent};
    let button = PointerEventButton::Left;
    let at = |y| slint::LogicalPosition::new(280., y);
    for event in [
        WindowEvent::PointerMoved { position: at(from) },
        WindowEvent::PointerPressed {
            position: at(from),
            button,
        },
        WindowEvent::PointerMoved { position: at(to) },
        WindowEvent::PointerReleased {
            position: at(to),
            button,
        },
    ] {
        app.window().dispatch_event(event);
    }
    slint::platform::update_timers_and_animations();
    assert!(!app.get_dragging());
}

#[test]
fn desktop_views() -> Result<()> {
    slint::platform::set_platform(Box::new(TestingBackend::new(TestingBackendOptions {
        renderer_name: Some("software".into()),
        mock_time: true,
        threading: false,
    })))
    .unwrap();
    let app = App::new()?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    bind_documents(&app, tx.clone());
    bind(&app, tx);
    let mut prefs = view::prefs(&stratum_core::Settings::default());
    prefs.folder = r"C:\Downloads".into();
    prefs.card = true;
    prefs.motion = false;
    app.set_prefs(prefs.clone());
    app.set_active_upload(view::upload_label(
        stratum_core::UploadLimit::Auto.bytes_per_second(false),
    ));
    app.set_version(update::VERSION.into());
    app.set_counts(view::model(vec![0; 6]));
    app.set_space("186 ГБ".into());
    app.set_down("0 Б/с".into());
    app.set_up("0 Б/с".into());
    app.set_summary("Активных загрузок   0 из 1".into());
    app.show()?;
    app.window().set_size(LogicalSize::new(1240., 762.));
    capture(&app, "empty")?;
    click(&app, 245., 40.);
    assert_eq!(app.get_modal(), 1);
    capture(&app, "add")?;
    app.set_magnet("magnet:?tr=private-marker".into());
    app.invoke_cancel();
    assert!(app.get_magnet().is_empty());
    // Explorer must not replace the current preview or approve any download.
    app.set_modal(3);
    assert!(app.invoke_open_document("Один файл.torrent".into()));
    assert!(app.invoke_open_document("Второй.TORRENT".into()));
    app.invoke_next_document();
    assert_eq!(app.get_modal(), 3);
    assert!(rx.try_recv().is_err());
    let mut previous = app.get_preview_request();
    for file in ["Один файл.torrent", "Второй.TORRENT"] {
        app.invoke_cancel();
        assert!(matches!(rx.try_recv(), Ok(Command::Cancel)));
        app.set_pending_action(true);
        app.invoke_next_document();
        assert!(rx.try_recv().is_err());
        app.set_pending_action(false);
        app.invoke_next_document();
        assert_eq!(app.get_modal(), 2);
        let Ok(Command::Inspect(Source::File(path), request)) = rx.try_recv() else {
            panic!("expected preview");
        };
        assert_eq!(path, std::path::Path::new(file));
        assert_ne!(request, previous);
        previous = request;
    }
    app.invoke_cancel();
    assert!(matches!(rx.try_recv(), Ok(Command::Cancel)));
    assert!(!app.get_waiting_documents());
    assert!(rx.try_recv().is_err());
    let data = [
        (
            "Ubuntu 24.04.2 LTS",
            "5,9 ГБ",
            68,
            1,
            "24,8 МБ/с",
            "1,3 МБ/с",
            "1 м 17 с",
        ),
        ("Sintel · 4K", "8,1 ГБ", 34, 2, "—", "—", "—"),
        ("Fedora Workstation", "2,3 ГБ", 0, 2, "—", "—", "—"),
        ("Iceland · OpenStreetMap", "1,2 ГБ", 12, 2, "—", "—", "—"),
        ("Tears of Steel", "2,6 ГБ", 0, 2, "—", "—", "—"),
        ("Blender 4.3", "345 МБ", 100, 3, "—", "2,1 МБ/с", "—"),
        ("Debian 12.9 DVD", "3,7 ГБ", 100, 3, "—", "1,8 МБ/с", "—"),
        ("LibreOffice 25.2", "362 МБ", 12, 4, "—", "—", "—"),
    ];
    let rows: Vec<_> = data
        .into_iter()
        .enumerate()
        .map(|(i, (name, size, pct, state, down, up, eta))| Row {
            number: i as i32 + 1,
            key: i.to_string().into(),
            name: name.into(),
            size: size.into(),
            progress: pct as f32 / 100.,
            state,
            status: ["", "Загрузка", "В очереди", "Раздача", "Остановлено"][state as usize].into(),
            percent: format!("{pct}%").into(),
            down: down.into(),
            up: up.into(),
            eta: eta.into(),
            downloaded: [
                "4,0 ГБ", "2,8 ГБ", "0 Б", "147 МБ", "0 Б", "345 МБ", "3,7 ГБ", "43 МБ",
            ][i]
                .into(),
            path: prefs.folder.clone(),
            note: "Папка загрузки   ·   C:\\Downloads".into(),
            seeds: ["12 (158)", "—", "—", "—", "—", "0 (94)", "0 (27)", "—"][i].into(),
            peers: ["32 (86)", "—", "—", "—", "—", "9 (23)", "5 (—)", "—"][i].into(),
            file_count: 2,
            magnet: "magnet:?xt=urn:btih:example".into(),
            stop: true,
            raise: i > 0 && state == 2,
            lower: i < 4,
            ..Default::default()
        })
        .collect();
    app.set_current(rows[0].clone());
    app.set_rows(view::model(rows));
    app.set_history(view::model(
        (0..60)
            .map(|i| {
                let x = i as f32;
                Sample {
                    down: (0.71 + 0.12 * (x * 0.52).sin() + 0.09 * (x * 1.83).cos())
                        * (x / 10.).min(1.),
                    up: 0.14 + 0.07 * (x * 0.51).cos(),
                }
            })
            .collect(),
    ));
    app.set_pieces(view::model(
        (0..320)
            .map(|i| {
                if i % 17 == 0 {
                    0.5
                } else if (i * 37) % 31 < 21 {
                    1.0
                } else {
                    0.0
                }
            })
            .collect(),
    ));
    app.set_counts(view::model(vec![8, 1, 4, 2, 1, 0]));
    app.set_down("24,8 МБ/с".into());
    app.set_up("5,2 МБ/с".into());
    app.set_summary("Активных загрузок   1 из 1".into());
    capture(&app, "light")?;
    let first = app.get_current();
    click(&app, 620., 42.);
    assert!(matches!(rx.try_recv(),Ok(Command::Verify(key)) if key=="0"));
    click(&app, 330., 115.);
    assert!(matches!(rx.try_recv(), Ok(Command::Sort(1))));
    app.set_sort_column(1);
    drag(&app, 242., 154.);
    assert!(rx.try_recv().is_err());
    click(&app, 225., 115.);
    assert!(matches!(rx.try_recv(), Ok(Command::Sort(0))));
    app.set_sort_column(0);
    let original_pieces = app.get_pieces();
    app.set_lines(view::model(vec![Line {
        name: "peer from first row".into(),
        ..Default::default()
    }]));
    drag(&app, 242., 154.);
    assert_eq!(app.get_lines().row_count(), 0);
    assert_eq!(app.get_pieces().row_count(), 0);
    app.set_pieces(original_pieces);
    assert!(matches!(rx.try_recv(), Ok(Command::Select(k)) if k=="2"));
    assert!(
        matches!(rx.try_recv(),Ok(Command::Queue(Input::Reorder{key,target})) if key=="2" && target=="0")
    );
    app.set_current(first.clone());
    click(&app, 65., 41.);
    assert_eq!(app.get_modal(), 7);
    capture(&app, "about")?;
    click(&app, 620., 520.);
    assert_eq!(app.get_modal(), 10);
    assert_eq!(
        app.get_licenses().as_str(),
        include_str!("../../../THIRD_PARTY.txt")
    );
    capture(&app, "licenses")?;
    let top = app.window().take_snapshot()?;
    app.window()
        .dispatch_event(slint::platform::WindowEvent::PointerScrolled {
            position: slint::LogicalPosition::new(575., 305.),
            delta_x: 0.,
            delta_y: -250.,
        });
    i_slint_backend_testing::testing_backend::mock_elapsed_time(350);
    capture(&app, "licenses-scrolled")?;
    assert!(top.as_bytes() != app.window().take_snapshot()?.as_bytes());
    click(&app, 911., 600.);
    assert_eq!(app.get_modal(), 7);
    app.invoke_cancel();
    right(&app, 353., 198.);
    assert_eq!(app.get_menu(), 1);
    assert_eq!(app.get_current().key.as_str(), "1");
    assert!(matches!(rx.try_recv(),Ok(Command::Select(k)) if k=="1"));
    capture(&app, "menu")?;
    click(&app, 460., 576.);
    assert_eq!(app.get_modal(), 6);
    assert_eq!(app.get_remove_row().key.as_str(), "1");
    assert!(!app.get_with_files());
    app.invoke_cancel();
    right(&app, 353., 198.);
    assert!(matches!(rx.try_recv(),Ok(Command::Select(k)) if k=="1"));
    // A worker refresh during confirmation must not retarget deletion.
    assert!(delete_shortcut(&app, ModifiersState::SHIFT));
    assert!(app.get_with_files());
    assert_eq!(app.get_modal(), 6);
    capture(&app, "remove")?;
    app.set_current(first.clone());
    app.invoke_action("remove".into());
    assert!(matches!(rx.try_recv(),Ok(Command::Remove(k,true)) if k=="1"));
    app.set_pending_action(false);
    app.invoke_cancel();
    assert!(delete_shortcut(&app, ModifiersState::empty()));
    assert!(!app.get_with_files());
    app.invoke_action("remove".into());
    assert!(matches!(rx.try_recv(),Ok(Command::Remove(k,false)) if k=="0"));
    app.set_pending_action(false);
    app.invoke_cancel();
    right(&app, 318., 115.);
    assert_eq!(app.get_menu(), 3);
    capture(&app, "columns")?;
    click(&app, 343., 350.);
    assert!(matches!(rx.try_recv(), Ok(Command::Column(6))));
    click(&app, 389., 445.);
    assert!(matches!(rx.try_recv(), Ok(Command::Column(-1))));
    assert_eq!(app.get_menu(), 0);
    let mut files = vec![Line {
        name: "Ubuntu 24.04.2 LTS.iso".into(),
        value: "Загрузка".into(),
        size: "5,9 ГБ".into(),
        progress: "68%".into(),
        file: true,
        selected: true,
        path: r"C:\Downloads\ubuntu.iso".into(),
        ..Default::default()
    }];
    for i in 1..16 {
        let missing = i == 1;
        files.push(Line {
            name: format!("Документация / Выпуск {i:02} · Руководство по настройке и использованию системы с дополнительными материалами.pdf").into(),
            id:i, size:"14,2 МБ".into(),progress:"—".into(),file:true,selected:missing,missing,problem:missing,
            value:if missing {"Отсутствует"} else {"Пропущен"}.into(),
            ..Default::default()
        });
    }
    app.set_lines(view::model(files));
    app.set_tab(1);
    capture(&app, "files")?;
    app.window().set_size(LogicalSize::new(930., 600.));
    capture(&app, "files-compact")?;
    app.window().set_size(LogicalSize::new(1240., 762.));
    slint::platform::update_timers_and_animations();
    right(&app, 329., 646.);
    assert_eq!(app.get_menu(), 2);
    capture(&app, "files-menu")?;
    assert!(!delete_shortcut(&app, ModifiersState::empty()));
    click(&app, 430., 619.);
    assert_eq!(app.get_modal(), 9);
    assert!(
        matches!(rx.try_recv(),Ok(Command::Locks(path,1)) if path.to_string_lossy()==r"C:\Downloads\ubuntu.iso")
    );
    assert!(app.get_scanning());
    app.set_scanning(false);
    app.set_lock_users(view::model(vec!["Проводник   ·   PID 4820".into()]));
    capture(&app, "locks")?;
    app.invoke_cancel();
    right(&app, 329., 676.);
    assert_eq!(app.get_menu(), 2);
    click(&app, 430., 653.);
    assert!(matches!(rx.try_recv(),Ok(Command::Repair(k,Some(1))) if k=="0"));
    app.set_tab(0);
    click(&app, 419., 42.);
    assert!(matches!(rx.try_recv(),Ok(Command::Queue(Input::Stop(key))) if key=="0"));
    click(&app, 1180., 38.);
    assert_eq!(app.get_modal(), 4);
    assert_eq!(app.get_draft().limit, 1);
    capture(&app, "settings")?;
    network_controls(&app, &mut rx)?;
    prefs.theme = 2;
    app.set_prefs(prefs);
    app.window().set_size(LogicalSize::new(982., 650.));
    capture(&app, "dark")?;
    click(&app, 99., 620.);
    assert_eq!(app.get_modal(), 5);
    app.set_update_text("Новых сборок для этого канала нет.".into());
    capture(&app, "updates")?;
    click(&app, 700., 209.);
    assert!(matches!(
        rx.try_recv(),
        Ok(Command::Channel(UpdateChannel::PreRelease))
    ));
    app.invoke_cancel();
    app.set_incoming("Файлы для проверки".into());
    app.set_folder(r"C:\Downloads".into());
    app.set_choices(view::model(vec![
        Choice {
            name: "data.bin".into(),
            size: "2 МБ".into(),
            checked: true,
            id: 0,
        },
        Choice {
            name: "index.txt".into(),
            size: "1 КБ".into(),
            checked: true,
            id: 2,
        },
    ]));
    app.invoke_toggle_file(0, false);
    app.set_modal(8);
    app.set_conflict_root(r"C:\Downloads\Example".into());
    app.set_conflicts(view::model(vec!["index.txt".into()]));
    assert!(!delete_shortcut(&app, ModifiersState::SHIFT));
    capture(&app, "overwrite")?;
    app.invoke_cancel();
    assert_eq!(app.get_modal(), 3);
    assert!(matches!(rx.try_recv(), Ok(Command::Decline)));
    app.set_modal(3);
    app.set_subfolder_name("Файлы для проверки".into());
    capture(&app, "choose-flat")?;
    click(&app, 225., 221.);
    assert!(app.get_subfolder());
    i_slint_backend_testing::testing_backend::mock_elapsed_time(350);
    capture(&app, "choose")?;
    app.invoke_action("confirm".into());
    assert!(matches!(rx.try_recv(),Ok(Command::Confirm(_,ids,true)) if ids==vec![2]));
    app.set_pending_action(false);
    app.set_modal(8);
    app.invoke_action("overwrite".into());
    app.invoke_action("overwrite".into());
    assert!(matches!(rx.try_recv(), Ok(Command::Overwrite)));
    assert!(rx.try_recv().is_err());
    app.set_modal(0);
    app.set_pending_action(false);
    let (events, actions) = std::sync::mpsc::channel();
    app.on_row_action(move |name, row, _| events.send((name, row.key)).unwrap());
    capture(&app, "compact")?;
    click(&app, 280., 198.);
    click(&app, 280., 198.);
    assert!(matches!(actions.try_recv(),Ok((name,key)) if name=="folder" && key=="1"));
    peer_examples(&app, first)?;
    app.hide()?;
    Ok(())
}

fn peer_examples(app: &App, first: Row) -> Result<()> {
    let mut prefs = app.get_prefs();
    prefs.theme = 1;
    app.set_prefs(prefs.clone());
    app.window().set_size(LogicalSize::new(1240., 762.));
    let active = Row {
        seeds: "5 (158)".into(),
        peers: "2 (86)".into(),
        live_seeds: "5".into(),
        live_peers: "2".into(),
        estimate_seeds: "158".into(),
        estimate_peers: "86".into(),
        known: "76".into(),
        peer_status: "Загрузка идёт · группа пиров №2".into(),
        peer_sources: "Трекер  38   ·   DHT  21   ·   PEX за сеанс  7".into(),
        ..first
    };
    app.get_rows().set_row_data(0, active.clone());
    app.set_current(active.clone());
    app.set_tab(2);
    // Synthetic labels only. No addresses, tracker URLs or credentials.
    let clients = ["Transmission 4.0", "qBittorrent 5.0", "Deluge 2.1"];
    app.set_lines(view::model(
        (0..7)
            .map(|i| Line {
                name: format!("Пир {:02}    {}", i + 1, clients[i % clients.len()]).into(),
                value: format!("↓ {} МБ     ↑ {} КБ", 112 - i, 674 - i * 8).into(),
                ..Default::default()
            })
            .collect(),
    ));
    // Resize at the full window size so the splitter stays clear of the
    // sidebar's minimum height, which depends on system font metrics.
    app.window().take_snapshot()?;
    drag(app, 550., 538.);
    capture(app, "peers")?;
    drag(app, 538., 610.); // Clamp the details panel to its 155 px minimum.

    prefs.theme = 2;
    app.set_prefs(prefs);
    app.window().set_size(LogicalSize::new(930., 600.));
    let waiting = Row {
        seeds: "0 (—)".into(),
        peers: "0 (—)".into(),
        live_seeds: "0".into(),
        live_peers: "0".into(),
        estimate_seeds: "—".into(),
        estimate_peers: "—".into(),
        known: "12".into(),
        peer_status: "Связь потеряна · новая попытка через 8 с".into(),
        peer_sources: "Трекер  ошибка   ·   DHT  0   ·   PEX за сеанс  3   ·   Исключено  2".into(),
        down: "0 Б/с".into(),
        up: "—".into(),
        eta: "—".into(),
        ..active
    };
    app.get_rows().set_row_data(0, waiting.clone());
    app.set_current(waiting);
    app.set_down("0 Б/с".into());
    app.set_up("3,9 МБ/с".into());
    app.set_lines(view::model(vec![Line {
        name: "Нет подключённых пиров".into(),
        ..Default::default()
    }]));
    capture(app, "peers-compact")?;
    let mut retry = app.get_current();
    retry.peer_integrity = "Ошибок хеша  4   ·   Ждут докачки  2".into();
    app.get_rows().set_row_data(0, retry.clone());
    app.set_current(retry);
    capture(app, "peers-recovery")
}

fn network_controls(
    app: &App,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<Command>,
) -> Result<()> {
    click(app, 690., 210.);
    assert_eq!(app.get_draft().upload_mode, UploadMode::Auto);
    assert_eq!(app.get_draft().engine, EngineChoice::Libtorrent);
    capture(app, "network-auto")?;
    click(app, 835., 274.);
    assert_eq!(app.get_draft().engine, EngineChoice::Shardis);
    assert_eq!(app.get_running_engine(), EngineChoice::Libtorrent);
    capture(app, "network-shardis")?;
    app.window().set_size(LogicalSize::new(930., 600.));
    capture(app, "network-shardis-compact")?;
    click(app, 440., 193.);
    assert_eq!(app.get_draft().engine, EngineChoice::Libtorrent);
    capture(app, "network-compact")?;
    click(app, 560., 193.);
    assert_eq!(app.get_draft().engine, EngineChoice::Rqbit);
    assert_eq!(app.get_running_engine(), EngineChoice::Libtorrent);
    click(app, 460., 367.);
    assert_eq!(app.get_draft().upload_mode, UploadMode::Manual);
    // A worker update must leave the unsaved choices alone.
    app.set_active_upload("50 Мбит/с".into());
    click(app, 691., 412.);
    assert_eq!(app.get_draft().upload_mbps, 11);
    capture(app, "network-manual")?;
    click(app, 650., 367.);
    assert_eq!(app.get_draft().upload_mode, UploadMode::Unlimited);
    click(app, 462., 367.);
    assert_eq!(app.get_draft().upload_mbps, 11);
    click(app, 650., 367.);
    click(app, 677., 520.);
    assert!(
        matches!(rx.try_recv(), Ok(Command::Save(p)) if p.engine == EngineChoice::Rqbit
        && p.upload_mode == UploadMode::Unlimited && p.download == 0)
    );
    app.invoke_cancel();
    assert_eq!(app.get_prefs().engine, EngineChoice::Libtorrent);

    let mut previous = app.get_prefs();
    previous.upload_mode = UploadMode::Legacy;
    previous.legacy_kib = "17".into();
    previous.theme = 2;
    app.set_prefs(previous);
    app.set_active_upload("17 КиБ/с".into());
    app.invoke_show_settings();
    click(app, 535., 128.);
    capture(app, "network-legacy")?;
    click(app, 390., 368.);
    assert_eq!(app.get_draft().upload_mode, UploadMode::Manual);
    click(app, 669., 368.);
    assert_eq!(app.get_draft().upload_mode, UploadMode::Legacy);
    assert_eq!(app.get_draft().legacy_kib.as_str(), "17");
    click(app, 680., 193.);
    click(app, 677., 520.);
    let Ok(Command::Save(saved)) = rx.try_recv() else {
        panic!("engine selection was not saved");
    };
    assert_eq!(saved.engine, EngineChoice::Shardis);
    assert_eq!(saved.upload_mode, UploadMode::Legacy);
    assert_eq!(saved.legacy_kib.as_str(), "17");
    app.invoke_cancel();
    // Saving a preference must not switch the currently running engine.
    app.set_prefs(saved);
    app.invoke_show_settings();
    click(app, 535., 128.);
    assert_eq!(app.get_draft().engine, EngineChoice::Shardis);
    assert_eq!(app.get_running_engine(), EngineChoice::Libtorrent);
    app.set_running_engine(EngineChoice::Shardis);
    capture(app, "network-shardis-active")?;
    click(app, 390., 415.);
    assert_eq!(app.get_draft().upload_mode, UploadMode::Manual);
    capture(app, "network-shardis-manual")?;
    click(app, 440., 193.);
    assert_eq!(app.get_draft().engine, EngineChoice::Libtorrent);
    assert_eq!(app.get_running_engine(), EngineChoice::Shardis);
    app.invoke_cancel();
    assert_eq!(app.get_prefs().engine, EngineChoice::Shardis);
    app.set_modal(1);
    capture(app, "add-shardis")?;
    magnet_without_sources(app, rx)?;
    app.invoke_cancel();
    assert!(app.get_magnet().is_empty());
    app.set_running_engine(EngineChoice::Libtorrent);
    Ok(())
}

fn magnet_without_sources(
    app: &App,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<Command>,
) -> Result<()> {
    use shardis::engine::Engine;
    use stratum_core::{EngineKind, Queue};

    // Reopen the preference saved by the dialog. A BTIH alone must fail
    // before contacting any tracker or starting a DHT lookup.
    let profile = tempfile::tempdir()?;
    let database = profile.path().join("queue.sqlite");
    let mut prefs = app.get_prefs();
    prefs.folder = profile.path().to_string_lossy().as_ref().into();
    let mut queue = Queue::open(&database)?;
    queue.apply(0, Input::Configure(view::settings(prefs)?))?;
    drop(queue);
    let queue = Queue::open(&database)?;
    assert_eq!(queue.settings().engine, EngineKind::Shardis);

    app.set_magnet("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".into());
    click(app, 665., 390.);
    assert_eq!(app.get_modal(), 2);
    let Ok(Command::Inspect(source, _)) = rx.try_recv() else {
        panic!("magnet was not submitted");
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let engine = runtime.block_on(Engine::open(queue, profile.path()))?;
    assert_eq!(engine.running_engine(), EngineKind::Shardis);
    let error = runtime
        .block_on(engine.preview(source))
        .err()
        .context("accepted a magnet without sources")?;
    let message = format!("{error:#}");
    assert!(message.contains("трекер (tr)") && message.contains("x.pe"));
    app.set_modal(1);
    app.set_error_message(message.into());
    capture(app, "add-shardis-no-source")
}

#[test]
fn network_preferences_roundtrip() -> Result<()> {
    use std::num::NonZeroU32;
    use stratum_core::{EngineKind, Settings, UploadLimit};

    let home = tempfile::tempdir()?;
    let folder = Some(home.path().to_string_lossy().into_owned());
    let nonzero = |v| NonZeroU32::new(v).unwrap();
    for engine in [
        EngineKind::Libtorrent,
        EngineKind::Rqbit,
        EngineKind::Shardis,
    ] {
        for upload in [
            UploadLimit::Auto,
            UploadLimit::Unlimited,
            UploadLimit::Mbps(nonzero(100)),
            UploadLimit::Mbps(nonzero(UploadLimit::MAX_MBPS)),
            UploadLimit::LegacyKib(nonzero(17)),
            UploadLimit::LegacyKib(nonzero(u32::MAX)),
        ] {
            for download_kib_per_sec in [None, NonZeroU32::new(16), NonZeroU32::new(1000)] {
                let settings = Settings {
                    default_directory: folder.clone(),
                    engine,
                    upload,
                    download_kib_per_sec,
                    ..Default::default()
                };
                assert_eq!(view::settings(view::prefs(&settings))?, settings);
            }
        }
    }

    let mut draft = view::prefs(&Settings {
        default_directory: folder,
        ..Default::default()
    });
    draft.upload_mode = UploadMode::Manual;
    for bad in [-1, 0, UploadLimit::MAX_MBPS as i32 + 1] {
        draft.upload_mbps = bad;
        assert!(view::settings(draft.clone()).is_err());
    }
    draft.upload_mode = UploadMode::Unlimited;
    draft.download = 15;
    assert!(view::settings(draft).is_err());

    for (rate, expected) in [
        (UploadLimit::Auto.bytes_per_second(false), "10 Мбит/с"),
        (UploadLimit::Auto.bytes_per_second(true), "50 Мбит/с"),
        (NonZeroU32::new(17 * 1024), "17 КиБ/с"),
        (None, "без ограничений"),
    ] {
        assert_eq!(view::upload_label(rate).as_str(), expected);
    }
    Ok(())
}

#[test]
fn saved_engine_names_remain_compatible() -> Result<()> {
    use stratum_core::{EngineKind, Settings};

    for (profile, expected) in [
        ("{}", EngineKind::Libtorrent),
        (r#"{"engine":"Libtorrent"}"#, EngineKind::Libtorrent),
        (r#"{"engine":"Rqbit"}"#, EngineKind::Rqbit),
        (r#"{"engine":"Shardis"}"#, EngineKind::Shardis),
    ] {
        let settings: Settings = serde_json::from_str(profile)?;
        assert_eq!(settings.engine, expected);
        assert_eq!(view::prefs(&settings).engine, EngineChoice::from(expected));
        assert_eq!(
            serde_json::from_slice::<Settings>(&serde_json::to_vec(&settings)?)?,
            settings
        );
    }
    Ok(())
}

#[test]
fn previous_queue_keeps_its_absolute_cache_paths() -> Result<()> {
    let home = tempfile::tempdir()?;
    let old = home.path().join("StratumBiT");
    assert_eq!(profile_dir(home.path()), home.path().join("Shardis"));
    std::fs::create_dir(&old)?;
    stratum_core::Queue::open(old.join("queue.sqlite"))?;
    assert_eq!(profile_dir(home.path()), old);
    let s: stratum_core::Settings = serde_json::from_str(
        r#"{"brand":"Sparsis","auto_start":false,"columns":[true,true,true,true,true,true,true,true,false]}"#,
    )?;
    assert!(!s.auto_start);
    Ok(())
}

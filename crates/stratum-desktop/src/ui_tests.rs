use super::*;
use i_slint_backend_testing::{TestingBackend, TestingBackendOptions};
use slint::LogicalSize;

// Render the same assets Slint uses for the window and tray, at actual UI sizes.
slint::slint! {
    #[edition = "1.19"]
    export component Marks inherits Window {
        width: 940px; height: 282px;
        default-font-family: "Segoe UI";
        background: #f3f6fb;
        for i in 2: sample := Rectangle {
            x: i * 470px; width: 470px;
            property <image> mark: i == 0 ? @image-url("../ui/icons/sparsis.svg") : @image-url("../ui/icons/shardis.svg");
            property <image> small: i == 0 ? @image-url("../ui/icons/sparsis-small.svg") : mark;
            property <image> tray: i == 0 ? @image-url("../ui/icons/sparsis-tray.svg") : mark;
            property <string> name: i == 0 ? "Sparsis" : "Shardis";
            Image { x: 42px; y: 33px; width: 116px; height: 116px; source: parent.mark; }
            Text { x: 183px; y: 49px; text: parent.name; font-size: 41px; font-weight: 700; letter-spacing: -1px; color: #172541; }
            Text { x: 185px; y: 108px; text: i == 0 ? "Распределённая сеть" : "Целое из фрагментов"; font-size: 16px; color: #506583; }
            Rectangle {
                height: 100px; y: 182px; background: #101933;
                HorizontalLayout {
                    padding-left: 46px; padding-right: 51px; spacing: 12px; cross-axis-alignment: center;
                    Image { width: 34px; height: 34px; source: sample.small; }
                    Text { text: sample.name; color: #eef4ff; font-size: 23px; font-weight: 700; letter-spacing: -0.5px; horizontal-stretch: 1; }
                    Image { width: 24px; height: 24px; source: sample.small; }
                    Text { text: "24"; font-size: 12px; color: #a4b7da; }
                    Rectangle { width: 4px; }
                    Image { width: 16px; height: 16px; source: sample.tray; }
                    Text { text: "16"; font-size: 12px; color: #a4b7da; }
                }
            }
        }
        Rectangle { width: 1px; x: 470px; height: 182px; background: #d7e0f0; }
        Rectangle { width: 1px; x: 470px; height: 100px; y: 182px; background: #293855; }
    }
}

fn capture(app: &impl ComponentHandle, name: &str) -> Result<()> {
    slint::platform::update_timers_and_animations();
    let buffer = app.window().take_snapshot()?;
    if name == "identities" {
        assert_eq!((buffer.width(), buffer.height()), (940, 282));
    } else {
        assert!(buffer.width() >= 930 && buffer.height() >= 600);
    }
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

#[test]
fn desktop_views() -> Result<()> {
    slint::platform::set_platform(Box::new(TestingBackend::new(TestingBackendOptions {
        renderer_name: Some("software".into()),
        mock_time: true,
        threading: false,
    })))
    .unwrap();
    let marks = Marks::new()?;
    marks.show()?;
    capture(&marks, "identities")?;
    marks.hide()?;
    let app = App::new()?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    bind(&app, tx);
    let mut prefs = view::prefs(&stratum_core::Settings::default());
    prefs.folder = r"C:\Downloads".into();
    prefs.card = true;
    prefs.motion = false;
    app.set_prefs(prefs.clone());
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
    app.invoke_cancel();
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
            seeds: ["12", "—", "—", "—", "—", "0", "0", "—"][i].into(),
            peers: ["32", "—", "—", "—", "—", "9", "5", "—"][i].into(),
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
    prefs.brand = 1;
    app.set_prefs(prefs.clone());
    capture(&app, "sparsis")?;
    click(&app, 65., 41.);
    assert_eq!(app.get_modal(), 7);
    capture(&app, "brands")?;
    click(&app, 810., 431.);
    assert!(matches!(rx.try_recv(), Ok(Command::Brand(2))));
    app.invoke_cancel();
    prefs.brand = 2;
    app.set_prefs(prefs.clone());
    capture(&app, "shardis")?;
    right(&app, 353., 198.);
    assert_eq!(app.get_menu(), 1);
    assert_eq!(app.get_current().key.as_str(), "1");
    assert!(matches!(rx.try_recv(),Ok(Command::Select(k)) if k=="1"));
    capture(&app, "menu")?;
    click(&app, 460., 506.);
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
    app.set_lines(view::model(vec![Line {
        name: "Ubuntu 24.04.2 LTS.iso".into(),
        value: "4,0 ГБ из 5,9 ГБ".into(),
        file: true,
        selected: true,
        path: r"C:\Downloads\ubuntu.iso".into(),
    }]));
    app.set_tab(1);
    capture(&app, "files")?;
    right(&app, 329., 624.);
    assert_eq!(app.get_menu(), 2);
    capture(&app, "files-menu")?;
    assert!(!delete_shortcut(&app, ModifiersState::empty()));
    app.set_menu(0);
    app.set_tab(0);
    click(&app, 419., 42.);
    assert!(matches!(rx.try_recv(),Ok(Command::Queue(Input::Stop(key))) if key=="0"));
    click(&app, 1180., 38.);
    assert_eq!(app.get_modal(), 4);
    assert_eq!(app.get_draft().limit, 1);
    capture(&app, "settings")?;
    app.invoke_cancel();
    prefs.brand = 1;
    prefs.theme = 2;
    app.set_prefs(prefs);
    app.window().set_size(LogicalSize::new(982., 650.));
    capture(&app, "dark")?;
    prefs = app.get_prefs();
    prefs.brand = 2;
    app.set_prefs(prefs);
    capture(&app, "shardis-dark")?;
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
    capture(&app, "choose")?;
    app.invoke_action("confirm".into());
    assert!(matches!(rx.try_recv(),Ok(Command::Confirm(_,ids)) if ids==vec![2]));
    app.set_pending_action(false);
    app.set_modal(8);
    app.invoke_action("overwrite".into());
    app.invoke_action("overwrite".into());
    assert!(matches!(rx.try_recv(), Ok(Command::Overwrite)));
    assert!(rx.try_recv().is_err());
    app.hide()?;
    Ok(())
}

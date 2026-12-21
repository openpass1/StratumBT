#![cfg_attr(windows, windows_subsystem = "windows")]

mod launch;
mod locks;
mod service;
mod view;

use anyhow::{Context, Result, ensure};
use shardis::{metainfo::Source, update};
use slint::{
    ComponentHandle, Model,
    winit_030::{
        EventResult, WinitWindowAccessor,
        winit::{
            event::{ElementState, WindowEvent},
            keyboard::{Key, ModifiersState, NamedKey},
        },
    },
};
use stratum_core::{Direction, Input, UpdateChannel};

use service::{Command, Sender};

slint::include_modules!();

fn selection(app: &App) {
    let choices = app.get_choices();
    app.set_selection(
        format!(
            "Выбрано файлов   {} из {}",
            choices.iter().filter(|c| c.checked).count(),
            choices.row_count()
        )
        .into(),
    );
}

fn inspect(app: &App, tx: &Sender, source: Source) {
    app.set_error_message("".into());
    app.set_modal(2);
    let request = app.get_preview_request().wrapping_add(1);
    app.set_preview_request(request);
    let _ = tx.send(Command::Inspect(source, request));
}

fn show_in_explorer(path: &str, select: bool) -> Result<()> {
    let path = std::path::Path::new(path);
    ensure!(path.is_absolute(), "Папка не указана");
    ensure!(
        if select {
            path.is_file()
        } else {
            path.is_dir()
        },
        "Файл или папка недоступны"
    );
    let mut command = std::process::Command::new("explorer.exe");
    if select {
        command.arg("/select,");
    }
    command
        .arg(path)
        .spawn()
        .context("Не удалось открыть Проводник")?;
    Ok(())
}

fn menu_action(tx: &Sender, name: &str, row: Row, file: Line) -> Result<()> {
    let key = row.key.to_string();
    let input = match name {
        "resume" => Input::Resume(key),
        "stop" => Input::Stop(key),
        "up" => Input::Move(key, Direction::Up),
        "down" => Input::Move(key, Direction::Down),
        "verify" | "repair" | "repair-file" => {
            let cmd = if name == "verify" {
                Command::Verify(key)
            } else {
                Command::Repair(key, (name == "repair-file").then_some(file.id as u32))
            };
            let _ = tx.send(cmd);
            return Ok(());
        }
        "folder" => return show_in_explorer(&row.path, false),
        "reveal" => return show_in_explorer(&file.path, true),
        "magnet" | "file-path" | "file-name" => {
            let value = match name {
                "magnet" => row.magnet,
                "file-path" => file.path,
                _ => file.name.rsplit('/').next().unwrap_or_default().into(),
            };
            ensure!(!value.is_empty(), "Нет данных для копирования");
            arboard::Clipboard::new()?.set_text(value.to_string())?;
            return Ok(());
        }
        "files" => {
            let _ = tx.send(Command::Select(key));
            let _ = tx.send(Command::Tab(1));
            return Ok(());
        }
        _ => return Ok(()),
    };
    let _ = tx.send(Command::Queue(input));
    Ok(())
}

fn delete_shortcut(app: &App, modifiers: ModifiersState) -> bool {
    if app.get_modal() != 0
        || app.get_pending_action()
        || modifiers
            .intersects(ModifiersState::CONTROL | ModifiersState::ALT | ModifiersState::SUPER)
    {
        return false;
    }
    let row = if app.get_menu() == 1 {
        app.get_menu_row()
    } else {
        app.get_current()
    };
    if row.key.is_empty() || app.get_menu() > 1 {
        return false;
    }
    app.invoke_request_remove(row, modifiers.shift_key());
    true
}

fn action(app: &App, tx: &Sender, name: &str) {
    app.set_error_message("".into());
    let key = app.get_current().key.to_string();
    let cmd = match name {
        "verify" => Command::Verify(key),
        "resume" => Command::Queue(Input::Resume(key)),
        "stop" => Command::Queue(Input::Stop(key)),
        "up" => Command::Queue(Input::Move(key, Direction::Up)),
        "down" => Command::Queue(Input::Move(key, Direction::Down)),
        "remove" => {
            if app.get_pending_action() || app.get_modal() != 6 {
                return;
            }
            app.set_pending_action(true);
            Command::Remove(app.get_remove_row().key.to_string(), app.get_with_files())
        }
        "decline" => Command::Decline,
        "overwrite" => {
            if app.get_pending_action() || app.get_modal() != 8 {
                return;
            }
            app.set_pending_action(true);
            Command::Overwrite
        }
        "locks" if app.get_modal() == 9 => {
            let request = app.get_lock_request().wrapping_add(1);
            app.set_lock_request(request);
            app.set_scanning(true);
            app.set_lock_users(view::model(vec![]));
            Command::Locks(app.get_lock_path().as_str().into(), request)
        }
        "card" => Command::Card,
        "file" => {
            if let Some(path) = rfd::FileDialog::new()
                .add_filter("BitTorrent", &["torrent"])
                .pick_file()
            {
                inspect(app, tx, Source::File(path));
            }
            return;
        }
        "magnet" => return inspect(app, tx, Source::Magnet(app.get_magnet().trim().to_owned())),
        "folder" => {
            let initial = if app.get_modal() == 4 {
                app.get_draft().folder
            } else {
                app.get_folder()
            };
            if let Some(path) = rfd::FileDialog::new()
                .set_directory(initial.as_str())
                .pick_folder()
            {
                let folder = path.to_string_lossy().as_ref().into();
                if app.get_modal() == 4 {
                    let mut p = app.get_draft();
                    p.folder = folder;
                    app.set_draft(p);
                } else {
                    app.set_folder(folder);
                }
            }
            return;
        }
        "all" | "none" => {
            let model = app.get_choices();
            for (i, mut choice) in model.iter().enumerate() {
                choice.checked = name == "all";
                model.set_row_data(i, choice);
            }
            selection(app);
            return;
        }
        "confirm" => {
            if app.get_pending_action() || app.get_modal() != 3 {
                return;
            }
            app.set_pending_action(true);
            Command::Confirm(
                app.get_folder().as_str().into(),
                app.get_choices()
                    .iter()
                    .filter(|f| f.checked)
                    .map(|f| f.id as u32)
                    .collect(),
                app.get_subfolder(),
            )
        }
        "cancel" => Command::Cancel,
        "auto" => Command::Auto,
        "stable" => Command::Channel(UpdateChannel::Stable),
        "preview" => Command::Channel(UpdateChannel::PreRelease),
        "check" => Command::Check,
        "install" => Command::Install,
        _ => return,
    };
    let _ = tx.send(cmd);
}

fn bind(app: &App, tx: Sender) {
    app.on_graph(view::graph);
    app.set_version(update::VERSION.into());
    app.set_libtorrent_version(shardis_libtorrent::version().into());
    app.set_licenses(include_str!("../../../THIRD_PARTY.txt").into());
    app.set_max_upload_mbps(stratum_core::UploadLimit::MAX_MBPS as i32);
    app.set_update_text("Нажмите «Проверить», чтобы найти новую версию.".into());
    app.set_counts(view::model(vec![0; 6]));
    app.set_columns(view::model(stratum_core::DEFAULT_COLUMNS.to_vec()));
    let send = tx.clone();
    app.on_sort(move |i| {
        let _ = send.send(Command::Sort(i));
    });
    let send = tx.clone();
    app.on_reorder(move |key, target| {
        let _ = send.send(Command::Queue(Input::Reorder {
            key: key.to_string(),
            target: target.to_string(),
        }));
    });
    let send = tx.clone();
    app.on_column(move |i| {
        let _ = send.send(Command::Column(i));
    });
    let weak = app.as_weak();
    let send = tx.clone();
    app.on_row_action(move |name, row, file| {
        if let Some(app) = weak.upgrade() {
            app.set_error_message("".into());
            if let Err(e) = menu_action(&send, &name, row, file) {
                app.set_error_message(format!("{e:#}").into());
            }
        }
    });
    let weak = app.as_weak();
    app.on_toggle_file(move |idx, value| {
        if let Some(app) = weak.upgrade() {
            let model = app.get_choices();
            if let Some(mut item) = model.row_data(idx as usize) {
                item.checked = value;
                model.set_row_data(idx as usize, item);
                selection(&app);
            }
        }
    });
    let send = tx.clone();
    app.on_set_limit(move |n| {
        let _ = send.send(Command::Limit(n));
    });
    let send = tx.clone();
    app.on_set_filter(move |n| {
        let _ = send.send(Command::Filter(n));
    });
    let send = tx.clone();
    app.on_set_tab(move |n| {
        let _ = send.send(Command::Tab(n));
    });
    let send = tx.clone();
    app.on_save(move |p| {
        let _ = send.send(Command::Save(p));
    });
    let send = tx.clone();
    app.on_select(move |key| {
        let _ = send.send(Command::Select(key.to_string()));
    });
    let weak = app.as_weak();
    let send = tx.clone();
    app.on_action(move |name| {
        if let Some(app) = weak.upgrade() {
            action(&app, &send, &name);
        }
    });
    let weak = app.as_weak();
    let mut modifiers = ModifiersState::empty();
    app.window().on_winit_window_event(move |_, event| {
        let Some(app) = weak.upgrade() else {
            return EventResult::Propagate;
        };
        match event {
            WindowEvent::DroppedFile(path) if app.get_modal() == 0 => {
                app.set_menu(0);
                if path
                    .extension()
                    .is_some_and(|s| s.eq_ignore_ascii_case("torrent"))
                {
                    inspect(&app, &tx, Source::File(path.clone()));
                } else {
                    app.set_error_message("Перетащите файл .torrent".into());
                }
            }
            WindowEvent::ModifiersChanged(m) => modifiers = m.state(),
            WindowEvent::Focused(false) => {
                modifiers = ModifiersState::empty();
                app.set_menu(0);
            }
            WindowEvent::KeyboardInput { event, .. }
                if event.state == ElementState::Pressed && !event.repeat =>
            {
                match &event.logical_key {
                    Key::Named(NamedKey::Escape) if app.get_menu() != 0 => app.set_menu(0),
                    Key::Named(NamedKey::Escape) if app.get_modal() != 0 => app.invoke_cancel(),
                    Key::Named(NamedKey::Delete) if delete_shortcut(&app, modifiers) => (),
                    Key::Character(c)
                        if modifiers.control_key()
                            && app.get_modal() == 0
                            && app.get_menu() == 0
                            && c.eq_ignore_ascii_case("v") =>
                    {
                        if let Ok(url) = arboard::Clipboard::new().and_then(|mut c| c.get_text())
                            && url.trim().starts_with("magnet:?")
                        {
                            app.set_magnet(url.trim().into());
                            app.set_modal(1);
                        }
                    }
                    Key::Character(c)
                        if modifiers.control_key()
                            && app.get_modal() == 0
                            && app.get_menu() == 0
                            && c.eq_ignore_ascii_case("o") =>
                    {
                        action(&app, &tx, "file")
                    }
                    _ => return EventResult::Propagate,
                }
                return EventResult::PreventDefault;
            }
            _ => (),
        }
        EventResult::Propagate
    });
}

fn restore(app: &App) {
    let _ = app.show();
    app.window().with_winit_window(|w| {
        w.set_minimized(false);
        w.focus_window();
    });
}

fn bind_documents(app: &App, tx: Sender) {
    use std::{cell::RefCell, collections::VecDeque, rc::Rc};
    let waiting = Rc::new(RefCell::new(VecDeque::<std::path::PathBuf>::new()));
    let documents = waiting.clone();
    let weak = app.as_weak();
    app.on_open_document(move |path| {
        let Some(app) = weak.upgrade() else {
            return false;
        };
        if app.get_updating() {
            return false;
        }
        restore(&app);
        if !path.is_empty() {
            let mut queue = documents.borrow_mut();
            if queue.len() >= 64 {
                return false;
            }
            queue.push_back(path.as_str().into());
            app.set_waiting_documents(true);
        }
        true
    });
    let weak = app.as_weak();
    app.on_next_document(move || {
        let Some(app) = weak.upgrade() else { return };
        if app.get_modal() != 0 || app.get_pending_action() || app.get_updating() {
            return;
        }
        let path = waiting.borrow_mut().pop_front();
        app.set_waiting_documents(!waiting.borrow().is_empty());
        if let Some(path) = path {
            app.set_menu(0);
            inspect(&app, &tx, Source::File(path));
        }
    });
}

#[cfg(windows)]
mod tray {
    use super::*;
    slint::slint! {
        #[edition = "1.19"]
        export component Tray inherits SystemTrayIcon {
            icon: @image-url("../ui/icons/shardis.svg");
            tooltip: "Shardis";
            callback restore();
            callback quit();
            clicked => { root.restore(); }
            Menu {
                MenuItem { title: "Открыть Shardis"; activated => { root.restore(); } }
                MenuItem { title: "Выход"; activated => { root.quit(); } }
            }
        }
    }
    pub fn setup(app: &App) -> Result<Tray> {
        let tray = Tray::new()?;
        let weak = app.as_weak();
        tray.on_restore(move || {
            if let Some(app) = weak.upgrade() {
                restore(&app);
            }
        });
        tray.on_quit(|| {
            let _ = slint::quit_event_loop();
        });
        let weak = app.as_weak();
        app.window().on_close_requested(move || {
            if weak
                .upgrade()
                .is_none_or(|app| !app.get_prefs().tray || app.get_updating())
            {
                let _ = slint::quit_event_loop();
            }
            slint::CloseRequestResponse::HideWindow
        });
        Ok(tray)
    }
}

fn profile_dir(base: &std::path::Path) -> std::path::PathBuf {
    // Older entries have absolute paths to cached metadata. Use the same
    // profile and single-instance lock when upgrading an existing queue.
    let old = base.join("StratumBiT");
    if old.join("queue.sqlite").is_file() {
        old
    } else {
        base.join("Shardis")
    }
}

fn run() -> Result<()> {
    let document = launch::argument(std::env::args_os().skip(1))?;
    let profile = profile_dir(&dirs::data_local_dir().context("Нет папки профиля")?);
    std::fs::create_dir_all(&profile)?;
    let guard = std::fs::File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(profile.join("session.lock"))?;
    if let Err(e) = fs2::FileExt::try_lock_exclusive(&guard) {
        #[cfg(windows)]
        if e.raw_os_error() == fs2::lock_contended_error().raw_os_error() {
            return launch::pipe::forward(&profile, document.as_deref());
        }
        return Err(e).context("Не удалось заблокировать профиль. Проверьте значок Shardis в трее");
    }
    let app = App::new()?;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    bind(&app, tx.clone());
    bind_documents(&app, tx.clone());
    #[cfg(windows)]
    let _tray = tray::setup(&app)?;
    app.show()?;
    if let Some(path) = document {
        inspect(&app, &tx, Source::File(path));
    }
    let ui = app.as_weak();
    let worker = std::thread::spawn(move || {
        let result = tokio::runtime::Runtime::new()
            .map_err(anyhow::Error::from)
            .and_then(|rt| rt.block_on(service::start(profile, ui.clone(), rx)));
        if result.is_err() {
            let _ = ui.upgrade_in_event_loop(|_| {
                let _ = slint::quit_event_loop();
            });
        }
        result
    });
    let event_loop = slint::run_event_loop();
    let _ = tx.send(Command::Quit);
    let update = worker
        .join()
        .map_err(|_| anyhow::anyhow!("Поток загрузок завершился с ошибкой"))??;
    event_loop?;
    drop(guard);
    if let Some(path) = update {
        update::install(path)?;
    }
    Ok(())
}

fn main() {
    if let Err(e) = run() {
        let _ = rfd::MessageDialog::new()
            .set_title("Shardis")
            .set_level(rfd::MessageLevel::Error)
            .set_description(format!("{e:#}"))
            .show();
    }
}

#[cfg(test)]
mod ui_tests;

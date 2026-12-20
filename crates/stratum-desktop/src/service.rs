use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result, ensure};
use librqbit::{DhtSessionConfig, ListenerOptions, Session, SessionOptions};
use shardis::{
    engine::Engine,
    files::Plan,
    metainfo::{self, Preview, Source},
    update::{self, Update},
};
use slint::Weak;
use stratum_core::{Input, Queue, UpdateChannel};
use tokio::{
    sync::mpsc::{UnboundedReceiver, UnboundedSender},
    task::JoinSet,
};

use crate::{
    App, Choice, Options,
    view::{self, View},
};

pub type Sender = UnboundedSender<Command>;
pub type Exit = Result<Option<update::Package>>;

pub enum Command {
    Queue(Input),
    Limit(i32),
    Save(Options),
    Card,
    Select(String),
    Tab(i32),
    Filter(i32),
    Inspect(Source),
    Cancel,
    Confirm(PathBuf, Vec<u32>, bool),
    Sort(i32),
    Verify(String),
    Repair(String, Option<u32>),
    Overwrite,
    Decline,
    Remove(String, bool),
    Column(i32),
    Locks(PathBuf, i32),
    Channel(UpdateChannel),
    Auto,
    Check,
    Install,
    Quit,
}

struct Worker {
    engine: Engine,
    ui: Weak<App>,
    view: View,
    pending: Option<Preview>,
    replacement: Option<Plan>,
    previews: JoinSet<Result<Preview>>,
    checks: JoinSet<Result<Option<Update>>>,
    update: Option<Update>,
    downloads: JoinSet<Result<update::Package>>,
}

fn error(ui: &Weak<App>, err: anyhow::Error) {
    let _ = ui.upgrade_in_event_loop(move |app| app.set_error_message(format!("{err:#}").into()));
}

impl Worker {
    fn check(&mut self) {
        let channel = self.engine.queue.settings().update_channel;
        self.checks = JoinSet::new();
        self.update = None;
        let _ = self.ui.upgrade_in_event_loop(|app| {
            app.set_update_text("Проверяем выпуски на GitHub…".into());
            app.set_checking(true);
            app.set_update_ready(false);
        });
        self.checks.spawn(update::check(channel));
    }

    fn checked(&mut self, result: Result<Option<Update>>) {
        let text = match result {
            Ok(Some(update)) => {
                let channel = if update.preview {
                    "Pre-release"
                } else {
                    "Stable"
                };
                let message = format!(
                    "Доступна версия {} · {channel}\nПосле проверки SHA-256 клиент перезапустится и восстановит очередь.",
                    update.version
                );
                self.update = Some(update);
                message
            }
            Ok(None) => "Новых сборок для этого канала нет.".to_owned(),
            Err(e) => format!("Не удалось проверить обновления. {e}"),
        };
        let ready = self.update.is_some();
        let _ = self.ui.upgrade_in_event_loop(move |app| {
            app.set_update_text(text.into());
            app.set_update_ready(ready);
            app.set_checking(false);
        });
    }

    fn preview(&mut self, result: Result<Preview>) {
        match result {
            Ok(p) => {
                let title = p.meta.name.clone();
                let rows: Vec<_> = p
                    .meta
                    .files
                    .iter()
                    .map(|f| Choice {
                        id: f.id as i32,
                        name: f.name.as_str().into(),
                        size: view::bytes(f.size).into(),
                        checked: p.selected.binary_search(&f.id).is_ok(),
                    })
                    .collect();
                let subfolder = self
                    .engine
                    .queue
                    .settings()
                    .create_subfolder
                    .unwrap_or(p.meta.multi);
                let name = p.meta.folder_name();
                self.pending = Some(p);
                let _ = self.ui.upgrade_in_event_loop(move |app| {
                    if app.get_modal() != 2 {
                        return;
                    }
                    app.set_incoming(title.into());
                    app.set_choices(view::model(rows));
                    crate::selection(&app);
                    app.set_folder(app.get_prefs().folder);
                    app.set_subfolder(subfolder);
                    app.set_subfolder_name(name.into());
                    app.set_modal(3);
                });
            }
            Err(e) => {
                let _ = self.ui.upgrade_in_event_loop(|app| {
                    if app.get_modal() == 2 {
                        app.set_modal(1)
                    }
                });
                error(&self.ui, e);
            }
        }
    }

    async fn finish_add(&mut self, plan: Plan) -> Result<()> {
        let preview = self.pending.as_ref().context("Снова откройте торрент")?;
        self.engine.commit(preview, plan).await?;
        self.view.key = preview.meta.key.clone();
        self.view.filter = 0;
        self.pending = None;
        self.replacement = None;
        Ok(())
    }

    async fn command(&mut self, cmd: Command) -> Result<()> {
        let mut settings = self.engine.queue.settings().clone();
        let mut save = false;
        let mut close = false;
        let mut recheck = false;
        match cmd {
            Command::Quit => unreachable!(),
            Command::Remove(key, files) => {
                self.engine.remove(key, files).await?;
                close = true;
            }
            Command::Locks(path, request) => {
                let ui = self.ui.clone();
                tokio::task::spawn_blocking(move || {
                    let names = match crate::locks::users(&path) {
                        Ok(owners) if owners.is_empty() => {
                            vec!["Windows не сообщила об открытых приложениях.".to_string()]
                        }
                        Ok(owners) => owners,
                        Err(e) => vec![format!("Проверка не удалась. {e:#}")],
                    };
                    let _ = ui.upgrade_in_event_loop(move |app| {
                        if app.get_modal() == 9 && app.get_lock_request() == request {
                            app.set_lock_users(view::model(
                                names.into_iter().map(Into::into).collect(),
                            ));
                            app.set_scanning(false);
                        }
                    });
                });
            }
            Command::Sort(index) => self.view.sort(index),
            Command::Verify(key) => {
                self.engine.verify(key).await?;
            }
            Command::Repair(key, file) => {
                self.engine.repair(key, file).await?;
            }
            Command::Column(index) => {
                if index == -1 {
                    settings.columns = stratum_core::DEFAULT_COLUMNS;
                } else if let Some(flag) = settings.columns.get_mut(index as usize) {
                    *flag = !*flag;
                }
                save = true;
            }
            Command::Queue(input) => {
                self.engine.apply(input).await?;
            }
            Command::Select(key) => self.view.key = key,
            Command::Tab(n) => self.view.tab = n,
            Command::Filter(n) => self.view.filter = n,
            Command::Limit(n) => {
                settings.max_downloads = std::num::NonZeroU32::new(n as u32);
                save = true;
            }
            Command::Card => {
                settings.show_card = !settings.show_card;
                save = true;
            }
            Command::Save(p) => {
                let mut draft = view::settings(p)?;
                draft.update_channel = settings.update_channel;
                draft.check_updates = settings.check_updates;
                draft.columns = settings.columns;
                draft.create_subfolder = settings.create_subfolder;
                settings = draft;
                save = true;
                close = true;
            }
            Command::Inspect(source) => {
                self.replacement = None;
                self.pending = None;
                self.previews = JoinSet::new();
                self.previews.spawn(metainfo::inspect(
                    self.engine.session.clone(),
                    source,
                    vec![],
                ));
            }
            Command::Cancel => {
                self.replacement = None;
                self.pending = None;
                self.previews = JoinSet::new();
            }
            Command::Decline => self.replacement = None,
            Command::Confirm(folder, files, subfolder) => {
                let preview = self.pending.as_ref().context("Снова откройте торрент")?;
                let plan = self.engine.plan(preview, &folder, files, subfolder)?;
                let conflicts = plan.conflicts(&preview.meta);
                if conflicts.is_empty() {
                    self.finish_add(plan).await?;
                    close = true;
                } else {
                    let root = plan.folder().to_owned();
                    self.replacement = Some(plan);
                    let _ = self.ui.upgrade_in_event_loop(move |app| {
                        if app.get_modal() == 3 {
                            app.set_pending_action(false);
                            app.set_conflict_root(root.into());
                            app.set_conflicts(view::model(
                                conflicts.into_iter().map(Into::into).collect(),
                            ));
                            app.set_modal(8);
                        }
                    });
                }
            }
            Command::Overwrite => {
                let plan = self.replacement.take().context("Повторите выбор папки")?;
                if let Err(e) = self.finish_add(plan).await {
                    let _ = self.ui.upgrade_in_event_loop(|app| app.set_modal(3));
                    return Err(e);
                }
                close = true;
            }
            Command::Auto => {
                settings.check_updates = !settings.check_updates;
                save = true;
            }
            Command::Channel(channel) => {
                ensure!(self.downloads.is_empty(), "Уже идёт установка");
                settings.update_channel = channel;
                save = true;
                recheck = true;
            }
            Command::Check => {
                if self.downloads.is_empty() {
                    self.check();
                }
            }
            Command::Install => {
                let update = self
                    .update
                    .clone()
                    .context("Сначала проверьте обновления")?;
                ensure!(self.downloads.is_empty(), "Загрузка уже запущена");
                ensure!(
                    !update.preview || settings.update_channel == UpdateChannel::PreRelease,
                    "Канал изменён"
                );
                let ui = self.ui.clone();
                let _ = ui.upgrade_in_event_loop(|app| {
                    app.set_updating(true);
                    app.set_update_progress(0.);
                    app.set_update_text("Скачиваем и проверяем файл обновления…".into());
                });
                self.downloads.spawn(async move {
                    update
                        .download(|percent| {
                            let _ = ui.upgrade_in_event_loop(move |app| {
                                app.set_update_progress(percent as f32 / 100.)
                            });
                        })
                        .await
                });
            }
        }
        if save {
            self.engine.apply(Input::Configure(settings)).await?;
        }
        if recheck {
            self.check();
        }
        if close {
            let _ = self.ui.upgrade_in_event_loop(|app| {
                app.set_pending_action(false);
                app.set_magnet("".into());
                app.set_modal(0);
                app.set_error_message("".into());
            });
        }
        Ok(())
    }

    async fn run(&mut self, mut rx: UnboundedReceiver<Command>) -> Exit {
        self.engine.tick().await?;
        if self.engine.queue.settings().check_updates {
            self.check();
        }
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let mut sample = false;
            let result = tokio::select! {
                cmd=rx.recv()=>match cmd {
                    None|Some(Command::Quit)=>return Ok(None),
                    Some(cmd)=>self.command(cmd).await
                },
                _=timer.tick()=>{sample=true; self.engine.tick().await},
                Some(p)=self.previews.join_next(), if !self.previews.is_empty()=>{self.preview(p?);continue},
                Some(c)=self.checks.join_next(), if !self.checks.is_empty()=>{self.checked(c?);continue},
                Some(d)=self.downloads.join_next(), if !self.downloads.is_empty()=>match d? {
                    Ok(file)=>{
                        let _=self.ui.upgrade_in_event_loop(|app|{
                            app.set_update_text("Сохраняем очередь и перезапускаем клиент…".into());
                            let _=slint::quit_event_loop();
                        });
                        return Ok(Some(file))
                    }
                    Err(e)=>{
                        let _=self.ui.upgrade_in_event_loop(|app|{
                            app.set_updating(false);app.set_update_text("Обновление не установлено. Можно повторить попытку.".into());
                        });
                        Err(e)
                    }
                }
            };
            if let Err(e) = result {
                let _ = self
                    .ui
                    .upgrade_in_event_loop(|app| app.set_pending_action(false));
                error(&self.ui, e);
            }
            self.view.render(&self.engine, &self.ui, sample);
        }
    }
}

pub async fn start(profile: PathBuf, ui: Weak<App>, rx: UnboundedReceiver<Command>) -> Exit {
    let queue = Queue::open(profile.join("queue.sqlite"))?;
    let options = SessionOptions {
        listen: Some(ListenerOptions::default()),
        dht: Some(DhtSessionConfig {
            persistence: None,
            ..Default::default()
        }),
        client_name_and_version: Some(format!("Shardis {}", update::VERSION)),
        ..Default::default()
    };
    let session = Session::new_with_opts(profile.clone(), options).await?;
    let mut engine = Engine::new(queue, session.clone(), profile.join("torrents"));
    if engine.queue.settings().default_directory.is_none() {
        let folder = dirs::download_dir()
            .or_else(|| dirs::home_dir().map(|dir| dir.join("Downloads")))
            .context("Не удалось определить папку загрузок")?;
        std::fs::create_dir_all(&folder)?;
        let mut s = engine.queue.settings().clone();
        s.default_directory = Some(folder.to_string_lossy().into_owned());
        engine.apply(Input::Configure(s)).await?;
    }
    let mut worker = Worker {
        engine,
        ui,
        view: View::default(),
        pending: None,
        replacement: None,
        previews: JoinSet::new(),
        checks: JoinSet::new(),
        update: None,
        downloads: JoinSet::new(),
    };
    let result = worker.run(rx).await;
    session.stop().await;
    result
}

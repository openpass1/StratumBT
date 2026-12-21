//! Run this test alone in a fresh libtest process on an interactive desktop.
use slint::{ComponentHandle, Timer, TimerMode, winit_030::WinitWindowAccessor};
use std::{
    cell::RefCell,
    rc::Rc,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

slint::slint! {
    #[edition = "1.19"]
    export component Probe inherits Window {
        title: "Shardis · Проверка лимитов";
        preferred-width: 320px;
        preferred-height: 80px;
        Text { text: "Дождитесь окончания замера"; }
    }
}

#[test]
#[ignore = "requires a Windows desktop and a dedicated test process"]
fn measure_minimized_live_limits() {
    #[derive(Default)]
    struct Run {
        job: Option<JoinHandle<()>>,
        samples: usize,
        finished: bool,
    }
    slint::BackendSelector::new()
        .backend_name("winit".into())
        .renderer_name("software".into())
        .with_winit_window_attributes_hook(|attrs| attrs.with_active(false))
        .select()
        .unwrap();
    let app = Probe::new().unwrap();
    app.show().unwrap();
    // The HWND may not exist until the event loop starts.
    let mut requested = false;
    let weak = app.as_weak();
    let state = Rc::new(RefCell::new(Run::default()));
    let shared = state.clone();
    let started = Instant::now();
    let timer = Timer::default();
    timer.start(TimerMode::Repeated, Duration::from_millis(250), move || {
        // winit queries IsIconic on Windows. A hidden or missing HWND does not count.
        let minimized = weak.upgrade().and_then(|app| {
            app.window().with_winit_window(|w| {
                if !requested {
                    requested = true;
                    w.set_minimized(true);
                    return false;
                }
                w.is_minimized() == Some(true) && w.is_visible() == Some(true)
            })
        });
        let mut run = shared.borrow_mut();
        if minimized != Some(true) {
            if run.job.is_some() || started.elapsed() >= Duration::from_secs(10) {
                let _ = slint::quit_event_loop();
            }
            return;
        }
        run.samples += 1;
        if let Some(job) = &run.job {
            if job.is_finished() {
                run.finished = true;
                let _ = slint::quit_event_loop();
            }
        } else {
            run.job = Some(thread::spawn(super::measure_live_limits));
        }
    });
    slint::run_event_loop().unwrap();
    timer.stop();
    app.hide().unwrap();
    let mut run = state.borrow_mut();
    let job = run
        .job
        .take()
        .expect("Windows did not confirm minimization");
    job.join().unwrap();
    assert!(run.finished, "window restored or closed during measurement");
    println!("confirmed minimized samples={}", run.samples);
}

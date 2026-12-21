//! Cooperative cancellation for blocking discovery callers.
use std::{
    io,
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::Duration,
};

pub(crate) const POLL: Duration = Duration::from_millis(80);

pub(crate) fn check(stop: &AtomicBool) -> io::Result<()> {
    if stop.load(Ordering::Acquire) {
        return Err(io::ErrorKind::Interrupted.into());
    }
    Ok(())
}

// The caller may already be inside Tokio. Poll sockets on an isolated
// current-thread runtime and drop the pending future on cancellation.
// Join the worker before giving control or borrowed state back to the caller.
pub(crate) fn run<T: Send>(
    stop: &AtomicBool,
    operation: impl Future<Output = io::Result<T>> + Send,
) -> io::Result<T> {
    check(stop)?;
    thread::scope(|scope| {
        thread::Builder::new()
            .spawn_scoped(scope, move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(async {
                    check(stop)?;
                    let cancelled = async {
                        loop {
                            tokio::time::sleep(POLL).await;
                            check(stop)?;
                        }
                    };
                    tokio::select! {
                        result = operation => result,
                        result = cancelled => result,
                    }
                })
            })?
            .join()
            .map_err(|_| io::Error::other("discovery worker stopped"))?
    })
}

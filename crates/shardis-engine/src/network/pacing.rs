//! Per-session turns for a shared, dynamically configurable request budget.
//! The coordinator never sleeps on the OS thread that drives its sockets.
use std::{future::Future, pin::Pin, sync::Arc, time::Instant};

use tokio::sync::{Mutex, OwnedMutexGuard};

mod timer;
use super::Monitor;
use timer::{Clock, Deadline};

/// Share one queue among the downloads that draw from one rate limit.
/// An application still checks and charges its budget in try_reserve_request.
#[derive(Default)]
pub struct RequestQueue(Arc<Mutex<Clock>>);

type Acquisition = Pin<Box<dyn Future<Output = OwnedMutexGuard<Clock>> + Send>>;

/// One turn per peer group, independent of its number of open connections.
/// Dropping either the acquisition or the guard hands off to the next job.
#[derive(Default)]
pub(crate) enum Turn {
    #[default]
    Idle,
    Queued(Acquisition),
    Head {
        clock: OwnedMutexGuard<Clock>,
        deadline: Deadline,
    },
}

impl Turn {
    pub(crate) fn waiting(&self) -> bool {
        !matches!(self, Self::Idle)
    }

    /// A housekeeping tick alone cannot change picker demand. Still
    /// notice a rate change, even if no network message has arrived.
    pub(crate) fn retry_on_tick(&self, monitor: &dyn Monitor) -> bool {
        match self {
            Self::Idle => true,
            Self::Queued(_) => monitor.request_schedule().is_none(),
            Self::Head { deadline, .. } => monitor
                .request_schedule()
                .is_none_or(|(_, current)| current != deadline.at || current <= Instant::now()),
        }
    }

    /// Only ask for a turn with a sendable block and a free command slot.
    pub(crate) fn reserve(&mut self, monitor: &dyn Monitor, len: u32) -> bool {
        let Some((queue, deadline)) = monitor.request_schedule() else {
            *self = Self::Idle;
            return monitor.try_reserve_request(len);
        };
        match self {
            Self::Idle => match queue.0.clone().try_lock_owned() {
                Ok(guard) => {
                    *self = Self::Head {
                        clock: guard,
                        deadline: Deadline::new(deadline),
                    }
                }
                Err(_) => {
                    *self = Self::Queued(Box::pin(queue.0.clone().lock_owned()));
                    return false;
                }
            },
            Self::Queued(_) => return false,
            Self::Head {
                deadline: until, ..
            } => until.reset(deadline),
        }
        // The rate may change between observation and the atomic charge.
        if Instant::now() < deadline {
            return false;
        }
        if monitor.try_reserve_request(len) {
            *self = Self::Idle;
            return true;
        }
        // A refusal with no future deadline must not wake this coordinator
        // in a tight loop or hold up other tasks. Retry on the normal tick.
        if let Some((_, updated)) = monitor.request_schedule()
            && updated > Instant::now()
            && let Self::Head { deadline, .. } = self
        {
            deadline.reset(updated);
        } else {
            *self = Self::Idle;
        }
        false
    }

    pub(crate) async fn ready(&mut self) {
        match self {
            Self::Idle => std::future::pending().await,
            Self::Queued(acquiring) => {
                // Keep the same future across select cancellations. Recheck
                // the current rate and remaining demand before sending.
                let guard = acquiring.await;
                *self = Self::Head {
                    clock: guard,
                    deadline: Deadline::new(Instant::now()),
                };
            }
            Self::Head { clock, deadline } => deadline.wait(clock).await,
        }
    }
}

#[cfg(test)]
mod tests;

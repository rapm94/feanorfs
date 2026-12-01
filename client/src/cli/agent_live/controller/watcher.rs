//! Bounded filesystem-event burst draining (adaptive quiet / max debounce).

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;

use super::{ControllerCore, DEBOUNCE_MAX_WAIT, DEBOUNCE_QUIET_INTERVAL};

pub(super) async fn capture_event_burst(
    core: &mut ControllerCore,
    rx: &mut mpsc::Receiver<()>,
    overflow: &AtomicBool,
    first_consumed: bool,
) -> bool {
    let consumed = drain_event_burst(rx, DEBOUNCE_QUIET_INTERVAL, first_consumed).await;
    let dirty = consumed || overflow.swap(false, Ordering::AcqRel);
    if dirty && core.attention.is_none() {
        core.mark_local_dirty();
    }
    dirty
}

/// Drains until a full quiet period or the maximum burst deadline.
/// Returning at the cap still marks local work dirty; later events stay queued.
/// Returns whether at least one event was consumed, including the event that
/// selected the caller's branch.
pub async fn drain_event_burst(
    rx: &mut mpsc::Receiver<()>,
    delay: Duration,
    mut consumed: bool,
) -> bool {
    if !consumed {
        match rx.try_recv() {
            Ok(()) => consumed = true,
            Err(mpsc::error::TryRecvError::Empty | mpsc::error::TryRecvError::Disconnected) => {
                return false;
            }
        }
    }
    let deadline = tokio::time::Instant::now() + DEBOUNCE_MAX_WAIT;
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return consumed;
        }
        match tokio::time::timeout_at(deadline.min(now + delay), rx.recv()).await {
            Ok(Some(())) => consumed = true,
            Ok(None) | Err(_) => return consumed,
        }
    }
}

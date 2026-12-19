//! Monotonic deadline wait shared by bounded blocking operations.
use std::{
    sync::{Condvar, Mutex, MutexGuard},
    time::{Duration, Instant},
};

/// Wait until `ready` is true, the optional deadline expires, or the state is notified.
/// `None` waits without a timeout. A zero timeout still checks `ready` once.
pub fn wait_until<'a, T>(
    lock: &'a Mutex<T>,
    cv: &Condvar,
    timeout: Option<Duration>,
    mut ready: impl FnMut(&T) -> bool,
) -> MutexGuard<'a, T> {
    let deadline = timeout.map(|d| Instant::now() + d);
    let mut guard = lock.lock().unwrap();
    loop {
        if ready(&guard) {
            return guard;
        }
        let Some(deadline) = deadline else {
            guard = cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            continue;
        };
        let now = Instant::now();
        if now >= deadline {
            return guard;
        }
        guard = match cv.wait_timeout(guard, deadline - now) {
            Ok((guard, _)) => guard,
            Err(e) => e.into_inner().0,
        };
    }
}

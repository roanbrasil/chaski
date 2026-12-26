//! Optional bounded admission using observed publish service times.
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Debug)]
pub(crate) struct Window {
    pub(crate) limit: usize,
    max: usize,
    capacity: usize,
    slots: Arc<tokio::sync::Semaphore>,
    target: Duration,
    pub(crate) queue: Option<Arc<chaski_log::meta::batch::Feedback>>,
    active: usize,
    samples: u32,
    slow: u32,
    saturated: bool,
    pub(crate) refused: u64,
}

impl Window {
    pub(crate) fn new(max: usize, target: Duration) -> Self {
        Self {
            limit: max,
            max,
            capacity: max,
            slots: Arc::new(tokio::sync::Semaphore::new(max)),
            target,
            queue: None,
            active: 0,
            samples: 0,
            slow: 0,
            saturated: false,
            refused: 0,
        }
    }
    fn complete(&mut self, elapsed: Duration) {
        self.active -= 1;
        self.samples += 1;
        self.slow += u32::from(elapsed > self.target);
        if self.samples == 32 {
            if let Some(q) = &self.queue {
                self.slow = u32::try_from(q.take_misses()).unwrap_or(u32::MAX);
            }
            if self.slow >= 2 {
                self.limit = (self.limit / 2).max(self.max.div_ceil(2));
            } else if self.slow == 0 && self.saturated {
                self.limit = (self.limit + 1).min(self.max);
            }
            self.samples = 0;
            self.slow = 0;
            self.saturated = false;
        }
    }
}

/// Releases admission capacity once the publication is over, even if its caller left earlier.
#[derive(Debug, Default)]
pub struct Admission {
    pub(crate) fixed: Option<tokio::sync::OwnedSemaphorePermit>,
    pub(crate) adaptive: Option<(
        Arc<Mutex<Window>>,
        Instant,
        tokio::sync::OwnedSemaphorePermit,
    )>,
}
impl Drop for Admission {
    fn drop(&mut self) {
        if let Some((state, start, slot)) = self.adaptive.take() {
            let mut w = state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            w.complete(start.elapsed());
            if w.capacity > w.limit {
                slot.forget();
                w.capacity -= 1;
                let removed = w.slots.forget_permits(w.capacity - w.limit);
                w.capacity -= removed;
            } else if w.capacity < w.limit {
                w.slots.add_permits(w.limit - w.capacity);
                w.capacity = w.limit;
            }
        }
    }
}

// Only callers holding a hard-limit permit can wait in this FIFO.
pub(crate) async fn reserve(
    state: &Arc<Mutex<Window>>,
) -> Result<Admission, tokio::sync::TryAcquireError> {
    let slots = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .slots
        .clone();
    let permit = slots
        .acquire_owned()
        .await
        .map_err(|_| tokio::sync::TryAcquireError::Closed)?;
    let mut window = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    window.active += 1;
    window.saturated |= window.active >= window.limit;
    Ok(Admission {
        fixed: None,
        adaptive: Some((Arc::clone(state), Instant::now(), permit)),
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn cancelled_waiter_does_not_lose_capacity() {
        let state = Arc::new(Mutex::new(Window::new(2, Duration::from_secs(10))));
        let first = reserve(&state).await.unwrap();
        let second = reserve(&state).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(5), reserve(&state))
                .await
                .is_err()
        );
        drop(first);
        let next = tokio::time::timeout(Duration::from_secs(1), reserve(&state))
            .await
            .unwrap()
            .unwrap();
        drop((second, next));
        assert_eq!(state.lock().unwrap().slots.available_permits(), 2);
    }

    #[test]
    fn reduces_and_recovers_without_overshooting() {
        let mut w = Window::new(8, Duration::from_millis(5));
        for (i, expected) in [4, 4, 5, 6, 7, 8, 8].into_iter().enumerate() {
            let slow = i < 2;
            for _ in 0..32 {
                w.saturated = true;
                w.active += 1;
                w.complete(if slow {
                    Duration::from_millis(10)
                } else {
                    Duration::ZERO
                });
            }
            assert_eq!(w.limit, expected);
        }
    }
}

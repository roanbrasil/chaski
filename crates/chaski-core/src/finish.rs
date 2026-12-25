//! Work that goes on when its caller stops waiting for it.
//!
//! A server drops the request of a client that disconnects. An event that is on its way to the log
//! must still get its receipt, or a repeated request would store it twice.
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Events on their way to the log, in KiB. Beyond it publications wait, and a caller that leaves
/// while waiting takes its event along. Without it, a slow disk and impatient clients could fill
/// the memory with work that nobody waits for.
///
/// Room is given in order of arrival, so small events of other streams wait too while it is full.
const MAX_STARTED_KIB: u32 = 64 * 1024;

/// Bounds the memory of started publications.
#[derive(Debug)]
pub(crate) struct Started(Arc<Semaphore>);

impl Default for Started {
    fn default() -> Self {
        Self(Arc::new(Semaphore::new(MAX_STARTED_KIB as usize)))
    }
}

impl Started {
    /// Waits for room for `bytes`. A larger event waits until it is alone.
    pub(crate) async fn room(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        // One more for the bookkeeping, which matters for many small events.
        let kib = u32::try_from(bytes / 1024 + 1).unwrap_or(u32::MAX);
        // This semaphore is never closed.
        Arc::clone(&self.0)
            .acquire_many_owned(kib.min(MAX_STARTED_KIB))
            .await
            .ok()
    }
}

/// Runs `work` inside the caller. If the caller is dropped after `work` began, a background task
/// completes it.
pub(crate) fn finish<F>(work: F) -> Finish<F>
where
    F: Future<Output: Send> + Send + 'static,
{
    Finish {
        work: Some(Box::pin(work)),
        begun: false,
    }
}

pub(crate) struct Finish<F>
where
    F: Future<Output: Send> + Send + 'static,
{
    work: Option<Pin<Box<F>>>,
    begun: bool,
}

impl<F> Future for Finish<F>
where
    F: Future<Output: Send> + Send + 'static,
{
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        self.begun = true;
        // Taken out while it runs: work that panics must not run again.
        let Some(mut work) = self.work.take() else {
            return Poll::Pending;
        };
        let polled = work.as_mut().poll(cx);
        if polled.is_pending() {
            self.work = Some(work);
        }
        polled
    }
}

impl<F> Drop for Finish<F>
where
    F: Future<Output: Send> + Send + 'static,
{
    fn drop(&mut self) {
        if self.begun
            && let Some(work) = self.work.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(work);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn events_wait_for_room_and_leave_it_when_dropped() {
        let started = Started::default();
        let wait = Duration::from_millis(5);
        let all = started.room(usize::MAX).await.unwrap();
        let next = tokio::time::timeout(wait, started.room(1)).await;
        assert!(next.is_err());
        drop(all);
        assert!(started.room(usize::MAX).await.is_some());
    }

    #[tokio::test]
    async fn only_begun_work_goes_on() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        for begin in [false, true] {
            let tx = tx.clone();
            let mut work = finish(async move {
                tokio::task::yield_now().await;
                tx.send(begin).unwrap();
            });
            if begin {
                let begun = std::future::poll_fn(|cx| Poll::Ready(Pin::new(&mut work).poll(cx)));
                assert!(begun.await.is_pending());
            }
            drop(work);
        }
        drop(tx);
        assert_eq!(rx.recv().await, Some(true));
        assert_eq!(rx.recv().await, None);
    }
}

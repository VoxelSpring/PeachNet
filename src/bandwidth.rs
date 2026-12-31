//! Payload admission shared by all bulk transfers in one session.
use std::{
    io,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
    time::Duration,
};

use tokio::{
    sync::{Mutex, Semaphore, SemaphorePermit},
    time::{Instant, sleep_until},
};

/// Optional aggregate bulk payload budget for a Session. Events and snapshots
/// keep independent paths. QUIC still controls actual network congestion.
#[derive(Clone, Copy, Debug)]
pub struct ChunkBudget {
    pub bytes_per_second: u32,
    /// From 1 through 64, including transfers waiting on flow control.
    pub concurrent_transfers: usize,
}

/// Local admission counters, not UDP wire bytes or peer acknowledgments.
#[derive(Clone, Copy, Debug, Default)]
pub struct ChunkStats {
    pub scheduled_bytes: u64,
    pub active_transfers: usize,
    pub peak_active_transfers: usize,
}

pub(crate) struct ChunkScheduler {
    budget: ChunkBudget,
    permits: Semaphore,
    next: Mutex<Instant>,
    bytes: AtomicU64,
    peak: AtomicUsize,
}

impl ChunkBudget {
    pub(crate) fn validate(self) -> io::Result<()> {
        if self.bytes_per_second == 0 || !(1..=64).contains(&self.concurrent_transfers) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(())
    }
}

impl ChunkScheduler {
    pub(crate) fn new(budget: ChunkBudget) -> Self {
        Self {
            budget,
            permits: Semaphore::new(budget.concurrent_transfers),
            next: Mutex::new(Instant::now()),
            bytes: AtomicU64::new(0),
            peak: AtomicUsize::new(0),
        }
    }

    pub(crate) async fn acquire(&self) -> io::Result<SemaphorePermit<'_>> {
        let permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| io::ErrorKind::NotConnected)?;
        let active = self.budget.concurrent_transfers - self.permits.available_permits();
        self.peak.fetch_max(active, Ordering::Relaxed);
        Ok(permit)
    }

    pub(crate) fn quantum(&self) -> usize {
        // ~31 ms avoids repeatedly rounding 10 ms waits to coarse Windows
        // timer ticks. The event and snapshot paths do not wait on this pacer.
        (self.budget.bytes_per_second as usize / 32).clamp(1, 16 * 1024)
    }

    /// FIFO mutex waiters share one paced admission timeline. No idle credit or
    /// catch-up burst; cancellation can waste one quantum but cannot refund it.
    /// Release the mutex before stream I/O so a flow-controlled stream cannot
    /// block other admitted transfers. At most one quantum per active transfer
    /// can be admitted while waiting for its write to finish.
    pub(crate) async fn pace(&self, bytes: usize) {
        let mut next = self.next.lock().await;
        let nanos =
            (bytes as u64 * 1_000_000_000).div_ceil(u64::from(self.budget.bytes_per_second));
        *next = (*next).max(Instant::now()) + Duration::from_nanos(nanos);
        sleep_until(*next).await;
        self.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(crate) fn stats(&self) -> ChunkStats {
        ChunkStats {
            scheduled_bytes: self.bytes.load(Ordering::Relaxed),
            active_transfers: self.budget.concurrent_transfers - self.permits.available_permits(),
            peak_active_transfers: self.peak.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn aggregate_pacing_has_no_idle_credit_and_no_cancellation_refund() {
        let scheduler = ChunkScheduler::new(ChunkBudget {
            bytes_per_second: 1000,
            concurrent_transfers: 2,
        });
        let start = Instant::now();
        tokio::join!(scheduler.pace(100), scheduler.pace(100));
        assert_eq!(start.elapsed(), Duration::from_millis(200));
        tokio::time::sleep(Duration::from_secs(1)).await;
        let idle = Instant::now();
        scheduler.pace(100).await;
        assert_eq!(idle.elapsed(), Duration::from_millis(100));
        let cancelled = Instant::now();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), scheduler.pace(100))
                .await
                .is_err()
        );
        scheduler.pace(100).await;
        assert_eq!(cancelled.elapsed(), Duration::from_millis(200));
        assert_eq!(scheduler.stats().scheduled_bytes, 400);
    }

    #[tokio::test(start_paused = true)]
    async fn concurrency_permits_are_released_on_cancel_and_drop() {
        let scheduler = ChunkScheduler::new(ChunkBudget {
            bytes_per_second: 1000,
            concurrent_transfers: 1,
        });
        let permit = scheduler.acquire().await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(10), scheduler.acquire())
                .await
                .is_err()
        );
        assert_eq!(scheduler.stats().active_transfers, 1);
        drop(permit);
        let next = scheduler.acquire().await.unwrap();
        assert_eq!(scheduler.stats().peak_active_transfers, 1);
        drop(next);
        assert_eq!(scheduler.stats().active_transfers, 0);
    }
}

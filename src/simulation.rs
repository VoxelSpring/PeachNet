//! Reproducible one-way packet delivery with an explicit millisecond clock.
//!
//! Use one link per direction. Drain all due packets with repeated calls to
//! `recv`. Earlier timestamps are clamped to the most recent call on this link.
//! Loss is sampled before admission. Surviving packets and optional copies
//! share one FIFO serializer, then experience independent propagation jitter.

use std::collections::BTreeMap;
use std::io;

/// A lossless, instantaneous link by default. All rates use payload bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Profile {
    /// One-way propagation time, excluding serialization.
    pub latency_ms: u32,
    /// Uniform offset from -jitter to +jitter. Propagation never goes below zero.
    pub jitter_ms: u32,
    /// Probability of discarding an original, in parts per thousand (0..=1000).
    pub loss_per_mille: u16,
    /// Probability of requesting one extra copy of an admitted packet (0..=1000).
    pub duplicate_per_mille: u16,
    /// Zero disables serialization delay.
    pub bytes_per_second: u64,
    /// Total capacity including in-flight and unread packets. Empty packets cost one slot byte.
    pub max_queue_bytes: usize,
}

impl Default for Profile {
    fn default() -> Self {
        Self {
            latency_ms: 0,
            jitter_ms: 0,
            loss_per_mille: 0,
            duplicate_per_mille: 0,
            bytes_per_second: 0,
            max_queue_bytes: 4 * 1024 * 1024,
        }
    }
}

/// Cumulative counters for one direction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Original packets submitted by the sender.
    pub sent: u64,
    /// Original payload bytes, including all rejected submissions.
    pub sent_bytes: u64,
    /// Originals randomly discarded before queue admission.
    pub dropped: u64,
    /// Extra copies successfully queued.
    pub duplicated: u64,
    /// Originals or extra copies rejected by the queue capacity limit.
    pub queue_dropped: u64,
    /// Payload bytes admitted, including copies and packets still in flight.
    pub wire_bytes: u64,
    /// Packets returned by recv, including extra copies.
    pub delivered: u64,
}

/// A deterministic virtual link. Packets arriving at the same time retain send order.
#[derive(Debug)]
pub struct Link {
    profile: Profile,
    seed: u64,
    now_ms: u64,
    // Finish time multiplied by bytes_per_second, preserving fractional milliseconds.
    finish: u128,
    order: u64,
    queue: BTreeMap<(u64, u64), Box<[u8]>>,
    queued_bytes: usize,
    stats: Stats,
}

impl Link {
    /// Reject rates above 1000 per mille and a zero-capacity queue.
    pub fn new(seed: u64, profile: Profile) -> io::Result<Self> {
        if profile.loss_per_mille > 1000
            || profile.duplicate_per_mille > 1000
            || profile.max_queue_bytes == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "probabilities must be in 0..=1000 and queue capacity must be positive",
            ));
        }
        Ok(Self {
            profile,
            seed,
            now_ms: 0,
            finish: 0,
            order: 0,
            queue: BTreeMap::new(),
            queued_bytes: 0,
            stats: Stats::default(),
        })
    }

    // SplitMix64 keeps test traces independent of platform RNGs and wall time.
    fn draw(&mut self, upper: u64) -> u64 {
        self.seed = self.seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut x = self.seed;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^= x >> 31;
        ((u128::from(x) * u128::from(upper)) >> 64) as u64
    }

    /// Return true if the original was admitted, even if a requested copy was rejected.
    pub fn send(&mut self, now_ms: u64, packet: Vec<u8>) -> bool {
        self.now_ms = self.now_ms.max(now_ms);
        self.stats.sent += 1;
        self.stats.sent_bytes += packet.len() as u64;
        // Fixed draws per original make comparisons across profiles repeatable.
        let loss = self.draw(1000);
        let duplicate = self.draw(1000);
        let jitter = u64::from(self.profile.jitter_ms);
        let base = u64::from(self.profile.latency_ms);
        let delay = (base + self.draw(2 * jitter + 1)).saturating_sub(jitter);
        let copy_delay = (base + self.draw(2 * jitter + 1)).saturating_sub(jitter);
        if loss < u64::from(self.profile.loss_per_mille) {
            self.stats.dropped += 1;
            return false;
        }
        let cost = packet.len().max(1);
        let available = self.profile.max_queue_bytes - self.queued_bytes;
        if cost > available {
            self.stats.queue_dropped += 1;
            return false;
        }
        let packet = packet.into_boxed_slice();
        if duplicate < u64::from(self.profile.duplicate_per_mille) {
            if cost <= available - cost {
                self.admit(packet.clone(), delay);
                self.admit(packet, copy_delay);
                self.stats.duplicated += 1;
                return true;
            }
            self.stats.queue_dropped += 1;
        }
        self.admit(packet, delay);
        true
    }

    fn admit(&mut self, packet: Box<[u8]>, delay: u64) {
        let rate = u128::from(self.profile.bytes_per_second);
        let departure = if rate == 0 {
            self.now_ms
        } else {
            let start = self.finish.max(u128::from(self.now_ms) * rate);
            self.finish = start.saturating_add(packet.len() as u128 * 1000);
            u64::try_from(self.finish.div_ceil(rate)).unwrap_or(u64::MAX)
        };
        self.stats.wire_bytes += packet.len() as u64;
        self.queued_bytes += packet.len().max(1);
        let key = (departure.saturating_add(delay), self.order);
        self.queue.insert(key, packet);
        self.order += 1;
    }

    /// Remove the earliest due packet, or return None without waiting.
    pub fn recv(&mut self, now_ms: u64) -> Option<Vec<u8>> {
        self.now_ms = self.now_ms.max(now_ms);
        if self.next_delivery_ms()? > self.now_ms {
            return None;
        }
        let (_, packet) = self.queue.pop_first()?;
        self.queued_bytes -= packet.len().max(1);
        self.stats.delivered += 1;
        Some(packet.into_vec())
    }

    /// Absolute delivery time of the first unread packet, even if already due.
    pub fn next_delivery_ms(&self) -> Option<u64> {
        self.queue.first_key_value().map(|(&(time, _), _)| time)
    }

    /// Queue capacity in use, including the one-byte charge per empty packet.
    pub fn queued_bytes(&self) -> usize {
        self.queued_bytes
    }

    /// Current cumulative counters.
    pub fn stats(&self) -> Stats {
        self.stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_preserve_fifo_and_monotone_time() {
        let mut link = Link::new(0, Profile::default()).unwrap();
        assert_eq!(link.recv(7), None);
        assert!(link.send(5, vec![9]));
        assert!(link.send(7, vec![1]));
        assert_eq!(link.next_delivery_ms(), Some(7));
        assert_eq!(link.recv(7), Some(vec![9]));
        assert_eq!(link.recv(7), Some(vec![1]));
        assert_eq!(link.next_delivery_ms(), None);
    }

    #[test]
    fn serialization_preserves_fractional_time_and_resets_after_idle() {
        let profile = Profile {
            latency_ms: 5,
            bytes_per_second: 2000,
            ..Profile::default()
        };
        let mut link = Link::new(0, profile).unwrap();
        for i in 0..3 {
            assert!(link.send(0, vec![i]));
        }
        assert_eq!(link.recv(5), None);
        assert_eq!(link.recv(6), Some(vec![0]));
        assert_eq!(link.recv(6), Some(vec![1]));
        assert_eq!(link.recv(6), None);
        assert_eq!(link.recv(7), Some(vec![2]));
        assert!(link.send(100, vec![0; 10]));
        assert_eq!(link.next_delivery_ms(), Some(110));
    }

    #[test]
    fn copies_and_empty_packets_obey_capacity() {
        let profile = Profile {
            max_queue_bytes: 5,
            duplicate_per_mille: 1000,
            ..Profile::default()
        };
        let mut link = Link::new(99, profile).unwrap();
        assert!(link.send(0, vec![1, 2]));
        assert!(link.send(0, vec![]));
        assert!(!link.send(0, vec![0]));
        assert_eq!(link.queued_bytes(), 5);
        assert_eq!(link.recv(0), Some(vec![1, 2]));
        assert_eq!(link.recv(0), Some(vec![1, 2]));
        assert_eq!(link.recv(0), Some(vec![]));
        assert_eq!(link.queued_bytes(), 0);
        assert_eq!(
            link.stats(),
            Stats {
                sent: 3,
                sent_bytes: 3,
                dropped: 0,
                duplicated: 1,
                queue_dropped: 2,
                wire_bytes: 4,
                delivered: 3,
            }
        );
    }

    #[test]
    fn total_loss_and_invalid_profiles() {
        let mut profile = Profile {
            loss_per_mille: 1000,
            ..Profile::default()
        };
        let mut link = Link::new(7, profile).unwrap();
        assert!(!link.send(0, vec![1]));
        assert_eq!(link.stats().dropped, 1);
        assert_eq!(link.stats().wire_bytes, 0);
        assert_eq!(link.next_delivery_ms(), None);
        profile.loss_per_mille = 1001;
        assert!(Link::new(7, profile).is_err());
        profile.loss_per_mille = 0;
        profile.duplicate_per_mille = 1001;
        assert!(Link::new(7, profile).is_err());
        profile.duplicate_per_mille = 0;
        profile.max_queue_bytes = 0;
        assert!(Link::new(7, profile).is_err());
    }

    #[test]
    fn seeded_trace_replays_loss_duplication_and_reordering() {
        fn trace(seed: u64) -> (Vec<(u64, u8)>, Stats) {
            let profile = Profile {
                latency_ms: 50,
                jitter_ms: 40,
                loss_per_mille: 250,
                duplicate_per_mille: 250,
                ..Profile::default()
            };
            let mut link = Link::new(seed, profile).unwrap();
            for id in 0..100 {
                link.send(0, vec![id]);
            }
            let mut result = Vec::new();
            while let Some(at) = link.next_delivery_ms() {
                assert!((10..=90).contains(&at));
                result.push((at, link.recv(at).unwrap()[0]));
            }
            (result, link.stats())
        }
        let (packets, stats) = trace(42);
        assert_eq!(stats.dropped, 26);
        assert_eq!(stats.duplicated, 20);
        assert_eq!(&packets[..3], &[(10, 73), (13, 87), (16, 11)]);
        assert_eq!(stats.delivered, 100 - stats.dropped + stats.duplicated);
        assert!(packets.windows(2).any(|pair| pair[0].1 > pair[1].1));
        assert_eq!(trace(42), (packets, stats));
        assert_ne!(trace(42), trace(43));
    }
}

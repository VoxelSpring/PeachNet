#![cfg(feature = "kcp")]

use peach_net::{
    kcp_lane::KcpLane,
    simulation::{Link, Profile, Stats},
};
use std::io;

fn replay(seed: u64) -> io::Result<(u64, Stats, Stats)> {
    let profile = Profile {
        latency_ms: 40,
        jitter_ms: 25,
        loss_per_mille: 100,
        duplicate_per_mille: 100,
        bytes_per_second: 64 * 1024,
        max_queue_bytes: 32 * 1024,
    };
    let mut forward = Link::new(seed, profile)?;
    let mut reverse = Link::new(seed + 1, profile)?;
    let mut sender = KcpLane::new(5)?;
    let mut receiver = KcpLane::new(5)?;
    let mut delivered = 0u64;
    for now in 0..15_000u64 {
        if now % 20 == 0 && now < 2400 {
            sender.send(&(now / 20).to_be_bytes())?;
            sender.flush(now as u32)?;
        }
        while let Some(data) = forward.recv(now) {
            receiver.input(&data)?;
        }
        while let Some(data) = reverse.recv(now) {
            sender.input(&data)?;
        }
        sender.update(now as u32)?;
        receiver.update(now as u32)?;
        while let Some(packet) = sender.pop_segment() {
            forward.send(now, packet);
        }
        while let Some(packet) = receiver.pop_segment() {
            reverse.send(now, packet);
        }
        while let Some(data) = receiver.recv()? {
            assert_eq!(data, delivered.to_be_bytes());
            delivered += 1;
        }
        if delivered == 120 && sender.pending() == 0 {
            return Ok((now, forward.stats(), reverse.stats()));
        }
    }
    panic!("received {delivered}/120, pending {}", sender.pending());
}

#[test]
fn lossy_kcp_segment_trace_repeats_with_same_seed() -> io::Result<()> {
    let first = replay(42)?;
    assert!(first.1.dropped > 0 && first.1.duplicated > 0);
    assert_eq!(first, replay(42)?);
    Ok(())
}

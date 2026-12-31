//! CPU-only replication comparison and real QUIC aggregate chunk pacing.
use std::{collections::BTreeMap, env, io, time::Duration};

use peach_net::{
    ChunkBudget, Mode, Session, SessionConfig,
    quic::localhost_pair,
    replication::{Entity, Interest, Replica, Replicator},
};
use serde_json::{Value, json};
use tokio::time::{Instant, timeout};

const VIEW: Interest = Interest {
    center: [0; 3],
    radius: 100_000,
};
const OBSERVERS: usize = 16;
const ROUNDS: usize = 3;

#[derive(Default)]
struct Generation {
    nanos: u64,
    batches: usize,
    bytes: usize,
    calls: usize,
}

fn synchronize(
    sender: &mut Replicator,
    receiver: &mut Replica,
    world: &BTreeMap<u64, Entity>,
    bulk: bool,
    stats: &mut Generation,
) {
    loop {
        let start = std::time::Instant::now();
        let mut packets = Vec::new();
        if bulk {
            stats.calls += 1;
            packets.extend(
                sender
                    .prepare_window(world, VIEW)
                    .unwrap()
                    .map(<[u8]>::to_vec),
            );
        } else {
            loop {
                stats.calls += 1;
                let Some(packet) = sender.prepare_next(world, VIEW).unwrap() else {
                    break;
                };
                packets.push(packet.to_vec());
            }
        }
        stats.nanos += start.elapsed().as_nanos() as u64;
        if packets.is_empty() {
            break;
        }
        stats.batches += packets.len();
        stats.bytes += packets.iter().map(Vec::len).sum::<usize>();
        for packet in packets.iter().rev() {
            receiver.apply(packet).unwrap();
        }
        assert!(sender.acknowledge(receiver.ack()));
    }
}

fn replication(entities: usize, bulk: bool) -> Value {
    let mut world: BTreeMap<_, _> = (0..entities as u64)
        .map(|id| {
            (
                id,
                Entity {
                    position: [id as i64 % 64, 0, id as i64 / 64],
                    payload: vec![0; 16],
                },
            )
        })
        .collect();
    let mut peers: Vec<_> = (0..OBSERVERS)
        .map(|_| {
            (
                Replicator::with_window(256, 64).unwrap(),
                Replica::with_window(64).unwrap(),
            )
        })
        .collect();
    for (sender, receiver) in &mut peers {
        synchronize(sender, receiver, &world, true, &mut Generation::default());
    }
    let changed = entities / 100;
    let mut stats = Generation::default();
    for round in 0..ROUNDS {
        for index in 0..changed {
            let id = ((index * 97 + round) % entities) as u64;
            world.get_mut(&id).unwrap().payload.fill(round as u8 + 1);
        }
        for (sender, receiver) in &mut peers {
            synchronize(sender, receiver, &world, bulk, &mut stats);
        }
    }
    for (_, receiver) in &peers {
        assert_eq!(receiver.entities().len(), world.len());
        assert!(
            world
                .iter()
                .all(|(id, entity)| receiver.entities().get(id) == Some(&entity.payload))
        );
    }
    json!({
        "strategy": if bulk { "window_scan" } else { "per_batch_scan" },
        "candidates": entities, "observers": OBSERVERS, "rounds": ROUNDS,
        "changed_per_round": changed, "payload_bytes": 16, "batch_budget": 256, "window": 64,
        "generation_ns": stats.nanos, "preparation_calls": stats.calls,
        "batches": stats.batches, "wire_payload_bytes": stats.bytes, "converged_observers": peers.len(),
    })
}

async fn chunks(shared: bool) -> io::Result<Value> {
    const RATE: u32 = 64 * 1024;
    let pair = localhost_pair().await?;
    let config = SessionConfig {
        chunk_budget: shared.then_some(ChunkBudget {
            bytes_per_second: RATE,
            concurrent_transfers: 2,
        }),
        ..SessionConfig::default()
    };
    let (client, server) = tokio::try_join!(
        Session::open(pair.client.clone(), Mode::Quic),
        Session::open_with_config(pair.server.clone(), Mode::Quic, config),
    )?;
    let payload = vec![9; 16 * 1024];
    let start = Instant::now();
    let send = async {
        tokio::try_join!(
            server.send_chunk(&payload, RATE),
            server.send_chunk(&payload, RATE),
            server.send_chunk(&payload, RATE),
            server.send_chunk(&payload, RATE),
        )?;
        Ok::<_, io::Error>(())
    };
    let receive = async {
        for _ in 0..4 {
            assert_eq!(client.recv_chunk().await?, payload);
        }
        Ok::<_, io::Error>(())
    };
    let controls = async {
        let mut completed = 0;
        for tick in 1u64..=12 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            server.send_event(&tick.to_be_bytes()).await?;
            assert_eq!(client.recv_event().await?, tick.to_be_bytes());
            server.send_snapshot(tick, b"state")?;
            assert_eq!(client.recv_snapshot().await?.tick, tick);
            completed += 1;
        }
        Ok::<_, io::Error>(completed)
    };
    let ((), (), controls) = tokio::try_join!(send, receive, controls)?;
    let elapsed_us = start.elapsed().as_micros() as u64;
    let stats = server.chunk_stats();
    if let Some(stats) = stats {
        assert_eq!(stats.active_transfers, 0);
        assert_eq!(stats.scheduled_bytes, 64 * 1024);
        assert!(elapsed_us >= 1_000_000);
    }
    Ok(json!({
        "strategy": if shared { "session_budget" } else { "per_transfer_budget" },
        "transfers": 4, "chunk_bytes": payload.len(), "rate_bytes_per_second": RATE,
        "total_payload_bytes": 64 * 1024, "verified_chunks": 4, "elapsed_us": elapsed_us,
        "controls_verified": controls,
        "scheduled_bytes": stats.map(|s| s.scheduled_bytes),
        "peak_active_transfers": stats.map(|s| s.peak_active_transfers),
    }))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let mut cpu = Vec::new();
    for candidates in [4096, 16384] {
        for bulk in [false, true] {
            cpu.push(replication(candidates, bulk));
        }
    }
    let mut bulk = Vec::new();
    for shared in [false, true] {
        bulk.push(
            timeout(Duration::from_secs(15), chunks(shared))
                .await
                .map_err(|_| io::ErrorKind::TimedOut)??,
        );
    }
    println!(
        "{}",
        json!({
            "schema": "peach-net.scheduling/1", "commit": env::var("GITHUB_SHA").ok(),
            "os": env::consts::OS, "replication_cpu": cpu, "chunk_loopback": bulk,
        })
    );
    Ok(())
}

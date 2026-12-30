//! Virtual packet exercise. No sockets, transport encryption or real-time sleep.
use std::io;

use cpu_time::ProcessTime;
use peach_net::simulation::{Link, Profile};
use serde_json::{Value, json};

use super::model::{Client, HZ, INPUTS, Server, verify};

const SEED: u64 = 20261230;

struct Bot {
    client: Client,
    server: Server,
    up: Link,
    down: Link,
}

pub fn run(count: usize, rtt_ms: u32, loss: u16) -> io::Result<Value> {
    let profile = Profile {
        latency_ms: rtt_ms / 2,
        jitter_ms: 18,
        loss_per_mille: loss,
        duplicate_per_mille: 50,
        bytes_per_second: 65536,
        max_queue_bytes: 8192,
    };
    let mut bots = Vec::new();
    for id in 0..count {
        let seed = SEED + id as u64 * 2;
        bots.push(Bot {
            client: Client::new(id),
            server: Server::new(),
            up: Link::new(seed, profile)?,
            down: Link::new(seed + 1, profile)?,
        });
    }
    let cpu = ProcessTime::try_now()?;
    let mut last_tick = 0;
    for tick in 1..=INPUTS + 180 {
        let now = (tick - 1) * 1000 / HZ;
        for bot in &mut bots {
            while let Some(packet) = bot.down.recv(now) {
                let id = u64::from_be_bytes(packet[..8].try_into().unwrap());
                bot.client.receive(id, &packet[8..], now * 1000);
            }
            if let Some(data) = bot.client.produce(tick, now * 1000, true) {
                bot.up.send(now, data);
            }
            while let Some(packet) = bot.up.recv(now) {
                bot.server.receive(&packet);
            }
            let mut state = tick.to_be_bytes().to_vec();
            state.extend_from_slice(&bot.server.step(tick, now * 1000));
            bot.down.send(now, state);
        }
        last_tick = tick;
        if bots.iter().all(|bot| bot.client.done()) {
            break;
        }
    }
    let cpu_us = cpu.try_elapsed()?.as_micros() as u64;
    let mut dropped = 0;
    let mut duplicated = 0;
    let mut queued_out = 0;
    let mut up = 0;
    let mut down = 0;
    for bot in &bots {
        up += bot.up.stats().wire_bytes;
        down += bot.down.stats().wire_bytes;
        for stats in [bot.up.stats(), bot.down.stats()] {
            dropped += stats.dropped;
            duplicated += stats.duplicated;
            queued_out += stats.queue_dropped;
        }
    }
    assert!(dropped > 0 && duplicated > 0);
    Ok(json!({
        "inputs": "pending_window",
        "network": "virtual_datagrams", "players": count, "connections": 0,
        "seed": SEED, "base_rtt_ms": rtt_ms, "loss_per_mille": loss,
        "jitter_ms_per_direction": profile.jitter_ms, "duplicate_per_mille": profile.duplicate_per_mille,
        "bytes_per_second_per_direction": profile.bytes_per_second, "queue_bytes": profile.max_queue_bytes,
        "up_wire_payload_bytes": up, "down_wire_payload_bytes": down,
        "dropped": dropped, "duplicated": duplicated, "queue_dropped": queued_out,
        "ticks": last_tick, "process_cpu_us": cpu_us,
        "checks": verify(bots.iter().map(|bot| (&bot.client, &bot.server))),
    }))
}

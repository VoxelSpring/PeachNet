//! Headless authority exercise with real QUIC sessions and seeded virtual links.
//! All player identities and packets come from this single-process harness.
#[path = "arena/model.rs"]
mod model;
#[path = "arena/weak.rs"]
mod weak;

use std::{env, io, time::Duration};

use cpu_time::ProcessTime;
use peach_net::{Mode, Session, quic::LocalRoom, quinn::Connection, simulation::Profile};
use serde_json::{Value, json};
use tokio::time::{Instant, sleep_until, timeout};

use model::{Client, HZ, INPUTS, Server, distribution, verify};

struct Bot {
    client: Client,
    server: Server,
    uplink: Session,
    downlink: Session,
    client_conn: Connection,
    server_conn: Connection,
}

fn traffic(bots: &[Bot]) -> (u64, u64) {
    let mut up = 0;
    let mut down = 0;
    for bot in bots {
        up += bot.client_conn.stats().udp_tx.bytes;
        down += bot.server_conn.stats().udp_tx.bytes;
    }
    (up, down)
}

fn explain(error: io::Error, connection: &Connection, session: &Session, tick: u64, side: &str) -> io::Error {
    let cause = session.driver_error();
    let reason = connection.close_reason();
    io::Error::new(
        error.kind(),
        format!(
            "tick {tick}, {side}, peer {}: {error}; close reason {reason:?}, driver {cause:?}",
            connection.remote_address()
        ),
    )
}

async fn run(count: usize, mode: Mode, impaired: bool, window: bool) -> io::Result<Value> {
    eprintln!("players={count} mode={mode:?} impaired={impaired} window={window}");
    const SEED: u64 = 20261230;
    let profile = Profile {
        latency_ms: 50,
        jitter_ms: 10,
        loss_per_mille: 50,
        ..Profile::default()
    };
    let mut paths = Vec::new();
    let mut room = LocalRoom::new()?;
    let mut bots = Vec::with_capacity(count);
    for player in 0..count {
        let (client_conn, server_conn) = if impaired {
            let (client, server, path) = room
                .connect_impaired(SEED + player as u64 * 2, profile)
                .await?;
            paths.push(path);
            (client, server)
        } else {
            room.connect().await?
        };
        let (uplink, downlink) = tokio::try_join!(
            Session::open(client_conn.clone(), mode),
            Session::open(server_conn.clone(), mode)
        )?;
        bots.push(Bot {
            client: Client::new(player),
            server: Server::new(),
            uplink,
            downlink,
            client_conn,
            server_conn,
        });
    }
    for path in &mut paths {
        path.enable()?;
    }
    let mut step_us = Vec::new();
    let mut late_us = Vec::new();
    let (before_up, before_down) = traffic(&bots);
    let cpu = ProcessTime::try_now()?;
    let start = Instant::now();
    let now_us = || start.elapsed().as_micros() as u64;
    for tick in 1..=INPUTS + 180 {
        let due = start + Duration::from_nanos((tick - 1) * 1_000_000_000 / HZ);
        sleep_until(due).await;
        late_us.push(Instant::now().saturating_duration_since(due).as_micros() as u64);
        for bot in &mut bots {
            if let Some(frame) = bot
                .uplink
                .try_recv_snapshot()
                .map_err(|e| explain(e, &bot.client_conn, &bot.uplink, tick, "client snapshot"))?
            {
                bot.client.receive(frame.tick, &frame.data, now_us());
            }
            if let Some(data) = bot.client.produce(tick, now_us(), window) {
                if window {
                    bot.uplink.send_snapshot(tick, &data)?;
                } else {
                    bot.uplink.send_event(&data).await?;
                }
            }
        }
        // No network awaits on the central authority tick. Each client has
        // independent queues, even when a different connection is idle.
        let step = Instant::now();
        for bot in &mut bots {
            if window {
                if let Some(inputs) = bot
                    .downlink
                    .try_recv_snapshot()
                    .map_err(|e| explain(e, &bot.server_conn, &bot.downlink, tick, "server snapshot"))?
                {
                    bot.server.receive(&inputs.data);
                }
            } else {
                while let Some(data) = bot
                    .downlink
                    .try_recv_event()
                    .map_err(|e| explain(e, &bot.server_conn, &bot.downlink, tick, "server event"))?
                {
                    bot.server.receive(&data);
                }
            }
            let state = bot.server.step(tick, now_us());
            bot.downlink.send_snapshot(tick, &state)?;
        }
        step_us.push(step.elapsed().as_micros() as u64);
        if bots.iter().all(|bot| bot.client.done()) {
            break;
        }
    }
    let elapsed = now_us();
    eprintln!("ticks={} elapsed_us={elapsed}", step_us.len());
    let cpu_us = cpu.try_elapsed()?.as_micros() as u64;
    let (up, down) = traffic(&bots);
    let mut sent = 0;
    let mut dropped = 0;
    for path in paths {
        for stats in path.finish().await? {
            sent += stats.sent;
            dropped += stats.dropped;
            assert_eq!(stats.queue_dropped, 0);
        }
    }
    assert!(!impaired || dropped > 0);
    Ok(json!({
        "network": if impaired { "impaired_loopback" } else { "ipv4_loopback" },
        "impairment": impaired.then(|| json!({
            "seed": SEED, "base_rtt_ms": 2 * profile.latency_ms,
            "jitter_ms_per_direction": profile.jitter_ms, "loss_per_mille": profile.loss_per_mille,
            "packets": sent, "dropped": dropped,
        })),
        "players": count, "connections": bots.len(),
        "mode": if mode == Mode::Quic { "quic" } else { "kcp_over_quic" },
        "inputs": if window { "pending_window" } else { "single_event" },
        "ticks": step_us.len(), "server_step_us": distribution(step_us),
        "tick_lateness_us": distribution(late_us), "elapsed_us": elapsed, "process_cpu_us": cpu_us,
        "client_udp_tx_bytes": up - before_up, "server_udp_tx_bytes": down - before_down,
        "checks": verify(bots.iter().map(|bot| (&bot.client, &bot.server))),
    }))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let mut runs = Vec::new();
    for players in [16, 128] {
        for (mode, window) in [
            (Mode::Quic, false),
            (Mode::Kcp { conv: 42 }, false),
            (Mode::Quic, true),
        ] {
            for impaired in [false, true] {
                if impaired && players > 16 {
                    continue;
                }
                let result = timeout(
                    Duration::from_secs(40),
                    run(players, mode, impaired, window),
                )
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "arena timed out"))??;
                runs.push(result);
            }
        }
        for (rtt, loss) in [(80, 20), (100, 50), (150, 50)] {
            runs.push(weak::run(players, rtt, loss)?);
        }
    }
    let report = json!({
        "schema": "peach-net.arena/1", "commit": env::var("GITHUB_SHA").ok(),
        "os": env::consts::OS, "arch": env::consts::ARCH, "hz": HZ, "inputs_per_player": INPUTS,
        "humans": 0, "runs": runs,
    });
    println!("{report}");
    Ok(())
}

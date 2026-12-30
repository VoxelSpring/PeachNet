//! A local, post-handshake comparison. All four runs use the same fixed input.
//! The sender never waits for a previous shot's echo before issuing the next.

use std::{env, io, time::Duration};

use cpu_time::ProcessTime;
use peach_net::{Mode, Session, quic::localhost_pair};
use serde_json::{Value, json};
use tokio::time::{Instant, sleep, sleep_until, timeout};

const COUNT: usize = 120;
const HZ: u64 = 60;
const SEED: u64 = 20261230;
const CHUNK_BYTES: usize = 128 * 1024;
const CHUNK_RATE: u32 = 128 * 1024;
const DRAIN_MS: u64 = 100;

fn payload(index: usize) -> [u8; 16] {
    let mut data = [0; 16];
    data[..8].copy_from_slice(&(index as u64).to_le_bytes());
    data[8..].copy_from_slice(&SEED.to_le_bytes());
    data
}

fn index_of(data: &[u8]) -> io::Result<usize> {
    let mut seq = [0; 8];
    if data.len() != 16 {
        return Err(io::Error::other("wrong probe message length"));
    }
    seq.copy_from_slice(&data[..8]);
    let index = u64::from_le_bytes(seq);
    if index >= COUNT as u64 || data != payload(index as usize) {
        return Err(io::Error::other("unexpected probe message"));
    }
    Ok(index as usize)
}

fn distribution(sent: &[Instant], received: &[Option<Instant>]) -> io::Result<Value> {
    let mut us: Vec<_> = sent
        .iter()
        .zip(received)
        .filter_map(|(&start, end)| end.map(|time| (time - start).as_micros() as u64))
        .collect();
    if us.is_empty() {
        return Err(io::Error::other("no probe samples received"));
    }
    us.sort_unstable();
    let rank = |percent: usize| us[(percent * us.len()).div_ceil(100) - 1];
    Ok(json!({
        "samples": us.len(), "p50_us": rank(50), "p95_us": rank(95), "p99_us": rank(99)
    }))
}

async fn send_world(server: &Session, client: &Session) -> io::Result<Instant> {
    let data = payload(0).repeat(CHUNK_BYTES / 16);
    let (_, received) =
        tokio::try_join!(server.send_chunk(&data, CHUNK_RATE), client.recv_chunk())?;
    let finished = Instant::now();
    if received != data {
        return Err(io::Error::other("chunk contents changed"));
    }
    Ok(finished)
}

async fn run(kcp: bool, mixed: bool) -> io::Result<Value> {
    let pair = localhost_pair().await?;
    let mode = || {
        if kcp {
            Mode::Kcp { conv: 42 }
        } else {
            Mode::Quic
        }
    };
    let (client, server) = tokio::try_join!(
        Session::open(pair.client.clone(), mode()),
        Session::open(pair.server.clone(), mode())
    )?;

    let client_start = pair.client.stats().udp_tx.bytes;
    let server_start = pair.server.stats().udp_tx.bytes;
    let cpu = ProcessTime::try_now()?;
    let start = Instant::now();

    let produce = async {
        let mut sent = Vec::with_capacity(COUNT);
        for index in 0..COUNT {
            sleep_until(start + Duration::from_nanos(index as u64 * 1_000_000_000 / HZ)).await;
            let data = payload(index);
            sent.push(Instant::now());
            server.send_snapshot(index as u64, &data)?;
            client.send_event(&data).await?;
        }
        Ok::<_, io::Error>(sent)
    };
    let echo = async {
        for _ in 0..COUNT {
            let event = server.recv_event().await?;
            server.send_event(&event).await?;
        }
        Ok::<_, io::Error>(())
    };
    let acknowledge = async {
        let mut times = vec![None; COUNT];
        for _ in 0..COUNT {
            let event = client.recv_event().await?;
            let index = index_of(&event)?;
            if times[index].replace(Instant::now()).is_some() {
                return Err(io::Error::other("duplicate event echo"));
            }
        }
        Ok(times)
    };
    let world = async {
        if mixed {
            return send_world(&server, &client).await.map(Some);
        }
        Ok(None)
    };

    // Missing snapshots are expected. Drain them for a bounded interval after
    // reliable work finishes, including when the last datagram is lost.
    let mut snapshots = vec![None; COUNT];
    let work = async {
        let result = tokio::try_join!(produce, echo, acknowledge, world)?;
        sleep(Duration::from_millis(DRAIN_MS)).await;
        Ok::<_, io::Error>(result)
    };
    tokio::pin!(work);
    let (sent, (), confirmed, chunk_done) = loop {
        tokio::select! {
            result = &mut work => break result?,
            packet = client.recv_snapshot() => {
                let snapshot = packet?;
                let index = index_of(&snapshot.data)?;
                if snapshot.tick != index as u64 || snapshots[index].replace(Instant::now()).is_some() {
                    return Err(io::Error::other("mismatched or duplicate snapshot"));
                }
            }
        }
    };
    let elapsed = start.elapsed();
    let cpu_time = cpu.try_elapsed()?;
    let overlapping = chunk_done.map(|end| sent.iter().filter(|&&at| at < end).count());
    if overlapping == Some(0) {
        return Err(io::Error::other("no shots overlapped the transfer"));
    }
    Ok(json!({
        "mode": if kcp { "kcp_over_quic" } else { "quic" },
        "with_chunk": mixed,
        "shot_ack": distribution(&sent, &confirmed)?,
        "snapshot_age": distribution(&sent, &snapshots)?,
        "chunk_completion_us": chunk_done.map(|end| (end - start).as_micros() as u64),
        "shots_during_chunk": overlapping,
        "elapsed_us": elapsed.as_micros() as u64,
        "process_cpu_us": cpu_time.as_micros() as u64,
        "client_udp_tx_bytes": pair.client.stats().udp_tx.bytes - client_start,
        "server_udp_tx_bytes": pair.server.stats().udp_tx.bytes - server_start,
    }))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let mut runs = Vec::new();
    for kcp in [false, true] {
        for mixed in [false, true] {
            let result = timeout(Duration::from_secs(10), run(kcp, mixed))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "probe timed out"))??;
            runs.push(result);
        }
    }
    let report = json!({
        "schema": "peach-net.probe/1",
        "commit": env::var("GITHUB_SHA").ok(),
        "os": env::consts::OS, "arch": env::consts::ARCH,
        "debug_assertions": cfg!(debug_assertions),
        "network": "IPv4 loopback",
        "input": {
            "samples": COUNT, "hz": HZ, "seed": SEED,
            "payload": "u64le(index) + u64le(seed)",
            "drain_ms": DRAIN_MS, "chunk_bytes": CHUNK_BYTES,
            "chunk_bytes_per_second": CHUNK_RATE,
        },
        "runs": runs,
    });
    println!("{report}");
    Ok(())
}

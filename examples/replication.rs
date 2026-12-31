//! Compare bounded replication windows over the same delayed real QUIC link.
use std::{collections::BTreeMap, env, io, time::Duration};

use peach_net::{
    Mode, Session,
    quic::LocalRoom,
    replication::{Entity, Interest, Replica, Replicator},
    simulation::Profile,
};
use serde_json::{Value, json};
use tokio::time::{Instant, timeout};

const ENTITIES: usize = 128;
const BUDGET: usize = 256;
const PAYLOAD: usize = 64;

async fn run(window: usize) -> io::Result<Value> {
    let mut room = LocalRoom::new()?;
    let profile = Profile {
        latency_ms: 50,
        ..Profile::default()
    };
    let (client_conn, server_conn, mut path) = room.connect_impaired(20270101, profile).await?;
    let (client, server) = tokio::try_join!(
        Session::open(client_conn, Mode::Quic),
        Session::open(server_conn, Mode::Quic),
    )?;
    path.enable()?;
    let world: BTreeMap<_, _> = (0..ENTITIES as u64)
        .map(|id| {
            (
                id,
                Entity {
                    position: [0; 3],
                    payload: vec![id as u8; PAYLOAD],
                },
            )
        })
        .collect();
    let view = Interest {
        center: [0; 3],
        radius: 1,
    };
    let mut sender = Replicator::with_window(BUDGET, window).unwrap();
    let mut replica = Replica::with_window(window).unwrap();
    let mut batches = 0;
    let mut bytes = 0;
    let mut max_in_flight = 0;
    let start = Instant::now();
    let send = async {
        loop {
            while let Some(packet) = sender.prepare_next(&world, view).unwrap() {
                bytes += packet.len();
                batches += 1;
                server.send_event(packet).await?;
            }
            max_in_flight = max_in_flight.max(sender.in_flight());
            if sender.in_flight() == 0 {
                break;
            }
            let ack = client_ack(&server).await?;
            sender.acknowledge(ack);
        }
        Ok::<_, io::Error>(())
    };
    let receive = async {
        while replica.entities().len() < ENTITIES {
            let packet = client.recv_event().await?;
            let ack = replica
                .apply(&packet)
                .map_err(|e| io::Error::other(format!("{e:?}")))?;
            client.send_event(&ack.to_be_bytes()).await?;
        }
        Ok::<_, io::Error>(())
    };
    tokio::try_join!(send, receive)?;
    let elapsed_us = start.elapsed().as_micros() as u64;
    assert!(
        world
            .iter()
            .all(|(id, entity)| replica.entities().get(id) == Some(&entity.payload))
    );
    assert_eq!(sender.acknowledged(), batches);
    assert_eq!(sender.in_flight(), 0);
    let paths = path.finish().await?;
    assert!(
        paths
            .iter()
            .all(|stats| stats.dropped == 0 && stats.queue_dropped == 0)
    );
    Ok(json!({
        "window": window, "base_rtt_ms": 100, "loss_per_mille": 0,
        "entity_count": ENTITIES, "converged_entities": replica.entities().len(),
        "payload_bytes": PAYLOAD, "batch_budget": BUDGET, "batches": batches,
        "acknowledged": sender.acknowledged(), "max_in_flight": max_in_flight,
        "wire_payload_bytes": bytes, "elapsed_us": elapsed_us,
    }))
}

async fn client_ack(session: &Session) -> io::Result<u64> {
    let bytes = session.recv_event().await?;
    let bytes = bytes.try_into().map_err(|_| io::ErrorKind::InvalidData)?;
    Ok(u64::from_be_bytes(bytes))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let mut runs = Vec::new();
    for window in [1, 16] {
        runs.push(
            timeout(Duration::from_secs(20), run(window))
                .await
                .map_err(|_| io::ErrorKind::TimedOut)??,
        );
    }
    println!(
        "{}",
        json!({
            "schema": "peach-net.replication/1", "commit": env::var("GITHUB_SHA").ok(),
            "os": env::consts::OS, "network": "impaired_loopback", "runs": runs,
        })
    );
    Ok(())
}

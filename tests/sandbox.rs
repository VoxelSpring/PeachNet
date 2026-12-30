//! Two builders compete for one cell. The winner reconnects before confirming
//! either the material debit or the first replica update.
use std::{collections::BTreeMap, io, time::Duration};

use peach_net::{
    Mode, Outcome, Session,
    authority::{Authority, Checkpoint, Decision},
    quic::LocalRoom,
    replication::{Entity, Interest, Replica, Replicator},
};
use tokio::time::timeout;

async fn join(room: &mut LocalRoom, mode: Mode) -> io::Result<(Session, Session)> {
    let (client, server) = room.connect().await?;
    tokio::try_join!(Session::open(client, mode), Session::open(server, mode))
}

async fn build(mode: Mode) -> io::Result<()> {
    let mut room = LocalRoom::new()?;
    let (a, peer_a) = join(&mut room, mode).await?;
    let (b, peer_b) = join(&mut room, mode).await?;
    let initial = Checkpoint {
        tick: 0,
        ack: 0,
        state: 1u32,
    };
    let mut alice = Authority::new(initial.clone());
    let mut bob = Authority::new(initial);
    let old = alice.connect();
    let other = bob.connect();
    let mut world = BTreeMap::new();
    let request = 1_u64.to_be_bytes();
    tokio::try_join!(a.send_event(&request), b.send_event(&request))?;
    let (first, second) = tokio::try_join!(peer_a.recv_event(), peer_b.recv_event())?;
    let mut place = |boards: &u32| {
        let remaining = boards.checked_sub(1).ok_or("no material")?;
        if world.contains_key(&9) {
            return Err("occupied");
        }
        world.insert(
            9,
            Entity {
                position: [3, 0, 1],
                payload: vec![1],
            },
        );
        Ok(remaining)
    };
    assert_eq!(
        alice.step(
            &old,
            1,
            u64::from_be_bytes(first.try_into().unwrap()),
            &mut place
        ),
        Ok(Decision::Command(Outcome::Applied))
    );
    assert_eq!(
        bob.step(
            &other,
            1,
            u64::from_be_bytes(second.try_into().unwrap()),
            place
        ),
        Err("occupied")
    );
    assert_eq!(bob.checkpoint().ack, 0);
    let view = Interest {
        center: [0; 3],
        radius: 4,
    };
    let mut sender = Replicator::new(128).unwrap();
    let mut replica = Replica::default();
    peer_a
        .send_event(sender.prepare(&world, view).unwrap().unwrap())
        .await?;
    assert_eq!(replica.apply(&a.recv_event().await?), Ok(1));
    drop((peer_a, a));

    let (again, replacement) = join(&mut room, mode).await?;
    let lease = alice.connect();
    assert!(!alice.disconnect(&old));
    again.send_event(&request).await?;
    let retry = u64::from_be_bytes(replacement.recv_event().await?.try_into().unwrap());
    assert_eq!(
        alice.step(&lease, 2, retry, |_| -> Result<_, ()> {
            panic!("repeated charge")
        }),
        Ok(Decision::Command(Outcome::Duplicate))
    );
    replacement
        .send_event(&alice.checkpoint().ack.to_be_bytes())
        .await?;
    assert_eq!(again.recv_event().await?, request);
    replacement
        .send_event(sender.prepare(&world, view).unwrap().unwrap())
        .await?;
    let ack = replica.apply(&again.recv_event().await?).unwrap();
    again.send_event(&ack.to_be_bytes()).await?;
    let received = replacement.recv_event().await?;
    assert!(sender.acknowledge(u64::from_be_bytes(received.try_into().unwrap())));
    assert_eq!(sender.prepare(&world, view), Ok(None));
    assert_eq!(replica.entities(), &BTreeMap::from([(9, vec![1])]));
    assert_eq!(alice.checkpoint().state, 0);
    assert_eq!(bob.checkpoint().state, 1);
    assert_eq!(world.len(), 1);
    Ok(())
}

#[tokio::test]
async fn quic_contended_build_and_resume() -> io::Result<()> {
    timeout(Duration::from_secs(10), build(Mode::Quic))
        .await
        .unwrap()
}

#[cfg(feature = "kcp")]
#[tokio::test]
async fn kcp_contended_build_and_resume() -> io::Result<()> {
    timeout(Duration::from_secs(10), build(Mode::Kcp { conv: 11 }))
        .await
        .unwrap()
}

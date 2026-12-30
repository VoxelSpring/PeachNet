use std::collections::BTreeMap;

use peach_net::replication::{DeltaError, Entity, Interest, Replica, Replicator};

const VIEW: Interest = Interest {
    center: [0; 3],
    radius: 4,
};

fn entity(x: i64, byte: u8) -> Entity {
    Entity {
        position: [x, 0, 0],
        payload: vec![byte],
    }
}

#[test]
fn retries_freeze_the_baseline_and_leaving_interest_removes_the_entity() {
    let mut world = BTreeMap::from([(1, entity(-4, 5)), (2, entity(5, 7))]);
    let mut server = Replicator::new(1024).unwrap();
    let mut client = Replica::default();
    assert!(!server.acknowledge(1));
    let first = server.prepare(&world, VIEW).unwrap().unwrap().to_vec();
    assert_eq!(client.apply(&first), Ok(1));
    assert_eq!(client.entities(), &BTreeMap::from([(1, vec![5])]));
    world.insert(1, entity(-5, 8));
    world.insert(2, entity(3, 9));
    assert!(!server.acknowledge(2));
    let retry = server.prepare(&world, VIEW).unwrap().unwrap();
    assert_eq!(retry, first);
    assert_eq!(client.apply(retry), Ok(1));
    assert!(server.acknowledge(1));
    let next = server.prepare(&world, VIEW).unwrap().unwrap();
    assert_eq!(client.apply(next), Ok(2));
    assert_eq!(client.apply(&first), Ok(2));
    assert_eq!(client.entities(), &BTreeMap::from([(2, vec![9])]));
    assert!(!server.acknowledge(1));
    assert!(server.acknowledge(2));
    assert_eq!(server.prepare(&world, VIEW), Ok(None));
    world.clear();
    assert_eq!(
        client.apply(server.prepare(&world, VIEW).unwrap().unwrap()),
        Ok(3)
    );
    assert!(client.entities().is_empty());
}

#[test]
fn a_continuously_dirty_entity_cannot_starve_its_neighbors() {
    let mut world = BTreeMap::from([
        (0, entity(0, 0)),
        (1, entity(0, 1)),
        (u64::MAX, entity(0, 2)),
    ]);
    let mut server = Replicator::new(19).unwrap();
    let mut client = Replica::default();
    for sequence in 1..=3 {
        world.insert(0, entity(0, sequence));
        let packet = server.prepare(&world, VIEW).unwrap().unwrap();
        assert_eq!(packet.len(), 19);
        let ack = client.apply(packet).unwrap();
        assert!(server.acknowledge(ack));
    }
    assert_eq!(client.entities().len(), 3);
    assert_eq!(
        client.apply(server.prepare(&world, VIEW).unwrap().unwrap()),
        Ok(4)
    );
    assert_eq!(client.entities()[&0], [3]);
}

#[test]
fn corrupt_or_oversized_deltas_cannot_partially_advance_the_client() {
    assert!(Replicator::new(18).is_err());
    assert!(Replicator::new(1025).is_err());
    assert!(
        !Interest {
            center: [i64::MIN; 3],
            radius: 4
        }
        .contains([i64::MAX; 3])
    );
    let mut world = BTreeMap::from([(1, entity(0, 5)), (2, entity(0, 6))]);
    let mut server = Replicator::new(64).unwrap();
    let mut client = Replica::default();
    let mut packet = server.prepare(&world, VIEW).unwrap().unwrap().to_vec();
    assert_eq!(
        client.apply(&packet[..packet.len() - 1]),
        Err(DeltaError::Malformed)
    );
    packet[7] = 2;
    assert_eq!(client.apply(&packet), Err(DeltaError::Gap { expected: 1 }));
    packet[7] = 1;
    packet.copy_within(8..16, 19);
    assert_eq!(client.apply(&packet), Err(DeltaError::Malformed));
    assert!(client.entities().is_empty());
    assert_eq!(client.ack(), 0);
    assert!(server.acknowledge(1));
    for size in [0, 47] {
        world.get_mut(&2).unwrap().payload = vec![0; size];
        assert_eq!(
            server.prepare(&world, VIEW),
            Err(DeltaError::InvalidEntity(2))
        );
    }
}

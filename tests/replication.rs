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

#[test]
fn pipelining_converges_in_fewer_ack_rounds_even_with_reverse_delivery() {
    let world = (0..64).map(|id| (id, entity(0, id as u8))).collect();
    for window in [1, 4, 16, 64] {
        let mut sender = Replicator::with_window(19, window).unwrap();
        let mut receiver = Replica::with_window(window).unwrap();
        let mut rounds = 0;
        loop {
            let mut packets = Vec::new();
            while let Some(packet) = sender.prepare_next(&world, VIEW).unwrap() {
                packets.push(packet.to_vec());
            }
            if packets.is_empty() {
                break;
            }
            assert!(sender.in_flight() <= window);
            // A single simulated RTT delivers a whole window, newest first.
            for packet in packets.iter().rev() {
                receiver.apply(packet).unwrap();
            }
            assert!(sender.acknowledge(receiver.ack()));
            assert_eq!(sender.in_flight(), 0);
            rounds += 1;
        }
        assert_eq!(rounds, 64 / window);
        assert_eq!(receiver.entities().len(), 64);
        assert_eq!(sender.acknowledged(), 64);
    }
}

#[test]
fn lost_batch_ack_and_reconnect_preserve_frozen_changes_and_deletions() {
    let mut world = BTreeMap::from([(1, entity(0, 5)), (2, entity(0, 6))]);
    let mut sender = Replicator::with_window(19, 4).unwrap();
    let mut receiver = Replica::with_window(4).unwrap();
    let first = sender.prepare_next(&world, VIEW).unwrap().unwrap().to_vec();
    let second = sender.prepare_next(&world, VIEW).unwrap().unwrap().to_vec();
    assert_eq!(receiver.apply(&second), Ok(0));
    assert!(receiver.entities().is_empty());
    // An edit can follow the unacknowledged version of the same entity.
    world.insert(1, entity(0, 9));
    let third = sender.prepare_next(&world, VIEW).unwrap().unwrap().to_vec();
    world.remove(&2);
    let fourth = sender.prepare_next(&world, VIEW).unwrap().unwrap().to_vec();
    assert_eq!(sender.prepare_next(&world, VIEW), Ok(None));
    assert_eq!(receiver.apply(&fourth), Ok(0));
    assert_eq!(receiver.apply(&third), Ok(0));
    assert!(!sender.acknowledge(5));
    // After reconnecting, retained sender/receiver state resumes the gap.
    assert_eq!(sender.prepare(&world, VIEW).unwrap().unwrap(), first);
    for packet in sender.pending() {
        receiver.apply(packet).unwrap();
    }
    assert_eq!(receiver.ack(), 4);
    assert_eq!(receiver.entities(), &BTreeMap::from([(1, vec![9])]));
    // Drop that ACK, replay the entire window, and cumulatively acknowledge it.
    for packet in sender.pending() {
        assert_eq!(receiver.apply(packet), Ok(4));
    }
    assert!(sender.acknowledge(4));
    assert!(!sender.acknowledge(3));
    assert_eq!(sender.prepare_next(&world, VIEW), Ok(None));
}

#[test]
fn out_of_order_buffers_validate_before_mutating_and_bound_the_gap() {
    use peach_net::replication::MAX_REPLICATION_WINDOW;
    for window in [0, MAX_REPLICATION_WINDOW + 1] {
        assert!(matches!(
            Replica::with_window(window),
            Err(DeltaError::InvalidWindow)
        ));
        assert!(matches!(
            Replicator::with_window(19, window),
            Err(DeltaError::InvalidWindow)
        ));
    }
    let world = BTreeMap::from([(1, entity(0, 5)), (2, entity(0, 6)), (3, entity(0, 7))]);
    let mut sender = Replicator::with_window(19, 3).unwrap();
    let mut receiver = Replica::with_window(2).unwrap();
    let first = sender.prepare_next(&world, VIEW).unwrap().unwrap().to_vec();
    let second = sender.prepare_next(&world, VIEW).unwrap().unwrap().to_vec();
    let third = sender.prepare_next(&world, VIEW).unwrap().unwrap().to_vec();
    assert_eq!(receiver.apply(&third), Err(DeltaError::Gap { expected: 1 }));
    assert_eq!(
        receiver.apply(&second[..second.len() - 1]),
        Err(DeltaError::Malformed)
    );
    assert_eq!(receiver.apply(&second), Ok(0));
    let mut altered = second.clone();
    *altered.last_mut().unwrap() = 8;
    assert_eq!(receiver.apply(&altered), Err(DeltaError::Malformed));
    assert_eq!(receiver.apply(&first), Ok(2));
    assert_eq!(receiver.entities()[&2], [6]);
    assert!(sender.acknowledge(2));
    assert_eq!(sender.in_flight(), 1);
    assert_eq!(sender.pending().next(), Some(third.as_slice()));
    assert_eq!(receiver.apply(&third), Ok(3));
    assert!(sender.acknowledge(3));
}

#[test]
fn one_scan_windows_match_individual_batches_across_edits_and_interest_changes() {
    let mut world: BTreeMap<_, _> = (0..128).map(|id| (id, entity(0, id as u8))).collect();
    let mut serial = Replicator::with_window(64, 7).unwrap();
    let mut bulk = Replicator::with_window(64, 7).unwrap();
    let mut replica = Replica::with_window(7).unwrap();
    for round in 0..4 {
        match round {
            1 => {
                for id in (0..128).step_by(3) {
                    world.insert(id, entity(0, 42));
                }
            }
            2 => {
                world.retain(|id, _| id % 2 == 0);
            }
            3 => {
                for value in world.values_mut() {
                    value.position = [9; 3];
                }
            }
            _ => {}
        }
        loop {
            let mut expected = Vec::new();
            while let Some(packet) = serial.prepare_next(&world, VIEW).unwrap() {
                expected.push(packet.to_vec());
            }
            let actual: Vec<_> = bulk
                .prepare_window(&world, VIEW)
                .unwrap()
                .map(<[u8]>::to_vec)
                .collect();
            assert_eq!(actual, expected);
            if actual.is_empty() {
                break;
            }
            assert_eq!(bulk.prepare_window(&world, VIEW).unwrap().len(), 0);
            for packet in actual.iter().rev() {
                replica.apply(packet).unwrap();
            }
            assert!(serial.acknowledge(replica.ack()));
            assert!(bulk.acknowledge(replica.ack()));
        }
    }
    assert!(replica.entities().is_empty());
}

#[test]
fn invalid_bulk_input_keeps_pending_bytes_and_sequence_unchanged() {
    let mut world = BTreeMap::from([(1, entity(0, 1)), (2, entity(0, 2))]);
    let mut sender = Replicator::with_window(19, 4).unwrap();
    let first = sender.prepare_next(&world, VIEW).unwrap().unwrap().to_vec();
    world.insert(
        3,
        Entity {
            position: [0; 3],
            payload: vec![0; 2],
        },
    );
    assert!(matches!(
        sender.prepare_window(&world, VIEW),
        Err(DeltaError::InvalidEntity(3))
    ));
    assert_eq!(sender.pending().collect::<Vec<_>>(), [first.as_slice()]);
    world.remove(&3);
    let next: Vec<_> = sender
        .prepare_window(&world, VIEW)
        .unwrap()
        .map(<[u8]>::to_vec)
        .collect();
    assert_eq!(next.len(), 1);
    assert_eq!(u64::from_be_bytes(next[0][..8].try_into().unwrap()), 2);
}

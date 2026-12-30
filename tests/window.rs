use peach_net::{
    MAX_SNAPSHOT_BYTES,
    authority::Checkpoint,
    prediction::{Prediction, decode_inputs},
};

#[test]
fn only_an_ack_releases_room_in_a_full_snapshot() {
    let start = Checkpoint {
        tick: 1,
        ack: 10,
        state: 0,
    };
    let mut p = Prediction::new(start, 3, |state, &input: &u8| *state += input);
    assert_eq!(p.encode_pending(|&i| [i; 508]).unwrap(), None);
    assert!(p.encode_pending(|_| []).is_err());
    for i in [1, 2, 3] {
        p.predict(i).unwrap();
    }
    let packet = p.encode_pending(|&i| [i; 508]).unwrap().unwrap();
    assert_eq!(packet.len(), MAX_SNAPSHOT_BYTES);
    assert_eq!(
        p.encode_pending(|&i| [i; 508]).unwrap().as_ref(),
        Some(&packet)
    );
    assert_eq!(p.pending().len(), 3);
    let entries = decode_inputs::<508>(&packet).unwrap().collect::<Vec<_>>();
    assert_eq!(entries, [(11, &[1; 508]), (12, &[2; 508])]);
    p.reconcile(Checkpoint {
        tick: 2,
        ack: 11,
        state: 1,
    })
    .unwrap();
    let next = p.encode_pending(|&i| [i; 508]).unwrap().unwrap();
    let entries = decode_inputs::<508>(&next).unwrap().collect::<Vec<_>>();
    assert_eq!(entries, [(12, &[2; 508]), (13, &[3; 508])]);
}

#[test]
fn reject_partial_records_empty_windows_and_wrapped_ids() {
    assert!(decode_inputs::<0>(&[1; 9]).is_err());
    assert!(decode_inputs::<2>(&[1; 9]).is_err());
    assert!(decode_inputs::<1>(&[1; 8]).is_err());
    assert!(decode_inputs::<1>(&[0; 9]).is_err());
    assert!(decode_inputs::<1>(&[1; MAX_SNAPSHOT_BYTES + 1]).is_err());
    assert!(decode_inputs::<1>(&[255; 10]).is_err());
    assert_eq!(
        decode_inputs::<1>(&[255; 9]).unwrap().next(),
        Some((u64::MAX, &[255]))
    );
}

use peach_net::{
    Outcome,
    authority::{Authority, Checkpoint, Decision},
    history::{History, RewindError, Scene},
    prediction::{Prediction, PredictionError, Reconciliation},
};

fn frame(tick: u64, ack: u64, state: i32) -> Checkpoint<i32> {
    Checkpoint { tick, ack, state }
}

#[test]
fn reconnect_restores_ack_and_replays_only_the_remaining_inputs() {
    let initial = frame(0, 0, 10);
    let mut slot = Authority::new(initial.clone());
    let mut local = Prediction::new(initial, 3, |s, input: &i32| *s += input);
    let old = slot.connect();
    for amount in [5, 2, 1] {
        local.predict(amount).unwrap();
    }
    assert_eq!(*local.state(), 18);
    assert_eq!(local.predict(7), Err(PredictionError::Full));
    // The server clipped the first move. The reply was lost before disconnect.
    let applied = Ok::<_, ()>(Decision::Command(Outcome::Applied));
    assert_eq!(slot.step(&old, 5, 1, |s| Ok(s + 3)), applied);
    let live = slot.connect();
    assert!(!slot.disconnect(&old));
    let never = |_: &i32| -> Result<i32, ()> { panic!("unexpected simulation") };
    assert_eq!(slot.step(&old, 6, 2, never), Ok(Decision::Inactive));
    assert_eq!(
        slot.step(&live, 6, 1, never),
        Ok(Decision::Command(Outcome::Duplicate))
    );
    assert_eq!(slot.step(&live, 5, 2, never), Ok(Decision::StaleTick));
    assert_eq!(
        slot.step(&live, 6, 3, never),
        Ok(Decision::Command(Outcome::Gap { expected: 2 }))
    );
    assert_eq!(slot.step(&live, 6, 2, |_| Err("occupied")), Err("occupied"));
    assert_eq!(slot.checkpoint(), &frame(5, 1, 13));
    assert_eq!(
        local.reconcile(slot.checkpoint().clone()),
        Ok(Reconciliation::Accepted { replayed: 2 })
    );
    assert_eq!(*local.state(), 16);
    let mut resumed = Authority::new(slot.checkpoint().clone());
    let next = resumed.connect();
    assert_eq!(resumed.step(&live, 6, 2, never), Ok(Decision::Inactive));
    for (id, input) in local.pending() {
        assert_eq!(resumed.step(&next, id + 4, id, |s| Ok(s + input)), applied);
    }
    assert_eq!(
        local.reconcile(resumed.checkpoint().clone()),
        Ok(Reconciliation::Accepted { replayed: 0 })
    );
    assert_eq!(local.confirmed(), &frame(7, 3, 16));
    assert_eq!(local.pending().len(), 0);
    assert!(resumed.disconnect(&next));
    assert!(!resumed.is_active(&next));
}

#[test]
fn invalid_frames_and_counter_exhaustion_never_discard_unacked_input() {
    let mut p = Prediction::new(frame(9, u64::MAX - 1, 10), 2, |s, input: &i32| *s += input);
    assert_eq!(p.predict(3), Ok(u64::MAX));
    assert_eq!(p.predict(1), Err(PredictionError::IdExhausted));
    assert_eq!(
        p.reconcile(frame(10, 0, 0)),
        Err(PredictionError::AckRegressed)
    );
    assert_eq!(
        p.reconcile(frame(9, u64::MAX, 0)),
        Ok(Reconciliation::Stale)
    );
    assert_eq!(p.pending().next(), Some((u64::MAX, &3)));
    assert_eq!(*p.state(), 13);
    let mut p = Prediction::new(frame(9, 1, 0), 2, |s, input: &i32| *s += input);
    p.predict(4).unwrap();
    assert_eq!(p.reconcile(frame(10, 3, 0)), Err(PredictionError::AckAhead));
    assert_eq!(
        p.reconcile(frame(10, 1, -1)),
        Ok(Reconciliation::Accepted { replayed: 1 })
    );
    assert_eq!(*p.state(), 3);
}

#[test]
fn a_shot_checks_the_target_and_moving_barrier_at_one_exact_tick() {
    let mut history = History::new(4);
    let scene = |targets, cover| Scene { targets, cover };
    assert!(history.record(10, scene(8, 6)));
    assert!(history.record(11, scene(5, 7)));
    assert!(!history.record(11, scene(9, 9)));
    assert!(history.record(13, scene(6, 3)));
    let hit = |view| history.rewind(13, view).map(|s| s.targets < s.cover);
    assert_eq!(hit(10), Ok(false));
    assert_eq!(hit(11), Ok(true));
    assert_eq!(hit(12), Err(RewindError::Missing));
    assert_eq!(hit(13), Ok(false));
    assert_eq!(hit(14), Err(RewindError::Future));
    assert_eq!(history.rewind(16, 11), Err(RewindError::Expired));
    assert!(history.record(25, scene(1, 2)));
    assert_eq!(history.rewind(25, 13), Err(RewindError::Expired));
    assert_eq!(history.rewind(25, 24), Err(RewindError::Missing));
}

//! Benchmark-only movement rules and wire format shared by both exercises.
use std::collections::BTreeMap;

use peach_net::{
    Outcome,
    authority::{Authority, Checkpoint, Decision, Lease},
    prediction::{Prediction, Reconciliation},
};
use serde_json::{Value, json};

pub const HZ: u64 = 60;
pub const INPUTS: u64 = 120;
const BLOCKED: u64 = 30;
const START: Checkpoint<i32> = Checkpoint {
    tick: 0,
    ack: 0,
    state: 0,
};

fn movement(player: usize, id: u64) -> u8 {
    ((player as u64 + id) % 3 + 1) as u8
}

fn simulate(state: &mut i32, input: &u8) {
    *state += i32::from(*input);
}

type Motion = Prediction<i32, u8, fn(&mut i32, &u8)>;

pub struct Client {
    player: usize,
    motion: Motion,
    sent: Vec<u64>,
    ack_us: Vec<u64>,
    replayed: usize,
    corrected_us: Option<u64>,
    correction: u32,
}

impl Client {
    pub fn new(player: usize) -> Self {
        Self {
            player,
            motion: Prediction::new(START, INPUTS as usize, simulate),
            sent: Vec::new(),
            ack_us: Vec::new(),
            replayed: 0,
            corrected_us: None,
            correction: 0,
        }
    }

    /// Reliable mode sends each input once. The lossy exercise repeats the
    /// contiguous unacknowledged window on each new datagram, including drain.
    pub fn produce(&mut self, tick: u64, now_us: u64, repeat: bool) -> Option<Vec<u8>> {
        if tick <= INPUTS {
            let delta = movement(self.player, tick);
            assert_eq!(self.motion.predict(delta).unwrap(), tick);
            self.sent.push(now_us);
            if !repeat {
                let mut data = tick.to_be_bytes().to_vec();
                data.push(delta);
                return Some(data);
            }
        }
        if !repeat || self.done() {
            return None;
        }
        let mut data = (self.motion.confirmed().ack + 1).to_be_bytes().to_vec();
        data.extend(self.motion.pending().map(|(_, &delta)| delta));
        Some(data)
    }

    pub fn receive(&mut self, tick: u64, packet: &[u8], now_us: u64) {
        assert_eq!(packet.len(), 12);
        let ack = u64::from_be_bytes(packet[..8].try_into().unwrap());
        let state = i32::from_be_bytes(packet[8..].try_into().unwrap());
        let before = *self.motion.state();
        let frame = Checkpoint { tick, ack, state };
        if let Reconciliation::Accepted { replayed } = self.motion.reconcile(frame).unwrap() {
            self.replayed += replayed;
            for &start in &self.sent[self.ack_us.len()..ack as usize] {
                self.ack_us.push(now_us - start);
            }
            let distance = self.motion.state().abs_diff(before);
            if distance != 0 {
                assert!(self.corrected_us.replace(now_us).is_none());
                self.correction = distance;
            }
        }
    }

    pub fn done(&self) -> bool {
        self.motion.confirmed().ack == INPUTS
    }
}

pub struct Server {
    slot: Authority<i32>,
    lease: Lease,
    waiting: BTreeMap<u64, u8>,
    divergence: Option<(u64, u64)>,
}

impl Server {
    pub fn new() -> Self {
        let mut slot = Authority::new(START);
        let lease = slot.connect();
        Self {
            slot,
            lease,
            waiting: BTreeMap::new(),
            divergence: None,
        }
    }

    pub fn receive(&mut self, packet: &[u8]) {
        assert!((9..=8 + INPUTS as usize).contains(&packet.len()));
        let first = u64::from_be_bytes(packet[..8].try_into().unwrap());
        assert!((1..=INPUTS).contains(&first));
        for (offset, &delta) in packet[8..].iter().enumerate() {
            let id = first + offset as u64;
            assert!(id <= INPUTS && (1..=3).contains(&delta));
            if id > self.slot.checkpoint().ack {
                self.waiting.entry(id).or_insert(delta);
            }
        }
    }

    pub fn step(&mut self, tick: u64, now_us: u64) -> [u8; 12] {
        let id = self.slot.checkpoint().ack + 1;
        if let Some(delta) = self.waiting.remove(&id) {
            // Only the server sees a barrier at input 30. Record the first
            // disagreement at the same input ID rather than comparing raw ticks.
            let mut expected = self.slot.checkpoint().state;
            simulate(&mut expected, &delta);
            let result = self.slot.step(&self.lease, tick, id, |&state| {
                Ok::<_, ()>(if id == BLOCKED { state } else { expected })
            });
            assert_eq!(result, Ok(Decision::Command(Outcome::Applied)));
            if self.slot.checkpoint().state != expected {
                assert!(self.divergence.replace((tick, now_us)).is_none());
            }
        }
        let frame = self.slot.checkpoint();
        let mut packet = [0; 12];
        packet[..8].copy_from_slice(&frame.ack.to_be_bytes());
        packet[8..].copy_from_slice(&frame.state.to_be_bytes());
        packet
    }
}

pub fn distribution(mut values: Vec<u64>) -> Value {
    values.sort_unstable();
    let rank = |p: usize| values[(p * values.len()).div_ceil(100) - 1];
    json!({"samples": values.len(), "p50": rank(50), "p95": rank(95), "p99": rank(99), "max": rank(100)})
}

/// Validate against an independent sum as well as comparing both peers.
pub fn verify<'a>(pairs: impl Iterator<Item = (&'a Client, &'a Server)>) -> Value {
    let mut delays = Vec::new();
    let mut recovery = Vec::new();
    let mut distances = Vec::new();
    let mut first = u64::MAX;
    let mut replayed = 0;
    for (client, server) in pairs {
        let final_state: i32 = (1..=INPUTS)
            .filter(|&id| id != BLOCKED)
            .map(|id| i32::from(movement(client.player, id)))
            .sum();
        assert!(client.done() && client.motion.pending().len() == 0);
        assert_eq!(server.slot.checkpoint().ack, INPUTS);
        assert_eq!(server.slot.checkpoint().state, final_state);
        assert_eq!(*client.motion.state(), final_state);
        assert_eq!(client.motion.confirmed().state, final_state);
        assert_eq!(client.ack_us.len(), INPUTS as usize);
        assert_eq!(
            client.correction,
            u32::from(movement(client.player, BLOCKED))
        );
        let (tick, divergent_us) = server.divergence.unwrap();
        first = first.min(tick);
        recovery.push(
            client
                .corrected_us
                .unwrap()
                .checked_sub(divergent_us)
                .unwrap(),
        );
        distances.push(u64::from(client.correction));
        delays.extend_from_slice(&client.ack_us);
        replayed += client.replayed;
    }
    json!({
        "converged_players": recovery.len(), "inputs_acked": delays.len(),
        "input_ack_us": distribution(delays), "replayed_inputs": replayed,
        "first_divergence_tick": first, "recovery_us": distribution(recovery),
        "correction_units": distribution(distances),
    })
}

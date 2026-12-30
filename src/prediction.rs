//! Bounded local prediction with contiguous input IDs and authoritative replay.

use std::{collections::VecDeque, io};

use crate::{MAX_SNAPSHOT_BYTES, authority::Checkpoint};

const HEADER: usize = 8;

/// Decode the first input ID and fixed-size records without allocating. Use
/// the same N as the encoder. Validate game values and the per-player window
/// before queuing. Older IDs can be present in several successive snapshots.
pub fn decode_inputs<const N: usize>(
    data: &[u8],
) -> io::Result<impl ExactSizeIterator<Item = (u64, &[u8; N])>> {
    if !(1..=MAX_SNAPSHOT_BYTES - HEADER).contains(&N)
        || !(HEADER + N..=MAX_SNAPSHOT_BYTES).contains(&data.len())
        || !(data.len() - HEADER).is_multiple_of(N)
    {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let first = u64::from_be_bytes(data[..HEADER].try_into().unwrap());
    let records = data[HEADER..].chunks_exact(N);
    if first == 0 || first.checked_add(records.len() as u64 - 1).is_none() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(records.enumerate().map(move |(i, value)| {
        (first + i as u64, value.try_into().unwrap())
    }))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PredictionError {
    Full,
    IdExhausted,
    AckRegressed,
    AckAhead,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reconciliation {
    Stale,
    Accepted { replayed: usize },
}

/// Use the same deterministic, side-effect-free movement function on both ends.
/// Separate audiovisual effects and durable actions from replayable simulation.
pub struct Prediction<S, I, F> {
    confirmed: Checkpoint<S>,
    predicted: S,
    last_id: u64,
    inputs: VecDeque<I>,
    capacity: usize,
    simulate: F,
}

impl<S: Clone, I, F: Fn(&mut S, &I)> Prediction<S, I, F> {
    pub fn new(initial: Checkpoint<S>, capacity: usize, simulate: F) -> Self {
        Self {
            predicted: initial.state.clone(),
            last_id: initial.ack,
            confirmed: initial,
            inputs: VecDeque::new(),
            capacity,
            simulate,
        }
    }

    pub fn confirmed(&self) -> &Checkpoint<S> {
        &self.confirmed
    }

    pub fn state(&self) -> &S {
        &self.predicted
    }

    /// Re-send the oldest pending inputs first, including after reconnecting.
    pub fn pending(&self) -> impl ExactSizeIterator<Item = (u64, &I)> {
        let ack = self.confirmed.ack;
        self.inputs
            .iter()
            .enumerate()
            .map(move |(i, input)| (ack + i as u64 + 1, input))
    }

    /// Encode as many of the oldest pending inputs as fit one snapshot. Send
    /// this each tick until acknowledged, including when the player is idle.
    /// The wire format is a big-endian starting ID and contiguous N-byte items.
    /// Both endpoints must agree on the game format and width in advance.
    pub fn encode_pending<const N: usize>(
        &self,
        encode: impl Fn(&I) -> [u8; N],
    ) -> io::Result<Option<Vec<u8>>> {
        if !(1..=MAX_SNAPSHOT_BYTES - HEADER).contains(&N) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if self.inputs.is_empty() {
            return Ok(None);
        }
        let count = self.inputs.len().min((MAX_SNAPSHOT_BYTES - HEADER) / N);
        let mut data = Vec::with_capacity(HEADER + count * N);
        data.extend_from_slice(&(self.confirmed.ack + 1).to_be_bytes());
        for input in self.inputs.iter().take(count) {
            data.extend_from_slice(&encode(input));
        }
        Ok(Some(data))
    }

    /// A full window applies backpressure. No unacknowledged input is evicted.
    pub fn predict(&mut self, input: I) -> Result<u64, PredictionError> {
        if self.inputs.len() >= self.capacity {
            return Err(PredictionError::Full);
        }
        let id = self
            .last_id
            .checked_add(1)
            .ok_or(PredictionError::IdExhausted)?;
        (self.simulate)(&mut self.predicted, &input);
        self.inputs.push_back(input);
        self.last_id = id;
        Ok(id)
    }

    /// Accept only a newer tick with a plausible cumulative ACK. A newer
    /// world update may correct the player even when the ACK stays the same.
    pub fn reconcile(&mut self, frame: Checkpoint<S>) -> Result<Reconciliation, PredictionError> {
        if frame.tick <= self.confirmed.tick {
            return Ok(Reconciliation::Stale);
        }
        if frame.ack < self.confirmed.ack {
            return Err(PredictionError::AckRegressed);
        }
        if frame.ack > self.last_id {
            return Err(PredictionError::AckAhead);
        }
        let count = (frame.ack - self.confirmed.ack) as usize;
        self.inputs.drain(..count);
        self.predicted.clone_from(&frame.state);
        for input in &self.inputs {
            (self.simulate)(&mut self.predicted, input);
        }
        self.confirmed = frame;
        Ok(Reconciliation::Accepted {
            replayed: self.inputs.len(),
        })
    }
}

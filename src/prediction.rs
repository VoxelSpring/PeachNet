//! Bounded local prediction with contiguous input IDs and authoritative replay.

use std::collections::VecDeque;

use crate::authority::Checkpoint;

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

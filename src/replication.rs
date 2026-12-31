//! Acknowledged entity changes for a single observer. Use a dedicated logical
//! event channel and reset both ends together when replacing a world/baseline.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::quic::MAX_EVENT_BYTES;

const HEADER: usize = 8;
const ENTRY: usize = 8 + 2;
/// Hard cap on outstanding batches and buffered out-of-order deltas.
pub const MAX_REPLICATION_WINDOW: usize = 64;

type Changes = BTreeMap<u64, Vec<u8>>;

/// Coordinates are visibility metadata in game-defined units. Encode all
/// replicated fields (including visible transforms) in the nonempty payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entity {
    pub position: [i64; 3],
    pub payload: Vec<u8>,
}

/// Inclusive axis-aligned interest cube, safe across signed world boundaries.
#[derive(Clone, Copy, Debug)]
pub struct Interest {
    pub center: [i64; 3],
    pub radius: u64,
}

impl Interest {
    pub fn contains(self, position: [i64; 3]) -> bool {
        self.center
            .into_iter()
            .zip(position)
            .all(|(a, b)| a.abs_diff(b) <= self.radius)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeltaError {
    InvalidBudget,
    InvalidWindow,
    InvalidEntity(u64),
    SequenceExhausted,
    Malformed,
    Gap { expected: u64 },
}

/// Contiguous client state, also used internally to track queued changes.
#[derive(Debug)]
pub struct Replica {
    ack: u64,
    entities: BTreeMap<u64, Vec<u8>>,
    window: usize,
    buffered: BTreeMap<u64, Changes>,
}

impl Default for Replica {
    fn default() -> Self {
        Self {
            ack: 0,
            entities: BTreeMap::new(),
            window: 1,
            buffered: BTreeMap::new(),
        }
    }
}

impl Replica {
    /// Buffer at most this many consecutive batches, publishing only a
    /// contiguous prefix. Must match or exceed the sender's in-flight window.
    pub fn with_window(window: usize) -> Result<Self, DeltaError> {
        if !(1..=MAX_REPLICATION_WINDOW).contains(&window) {
            return Err(DeltaError::InvalidWindow);
        }
        Ok(Self {
            window,
            ..Self::default()
        })
    }

    pub fn entities(&self) -> &BTreeMap<u64, Vec<u8>> {
        &self.entities
    }

    pub fn ack(&self) -> u64 {
        self.ack
    }

    /// Return the cumulative ACK to echo, even for a duplicate. The entire
    /// delta must validate before any additions or deletions become visible.
    pub fn apply(&mut self, packet: &[u8]) -> Result<u64, DeltaError> {
        if !(HEADER + ENTRY..=MAX_EVENT_BYTES).contains(&packet.len()) {
            return Err(DeltaError::Malformed);
        }
        let sequence = u64::from_be_bytes(packet[..HEADER].try_into().unwrap());
        if sequence == 0 {
            return Err(DeltaError::Malformed);
        }
        if sequence <= self.ack {
            return Ok(self.ack);
        }
        if sequence - self.ack > self.window as u64 {
            return Err(DeltaError::Gap {
                expected: self.ack + 1,
            });
        }
        let mut changes = BTreeMap::new();
        let mut entries = &packet[HEADER..];
        while !entries.is_empty() {
            let (header, rest) = entries
                .split_at_checked(ENTRY)
                .ok_or(DeltaError::Malformed)?;
            let id = u64::from_be_bytes(header[..8].try_into().unwrap());
            let len = u16::from_be_bytes([header[8], header[9]]) as usize;
            let (data, tail) = rest.split_at_checked(len).ok_or(DeltaError::Malformed)?;
            if changes.insert(id, data.to_vec()).is_some() {
                return Err(DeltaError::Malformed);
            }
            entries = tail;
        }
        if let Some(previous) = self.buffered.get(&sequence) {
            if previous != &changes {
                return Err(DeltaError::Malformed);
            }
        } else {
            self.buffered.insert(sequence, changes);
        }
        while let Some(next) = self.ack.checked_add(1) {
            let Some(changes) = self.buffered.remove(&next) else {
                break;
            };
            for (id, data) in changes {
                if data.is_empty() {
                    self.entities.remove(&id);
                } else {
                    self.entities.insert(id, data);
                }
            }
            self.ack = next;
        }
        Ok(self.ack)
    }
}

/// Bounded reliable batches per observer. The default preserves stop-and-wait
/// behavior. Opt into pipelining with with_window and prepare_next.
/// Use independent snapshots for high-rate poses.
#[derive(Debug)]
pub struct Replicator {
    budget: usize,
    projected: Replica,
    committed: u64,
    pending: VecDeque<Vec<u8>>,
    window: usize,
    next_id: u64,
}

impl Replicator {
    /// Maximum total bytes per event, including IDs and field lengths.
    pub fn new(budget: usize) -> Result<Self, DeltaError> {
        Self::with_window(budget, 1)
    }

    /// Pipeline at most window batches. Use Replica::with_window on the peer
    /// and retransmit outstanding bytes unchanged after a lost ACK/reconnect.
    pub fn with_window(budget: usize, window: usize) -> Result<Self, DeltaError> {
        if !(HEADER + ENTRY + 1..=MAX_EVENT_BYTES).contains(&budget) {
            return Err(DeltaError::InvalidBudget);
        }
        if !(1..=MAX_REPLICATION_WINDOW).contains(&window) {
            return Err(DeltaError::InvalidWindow);
        }
        Ok(Self {
            budget,
            projected: Replica::default(),
            committed: 0,
            pending: VecDeque::new(),
            window,
            next_id: 0,
        })
    }

    /// Supply all potentially visible entities the observer is allowed to see.
    /// A removed or out-of-interest entity emits a tombstone. Retries return
    /// exactly the frozen bytes, so the receiver can safely repeat its ACK.
    pub fn prepare(
        &mut self,
        world: &BTreeMap<u64, Entity>,
        view: Interest,
    ) -> Result<Option<&[u8]>, DeltaError> {
        if !self.pending.is_empty() {
            return Ok(self.pending.front().map(Vec::as_slice));
        }
        self.prepare_next(world, view)
    }

    /// Encode a new batch against all already queued changes, not just the
    /// acknowledged prefix. None means no changes or a full window. Use
    /// in_flight() to distinguish them and pending() for frozen retries.
    pub fn prepare_next(
        &mut self,
        world: &BTreeMap<u64, Entity>,
        view: Interest,
    ) -> Result<Option<&[u8]>, DeltaError> {
        if self.queue_batches(world, view, 1)? == 0 {
            return Ok(None);
        }
        Ok(self.pending.back().map(Vec::as_slice))
    }

    /// Fill the available window after scanning candidates and known entities
    /// once. Returns only newly queued batches; pending() retains all retries.
    /// Invalid entities or sequence exhaustion leave the entire window unchanged.
    pub fn prepare_window(
        &mut self,
        world: &BTreeMap<u64, Entity>,
        view: Interest,
    ) -> Result<impl ExactSizeIterator<Item = &[u8]>, DeltaError> {
        let before = self.pending.len();
        self.queue_batches(world, view, self.window - before)?;
        Ok(self.pending.iter().skip(before).map(Vec::as_slice))
    }

    fn queue_batches(
        &mut self,
        world: &BTreeMap<u64, Entity>,
        view: Interest,
        limit: usize,
    ) -> Result<usize, DeltaError> {
        let limit = limit.min(self.window - self.pending.len());
        if limit == 0 {
            return Ok(0);
        }
        let known = &self.projected.entities;
        let mut dirty = BTreeSet::new();
        for (&id, entity) in world {
            if !view.contains(entity.position) {
                continue;
            }
            if entity.payload.is_empty() || entity.payload.len() > self.budget - HEADER - ENTRY {
                return Err(DeltaError::InvalidEntity(id));
            }
            if known.get(&id) != Some(&entity.payload) {
                dirty.insert(id);
            }
        }
        for &id in known.keys() {
            if world
                .get(&id)
                .is_none_or(|entity| !view.contains(entity.position))
            {
                dirty.insert(id);
            }
        }
        if dirty.is_empty() {
            return Ok(0);
        }
        let mut sequence = self
            .projected
            .ack
            .checked_add(1)
            .ok_or(DeltaError::SequenceExhausted)?;
        let mut bytes = Vec::with_capacity(self.budget);
        bytes.extend_from_slice(&sequence.to_be_bytes());
        let mut batches = Vec::with_capacity(limit);
        let mut next_id = self.next_id;
        // Resume at the first change that didn't fit, even if lower IDs keep moving.
        let start = self.next_id;
        for &id in dirty.range(start..).chain(dirty.range(..start)) {
            let data = world
                .get(&id)
                .filter(|entity| view.contains(entity.position))
                .map_or(&[][..], |entity| entity.payload.as_slice());
            if bytes.len() + ENTRY + data.len() > self.budget {
                batches.push(bytes);
                next_id = id;
                if batches.len() == limit {
                    bytes = Vec::new();
                    break;
                }
                sequence = sequence
                    .checked_add(1)
                    .ok_or(DeltaError::SequenceExhausted)?;
                bytes = Vec::with_capacity(self.budget);
                bytes.extend_from_slice(&sequence.to_be_bytes());
            }
            bytes.extend_from_slice(&id.to_be_bytes());
            bytes.extend_from_slice(&(data.len() as u16).to_be_bytes());
            bytes.extend_from_slice(data);
            next_id = id.wrapping_add(1);
        }
        if !bytes.is_empty() {
            batches.push(bytes);
        }
        let count = batches.len();
        for bytes in batches {
            self.projected
                .apply(&bytes)
                .expect("internally encoded delta");
            self.pending.push_back(bytes);
        }
        self.next_id = next_id;
        Ok(count)
    }

    /// Frozen outstanding batches, oldest first. A cumulative ACK can cover
    /// several batches, even when earlier individual ACKs were lost.
    pub fn pending(&self) -> impl ExactSizeIterator<Item = &[u8]> {
        self.pending.iter().map(Vec::as_slice)
    }

    pub fn in_flight(&self) -> usize {
        self.pending.len()
    }

    pub fn acknowledged(&self) -> u64 {
        self.committed
    }

    /// Accept a newer cumulative ACK only within the prepared prefix.
    pub fn acknowledge(&mut self, sequence: u64) -> bool {
        if sequence <= self.committed || sequence > self.projected.ack {
            return false;
        }
        let count = (sequence - self.committed) as usize;
        self.pending.drain(..count);
        self.committed = sequence;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_window_that_exhausts_sequence_ids_is_not_partially_queued() {
        let mut sender = Replicator::with_window(19, 2).unwrap();
        sender.projected.ack = u64::MAX - 1;
        sender.committed = u64::MAX - 1;
        let world = BTreeMap::from([
            (
                1,
                Entity {
                    position: [0; 3],
                    payload: vec![1],
                },
            ),
            (
                2,
                Entity {
                    position: [0; 3],
                    payload: vec![2],
                },
            ),
        ]);
        let view = Interest {
            center: [0; 3],
            radius: 1,
        };
        assert!(matches!(
            sender.prepare_window(&world, view),
            Err(DeltaError::SequenceExhausted)
        ));
        assert!(sender.pending.is_empty());
        assert!(sender.projected.entities.is_empty());
        assert_eq!(sender.projected.ack, u64::MAX - 1);
        assert_eq!(sender.next_id, 0);
    }
}

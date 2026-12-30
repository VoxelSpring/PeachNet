//! Acknowledged entity changes for a single observer. Use a dedicated logical
//! event channel and reset both ends together when replacing a world/baseline.

use std::collections::{BTreeMap, BTreeSet};

use crate::quic::MAX_EVENT_BYTES;

const HEADER: usize = 8;
const ENTRY: usize = 8 + 2;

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
    InvalidEntity(u64),
    SequenceExhausted,
    Malformed,
    Gap { expected: u64 },
}

/// Client view, also used as the server's last acknowledged baseline.
#[derive(Default, Debug)]
pub struct Replica {
    ack: u64,
    entities: BTreeMap<u64, Vec<u8>>,
}

impl Replica {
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
        if sequence != self.ack + 1 {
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
            if changes.insert(id, data).is_some() {
                return Err(DeltaError::Malformed);
            }
            entries = tail;
        }
        for (id, data) in changes {
            if data.is_empty() {
                self.entities.remove(&id);
            } else {
                self.entities.insert(id, data.to_vec());
            }
        }
        self.ack = sequence;
        Ok(sequence)
    }
}

/// One in-flight reliable batch per observer. Later edits coalesce in the
/// world while awaiting ACK. Use independent snapshots for high-rate poses.
#[derive(Debug)]
pub struct Replicator {
    budget: usize,
    baseline: Replica,
    pending: Option<Vec<u8>>,
    next_id: u64,
}

impl Replicator {
    /// Maximum total bytes per event, including IDs and field lengths.
    pub fn new(budget: usize) -> Result<Self, DeltaError> {
        if !(HEADER + ENTRY + 1..=MAX_EVENT_BYTES).contains(&budget) {
            return Err(DeltaError::InvalidBudget);
        }
        Ok(Self {
            budget,
            baseline: Replica::default(),
            pending: None,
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
        if self.pending.is_some() {
            return Ok(self.pending.as_deref());
        }
        let known = &self.baseline.entities;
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
            return Ok(None);
        }
        let sequence = self
            .baseline
            .ack
            .checked_add(1)
            .ok_or(DeltaError::SequenceExhausted)?;
        let mut bytes = Vec::with_capacity(self.budget);
        bytes.extend_from_slice(&sequence.to_be_bytes());
        // Resume at the first change that didn't fit, even if lower IDs keep moving.
        let start = self.next_id;
        for &id in dirty.range(start..).chain(dirty.range(..start)) {
            let data = world
                .get(&id)
                .filter(|entity| view.contains(entity.position))
                .map_or(&[][..], |entity| entity.payload.as_slice());
            if bytes.len() + ENTRY + data.len() > self.budget {
                self.next_id = id;
                break;
            }
            bytes.extend_from_slice(&id.to_be_bytes());
            bytes.extend_from_slice(&(data.len() as u16).to_be_bytes());
            bytes.extend_from_slice(data);
            self.next_id = id.wrapping_add(1);
        }
        self.pending = Some(bytes);
        Ok(self.pending.as_deref())
    }

    /// Only the exact outstanding sequence advances the baseline.
    pub fn acknowledge(&mut self, sequence: u64) -> bool {
        let Some(packet) = self.pending.as_ref() else {
            return false;
        };
        if self.baseline.ack.checked_add(1) != Some(sequence) {
            return false;
        }
        self.baseline
            .apply(packet)
            .expect("internally encoded delta");
        self.pending = None;
        true
    }
}

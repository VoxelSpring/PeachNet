//! Per-player authority. Keep one slot per authenticated player and world.
//! Only the server assigns ticks and associates a connection with a lease.

use std::sync::Arc;

use crate::{CommandCursor, Outcome};

/// The complete authoritative state and its last contiguous input ID.
/// Save all three fields together and use a fresh slot for a new world.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint<S> {
    pub tick: u64,
    pub ack: u64,
    pub state: S,
}

/// Server-local handle. Never take this value or a player identity from the wire.
#[derive(Clone, Debug)]
pub struct Lease(Arc<()>);

/// Result of one attempted input. Rejected inputs do not consume their ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Inactive,
    StaleTick,
    Command(Outcome),
}

/// An in-memory authority. Replacing a connection preserves its checkpoint.
#[derive(Debug)]
pub struct Authority<S> {
    current: Option<Lease>,
    checkpoint: Checkpoint<S>,
}

impl<S> Authority<S> {
    pub fn new(checkpoint: Checkpoint<S>) -> Self {
        Self {
            current: None,
            checkpoint,
        }
    }

    /// Call after authentication. This also invalidates any previous lease.
    pub fn connect(&mut self) -> Lease {
        let lease = Lease(Arc::new(()));
        self.current = Some(lease.clone());
        lease
    }

    pub fn is_active(&self, lease: &Lease) -> bool {
        self.current
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(&active.0, &lease.0))
    }

    /// A delayed disconnect from a previous session cannot evict its replacement.
    pub fn disconnect(&mut self, lease: &Lease) -> bool {
        if !self.is_active(lease) {
            return false;
        }
        self.current = None;
        true
    }

    pub fn checkpoint(&self) -> &Checkpoint<S> {
        &self.checkpoint
    }

    /// Admit at most one new input per server tick. The callback computes a
    /// replacement state. A failed calculation leaves the slot unchanged.
    /// For durable edits commit state, ID and tick together before returning Ok.
    pub fn step<E>(
        &mut self,
        lease: &Lease,
        tick: u64,
        id: u64,
        apply: impl FnOnce(&S) -> Result<S, E>,
    ) -> Result<Decision, E> {
        if !self.is_active(lease) {
            return Ok(Decision::Inactive);
        }
        if tick <= self.checkpoint.tick && id > self.checkpoint.ack {
            return Ok(Decision::StaleTick);
        }
        let mut cursor = CommandCursor::resume(self.checkpoint.ack);
        let outcome = cursor.apply(id, || {
            let state = apply(&self.checkpoint.state)?;
            self.checkpoint = Checkpoint {
                tick,
                ack: id,
                state,
            };
            Ok::<_, E>(())
        })?;
        Ok(Decision::Command(outcome))
    }
}

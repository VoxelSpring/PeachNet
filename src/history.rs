//! Server-side lag compensation. Store targets and dynamic cover together.
//! The game chooses a validated view tick and performs its own spatial query.

use std::collections::VecDeque;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scene<T, C> {
    pub targets: T,
    pub cover: C,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RewindError {
    Future,
    Expired,
    Missing,
}

/// Retains exact, immutable samples for at most max_age + 1 distinct ticks.
pub struct History<T, C> {
    max_age: u32,
    frames: VecDeque<(u64, Scene<T, C>)>,
}

impl<T, C> History<T, C> {
    pub fn new(max_age: u32) -> Self {
        Self {
            max_age,
            frames: VecDeque::new(),
        }
    }

    /// Reject duplicate and out-of-order samples. Holes remain explicit.
    pub fn record(&mut self, tick: u64, scene: Scene<T, C>) -> bool {
        if self.frames.back().is_some_and(|(last, _)| tick <= *last) {
            return false;
        }
        while self
            .frames
            .front()
            .is_some_and(|(old, _)| tick - old > u64::from(self.max_age))
        {
            self.frames.pop_front();
        }
        self.frames.push_back((tick, scene));
        true
    }

    /// Use the current server tick even if recording has temporarily stopped.
    /// Never fall back to the nearest sample or the live state for a gap.
    pub fn rewind(&self, now: u64, view: u64) -> Result<&Scene<T, C>, RewindError> {
        let age = now.checked_sub(view).ok_or(RewindError::Future)?;
        if age > u64::from(self.max_age) {
            return Err(RewindError::Expired);
        }
        let index = self
            .frames
            .binary_search_by_key(&view, |(tick, _)| *tick)
            .map_err(|_| RewindError::Missing)?;
        Ok(&self.frames[index].1)
    }
}

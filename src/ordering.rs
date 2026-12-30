//! Ordered, idempotent command application across transport reconnects.

/// Keep one cursor per player and world, on the authoritative side.
/// Commands start at one. Persist the last committed ID atomically alongside
/// the inventory/world change. A connection reset must not reset this cursor.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CommandCursor(u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Applied,
    Duplicate,
    /// Request replay beginning at the missing ID, then retry this command.
    Gap {
        expected: u64,
    },
}

impl CommandCursor {
    pub fn resume(committed: u64) -> Self {
        Self(committed)
    }

    pub fn committed(&self) -> u64 {
        self.0
    }

    /// Only the next contiguous command invokes the callback. Its error leaves
    /// the cursor unchanged. The callback must not leave a partial edit on error.
    pub fn apply<E>(
        &mut self,
        id: u64,
        commit: impl FnOnce() -> Result<(), E>,
    ) -> Result<Outcome, E> {
        if id <= self.0 {
            return Ok(Outcome::Duplicate);
        }
        let expected = self.0 + 1;
        if id != expected {
            return Ok(Outcome::Gap { expected });
        }
        commit()?;
        self.0 = id;
        Ok(Outcome::Applied)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_successful_commit_advances_the_cursor() {
        let mut cursor = CommandCursor::default();
        let never = || -> Result<(), ()> { panic!("unexpected edit") };
        assert_eq!(cursor.apply(2, never), Ok(Outcome::Gap { expected: 1 }));
        assert_eq!(cursor.apply(1, || Err("occupied")), Err("occupied"));
        assert_eq!(cursor.committed(), 0);
        assert_eq!(cursor.apply(1, || Ok::<_, ()>(())), Ok(Outcome::Applied));
        assert_eq!(cursor.apply(1, never), Ok(Outcome::Duplicate));
        assert_eq!(
            CommandCursor::resume(u64::MAX).apply(u64::MAX, never),
            Ok(Outcome::Duplicate)
        );
    }
}

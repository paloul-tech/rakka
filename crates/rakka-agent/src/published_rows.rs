//! The count a history publish returns.

/// How many history rows one publish appended to an entity's sink.
///
/// It must be used: a settle pass adds every publish of its own into its
/// report's `history_flushed`, and a step that publishes cannot drop its count
/// without the compiler saying so. A caller that reports no progress discards
/// it with `let _` (issues #272, #278).
#[must_use]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PublishedRows(pub(crate) usize);

impl std::ops::Add for PublishedRows {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self(self.0 + other.0)
    }
}

impl std::ops::AddAssign for PublishedRows {
    fn add_assign(&mut self, other: Self) {
        self.0 += other.0;
    }
}

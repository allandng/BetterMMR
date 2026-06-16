//! MMR rating model, match format, and the dynamic search-radius broadening law.
//!
//! These are pure value types with no synchronization; they are cheap to copy
//! and are shared freely across threads.

use std::time::Duration;

/// Matchmaking Rating, in rating points. A wider spread between two parties
/// means a less fair match.
pub type Mmr = i32;

/// The shape of a match: `team_count` teams of `team_size` players each.
///
/// e.g. a 5v5 game is `MatchFormat { team_size: 5, team_count: 2 }`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MatchFormat {
    pub team_size: usize,
    pub team_count: usize,
}

impl MatchFormat {
    pub const fn new(team_size: usize, team_count: usize) -> Self {
        Self { team_size, team_count }
    }

    /// Total players required to fill a match.
    #[inline]
    pub const fn total_players(&self) -> usize {
        self.team_size * self.team_count
    }
}

/// The law governing how a ticket's acceptable MMR window grows the longer it
/// waits. A freshly-queued ticket only matches very close opponents; a ticket
/// that has waited a long time accepts an ever-wider band so it is not starved.
///
/// `radius(t) = min(base + growth_per_sec * t, max_radius)`
#[derive(Clone, Copy, Debug)]
pub struct BroadenConfig {
    /// Initial half-width of the acceptable MMR window (± points).
    pub base_radius: i32,
    /// How many rating points the window widens per second of waiting.
    pub growth_per_sec: f64,
    /// Hard cap on the half-width so matches never become arbitrarily unfair.
    pub max_radius: i32,
}

impl BroadenConfig {
    pub const fn new(base_radius: i32, growth_per_sec: f64, max_radius: i32) -> Self {
        Self { base_radius, growth_per_sec, max_radius }
    }

    /// The acceptable MMR half-width for a ticket that has waited `waited`.
    ///
    /// Monotonically non-decreasing in `waited` and clamped to `[base, max]`.
    #[inline]
    pub fn radius_at(&self, waited: Duration) -> i32 {
        let grown = self.base_radius as f64 + self.growth_per_sec * waited.as_secs_f64();
        // Clamp into [base_radius, max_radius]; base <= max is an invariant the
        // constructor callers uphold, asserted in debug builds.
        debug_assert!(self.base_radius <= self.max_radius);
        grown.clamp(self.base_radius as f64, self.max_radius as f64) as i32
    }
}

impl Default for BroadenConfig {
    fn default() -> Self {
        // Start at ±50, widen 25/s, never exceed ±500.
        Self::new(50, 25.0, 500)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn radius_grows_and_clamps() {
        let c = BroadenConfig::new(50, 25.0, 300);
        assert_eq!(c.radius_at(Duration::ZERO), 50);
        assert_eq!(c.radius_at(Duration::from_secs(4)), 150);
        assert_eq!(c.radius_at(Duration::from_secs(1000)), 300); // clamped
    }

    #[test]
    fn format_total() {
        assert_eq!(MatchFormat::new(5, 2).total_players(), 10);
        assert_eq!(MatchFormat::new(1, 2).total_players(), 2);
    }
}

//! Match assembly: packing parties into fixed-size teams.
//!
//! The hard concurrency work (claiming, commit barrier, index eviction) lives in
//! [`crate::engine`]. This module holds the pure, single-threaded packing logic
//! and the resulting [`Match`] value, so the packing algorithm can be tested in
//! isolation.

use crate::mmr::{MatchFormat, Mmr};
use crate::ticket::Ticket;
use std::sync::Arc;
use std::time::Instant;

pub type MatchId = u64;

/// A formed, committed match.
#[derive(Clone)]
pub struct Match {
    pub id: MatchId,
    pub region: crate::region::RegionId,
    /// `team_count` teams, each holding tickets summing to exactly `team_size`
    /// players.
    pub teams: Vec<Vec<Arc<Ticket>>>,
    /// When the match was committed (for latency measurement).
    pub formed_at: Instant,
    /// MMR spread (max party MMR − min party MMR) across all members.
    pub mmr_spread: i32,
}

impl Match {
    /// Flattened list of every ticket in the match.
    pub fn tickets(&self) -> impl Iterator<Item = &Arc<Ticket>> {
        self.teams.iter().flatten()
    }

    /// Every player id in the match.
    pub fn player_ids(&self) -> Vec<crate::ticket::PlayerId> {
        self.tickets().flat_map(|t| t.party.iter().copied()).collect()
    }
}

/// Attempt to pack `candidates` into `format.team_count` teams of exactly
/// `format.team_size` players each, never splitting a party across teams.
///
/// Uses **first-fit-decreasing** (parties placed largest-first into the first
/// team with room). Returns the chosen tickets grouped by team, or `None` if a
/// perfect fill could not be assembled from these candidates (the caller will
/// retry next tick, by which point the broadening window admits more parties).
///
/// FFD bin-packing into fixed bins is a heuristic — it can miss a packing that
/// exists — but party sizes are tiny (≤ `team_size`) and the candidate set is
/// re-gathered every tick, so in practice fills converge quickly. Solo-only
/// queues (party size 1) always pack on the first try.
pub fn pack_into_teams(
    candidates: &[Arc<Ticket>],
    format: MatchFormat,
) -> Option<Vec<Vec<Arc<Ticket>>>> {
    let cap = format.team_size;
    // (remaining capacity, chosen ticket indices)
    let mut bins: Vec<(usize, Vec<usize>)> =
        (0..format.team_count).map(|_| (cap, Vec::new())).collect();

    // Order candidate indices by descending party size (the FFD heuristic).
    let mut order: Vec<usize> = (0..candidates.len()).collect();
    order.sort_unstable_by(|&a, &b| {
        candidates[b].party_size().cmp(&candidates[a].party_size())
    });

    let mut placed_players = 0usize;
    let need = format.total_players();
    for idx in order {
        let size = candidates[idx].party_size();
        if size > cap {
            continue; // un-placeable in this format; ignore.
        }
        if let Some(bin) = bins.iter_mut().find(|(rem, _)| *rem >= size) {
            bin.0 -= size;
            bin.1.push(idx);
            placed_players += size;
            if placed_players == need {
                break;
            }
        }
    }

    // A valid match requires every team filled exactly.
    if bins.iter().any(|(rem, _)| *rem != 0) {
        return None;
    }

    let teams = bins
        .into_iter()
        .map(|(_, idxs)| idxs.into_iter().map(|i| candidates[i].clone()).collect())
        .collect();
    Some(teams)
}

/// MMR spread (max − min representative MMR) across a set of tickets.
pub fn mmr_spread(tickets: &[Arc<Ticket>]) -> i32 {
    let mut lo = Mmr::MAX;
    let mut hi = Mmr::MIN;
    for t in tickets {
        lo = lo.min(t.mmr);
        hi = hi.max(t.mmr);
    }
    if tickets.is_empty() {
        0
    } else {
        hi - lo
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{PlayerId, TicketId};

    fn party(id: TicketId, size: usize) -> Arc<Ticket> {
        let players: Vec<PlayerId> = (0..size as u64).map(|i| id * 100 + i).collect();
        Arc::new(Ticket::new(id, players, 1500, 0, vec![0], id, Instant::now()))
    }

    #[test]
    fn packs_solos_into_5v5() {
        let fmt = MatchFormat::new(5, 2);
        let cands: Vec<_> = (0..10).map(|i| party(i, 1)).collect();
        let teams = pack_into_teams(&cands, fmt).expect("should fill");
        assert_eq!(teams.len(), 2);
        for team in &teams {
            let players: usize = team.iter().map(|t| t.party_size()).sum();
            assert_eq!(players, 5);
        }
    }

    #[test]
    fn packs_mixed_parties() {
        let fmt = MatchFormat::new(5, 2);
        // parties: 3, 2, 2, 1, 1, 1 = 10 players into two 5-teams.
        let cands = vec![
            party(1, 3),
            party(2, 2),
            party(3, 2),
            party(4, 1),
            party(5, 1),
            party(6, 1),
        ];
        let teams = pack_into_teams(&cands, fmt).expect("should fill");
        for team in &teams {
            let players: usize = team.iter().map(|t| t.party_size()).sum();
            assert_eq!(players, 5);
        }
    }

    #[test]
    fn insufficient_players_returns_none() {
        let fmt = MatchFormat::new(5, 2);
        let cands: Vec<_> = (0..9).map(|i| party(i, 1)).collect();
        assert!(pack_into_teams(&cands, fmt).is_none());
    }

    #[test]
    fn oversized_party_ignored() {
        let fmt = MatchFormat::new(2, 1); // 2 players, 1 team
        let cands = vec![party(1, 3), party(2, 1), party(3, 1)];
        let teams = pack_into_teams(&cands, fmt).expect("two solos fill the team");
        assert_eq!(teams[0].iter().map(|t| t.party_size()).sum::<usize>(), 2);
    }
}

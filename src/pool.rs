//! Per-region concurrent ticket pools.
//!
//! ## Sharding strategy
//!
//! The pool is sharded by **region**, which is the natural matchmaking axis: a
//! player is only ever matched inside their ping pool, so cross-region work is
//! rare and read-only. Each [`RegionPool`] owns a single `RwLock` over two
//! ordered indexes:
//!
//! * `by_mmr`  — `BTreeMap<(Mmr, TicketId), Arc<Ticket>>`, giving **O(log n + k)**
//!   range scans over an MMR window (the broadening search).
//! * `by_wait` — `BTreeMap<(seq, TicketId), Arc<Ticket>>`, giving **O(log n)**
//!   access to the oldest-waiting ticket (fairness / anti-starvation seed).
//!
//! There is **no global lock**: distinct regions never share a lock, and a
//! matcher only ever holds *its own* region's lock — and only one at a time —
//! so the lock graph has a single class with no nesting and is deadlock-free by
//! construction.
//!
//! The lock protects *index membership* only. Ownership of a ticket is decided
//! by the lock-free CAS in [`Ticket::try_claim`], never by the lock. A ticket
//! that is physically still in the index but no longer `Queued` (because a
//! matcher claimed it) is filtered out by `state()` during scans, so a stale
//! index entry is a performance footnote, never a correctness problem.

use crate::mmr::Mmr;
use crate::region::RegionId;
use crate::ticket::{Ticket, TicketId, TicketState};
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

/// The two ordered indexes for one region, guarded together.
#[derive(Default)]
struct Index {
    by_mmr: BTreeMap<(Mmr, TicketId), Arc<Ticket>>,
    by_wait: BTreeMap<(u64, TicketId), Arc<Ticket>>,
}

/// A single region's concurrent ticket pool.
pub struct RegionPool {
    pub region: RegionId,
    index: RwLock<Index>,
}

impl RegionPool {
    pub fn new(region: RegionId) -> Self {
        Self { region, index: RwLock::new(Index::default()) }
    }

    /// Number of index entries (Queued + not-yet-evicted). For diagnostics.
    pub fn len(&self) -> usize {
        self.index.read().expect("pool lock poisoned").by_wait.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Insert a ticket into both indexes. Called on registration.
    pub fn insert(&self, t: Arc<Ticket>) {
        let mut idx = self.index.write().expect("pool lock poisoned");
        idx.by_mmr.insert(t.mmr_key(), t.clone());
        idx.by_wait.insert(t.wait_key(), t);
    }

    /// Remove a ticket from both indexes. Idempotent.
    pub fn remove(&self, t: &Ticket) {
        let mut idx = self.index.write().expect("pool lock poisoned");
        idx.by_mmr.remove(&t.mmr_key());
        idx.by_wait.remove(&t.wait_key());
    }

    /// The oldest still-`Queued` tickets, up to `max`, in arrival order. Used as
    /// match *seeds* so the longest waiters (with the widest radius) match
    /// first. Stale non-Queued entries encountered while scanning are dropped
    /// from the index opportunistically (we re-acquire a write lock once if any
    /// were found).
    pub fn oldest_queued(&self, max: usize) -> Vec<Arc<Ticket>> {
        let mut seeds = Vec::with_capacity(max);
        let mut stale: Vec<(u64, TicketId)> = Vec::new();
        {
            let idx = self.index.read().expect("pool lock poisoned");
            for (k, t) in idx.by_wait.iter() {
                match t.state() {
                    TicketState::Queued => {
                        seeds.push(t.clone());
                        if seeds.len() == max {
                            break;
                        }
                    }
                    // Claimed: owned by some matcher right now; skip but keep
                    // (it may be released back to Queued).
                    TicketState::Claimed => {}
                    // Terminal: schedule eviction.
                    TicketState::Matched | TicketState::Cancelled => stale.push(*k),
                }
            }
        }
        if !stale.is_empty() {
            let mut idx = self.index.write().expect("pool lock poisoned");
            for k in stale {
                if let Some(t) = idx.by_wait.remove(&k) {
                    idx.by_mmr.remove(&t.mmr_key());
                }
            }
        }
        seeds
    }

    /// Whether this pool's index currently contains `t` (by its arrival key).
    /// Diagnostic / reconciliation use.
    pub fn contains(&self, t: &Ticket) -> bool {
        self.index
            .read()
            .expect("pool lock poisoned")
            .by_wait
            .contains_key(&t.wait_key())
    }

    /// Ids of all `Queued` tickets currently indexed here. Diagnostic use.
    pub fn queued_ids(&self) -> Vec<TicketId> {
        self.index
            .read()
            .expect("pool lock poisoned")
            .by_wait
            .values()
            .filter(|t| t.state() == TicketState::Queued)
            .map(|t| t.id)
            .collect()
    }

    /// All still-`Queued` tickets whose MMR lies within `[center - radius,
    /// center + radius]`, up to `limit`, returned in MMR order. This is the
    /// **O(log n + k)** broadening search.
    pub fn candidates_in_window(
        &self,
        center: Mmr,
        radius: i32,
        limit: usize,
    ) -> Vec<Arc<Ticket>> {
        let lo = (center.saturating_sub(radius), TicketId::MIN);
        let hi = (center.saturating_add(radius), TicketId::MAX);
        let idx = self.index.read().expect("pool lock poisoned");
        idx.by_mmr
            .range(lo..=hi)
            .filter(|(_, t)| t.state() == TicketState::Queued)
            .map(|(_, t)| t.clone())
            .take(limit)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn ticket(id: TicketId, mmr: Mmr, seq: u64) -> Arc<Ticket> {
        Arc::new(Ticket::new(id, vec![id], mmr, 0, vec![0], seq, Instant::now()))
    }

    #[test]
    fn window_search_is_bounded() {
        let p = RegionPool::new(0);
        for i in 0..100u64 {
            p.insert(ticket(i, (i as Mmr) * 10, i));
        }
        // Window around 500 ± 45 => mmr in [455, 545] => ids 46..=54.
        let c = p.candidates_in_window(500, 45, usize::MAX);
        let ids: Vec<_> = c.iter().map(|t| t.id).collect();
        assert_eq!(ids, vec![46, 47, 48, 49, 50, 51, 52, 53, 54]);
    }

    #[test]
    fn claimed_tickets_are_filtered() {
        let p = RegionPool::new(0);
        let a = ticket(1, 1000, 0);
        let b = ticket(2, 1005, 1);
        p.insert(a.clone());
        p.insert(b.clone());
        assert!(a.try_claim());
        let c = p.candidates_in_window(1000, 50, usize::MAX);
        assert_eq!(c.len(), 1);
        assert_eq!(c[0].id, 2);
        // Oldest-queued also skips the claimed one.
        let seeds = p.oldest_queued(10);
        assert_eq!(seeds.len(), 1);
        assert_eq!(seeds[0].id, 2);
    }
}

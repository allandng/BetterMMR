//! The BetterMMR engine: registration, cancellation, and the concurrent matcher
//! workers.
//!
//! ## Concurrency model
//!
//! * **Registry** — a *segmented* map (`REGISTRY_SHARDS` independent
//!   `RwLock<HashMap>`s, keyed by `ticket_id % SHARDS`) for O(1) lookup by id
//!   with no global lock. Registration and cancellation touch one shard.
//! * **Pools** — one [`RegionPool`] per region (see [`crate::pool`]). Matchers
//!   are sharded by region; a ticket multi-homed across its ping pool may be
//!   *seen* by several region matchers, but [`Ticket::try_claim`] guarantees it
//!   is *matched* in exactly one.
//! * **Output** — matches flow out over an `mpsc` channel (many matcher
//!   producers, one consumer), so emitting a match never contends a lock.
//!
//! ## Why this is deadlock-free
//!
//! A matcher acquires at most one pool lock at a time and never holds a pool
//! lock while acquiring a registry lock (or vice-versa). The claim/commit dance
//! that decides ownership uses *no* lock at all — only atomic CAS on each
//! ticket. With a single lock class per region and no nested acquisition, the
//! wait-for graph cannot contain a cycle.

use crate::matcher::{mmr_spread, pack_into_teams, Match, MatchId};
use crate::mmr::{BroadenConfig, MatchFormat, Mmr};
use crate::pool::RegionPool;
use crate::region::{LatencyMatrix, RegionId};
use crate::ticket::{CancelOutcome, PlayerId, Ticket, TicketId, TicketState};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const REGISTRY_SHARDS: usize = 64;

/// Tunables for the engine and its matcher workers.
#[derive(Clone, Copy, Debug)]
pub struct EngineConfig {
    pub format: MatchFormat,
    pub broaden: BroadenConfig,
    /// How many oldest-waiting tickets to try as match seeds per tick.
    pub seed_attempts: usize,
    /// Max candidates gathered from the MMR window per seed.
    pub candidate_limit: usize,
    /// How long a matcher sleeps after a tick that formed nothing.
    pub empty_backoff: Duration,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            format: MatchFormat::new(5, 2),
            broaden: BroadenConfig::default(),
            seed_attempts: 8,
            candidate_limit: 64,
            empty_backoff: Duration::from_micros(200),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegisterError {
    EmptyParty,
    /// Party larger than a single team can hold.
    PartyTooLarge { size: usize, team_size: usize },
    UnknownRegion(RegionId),
}

/// Tally of ticket states across the whole engine (for reconciliation).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StateCounts {
    pub queued: u64,
    pub claimed: u64,
    pub matched: u64,
    pub cancelled: u64,
}

impl StateCounts {
    pub fn total(&self) -> u64 {
        self.queued + self.claimed + self.matched + self.cancelled
    }
}

/// Result of [`Engine::reconcile_pools`] — registry vs. pool-index consistency.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoolReconciliation {
    /// Tickets the registry reports as `Queued`.
    pub queued_in_registry: u64,
    /// Of those, how many are present in *every* pool of their ping pool.
    pub queued_fully_homed: u64,
    /// Distinct `Queued` ticket ids found across all pool indexes.
    pub queued_distinct_in_pools: u64,
}

/// Live counters. All `Relaxed` — they are statistics, not synchronization.
#[derive(Default)]
pub struct Metrics {
    pub matches_formed: AtomicU64,
    pub players_matched: AtomicU64,
    /// Lost `try_claim` races (a proxy for cross-matcher contention).
    pub claim_contention: AtomicU64,
    /// Matches aborted at the commit barrier by a deferred cancel.
    pub aborts: AtomicU64,
    pub cancels_idle: AtomicU64,
    pub cancels_deferred: AtomicU64,
    pub cancels_too_late: AtomicU64,
}

pub struct Engine {
    config: EngineConfig,
    latency: LatencyMatrix,
    pools: Vec<RegionPool>,
    registry: Vec<RwLock<HashMap<TicketId, Arc<Ticket>>>>,
    seq: AtomicU64,
    next_ticket_id: AtomicU64,
    next_match_id: AtomicU64,
    pub metrics: Metrics,
}

impl Engine {
    pub fn new(config: EngineConfig, latency: LatencyMatrix) -> Arc<Self> {
        let n = latency.region_count();
        let pools = (0..n as RegionId).map(RegionPool::new).collect();
        let registry = (0..REGISTRY_SHARDS).map(|_| RwLock::new(HashMap::new())).collect();
        Arc::new(Self {
            config,
            latency,
            pools,
            registry,
            seq: AtomicU64::new(0),
            next_ticket_id: AtomicU64::new(1),
            next_match_id: AtomicU64::new(1),
            metrics: Metrics::default(),
        })
    }

    pub fn region_count(&self) -> usize {
        self.pools.len()
    }

    pub fn config(&self) -> &EngineConfig {
        &self.config
    }

    #[inline]
    fn shard(&self, id: TicketId) -> &RwLock<HashMap<TicketId, Arc<Ticket>>> {
        &self.registry[(id as usize) % REGISTRY_SHARDS]
    }

    /// Register a party and enqueue it across its ping pool. Returns the ticket
    /// id.
    pub fn register(
        &self,
        party: Vec<PlayerId>,
        mmr: Mmr,
        home: RegionId,
        max_rtt_ms: u32,
    ) -> Result<TicketId, RegisterError> {
        if party.is_empty() {
            return Err(RegisterError::EmptyParty);
        }
        if party.len() > self.config.format.team_size {
            return Err(RegisterError::PartyTooLarge {
                size: party.len(),
                team_size: self.config.format.team_size,
            });
        }
        if (home as usize) >= self.pools.len() {
            return Err(RegisterError::UnknownRegion(home));
        }

        let pools = self.latency.ping_pool(home, max_rtt_ms);
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let id = self.next_ticket_id.fetch_add(1, Ordering::Relaxed);
        let ticket = Arc::new(Ticket::new(
            id,
            party,
            mmr,
            home,
            pools.clone(),
            seq,
            Instant::now(),
        ));

        // Publish to the registry first, then to the pools. A matcher that finds
        // it in a pool can always resolve it; the reverse is not required.
        self.shard(id)
            .write()
            .expect("registry poisoned")
            .insert(id, ticket.clone());
        for &r in &pools {
            self.pools[r as usize].insert(ticket.clone());
        }
        Ok(id)
    }

    /// Look up a ticket's current state, if it still exists in the registry.
    pub fn ticket_state(&self, id: TicketId) -> Option<TicketState> {
        self.shard(id)
            .read()
            .expect("registry poisoned")
            .get(&id)
            .map(|t| t.state())
    }

    /// Request cancellation of a ticket.
    pub fn cancel(&self, id: TicketId) -> CancelOutcome {
        let ticket = {
            let shard = self.shard(id).read().expect("registry poisoned");
            match shard.get(&id) {
                Some(t) => t.clone(),
                None => return CancelOutcome::TooLate,
            }
        };
        let outcome = ticket.request_cancel();
        match outcome {
            CancelOutcome::Cancelled => {
                // Idle cancel: we own the eviction.
                self.evict_everywhere(&ticket);
                self.metrics.cancels_idle.fetch_add(1, Ordering::Relaxed);
            }
            CancelOutcome::Deferred => {
                // The owning matcher evicts on its abort/commit path.
                self.metrics.cancels_deferred.fetch_add(1, Ordering::Relaxed);
            }
            CancelOutcome::TooLate => {
                self.metrics.cancels_too_late.fetch_add(1, Ordering::Relaxed);
            }
        }
        outcome
    }

    /// Remove a ticket from every pool in its ping pool.
    fn evict_everywhere(&self, ticket: &Ticket) {
        for &r in &ticket.pools {
            self.pools[r as usize].remove(ticket);
        }
    }

    /// Release a set of claimed tickets. Those with a pending cancel are routed
    /// to Cancelled and evicted; the rest return to Queued (and stay indexed).
    fn release_all(&self, claimed: &[Arc<Ticket>]) {
        for t in claimed {
            // A deferred cancel routes the release to Cancelled; that cancel was
            // already counted in `cancel()`, so we only evict here.
            if t.release() == TicketState::Cancelled {
                self.evict_everywhere(t);
            }
        }
    }

    /// Try to form (and commit) a single match in `region`. Returns the match on
    /// success. This is the hot path; see the module docs for the safety model.
    pub fn form_one(&self, region: RegionId) -> Option<Match> {
        let pool = &self.pools[region as usize];
        let seeds = pool.oldest_queued(self.config.seed_attempts);
        let now = Instant::now();

        for seed in seeds {
            if seed.state() != TicketState::Queued {
                continue;
            }
            let waited = now.saturating_duration_since(seed.enqueued_at);
            let radius = self.config.broaden.radius_at(waited);
            let candidates =
                pool.candidates_in_window(seed.mmr, radius, self.config.candidate_limit);

            let Some(teams) = pack_into_teams(&candidates, self.config.format) else {
                continue;
            };

            // Flatten and claim in a deterministic order (ascending id). Order
            // is irrelevant for deadlock (claims are lock-free), but determinism
            // keeps the contention pattern reproducible.
            let mut chosen: Vec<Arc<Ticket>> = teams.iter().flatten().cloned().collect();
            chosen.sort_unstable_by_key(|t| t.id);

            // ---- Claim phase ----
            let mut claimed: Vec<Arc<Ticket>> = Vec::with_capacity(chosen.len());
            let mut all_claimed = true;
            for t in &chosen {
                if t.try_claim() {
                    claimed.push(t.clone());
                } else {
                    self.metrics.claim_contention.fetch_add(1, Ordering::Relaxed);
                    all_claimed = false;
                    break;
                }
            }
            if !all_claimed {
                self.release_all(&claimed);
                continue; // someone beat us to a member; try the next seed.
            }

            // ---- Commit barrier ----
            // A single veto check, then an all-or-nothing commit. A cancel that
            // lands in the tiny window after this check is a legitimate
            // "too-late" cancel (the player is in the match).
            if claimed.iter().any(|t| t.cancel_pending()) {
                self.metrics.aborts.fetch_add(1, Ordering::Relaxed);
                self.release_all(&claimed);
                continue;
            }

            let formed_at = Instant::now();
            for t in &claimed {
                t.force_commit();
            }
            for t in &claimed {
                self.evict_everywhere(t);
            }

            let total: usize = claimed.iter().map(|t| t.party_size()).sum();
            self.metrics.matches_formed.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .players_matched
                .fetch_add(total as u64, Ordering::Relaxed);

            return Some(Match {
                id: self.next_match_id.fetch_add(1, Ordering::Relaxed) as MatchId,
                region,
                mmr_spread: mmr_spread(&claimed),
                teams,
                formed_at,
            });
        }
        None
    }

    /// Spawn `matchers_per_region` worker threads per region. Each loops calling
    /// [`Engine::form_one`] until `stop` is set, sending formed matches on `tx`.
    pub fn spawn_matchers(
        self: &Arc<Self>,
        matchers_per_region: usize,
        tx: Sender<Match>,
        stop: Arc<AtomicBool>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();
        for region in 0..self.pools.len() as RegionId {
            for k in 0..matchers_per_region {
                let engine = Arc::clone(self);
                let tx = tx.clone();
                let stop = Arc::clone(&stop);
                let handle = thread::Builder::new()
                    .name(format!("bettermmr-matcher-r{region}-{k}"))
                    .spawn(move || {
                        while !stop.load(Ordering::Acquire) {
                            match engine.form_one(region) {
                                // Drained a match; immediately try again to keep
                                // up with bursts.
                                Some(m) => {
                                    if tx.send(m).is_err() {
                                        break; // consumer gone; shut down.
                                    }
                                }
                                None => thread::sleep(engine.config.empty_backoff),
                            }
                        }
                    })
                    .expect("spawn matcher");
                handles.push(handle);
            }
        }
        handles
    }

    /// Tally the state of every ticket still in the registry.
    pub fn snapshot_states(&self) -> StateCounts {
        let mut c = StateCounts::default();
        for shard in &self.registry {
            let map = shard.read().expect("registry poisoned");
            for t in map.values() {
                match t.state() {
                    TicketState::Queued => c.queued += 1,
                    TicketState::Claimed => c.claimed += 1,
                    TicketState::Matched => c.matched += 1,
                    TicketState::Cancelled => c.cancelled += 1,
                }
            }
        }
        c
    }

    /// Cross-reconcile the registry against the pool indexes (test/diagnostic).
    /// In a quiesced engine (no in-flight matchers), a healthy invariant is
    /// `queued_in_registry == queued_fully_homed == queued_distinct_in_pools`:
    /// every `Queued` registry ticket is present in *every* pool of its ping
    /// pool, and the pools contain no queued ticket the registry doesn't.
    pub fn reconcile_pools(&self) -> PoolReconciliation {
        use std::collections::HashSet;
        let mut queued_in_registry = 0u64;
        let mut queued_fully_homed = 0u64;
        for shard in &self.registry {
            let map = shard.read().expect("registry poisoned");
            for t in map.values() {
                if t.state() != TicketState::Queued {
                    continue;
                }
                queued_in_registry += 1;
                if t.pools.iter().all(|&r| self.pools[r as usize].contains(t)) {
                    queued_fully_homed += 1;
                }
            }
        }
        let mut distinct: HashSet<TicketId> = HashSet::new();
        for pool in &self.pools {
            distinct.extend(pool.queued_ids());
        }
        PoolReconciliation {
            queued_in_registry,
            queued_fully_homed,
            queued_distinct_in_pools: distinct.len() as u64,
        }
    }

    /// Drop terminal (Matched/Cancelled) tickets from the registry to bound
    /// memory in a long-running service. Pools already evict them. Returns the
    /// number pruned. (The stress test does *not* call this, so it can
    /// reconcile every ticket it created.)
    pub fn prune_terminal(&self) -> usize {
        let mut pruned = 0;
        for shard in &self.registry {
            let mut map = shard.write().expect("registry poisoned");
            map.retain(|_, t| {
                let keep = matches!(t.state(), TicketState::Queued | TicketState::Claimed);
                if !keep {
                    pruned += 1;
                }
                keep
            });
        }
        pruned
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn single_region_engine(format: MatchFormat) -> Arc<Engine> {
        let latency = LatencyMatrix::new(1);
        let cfg = EngineConfig { format, ..Default::default() };
        Engine::new(cfg, latency)
    }

    #[test]
    fn forms_a_simple_match() {
        let e = single_region_engine(MatchFormat::new(1, 2)); // 1v1
        let a = e.register(vec![1], 1500, 0, 0).unwrap();
        let b = e.register(vec![2], 1510, 0, 0).unwrap();
        let m = e.form_one(0).expect("should form a 1v1");
        assert_eq!(m.player_ids().len(), 2);
        assert_eq!(e.ticket_state(a), Some(TicketState::Matched));
        assert_eq!(e.ticket_state(b), Some(TicketState::Matched));
        assert!(e.form_one(0).is_none(), "no tickets left");
    }

    #[test]
    fn respects_mmr_window() {
        let e = single_region_engine(MatchFormat::new(1, 2));
        e.register(vec![1], 1000, 0, 0).unwrap();
        e.register(vec![2], 5000, 0, 0).unwrap(); // far outside base radius
        // Fresh tickets: base radius ±50, so 1000 and 5000 cannot match yet.
        assert!(e.form_one(0).is_none());
    }

    #[test]
    fn party_too_large_rejected() {
        let e = single_region_engine(MatchFormat::new(2, 2));
        let err = e.register(vec![1, 2, 3], 1500, 0, 0).unwrap_err();
        assert_eq!(err, RegisterError::PartyTooLarge { size: 3, team_size: 2 });
    }

    #[test]
    fn cancel_then_no_match() {
        let e = single_region_engine(MatchFormat::new(1, 2));
        let a = e.register(vec![1], 1500, 0, 0).unwrap();
        e.register(vec![2], 1500, 0, 0).unwrap();
        assert_eq!(e.cancel(a), CancelOutcome::Cancelled);
        assert!(e.form_one(0).is_none(), "one cancelled, can't fill 1v1");
        assert_eq!(e.ticket_state(a), Some(TicketState::Cancelled));
    }

    #[test]
    fn reconciliation_adds_up() {
        let e = single_region_engine(MatchFormat::new(1, 2));
        for i in 0..5 {
            e.register(vec![i], 1500, 0, 0).unwrap();
        }
        e.cancel(1);
        while e.form_one(0).is_some() {}
        let c = e.snapshot_states();
        assert_eq!(c.total(), 5);
        assert_eq!(c.cancelled, 1);
        // 4 remaining solos -> two 1v1 matches -> 4 matched, 0 queued.
        assert_eq!(c.matched, 4);
        assert_eq!(c.queued, 0);
        assert_eq!(c.claimed, 0);
    }
}

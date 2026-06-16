//! Distributed coordination layer.
//!
//! The in-process [`crate::engine::Engine`] is the ultra-low-latency hot path.
//! When BetterMMR is scaled horizontally across many nodes, those nodes must
//! agree on **who owns which ticket** so that two nodes never match the same
//! player. That agreement is the job of a [`DistributedStore`].
//!
//! Two implementations are provided:
//! * [`InMemoryStore`] — a single-process, faithful model of the Redis
//!   semantics (every multi-ticket claim is atomic under one lock, exactly as a
//!   Redis Lua script is atomic on the single-threaded server). It exists to
//!   *prove* the all-or-nothing claim contract in tests without a live server.
//! * [`crate::redis::RedisStore`] — the real thing, backed by Redis ZSETs and
//!   the Lua scripts defined below.
//!
//! ## Redis schema
//!
//! | Key                          | Type | Purpose                                            |
//! |------------------------------|------|----------------------------------------------------|
//! | `bmmr:pool:{region}`         | ZSET | members = ticket ids, score = MMR (range search)   |
//! | `bmmr:ticket:{id}`           | HASH | fields: `mmr region party state owner claim_exp`   |
//! | `bmmr:node:{node}:claims`    | SET  | ticket ids currently claimed by a node (for reaping)|
//!
//! ### Lifecycle / TTL
//!
//! Each `bmmr:ticket:{id}` hash carries a TTL refreshed by the client's
//! heartbeat (default 30 s). A player that disconnects stops heart-beating, so
//! the ticket hash and its ZSET membership expire automatically — this is the
//! eviction policy for crashed clients. A *claim* additionally carries a short
//! `claim_exp` (default 5 s): if the owning node dies mid-match, the claim
//! lapses and the ticket becomes claimable again, so a crashed matcher never
//! strands players. Recommend `maxmemory-policy noeviction` on the BetterMMR
//! Redis instance so tickets are never silently dropped under memory pressure;
//! capacity is managed by TTL, not LRU eviction.

use crate::mmr::Mmr;
use crate::region::RegionId;
use crate::ticket::TicketId;
use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

pub type NodeId = u64;

/// The minimal projection of a ticket needed for distributed coordination.
#[derive(Clone, Debug)]
pub struct TicketRecord {
    pub id: TicketId,
    pub mmr: Mmr,
    pub home: RegionId,
    pub pools: Vec<RegionId>,
    pub party_size: u32,
}

#[derive(Debug)]
pub enum StoreError {
    Backend(String),
    Protocol(String),
    Io(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::Backend(s) => write!(f, "backend error: {s}"),
            StoreError::Protocol(s) => write!(f, "protocol error: {s}"),
            StoreError::Io(s) => write!(f, "io error: {s}"),
        }
    }
}

impl std::error::Error for StoreError {}

pub type StoreResult<T> = Result<T, StoreError>;

/// Cross-node coordination of ticket ownership.
pub trait DistributedStore: Send + Sync {
    /// Register a ticket into the shared store and its region ZSETs.
    fn register(&self, rec: &TicketRecord) -> StoreResult<()>;

    /// Ticket ids in `region` with MMR within `[lo, hi]`, up to `limit`, in MMR
    /// order.
    ///
    /// This is a **coarse pre-filter**, not an authority: it returns tickets
    /// that are *candidates* for matching — `Queued`, plus `Claimed` tickets
    /// that have not yet committed (which remain pool-resident so an expired
    /// claim stays reclaimable). The atomic [`DistributedStore::claim`] is the
    /// sole authority on availability and will reject any candidate that is no
    /// longer claimable. Both backends return the same set.
    fn candidates(&self, region: RegionId, lo: Mmr, hi: Mmr, limit: usize) -> StoreResult<Vec<TicketId>>;

    /// Atomically claim every id in `ids` for `node`. **All-or-nothing**:
    /// returns `Ok(true)` only if this node now owns all of them; `Ok(false)` if
    /// any was unavailable (already validly claimed, not queued, or missing), in
    /// which case nothing is mutated. `now_ms`/`ttl_ms` drive claim expiry so a
    /// dead node's claims can be reaped.
    fn claim(&self, node: NodeId, ids: &[TicketId], ttl_ms: u64, now_ms: u64) -> StoreResult<bool>;

    /// Finalize claimed tickets into a match: mark Matched and remove from their
    /// region ZSETs. Only the owning node may commit.
    fn commit(&self, node: NodeId, ids: &[TicketId]) -> StoreResult<()>;

    /// Return claimed tickets to the queue (claim aborted). Honors a pending
    /// cancel by routing the ticket to Cancelled instead.
    fn release(&self, node: NodeId, ids: &[TicketId]) -> StoreResult<()>;

    /// Cancel a ticket (player left). Idle tickets go straight to Cancelled and
    /// are removed from ZSETs; claimed tickets are flagged so the owning node's
    /// release/commit honors it.
    fn cancel(&self, id: TicketId) -> StoreResult<()>;
}

// ---------------------------------------------------------------------------
// In-memory faithful model
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DState {
    Queued,
    Claimed,
    Matched,
    Cancelled,
}

#[derive(Clone, Debug)]
struct Entry {
    rec: TicketRecord,
    state: DState,
    owner: Option<NodeId>,
    claim_exp: u64,
    cancel_pending: bool,
}

#[derive(Default)]
struct Inner {
    tickets: HashMap<TicketId, Entry>,
    /// region -> ordered (mmr, id) set.
    pools: HashMap<RegionId, BTreeMap<(Mmr, TicketId), ()>>,
}

/// Single-process model of the Redis coordination semantics. Every mutating
/// method takes one lock for its whole duration, mirroring Redis's
/// single-threaded, atomic-per-script execution.
#[derive(Default)]
pub struct InMemoryStore {
    inner: Mutex<Inner>,
}

impl InMemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn remove_from_pools(inner: &mut Inner, rec: &TicketRecord) {
        for &r in &rec.pools {
            if let Some(z) = inner.pools.get_mut(&r) {
                z.remove(&(rec.mmr, rec.id));
            }
        }
    }
}

impl DistributedStore for InMemoryStore {
    fn register(&self, rec: &TicketRecord) -> StoreResult<()> {
        let mut inner = self.inner.lock().unwrap();
        for &r in &rec.pools {
            inner.pools.entry(r).or_default().insert((rec.mmr, rec.id), ());
        }
        inner.tickets.insert(
            rec.id,
            Entry {
                rec: rec.clone(),
                state: DState::Queued,
                owner: None,
                claim_exp: 0,
                cancel_pending: false,
            },
        );
        Ok(())
    }

    fn candidates(&self, region: RegionId, lo: Mmr, hi: Mmr, limit: usize) -> StoreResult<Vec<TicketId>> {
        let inner = self.inner.lock().unwrap();
        let Some(z) = inner.pools.get(&region) else {
            return Ok(Vec::new());
        };
        // Pool membership is exactly {Queued, Claimed} — terminal tickets are
        // ZREM'd on commit/cancel — which matches RedisStore's bare
        // ZRANGEBYSCORE. We only guard against an entry whose ticket vanished.
        let out = z
            .range((lo, TicketId::MIN)..=(hi, TicketId::MAX))
            .filter(|((_, id), _)| inner.tickets.contains_key(id))
            .map(|((_, id), _)| *id)
            .take(limit)
            .collect();
        Ok(out)
    }

    fn claim(&self, node: NodeId, ids: &[TicketId], ttl_ms: u64, now_ms: u64) -> StoreResult<bool> {
        let mut inner = self.inner.lock().unwrap();
        // Pass 1: verify all claimable. (Mirrors Lua pass 1.)
        for id in ids {
            match inner.tickets.get(id) {
                None => return Ok(false),
                Some(e) => {
                    let claimable = e.state == DState::Queued
                        || (e.state == DState::Claimed && e.claim_exp <= now_ms);
                    if !claimable {
                        return Ok(false);
                    }
                }
            }
        }
        // Pass 2: claim all.
        for id in ids {
            let e = inner.tickets.get_mut(id).expect("checked in pass 1");
            e.state = DState::Claimed;
            e.owner = Some(node);
            e.claim_exp = now_ms + ttl_ms;
        }
        Ok(true)
    }

    fn commit(&self, node: NodeId, ids: &[TicketId]) -> StoreResult<()> {
        let mut inner = self.inner.lock().unwrap();
        // Verify ownership AND no pending cancel for all first (all-or-nothing).
        // A pending cancel vetoes the commit — mirroring the in-process commit
        // barrier — so the caller releases (routing the flagged ticket to
        // Cancelled). This upholds the documented "release/commit honors the
        // flag" contract on the commit side too.
        for id in ids {
            match inner.tickets.get(id) {
                Some(e)
                    if e.state == DState::Claimed
                        && e.owner == Some(node)
                        && !e.cancel_pending => {}
                _ => return Err(StoreError::Backend(format!("commit denied for ticket {id}"))),
            }
        }
        for id in ids {
            let rec = {
                let e = inner.tickets.get_mut(id).unwrap();
                e.state = DState::Matched;
                e.rec.clone()
            };
            Self::remove_from_pools(&mut inner, &rec);
        }
        Ok(())
    }

    fn release(&self, node: NodeId, ids: &[TicketId]) -> StoreResult<()> {
        let mut inner = self.inner.lock().unwrap();
        for id in ids {
            let action = match inner.tickets.get(id) {
                Some(e) if e.state == DState::Claimed && e.owner == Some(node) => {
                    Some(e.cancel_pending)
                }
                _ => None,
            };
            if let Some(cancel) = action {
                let rec = {
                    let e = inner.tickets.get_mut(id).unwrap();
                    e.owner = None;
                    e.state = if cancel { DState::Cancelled } else { DState::Queued };
                    e.rec.clone()
                };
                if cancel {
                    Self::remove_from_pools(&mut inner, &rec);
                }
            }
        }
        Ok(())
    }

    fn cancel(&self, id: TicketId) -> StoreResult<()> {
        let mut inner = self.inner.lock().unwrap();
        let action = match inner.tickets.get(&id) {
            None => return Ok(()),
            Some(e) => e.state,
        };
        match action {
            DState::Queued => {
                let rec = {
                    let e = inner.tickets.get_mut(&id).unwrap();
                    e.state = DState::Cancelled;
                    e.rec.clone()
                };
                Self::remove_from_pools(&mut inner, &rec);
            }
            DState::Claimed => {
                inner.tickets.get_mut(&id).unwrap().cancel_pending = true;
            }
            DState::Matched | DState::Cancelled => {}
        }
        Ok(())
    }
}

/// The atomic claim Lua script. `KEYS` = `bmmr:ticket:{id}` hashes; `ARGV =
/// [node, now_ms, claim_ttl_ms]`. Returns 1 iff this node claimed them all, else
/// 0 (mutating nothing). Atomic because Redis runs the whole script without
/// interleaving other commands — this is the distributed analogue of the
/// in-process `try_claim` CAS, and is what stops two nodes grabbing one player.
pub const LUA_CLAIM: &str = r#"
-- Pass 1: every ticket must be queued, or claimed-but-expired (dead owner).
for i = 1, #KEYS do
  local state = redis.call('HGET', KEYS[i], 'state')
  if state ~= 'queued' then
    if state ~= 'claimed' then return 0 end          -- missing/matched/cancelled
    local exp = tonumber(redis.call('HGET', KEYS[i], 'claim_exp')) or 0
    if exp > tonumber(ARGV[2]) then return 0 end       -- still validly owned
  end
end
-- Pass 2: claim them all.
local exp = tonumber(ARGV[2]) + tonumber(ARGV[3])
for i = 1, #KEYS do
  redis.call('HSET', KEYS[i], 'owner', ARGV[1], 'state', 'claimed', 'claim_exp', exp)
end
return 1
"#;

/// Commit Lua: `KEYS` = ticket hashes; `ARGV = [node]`. Verifies this node owns
/// every claimed ticket, then marks each Matched and ZREMs it from each of its
/// ping-pool ZSETs (read from the hash's `pools` CSV field). All-or-nothing.
/// Assumes a single-instance BetterMMR Redis (or hash-tagged pool keys) so the
/// script may address `bmmr:pool:*` keys not passed in `KEYS`.
pub const LUA_COMMIT: &str = r#"
for i = 1, #KEYS do
  if redis.call('HGET', KEYS[i], 'owner') ~= ARGV[1]
     or redis.call('HGET', KEYS[i], 'state') ~= 'claimed'
     or redis.call('HGET', KEYS[i], 'cancel_pending') == '1' then
    return redis.error_reply('commit denied')   -- not owned, not claimed, or cancel pending
  end
end
for i = 1, #KEYS do
  local id = redis.call('HGET', KEYS[i], 'id')
  local pools = redis.call('HGET', KEYS[i], 'pools') or ''
  redis.call('HSET', KEYS[i], 'state', 'matched')
  for region in string.gmatch(pools, '([^,]+)') do
    redis.call('ZREM', 'bmmr:pool:' .. region, id)
  end
end
return 1
"#;

/// Release Lua: `KEYS[1]` = ticket hash; `ARGV[1]` = node. Returns the ticket to
/// `queued`, unless a cancel was flagged while claimed — then routes it to
/// `cancelled` and ZREMs from all pools. Returns 1 on success, 0 if the node
/// does not own the (still-claimed) ticket.
pub const LUA_RELEASE: &str = r#"
if redis.call('HGET', KEYS[1], 'owner') ~= ARGV[1]
   or redis.call('HGET', KEYS[1], 'state') ~= 'claimed' then
  return 0
end
if redis.call('HGET', KEYS[1], 'cancel_pending') == '1' then
  local id = redis.call('HGET', KEYS[1], 'id')
  local pools = redis.call('HGET', KEYS[1], 'pools') or ''
  redis.call('HSET', KEYS[1], 'state', 'cancelled', 'owner', '')
  for region in string.gmatch(pools, '([^,]+)') do
    redis.call('ZREM', 'bmmr:pool:' .. region, id)
  end
else
  redis.call('HSET', KEYS[1], 'state', 'queued', 'owner', '')
end
return 1
"#;

/// Cancel Lua: `KEYS[1]` = ticket hash. Idle (`queued`) tickets go straight to
/// `cancelled` and are ZREM'd from all pools; `claimed` tickets are flagged for
/// the owning node's release to honor; terminal tickets are untouched. Returns
/// `cancelled` / `deferred` / `toolate`.
pub const LUA_CANCEL: &str = r#"
local state = redis.call('HGET', KEYS[1], 'state')
if state == 'queued' then
  local id = redis.call('HGET', KEYS[1], 'id')
  local pools = redis.call('HGET', KEYS[1], 'pools') or ''
  redis.call('HSET', KEYS[1], 'state', 'cancelled')
  for region in string.gmatch(pools, '([^,]+)') do
    redis.call('ZREM', 'bmmr:pool:' .. region, id)
  end
  return 'cancelled'
elseif state == 'claimed' then
  redis.call('HSET', KEYS[1], 'cancel_pending', '1')
  return 'deferred'
else
  return 'toolate'
end
"#;

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(id: TicketId, mmr: Mmr) -> TicketRecord {
        TicketRecord { id, mmr, home: 0, pools: vec![0], party_size: 1 }
    }

    #[test]
    fn claim_is_all_or_nothing() {
        let s = InMemoryStore::new();
        for i in 1..=3 {
            s.register(&rec(i, 1500)).unwrap();
        }
        // Node 100 claims {1,2}.
        assert!(s.claim(100, &[1, 2], 5000, 0).unwrap());
        // Node 200 tries {2,3} — overlaps 2 -> must fail and mutate nothing.
        assert!(!s.claim(200, &[2, 3], 5000, 0).unwrap());
        // 3 is still queued, so node 200 can take it alone.
        assert!(s.claim(200, &[3], 5000, 0).unwrap());
    }

    #[test]
    fn commit_removes_from_candidates() {
        let s = InMemoryStore::new();
        s.register(&rec(1, 1500)).unwrap();
        s.register(&rec(2, 1500)).unwrap();
        assert_eq!(s.candidates(0, 1000, 2000, 10).unwrap(), vec![1, 2]);
        assert!(s.claim(7, &[1, 2], 5000, 0).unwrap());
        // candidates() is a coarse pre-filter: claimed (uncommitted) tickets
        // still appear. The claim is the authority — a second claim is rejected.
        assert_eq!(s.candidates(0, 1000, 2000, 10).unwrap(), vec![1, 2]);
        assert!(!s.claim(8, &[1, 2], 5000, 0).unwrap());
        // Commit removes them from the pool; only then do candidates drop.
        s.commit(7, &[1, 2]).unwrap();
        assert!(s.candidates(0, 1000, 2000, 10).unwrap().is_empty());
        // Committing a ticket not owned by the node is denied.
        assert!(s.commit(8, &[1]).is_err());
    }

    #[test]
    fn commit_vetoed_by_pending_cancel() {
        let s = InMemoryStore::new();
        s.register(&rec(1, 1500)).unwrap();
        assert!(s.claim(7, &[1], 5000, 0).unwrap());
        s.cancel(1).unwrap(); // flags cancel_pending on the claimed ticket
        // commit must now be denied (the cancel vetoes it) ...
        assert!(s.commit(7, &[1]).is_err());
        // ... and release routes it to Cancelled.
        s.release(7, &[1]).unwrap();
        assert!(s.candidates(0, 0, 9000, 10).unwrap().is_empty());
    }

    #[test]
    fn expired_claim_is_reclaimable() {
        let s = InMemoryStore::new();
        s.register(&rec(1, 1500)).unwrap();
        assert!(s.claim(1, &[1], 5000, 1_000).unwrap()); // exp = 6000
        // Another node at t=7000 (claim expired) can steal it.
        assert!(!s.claim(2, &[1], 5000, 5_999).unwrap());
        assert!(s.claim(2, &[1], 5000, 6_000).unwrap());
    }

    #[test]
    fn deferred_cancel_on_claimed_routes_to_cancelled() {
        let s = InMemoryStore::new();
        s.register(&rec(1, 1500)).unwrap();
        assert!(s.claim(9, &[1], 5000, 0).unwrap());
        s.cancel(1).unwrap(); // claimed -> flagged
        s.release(9, &[1]).unwrap(); // honors the flag
        // Now cancelled: not a candidate, not claimable.
        assert!(s.candidates(0, 0, 9000, 10).unwrap().is_empty());
        assert!(!s.claim(9, &[1], 5000, 100).unwrap());
    }
}

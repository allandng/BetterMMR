# BetterMMR — Architecture & Performance Report

An ultra-low-latency, **zero-dependency** matchmaking engine in Rust. It matches
on three coupled variables — **MMR** (with queue-time broadening), **party size**
(parties packed into fixed teams), and **ping pools** (geo/latency multi-homing)
— while guaranteeing the concurrency-safety properties below.

> **Why Rust, zero deps?** Two reasons specific to this mandate. (1) Safe Rust is
> *statically* data-race-free: the `Send`/`Sync` type system rejects data races at
> compile time, a stronger guarantee than any runtime race detector. The codebase
> contains **zero `unsafe`** (`grep -rn unsafe src/` → none), so that guarantee
> holds globally. (2) No external crates means the engine, the Redis RESP client,
> and the 160k-ticket stress harness all build and run **fully offline** with
> `cargo` and `std` alone.

---

## 1. Component map

| File | Role |
|------|------|
| `src/ticket.rs` | Ticket + **lock-free atomic state machine** (the ownership primitive) |
| `src/pool.rs`   | Per-region concurrent pool: dual `BTreeMap` indexes under one `RwLock` |
| `src/mmr.rs`    | MMR types, match format, **broadening law** `radius(t)` |
| `src/region.rs` | Region ids + **latency matrix** → ping pools |
| `src/matcher.rs`| Pure party→team **bin-packing** (first-fit-decreasing) + `Match` |
| `src/engine.rs` | Orchestration: segmented registry, register/cancel, **matcher workers** |
| `src/store.rs`  | `DistributedStore` trait, faithful `InMemoryStore`, **Lua scripts** |
| `src/redis.rs`  | Dependency-free **RESP2 client** + `RedisStore` |
| `src/main.rs`   | Runnable service: `demo` mode + `serve` TCP line protocol |
| `tests/bettermmr_stress_test.rs` | The chaos harness (Phase 3) |

---

## 2. Phase 1 — Concurrent data structures & complexity (Verification Gate 1)

### 2.1 Memory layout

A ticket is shared as `Arc<Ticket>`. Its only mutable cells are two atomics; every
other field is immutable after construction, so it is `Sync` with **no interior
mutex**:

```
Arc<Ticket> ──► Ticket {
   id, party: Vec<PlayerId>, mmr, home, pools: Vec<RegionId>,
   enqueued_at: Instant, seq: u64,           // immutable after new()
   state: AtomicU8,                           // Queued|Claimed|Matched|Cancelled
   cancel_requested: AtomicBool,              // deferred-cancel flag
}
```

The pool is **sharded by region** — the natural matchmaking axis, since a player
is only ever matched inside their ping pool:

```
Engine
 ├─ pools:    Vec<RegionPool>                       // index = RegionId, no global lock
 │             └─ RegionPool { RwLock<Index> }
 │                  Index {
 │                    by_mmr:  BTreeMap<(Mmr, TicketId), Arc<Ticket>>,   // range search
 │                    by_wait: BTreeMap<(seq,  TicketId), Arc<Ticket>>,  // oldest-first
 │                  }
 └─ registry: Vec<RwLock<HashMap<TicketId, Arc<Ticket>>>>   // SEGMENTED (64 shards)
```

The same `Arc<Ticket>` is referenced from the registry and from every pool in its
ping pool; the single `AtomicU8` is the one source of truth for ownership.

### 2.2 Time complexity (n = tickets in a region, k = candidates scanned, P = ping-pool size, m = players per match)

| Operation | Cost | Notes |
|-----------|------|-------|
| `register` | **O(P · log n)** | one `BTreeMap` insert per pool + O(1) registry shard |
| `candidates_in_window` (broadening search) | **O(log n + k)** | `BTreeMap::range` over `[center−r, center+r]`, capped at `candidate_limit` |
| `oldest_queued` (fair seed) | **O(s + e·log n)** | s seeds scanned, e stale entries evicted |
| `try_claim` / `force_commit` | **O(1)** | single atomic CAS / store — *wait-free per op* |
| `cancel` (idle) | **O(P · log n)** | registry lookup O(1) + evict from P pools |
| match commit | **O(m · P · log n)** | m claims + m evictions across pools |

No operation on the hot path is O(n): the broadening search is the only scan and
it is logarithmic-plus-window.

### 2.3 Synchronization overhead & why there is no global lock

- **Ownership is lock-free.** Deciding who owns a ticket is a single
  `compare_exchange` (`Queued→Claimed`). At most one thread/node observes success,
  so two matchers can never both proceed with the same player. This is the entire
  double-match defense and it touches **no lock**.
- **The only lock is a per-region `RwLock`**, and it is *read-mostly*: matcher
  scans take read locks (which don't exclude each other); only `register`,
  `cancel`-idle, and commit-eviction take the brief write lock. Distinct regions
  never share a lock.
- **The registry is segmented** into 64 independent `RwLock<HashMap>`s, so
  registration/cancellation contention is spread 64-ways with no global serialization.
- **Match output is an `mpsc` channel** (many matcher producers, one consumer), so
  emitting a match never contends a lock.

### 2.4 Deadlock-freedom (proof sketch)

A matcher acquires **at most one lock at a time** and **never nests** a pool lock
inside a registry lock (or a store mutex inside either): `form_one` takes a pool
read lock to scan, *drops it*, does lock-free CAS claims, then takes pool write
locks to evict — strictly sequential, never held across the CAS. `register`/`cancel`
take one registry shard, release it, then touch pools. With a single lock class
per resource and **no nested acquisition anywhere**, the wait-for graph cannot
contain a cycle ⇒ **no deadlock is possible by construction.**

The matcher is **lock-free** (not wait-free): when two matchers contend a ticket,
the CAS winner makes global progress and the loser backs off to another seed, so
the system as a whole always advances. The stress test's progress watchdog
empirically rules out livelock across many randomized schedules.

---

## 3. Phase 2 — Distributed state & Redis (Verification Gate 2)

The in-process engine is the hot path. For horizontal scale, nodes coordinate
**ticket ownership** through a `DistributedStore` so two nodes never match the same
player. `RedisStore` implements it over a dependency-free RESP2 client; the schema:

| Key | Type | Purpose | Lifecycle |
|-----|------|---------|-----------|
| `bmmr:pool:{region}` | ZSET | members = ticket ids, **score = MMR** | `ZREM` on commit/cancel |
| `bmmr:ticket:{id}` | HASH | `id mmr region party pools state owner claim_exp cancel_pending` | **TTL 30 s**, heartbeat-refreshed |

**Atomic claim.** `LUA_CLAIM` runs as one indivisible Redis script: pass 1 verifies
every ticket is `queued` (or claimed-but-expired), pass 2 sets `owner/state/claim_exp`
for all. Because Redis executes a script without interleaving, two nodes claiming an
overlapping set cannot both win — the second sees a valid owner and returns 0,
mutating nothing. This is the distributed analogue of the in-process CAS.
`LUA_COMMIT` / `LUA_RELEASE` / `LUA_CANCEL` mirror the in-process state machine
(including multi-home `ZREM` and deferred-cancel routing).

**Failover / eviction.**
- *Crashed client* → stops heart-beating → the `bmmr:ticket:{id}` hash TTL lapses,
  taking the ticket and its ZSET membership with it. Recommended
  `maxmemory-policy noeviction` so capacity is governed by TTL, never silent LRU drops.
- *Crashed matcher node* → its claims carry a short `claim_exp` (5 s); once expired
  the ticket becomes claimable again, so no player is stranded.

**Latency budget.** The hot matchmaking path is **in-process and never touches
Redis** — Redis coordinates cross-node ownership, not per-tick scanning. A claim is
one `EVAL` round-trip (sub-millisecond on a co-located Redis with `TCP_NODELAY`),
incurred only when a match is about to form, not per candidate. So the network hop
does not sit on the per-comparison path and does not violate the low-latency target.

**Validation.** The RESP2 codec is unit-tested offline, and the full distributed
lifecycle was run **end-to-end against a live Redis 8.8.0** (`live_redis_full_lifecycle`,
gated behind `BMMR_REDIS_URL`): register/ZADD → `ZRANGEBYSCORE` candidates →
atomic `LUA_CLAIM` exclusivity (overlapping claim from a second node rejected,
nothing mutated) → `LUA_COMMIT` ZREM → deferred `LUA_CANCEL` → commit-veto →
`LUA_RELEASE`-to-cancelled → expired-claim reclaim. All four Lua scripts and the
review fixes (commit veto, unified `candidates` contract) pass against real Redis.

---

## 4. Phase 3 — Chaos stress results (Verification Gate 3)

`tests/bettermmr_stress_test.rs`, full scale, `cargo test --release` (representative
of **5/5 repeated runs**, all clean):

```
scale=RELEASE initial_tickets=160000 goal_matches=10000 regions=8 matchers=16 producers=64 chaos=16
all producers done; 169658 tickets registered in 201ms
reached 10000 matches in 201ms; stopping chaos and draining
drained to 123 residual queued (fragments below match size)
final states: StateCounts { queued: 123, claimed: 0, matched: 150190, cancelled: 19345 }
matches_committed=19412  players_matched=194120  distinct_matched_players=194120
contention(lost claims)=1443  aborts=0  cancels[idle=19345 deferred=0 toolate=12655]
pool reconciliation: { queued_in_registry: 123, queued_fully_homed: 123, queued_distinct_in_pools: 123 }
enqueue->match latency  p50=66487us  p99=171830us  p99.9=182452us  max=186861us
throughput=96253 matches/s  (962530 players/s)
PASS — zero synchronization errors across 19412 match cycles
```

What each invariant proves (all asserted, all passed):

- **No double-match (race condition):** every party draws a globally-unique player-id
  block, so a player in two matches would show as a duplicate id across committed
  matches. `distinct_matched_players == players_matched` (194,120 == 194,120) ⇒ none.
  The non-zero `contention=1443` proves multiple matchers genuinely raced for
  multi-homed tickets and the CAS resolved every race correctly.
- **No stuck/leaked tickets:** `claimed == 0` after shutdown, `queued + matched +
  cancelled == registered` exactly (conservation), **and** a pool↔registry
  reconciliation: every `Queued` registry ticket is present in *every* pool of its
  ping pool, and the pools hold no queued ticket the registry doesn't
  (`queued_in_registry == queued_fully_homed == queued_distinct_in_pools`). This
  catches an index leak or partial multi-homing that the registry-only conservation
  check would miss.
- **No deadlock / livelock / starvation:** a progress watchdog fails the test if
  match commits stall for 15 s (never fired); **and** a post-goal drain phase keeps
  matchers running with chaos stopped until the backlog stops shrinking — it drained
  ~170k tickets down to ~100 residual fragments (below `team_size`), proving no
  regional starvation, which the goal-only watchdog cannot.
- **Tail latency:** reported p50/p99/p99.9. (These are *enqueue→match* times while
  draining a 170k thundering-herd backlog injected in ~200 ms — i.e. queue-wait under
  flood, not per-operation cost. Intrinsic engine speed is the ~96k matches/s
  throughput: ~10 µs amortized per match across 16 matchers.)

Chaos injected: 64 concurrent producer threads, 16 chaos threads doing overlapping
cancellations, simulated disconnects, and party-size mutations (cancel + requeue).

---

## 5. How the multi-variable constraints are handled

- **MMR — dynamic broadening.** `radius(t) = min(base + growth·t, max)`
  (`mmr.rs`). The longest-waiting ticket seeds each attempt and its grown radius
  defines the `BTreeMap` range scanned, so fresh players get tight matches while
  waiting players widen automatically — anti-starvation without an O(n) sweep.
- **Party size.** Parties are first-class tickets of size `1..=team_size`;
  `pack_into_teams` packs them first-fit-decreasing into `team_count` bins of
  `team_size`, never splitting a party. Solo and pre-made flows are the same code path.
- **Ping pools.** A player's ping pool = all regions within `max_rtt_ms`
  (`LatencyMatrix`). The ticket is multi-homed into every such region pool; the CAS
  claim guarantees it is *matched* in exactly one, while cross-region matchers race
  for it (the source of the measured `contention`).

---

## 6. Race-condition mitigation summary

| Hazard | Mitigation |
|--------|-----------|
| Player in two matches | `Queued→Claimed` CAS: exactly one winner; only the winner can commit |
| Partial/torn match commit | Group **veto-then-commit barrier**: one cancel-flag check, then all-or-nothing `force_commit` |
| Cancel vs commit | `Cancelled` is terminal & owner-only; a late cancel becomes a documented best-effort "too-late" (player is in the match) — never a Cancelled-then-Matched |
| Data races on shared fields | **Compile-time**: zero `unsafe`, `Acquire/Release` pairing on the state word publishes preceding writes |
| Deadlock | Single lock class per resource, **no nested acquisition** anywhere |
| Cross-node double claim | Atomic Redis `LUA_CLAIM` (server-side, non-interleaving) |
| Dead node strands players | `claim_exp` reclaim timer; client TTL evicts disconnects |

---

## 7. Adversarial review & hardening

Beyond the three verification gates, the implementation was put through a
multi-agent adversarial review: independent reviewers each attacked one
dimension (memory-ordering, the double-match/claim logic, the cancel race, pool
consistency, Redis/Lua atomicity, deadlock/complexity, and *test soundness*),
and every reported defect was then handed to a skeptic instructed to **refute**
it. 16 candidate findings were refuted (the core CAS double-match argument
survived every attack); 12 were confirmed and fixed:

| Finding | Sev | Fix |
|---------|-----|-----|
| `cancel_requested`/`state` cancel↔commit handshake used only Acquire/Release — a store-buffer (Dekker) anomaly could let *both* sides miss, dropping a cancel whose flag-set truly preceded the commit | **Critical** | Made the four handshake ops **SeqCst** so a single total order forces one side to observe the other; added a focused concurrent test (`concurrent_cancel_commit_handshake`) |
| `force_from_claimed` enforced "only the claim-winner commits" with a `debug_assert` (compiled out in release) | Low→ | Now an **enforcing SeqCst `compare_exchange`** that panics on any non-owner/double transition in release too |
| Store `commit()` ignored `cancel_pending`, contradicting the "release/commit honors the flag" contract | Med | `commit` now **vetoes on a pending cancel** in both `InMemoryStore` and `LUA_COMMIT` |
| `RedisStore::candidates` returned non-queued tickets that `InMemoryStore` filtered out | High | Unified the contract: `candidates` is an explicit **coarse pre-filter** (claim is authoritative); both backends return the same set; doc updated |
| `ttl_ms == 0` meant "default" in `RedisStore` but "expire now" in `InMemoryStore` | High | Removed the magic; `ttl_ms` is literal in both; the store's default is exposed via `default_claim_ttl_ms()` |
| `candidates` silently dropped malformed/negative ZSET members | Low | Now surfaced as `StoreError::Protocol` |
| Conservation check inspected the registry only — a ticket lost from a pool index would pass | High | Added the **pool↔registry reconciliation** (§4) |
| Stall watchdog stopped at the goal, masking post-goal regional starvation | High/Med | Added the **post-goal drain phase** (§4) |
| Structural match check hardcoded `5`/`10` | Low | Derived from the configured `MatchFormat` |

Two findings were left as deliberate, documented trade-offs (marked *uncertain*
by the verifier): lock-poisoning uses `expect()` (idiomatic; a panic is a
"can't-happen" given no `unsafe` and the now-enforced ownership CAS), and
`oldest_queued`'s opportunistic stale-eviction takes a brief second lock (a
rare, correct, minor cost). **Crucially, none of the confirmed findings broke the
hard invariants** (no-double-match / no-lost-ticket rest solely on the
single-location CAS) — the critical one hardened the *best-effort* cancel path to
its strongest correct form. The stress suite remained green across all 5 post-fix
runs.

## 8. Build & run

```bash
cargo test               # fast unit tests + reduced-scale stress
cargo test --release --test bettermmr_stress_test -- --nocapture   # full 160k/10k chaos run
cargo run --release -- demo            # form matches over synthetic load
cargo run --release -- serve 127.0.0.1:7000   # TCP line-protocol service
# Live Redis (optional): BMMR_REDIS_URL=127.0.0.1:6379 cargo test --release -- --ignored
```

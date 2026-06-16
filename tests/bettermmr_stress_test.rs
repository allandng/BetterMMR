//! `bettermmr_stress_test` — aggressive high-concurrency validation harness.
//!
//! This is Phase 3 (the "Chaos Monkey"). It spins up many concurrent client
//! threads that flood the engine with tickets while chaos threads inject
//! disconnects, overlapping cancellations, and party-size mutations, and
//! multiple matcher threads per region race to claim multi-homed tickets.
//!
//! It actively monitors for, and fails on:
//!   * **Deadlock / livelock**  — a progress watchdog fails the test if matches
//!     stop being committed for too long while the goal is unmet.
//!   * **Race conditions**      — every matched player id is checked for
//!     uniqueness; a player appearing in two matches fails the test.
//!   * **Lost / stuck tickets** — final reconciliation requires every created
//!     ticket to be terminal or queued, with **zero** stuck in `Claimed`, and
//!     the player accounting to balance exactly.
//!   * **Tail latency**         — p50/p99/p99.9 enqueue→match latency reported.
//!
//! Run the full-scale version (≥160k tickets, ≥10k match cycles) with:
//! `cargo test --release --test bettermmr_stress_test -- --nocapture`

use bettermmr::engine::{Engine, EngineConfig};
use bettermmr::matcher::Match;
use bettermmr::mmr::{BroadenConfig, MatchFormat};
use bettermmr::region::{LatencyMatrix, RegionId};
use bettermmr::ticket::PlayerId;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

// ---- Scale (reduced under debug so plain `cargo test` stays fast) ----
const RELEASE: bool = !cfg!(debug_assertions);
fn initial_tickets() -> u64 {
    if RELEASE {
        160_000
    } else {
        30_000
    }
}
fn goal_matches() -> u64 {
    if RELEASE {
        10_000
    } else {
        1_200
    }
}
const REGIONS: usize = 8;
const MATCHERS_PER_REGION: usize = 2;
const PRODUCERS: u64 = 64;
const CHAOS_THREADS: u64 = 16;
const CHAOS_OPS_PER_THREAD: u64 = 2_000;

const STALL_LIMIT: Duration = Duration::from_secs(15);
const HARD_DEADLINE: Duration = Duration::from_secs(180);

/// Tiny, fast, allocation-free PRNG (xorshift64*). Deterministic per seed so a
/// failing run can be reproduced.
struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        // Avoid the zero state.
        Rng(seed ^ 0x9E37_79B9_7F4A_7C15 | 1)
    }
    #[inline]
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    #[inline]
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next() % n
        }
    }
}

/// Ring geo topology (neighbors 30 ms, everything else 250 ms).
fn ring_topology(n: usize) -> LatencyMatrix {
    let mut m = LatencyMatrix::new(n);
    for a in 0..n {
        for b in (a + 1)..n {
            let ring = (b - a).min(n - (b - a));
            let rtt = if ring == 1 { 30 } else { 250 };
            m.set_rtt(a as RegionId, b as RegionId, rtt);
        }
    }
    m
}

#[test]
fn bettermmr_stress_test() {
    let initial = initial_tickets();
    let goal = goal_matches();
    eprintln!(
        "[bettermmr] scale={} initial_tickets={initial} goal_matches={goal} regions={REGIONS} \
         matchers={} producers={PRODUCERS} chaos={CHAOS_THREADS}",
        if RELEASE { "RELEASE" } else { "debug" },
        REGIONS * MATCHERS_PER_REGION,
    );

    let config = EngineConfig {
        format: MatchFormat::new(5, 2), // 5v5 -> 10 players/match
        // Broaden fast so the synthetic load fills quickly; MMRs are dense.
        broaden: BroadenConfig::new(40, 60.0, 600),
        seed_attempts: 8,
        candidate_limit: 64,
        empty_backoff: Duration::from_micros(100),
    };
    let format = config.format; // captured for the consumer's structural checks
    let engine = Engine::new(config, ring_topology(REGIONS));

    // Global unique player-id allocator: each party grabs a disjoint contiguous
    // block, so NO player id is ever shared between two tickets. Therefore "a
    // player in two matches" is detectable purely as a duplicate player id
    // across committed matches.
    let next_player = Arc::new(AtomicU64::new(1));
    // Highest ticket id handed out so far (chaos targets a random id in range).
    let max_ticket = Arc::new(AtomicU64::new(1));
    let registered = Arc::new(AtomicU64::new(0));

    let stop = Arc::new(AtomicBool::new(false)); // stops matchers
    let stop_chaos = Arc::new(AtomicBool::new(false)); // stops chaos (separately)
    let (tx, rx) = mpsc::channel::<Match>();

    // ---- Consumer: single owner of the dedup set + latency samples ----
    let consumer = thread::spawn(move || {
        let mut seen: HashSet<PlayerId> = HashSet::with_capacity(1 << 20);
        let mut dup_violations: Vec<PlayerId> = Vec::new();
        let mut bad_size: u64 = 0;
        let mut latencies_us: Vec<u64> = Vec::with_capacity(1 << 20);
        let mut matches = 0u64;
        for m in rx {
            matches += 1;
            // Structural check derived from the configured format (not hardcoded),
            // so it stays valid for any team_size/team_count.
            if m.teams.len() != format.team_count {
                bad_size += 1;
            }
            let mut total = 0usize;
            for team in &m.teams {
                let team_players: usize = team.iter().map(|t| t.party_size()).sum();
                total += team_players;
                if team_players != format.team_size {
                    bad_size += 1;
                }
            }
            if total != format.total_players() {
                bad_size += 1;
            }
            // Race check: no player may appear in two matches.
            for t in m.tickets() {
                let lat = m.formed_at.saturating_duration_since(t.enqueued_at);
                latencies_us.push(lat.as_micros() as u64);
                for &p in &t.party {
                    if !seen.insert(p) {
                        dup_violations.push(p);
                    }
                }
            }
        }
        (matches, seen.len() as u64, dup_violations, bad_size, latencies_us)
    });

    // ---- Matchers (multiple per region -> real claim contention) ----
    let matchers = engine.spawn_matchers(MATCHERS_PER_REGION, tx, Arc::clone(&stop));

    // ---- Producers ----
    let start = Instant::now();
    let mut producer_handles = Vec::new();
    let per_producer = initial / PRODUCERS;
    for pid in 0..PRODUCERS {
        let engine = Arc::clone(&engine);
        let next_player = Arc::clone(&next_player);
        let max_ticket = Arc::clone(&max_ticket);
        let registered = Arc::clone(&registered);
        producer_handles.push(thread::spawn(move || {
            let mut rng = Rng::new(0xC0FFEE ^ (pid + 1));
            for _ in 0..per_producer {
                // ~80% solo, ~15% duo, ~5% trio.
                let r = rng.below(100);
                let size = if r < 80 {
                    1
                } else if r < 95 {
                    2
                } else {
                    3
                };
                let base = next_player.fetch_add(size as u64, Ordering::Relaxed);
                let party: Vec<PlayerId> = (0..size as u64).map(|k| base + k).collect();
                let mmr = 1000 + rng.below(1000) as i32; // dense band
                let home = rng.below(REGIONS as u64) as RegionId;
                if let Ok(id) = engine.register(party, mmr, home, 30) {
                    registered.fetch_add(1, Ordering::Relaxed);
                    max_ticket.fetch_max(id, Ordering::Relaxed);
                }
            }
        }));
    }

    // ---- Chaos: disconnects, overlapping cancels, party-size mutations ----
    let mut chaos_handles = Vec::new();
    for cid in 0..CHAOS_THREADS {
        let engine = Arc::clone(&engine);
        let next_player = Arc::clone(&next_player);
        let max_ticket = Arc::clone(&max_ticket);
        let registered = Arc::clone(&registered);
        let stop_chaos = Arc::clone(&stop_chaos);
        chaos_handles.push(thread::spawn(move || {
            let mut rng = Rng::new(0xBADF00D ^ (cid + 1));
            let mut ops = 0u64;
            while ops < CHAOS_OPS_PER_THREAD && !stop_chaos.load(Ordering::Acquire) {
                ops += 1;
                let hi = max_ticket.load(Ordering::Relaxed).max(1);
                let victim = 1 + rng.below(hi);
                match rng.below(10) {
                    // 70%: a plain disconnect / cancel (overlapping with others).
                    0..=6 => {
                        engine.cancel(victim);
                    }
                    // 30%: party-size mutation -> cancel old, requeue a new party.
                    _ => {
                        engine.cancel(victim);
                        let size = 1 + rng.below(3) as usize;
                        let base = next_player.fetch_add(size as u64, Ordering::Relaxed);
                        let party: Vec<PlayerId> = (0..size as u64).map(|k| base + k).collect();
                        let mmr = 1000 + rng.below(1000) as i32;
                        let home = rng.below(REGIONS as u64) as RegionId;
                        if let Ok(id) = engine.register(party, mmr, home, 30) {
                            registered.fetch_add(1, Ordering::Relaxed);
                            max_ticket.fetch_max(id, Ordering::Relaxed);
                        }
                    }
                }
                // Brief jitter so chaos never fully outruns matching.
                if ops.is_multiple_of(64) {
                    thread::sleep(Duration::from_micros(50));
                }
            }
        }));
    }

    // Producers finish quickly; reap them so all initial load is in.
    for h in producer_handles {
        h.join().expect("producer panicked");
    }
    eprintln!(
        "[bettermmr] all producers done; {} tickets registered in {:?}",
        registered.load(Ordering::Relaxed),
        start.elapsed()
    );

    // ---- Progress watchdog: wait for the goal, fail on stall (dead/livelock) ----
    let mut last_formed = 0u64;
    let mut last_progress = Instant::now();
    loop {
        let formed = engine.metrics.matches_formed.load(Ordering::Relaxed);
        if formed >= goal {
            break;
        }
        if formed > last_formed {
            last_formed = formed;
            last_progress = Instant::now();
        }
        let stalled = last_progress.elapsed();
        if stalled > STALL_LIMIT {
            stop.store(true, Ordering::Release);
            panic!(
                "DEADLOCK/LIVELOCK suspected: matches stalled at {formed}/{goal} for {stalled:?}. \
                 states={:?} contention={} aborts={}",
                engine.snapshot_states(),
                engine.metrics.claim_contention.load(Ordering::Relaxed),
                engine.metrics.aborts.load(Ordering::Relaxed),
            );
        }
        if start.elapsed() > HARD_DEADLINE {
            stop.store(true, Ordering::Release);
            panic!("exceeded hard deadline {HARD_DEADLINE:?} at {formed}/{goal} matches");
        }
        thread::sleep(Duration::from_millis(25));
    }

    let goal_at = start.elapsed();
    eprintln!("[bettermmr] reached {goal} matches in {goal_at:?}; stopping chaos and draining");

    // ---- Post-goal drain (liveness beyond just reaching the goal) ----
    // Stop chaos but keep the matchers running, and verify they can WORK DOWN
    // the backlog until it stops shrinking. If matchers were live-locking or
    // starving on some region, the queued count would plateau high; this drain
    // exposes that, which the goal-only watchdog cannot.
    stop_chaos.store(true, Ordering::Release);
    for h in chaos_handles {
        h.join().expect("chaos panicked");
    }
    let drain_deadline = Instant::now() + Duration::from_secs(5);
    let mut prev_q = engine.snapshot_states().queued;
    let drained_to = loop {
        thread::sleep(Duration::from_millis(40));
        let q = engine.snapshot_states().queued;
        // Stop when the backlog stops shrinking (matchers idle on what remains)
        // or the bounded drain window elapses.
        if q >= prev_q || Instant::now() > drain_deadline {
            break q;
        }
        prev_q = q;
    };
    eprintln!("[bettermmr] drained to {drained_to} residual queued (fragments below match size)");

    // ---- Stop matchers, drain the channel ----
    stop.store(true, Ordering::Release);
    for h in matchers {
        h.join().expect("matcher panicked");
    }
    // All tx clones were owned by the (now-joined) matcher threads, so the
    // channel is closed and the consumer loop ends.
    let (matches, distinct_players, dup_violations, bad_size, mut latencies_us) =
        consumer.join().expect("consumer panicked");

    // ---- Reconciliation ----
    let counts = engine.snapshot_states();
    let registered_total = registered.load(Ordering::Relaxed);
    let players_matched = engine.metrics.players_matched.load(Ordering::Relaxed);

    eprintln!("[bettermmr] final states: {counts:?}");
    eprintln!(
        "[bettermmr] matches_committed={matches} players_matched(metric)={players_matched} \
         distinct_matched_players={distinct_players}"
    );
    eprintln!(
        "[bettermmr] contention(lost claims)={} aborts(deferred-cancel vetoes)={} \
         cancels[idle={} deferred={} toolate={}]",
        engine.metrics.claim_contention.load(Ordering::Relaxed),
        engine.metrics.aborts.load(Ordering::Relaxed),
        engine.metrics.cancels_idle.load(Ordering::Relaxed),
        engine.metrics.cancels_deferred.load(Ordering::Relaxed),
        engine.metrics.cancels_too_late.load(Ordering::Relaxed),
    );

    // (1) No race: a player in two matches at once.
    assert!(
        dup_violations.is_empty(),
        "RACE: {} player id(s) appeared in more than one match, e.g. {:?}",
        dup_violations.len(),
        &dup_violations.iter().take(5).collect::<Vec<_>>()
    );
    // Cross-check: the players-matched counter equals the distinct matched set.
    assert_eq!(
        players_matched, distinct_players,
        "player accounting mismatch (double-commit or lost commit)"
    );

    // (2) Structural integrity of every match.
    assert_eq!(bad_size, 0, "malformed team/match sizes detected");

    // (3) No stuck tickets: nothing may remain Claimed after shutdown.
    assert_eq!(counts.claimed, 0, "tickets stuck in Claimed (matcher dropped ownership)");

    // (4) Conservation: every registered ticket is accounted for exactly once.
    assert_eq!(
        counts.total(),
        registered_total,
        "ticket conservation failed (registry leak or double-insert)"
    );
    // With zero claimed, the three terminal/idle states must partition the whole
    // population.
    assert_eq!(
        counts.queued + counts.matched + counts.cancelled,
        registered_total,
        "state partition does not cover all tickets"
    );

    // (5) Pool <-> registry reconciliation. Conservation above only checks the
    // registry; a ticket lost from a pool index (but still Queued in the
    // registry), or registered into fewer pools than its ping pool, would slip
    // past it. Here we require every Queued registry ticket to be present in
    // EVERY pool of its ping pool, and the pools to hold no queued id the
    // registry doesn't — directly catching index leaks and partial registration.
    let recon = engine.reconcile_pools();
    eprintln!("[bettermmr] pool reconciliation: {recon:?}");
    assert_eq!(
        recon.queued_in_registry, counts.queued,
        "registry/snapshot disagree on queued count"
    );
    assert_eq!(
        recon.queued_fully_homed, recon.queued_in_registry,
        "some Queued tickets are missing from one or more of their ping-pool indexes"
    );
    assert_eq!(
        recon.queued_distinct_in_pools, recon.queued_in_registry,
        "pool indexes hold a different set of queued tickets than the registry"
    );

    // (6) We actually hit the mandated number of cycles.
    assert!(matches >= goal, "did not reach goal: {matches} < {goal}");

    // ---- Tail latency report ----
    latencies_us.sort_unstable();
    let pct = |p: f64| -> u64 {
        if latencies_us.is_empty() {
            return 0;
        }
        let idx = ((latencies_us.len() as f64 - 1.0) * p).round() as usize;
        latencies_us[idx]
    };
    let p50 = pct(0.50);
    let p99 = pct(0.99);
    let p999 = pct(0.999);
    let max = *latencies_us.last().unwrap_or(&0);
    let throughput = matches as f64 / goal_at.as_secs_f64();
    let players_per_s = players_matched as f64 / goal_at.as_secs_f64();
    eprintln!(
        "[bettermmr] enqueue->match latency  p50={p50}us  p99={p99}us  p99.9={p999}us  max={max}us"
    );
    eprintln!(
        "[bettermmr] throughput={throughput:.0} matches/s  ({players_per_s:.0} players/s)"
    );

    // Sanity bound on tail latency — catches pathological scheduling/starvation
    // without being a brittle hard SLA. Under this synthetic load matches form
    // in well under a second.
    assert!(
        p999 < 10_000_000,
        "p99.9 enqueue->match latency {p999}us is implausibly high (starvation?)"
    );

    eprintln!("[bettermmr] PASS — zero synchronization errors across {matches} match cycles");
}

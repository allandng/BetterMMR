//! The matchmaking ticket and its lock-free state machine.
//!
//! A [`Ticket`] is the unit of matchmaking: a solo player or a pre-made party
//! that wants to be placed into a match. Every ticket carries a single
//! `AtomicU8` state word; *all* ownership decisions flow through atomic
//! compare-exchanges on that word. There is no per-ticket mutex.
//!
//! ## State machine
//!
//! ```text
//!                 try_claim (CAS Queued->Claimed)
//!      ┌───────────────────────────────────────────────┐
//!      │                                                │
//!      v          release (CAS Claimed->Queued)         │
//!  ┌────────┐ <───────────────────────────────────── ┌─────────┐
//!  │ Queued │                                          │ Claimed │
//!  └────────┘ ──┐                                      └─────────┘
//!      │        │ request_cancel (CAS Queued->Cancelled)    │  │
//!      │        v                                           │  │ commit
//!      │   ┌───────────┐ <─────────────────────────────────┘  │ (CAS Claimed->Matched,
//!      │   │ Cancelled │   abort_cancel (Claimed->Cancelled)   │  only if !cancel_requested)
//!      │   └───────────┘                                       v
//!      │                                                  ┌─────────┐
//!      └─────────────────────────────────────────────────│ Matched │
//!                        (no edge: Queued never           └─────────┘
//!                         jumps straight to Matched)
//! ```
//!
//! Only the matcher that wins the `Queued -> Claimed` CAS may subsequently
//! `commit` or `release` a ticket — exclusive ownership is established by that
//! single atomic step. This is what makes "a player in two matches at once"
//! structurally impossible: a second matcher's `try_claim` CAS fails, so it
//! never reaches `commit`.

use crate::mmr::Mmr;
use crate::region::RegionId;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::Instant;

pub type TicketId = u64;
pub type PlayerId = u64;

/// State of a ticket. `repr(u8)` so it maps directly onto the atomic word.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TicketState {
    Queued = 0,
    Claimed = 1,
    Matched = 2,
    Cancelled = 3,
}

impl TicketState {
    #[inline]
    fn from_u8(v: u8) -> Self {
        match v {
            0 => TicketState::Queued,
            1 => TicketState::Claimed,
            2 => TicketState::Matched,
            3 => TicketState::Cancelled,
            // The atomic only ever holds values we wrote; an out-of-range value
            // is a memory-safety violation elsewhere, so panicking is correct.
            other => unreachable!("corrupt ticket state {other}"),
        }
    }
}

/// Outcome of a cancellation request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelOutcome {
    /// The ticket was idle (Queued) and is now Cancelled. The caller must
    /// remove it from the pool index.
    Cancelled,
    /// The ticket is currently Claimed by a matcher. Cancellation has been
    /// recorded; it is honored (the forming match is aborted) **if** the matcher
    /// has not already crossed its commit barrier — otherwise the player lands
    /// in the match, exactly as a real "you clicked cancel as the match popped"
    /// race. Best-effort by nature; the caller learns the true outcome by
    /// polling [`Ticket::state`]. The caller must NOT touch the index; the
    /// owning matcher handles eviction on either path.
    Deferred,
    /// The ticket was already Matched (or Cancelled). Too late to cancel.
    TooLate,
}

/// A matchmaking ticket. Shared as `Arc<Ticket>`; never mutated except through
/// its atomics, so it is `Sync` without any interior `Mutex`.
#[derive(Debug)]
pub struct Ticket {
    pub id: TicketId,
    /// The players in this party (1..=team_size). Solo players have len 1.
    pub party: Vec<PlayerId>,
    /// Representative MMR of the party (e.g. the party average).
    pub mmr: Mmr,
    /// The player's home data-center / region.
    pub home: RegionId,
    /// Every region pool this ticket is registered into (its ping pool — all
    /// regions within the player's acceptable latency). The ticket may be
    /// *seen* by a matcher in any of these, but `try_claim` guarantees it is
    /// *matched* in exactly one.
    pub pools: Vec<RegionId>,
    /// When the ticket entered the queue (for wait-time / broadening / latency).
    pub enqueued_at: Instant,
    /// Monotonic enqueue sequence number, used for fair oldest-first ordering.
    pub seq: u64,

    state: AtomicU8,
    /// Set when a cancel arrives while the ticket is Claimed. The owning
    /// matcher consults this at its commit barrier and aborts the match if set.
    cancel_requested: AtomicBool,
}

impl Ticket {
    pub fn new(
        id: TicketId,
        party: Vec<PlayerId>,
        mmr: Mmr,
        home: RegionId,
        pools: Vec<RegionId>,
        seq: u64,
        enqueued_at: Instant,
    ) -> Self {
        debug_assert!(!party.is_empty(), "a ticket must have at least one player");
        debug_assert!(pools.contains(&home), "ping pool must include the home region");
        Self {
            id,
            party,
            mmr,
            home,
            pools,
            enqueued_at,
            seq,
            state: AtomicU8::new(TicketState::Queued as u8),
            cancel_requested: AtomicBool::new(false),
        }
    }

    #[inline]
    pub fn party_size(&self) -> usize {
        self.party.len()
    }

    /// Current state (Acquire load — synchronizes with the release on every
    /// successful transition so observers see the writes that preceded it).
    #[inline]
    pub fn state(&self) -> TicketState {
        TicketState::from_u8(self.state.load(Ordering::Acquire))
    }

    /// Key used to locate this ticket inside the MMR-ordered index.
    #[inline]
    pub fn mmr_key(&self) -> (Mmr, TicketId) {
        (self.mmr, self.id)
    }

    /// Key used to locate this ticket inside the arrival-ordered index.
    #[inline]
    pub fn wait_key(&self) -> (u64, TicketId) {
        (self.seq, self.id)
    }

    /// Attempt to take exclusive ownership: `Queued -> Claimed`.
    ///
    /// Returns `true` iff this caller won the race. At most one caller across
    /// all threads/nodes can observe `true` for a given Queued->Claimed
    /// transition — this is the linchpin of double-match prevention.
    #[inline]
    pub fn try_claim(&self) -> bool {
        self.state
            .compare_exchange(
                TicketState::Queued as u8,
                TicketState::Claimed as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// Release a ticket we previously claimed back to the queue, unless a
    /// cancellation arrived in the meantime — in which case it goes to
    /// Cancelled. Returns the resulting state. Only the claiming matcher may
    /// call this.
    #[inline]
    pub fn release(&self) -> TicketState {
        // SeqCst load: part of the cancel/commit handshake (see `request_cancel`).
        if self.cancel_requested.load(Ordering::SeqCst) {
            // Honor the deferred cancel.
            self.force_from_claimed(TicketState::Cancelled);
            TicketState::Cancelled
        } else {
            self.force_from_claimed(TicketState::Queued);
            TicketState::Queued
        }
    }

    /// Commit a claimed ticket into a match: `Claimed -> Matched`.
    ///
    /// Returns `true` on success. Returns `false` iff a cancellation was
    /// requested while claimed; in that case the ticket is left Claimed and the
    /// caller must `release` it (which will route it to Cancelled). This is the
    /// commit barrier that lets a late cancel veto a not-yet-committed match.
    #[inline]
    pub fn commit(&self) -> bool {
        // SeqCst load: part of the cancel/commit handshake (see `request_cancel`).
        if self.cancel_requested.load(Ordering::SeqCst) {
            return false;
        }
        self.force_from_claimed(TicketState::Matched);
        true
    }

    /// Peek whether a cancellation has been recorded against this (claimed)
    /// ticket. Used by the matcher's group commit barrier.
    ///
    /// SeqCst: this load is `R1` of the cancel/commit handshake. Paired with the
    /// SeqCst flag store in [`Ticket::request_cancel`] and the SeqCst state ops,
    /// it forbids the store-buffer outcome in which the matcher misses the
    /// cancel flag *and* the canceller misses the commit.
    #[inline]
    pub fn cancel_pending(&self) -> bool {
        self.cancel_requested.load(Ordering::SeqCst)
    }

    /// Unconditionally commit a claimed ticket into a match: `Claimed ->
    /// Matched`. Unlike [`Ticket::commit`], this does **not** re-check the
    /// cancel flag; the matcher calls it only after a group-wide veto check has
    /// already passed, and committing the whole group must be all-or-nothing.
    /// Only the claiming matcher may call this.
    #[inline]
    pub fn force_commit(&self) {
        self.force_from_claimed(TicketState::Matched);
    }

    /// Request cancellation. See [`CancelOutcome`].
    ///
    /// ## The cancel/commit handshake
    ///
    /// The Claimed branch below and the matcher's commit barrier
    /// ([`Ticket::cancel_pending`] then [`Ticket::force_commit`]) form a
    /// two-location Dekker handshake across `cancel_requested` and `state`. With
    /// only Acquire/Release this admits the store-buffer anomaly where *neither*
    /// side sees the other's write — the matcher misses the cancel flag and
    /// commits, while the canceller misses the commit and returns `Deferred`,
    /// silently dropping a cancel whose flag-set genuinely preceded the check.
    /// Every operation in the handshake is therefore **SeqCst** (`W2` store
    /// here, `R2` state load here, `R1` flag load and `W1` state store on the
    /// matcher side), so a single total order forces at least one side to
    /// observe the other. The only remaining unhonored cancels are genuine
    /// real-time "you clicked cancel as the match popped" races.
    pub fn request_cancel(&self) -> CancelOutcome {
        // Fast path: cancel while idle.
        match self.state.compare_exchange(
            TicketState::Queued as u8,
            TicketState::Cancelled as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => CancelOutcome::Cancelled,
            Err(actual) => match TicketState::from_u8(actual) {
                // Claimed by a matcher: record the intent; the matcher's commit
                // barrier will see it. W2 (SeqCst store) then R2 (SeqCst load).
                TicketState::Claimed => {
                    self.cancel_requested.store(true, Ordering::SeqCst);
                    // Re-examine: the matcher may have already moved on. SeqCst
                    // load is R2 of the handshake.
                    match TicketState::from_u8(self.state.load(Ordering::SeqCst)) {
                        TicketState::Matched => CancelOutcome::TooLate,
                        TicketState::Cancelled => CancelOutcome::Cancelled,
                        // Still Claimed (or released back to Queued): the flag
                        // we set governs. If it slipped back to Queued, the flag
                        // will route the next claim's release to Cancelled, but
                        // to be safe we also try the idle CAS once more.
                        TicketState::Queued => {
                            match self.state.compare_exchange(
                                TicketState::Queued as u8,
                                TicketState::Cancelled as u8,
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            ) {
                                Ok(_) => CancelOutcome::Cancelled,
                                // Re-claimed in the gap; the flag still governs.
                                Err(_) => CancelOutcome::Deferred,
                            }
                        }
                        TicketState::Claimed => CancelOutcome::Deferred,
                    }
                }
                // Already terminal.
                TicketState::Matched | TicketState::Cancelled => CancelOutcome::TooLate,
                TicketState::Queued => unreachable!("CAS reported Queued failure on Queued"),
            },
        }
    }

    /// Transition out of Claimed to a terminal/next state. The caller must hold
    /// logical ownership (i.e. it won `try_claim`), so the source is always
    /// Claimed and no other thread transitions a Claimed ticket.
    ///
    /// Implemented as an **enforcing SeqCst `compare_exchange`** rather than a
    /// plain store, for two reasons: (1) it asserts the ownership invariant at
    /// runtime in *release* builds too (a `debug_assert` would be compiled out),
    /// turning any future double-commit / non-owner-commit bug into a loud panic
    /// instead of silent corruption; (2) SeqCst makes this `W1` of the
    /// cancel/commit handshake (see [`Ticket::request_cancel`]).
    #[inline]
    fn force_from_claimed(&self, to: TicketState) {
        if let Err(actual) = self.state.compare_exchange(
            TicketState::Claimed as u8,
            to as u8,
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) {
            panic!(
                "force_from_claimed: expected Claimed, found {:?} — ownership invariant violated",
                TicketState::from_u8(actual)
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk() -> Ticket {
        Ticket::new(1, vec![10], 1500, 0, vec![0], 0, Instant::now())
    }

    #[test]
    fn claim_is_exclusive() {
        let t = mk();
        assert!(t.try_claim());
        assert!(!t.try_claim(), "second claim must fail");
        assert_eq!(t.state(), TicketState::Claimed);
        assert!(t.commit());
        assert_eq!(t.state(), TicketState::Matched);
    }

    #[test]
    fn cancel_while_queued() {
        let t = mk();
        assert_eq!(t.request_cancel(), CancelOutcome::Cancelled);
        assert_eq!(t.state(), TicketState::Cancelled);
        assert!(!t.try_claim(), "cannot claim a cancelled ticket");
    }

    #[test]
    fn deferred_cancel_vetoes_commit() {
        let t = mk();
        assert!(t.try_claim());
        assert_eq!(t.request_cancel(), CancelOutcome::Deferred);
        assert!(!t.commit(), "commit must be vetoed by a deferred cancel");
        assert_eq!(t.release(), TicketState::Cancelled);
        assert_eq!(t.state(), TicketState::Cancelled);
    }

    #[test]
    fn release_returns_to_queue() {
        let t = mk();
        assert!(t.try_claim());
        assert_eq!(t.release(), TicketState::Queued);
        assert!(t.try_claim(), "re-claimable after release");
    }

    /// Hammer the cancel/commit handshake: for many tickets, one thread
    /// claims-then-commits (honoring the veto) while another races a cancel.
    /// Asserts every ticket ends in a single terminal state and that the
    /// enforcing CAS in `force_from_claimed` never panics (no non-owner
    /// transition, no double commit). This is the scenario the SeqCst handshake
    /// protects and that the macro stress test rarely triggers.
    #[test]
    fn concurrent_cancel_commit_handshake() {
        use std::sync::Arc;
        use std::thread;

        let n = 4000u64;
        for i in 0..n {
            let t = Arc::new(Ticket::new(i, vec![i], 1500, 0, vec![0], i, Instant::now()));
            let claimer = {
                let t = Arc::clone(&t);
                thread::spawn(move || {
                    if t.try_claim() {
                        // Honor a veto: if commit refuses, release (-> Cancelled).
                        if !t.commit() {
                            let _ = t.release();
                        }
                    }
                })
            };
            let canceller = {
                let t = Arc::clone(&t);
                thread::spawn(move || t.request_cancel())
            };
            claimer.join().unwrap();
            let outcome = canceller.join().unwrap();

            let s = t.state();
            // Every ticket must end terminal — never stuck in Queued/Claimed.
            assert!(
                matches!(s, TicketState::Matched | TicketState::Cancelled),
                "ticket {i} ended non-terminal: {s:?} (outcome {outcome:?})"
            );
            // A cancel reported Cancelled must mean the ticket really is Cancelled.
            if outcome == CancelOutcome::Cancelled {
                assert_eq!(s, TicketState::Cancelled, "Cancelled outcome but state {s:?}");
            }
        }
    }
}

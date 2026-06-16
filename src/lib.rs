//! # BetterMMR
//!
//! An ultra-low-latency, lock-free matchmaking engine handling three coupled
//! variables:
//!
//! * **MMR** — dynamic search-radius broadening based on queue time
//!   ([`mmr::BroadenConfig`]).
//! * **Party size** — solo players and pre-made parties packed into fixed-size
//!   teams without splitting a party ([`matcher::pack_into_teams`]).
//! * **Ping pools** — players multi-homed across every region within an
//!   acceptable latency, matched in exactly one ([`region::LatencyMatrix`]).
//!
//! The hot path is in-process and lock-free at the ownership level
//! ([`engine::Engine`], [`ticket::Ticket`]); horizontal scaling is coordinated
//! through a [`store::DistributedStore`] (Redis or an in-memory model).
//!
//! See `PERFORMANCE_REPORT.md` for the complexity analysis and the concurrency
//! safety argument.

pub mod engine;
pub mod matcher;
pub mod mmr;
pub mod pool;
pub mod redis;
pub mod region;
pub mod store;
pub mod ticket;

pub use engine::{Engine, EngineConfig, Metrics, PoolReconciliation, RegisterError, StateCounts};
pub use matcher::{Match, MatchId};
pub use mmr::{BroadenConfig, MatchFormat, Mmr};
pub use region::{LatencyMatrix, RegionId};
pub use store::{DistributedStore, InMemoryStore, TicketRecord};
pub use ticket::{CancelOutcome, PlayerId, Ticket, TicketId, TicketState};

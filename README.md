# BetterMMR

Ultra-low-latency, lock-free matchmaking engine in **zero-dependency Rust**.
Matches on **MMR** (with queue-time radius broadening), **party size** (parties
packed into fixed-size teams), and **ping pools** (geo/latency multi-homing).

- **Lock-free ownership** — every claim is a single atomic CAS; two matchers (or
  two nodes) can never grab the same player.
- **No global lock** — pools are sharded per region; the registry is segmented
  64-ways; no nested locks ⇒ deadlock-free by construction.
- **Compile-time data-race freedom** — zero `unsafe`.
- **Distributed-ready** — Redis ZSET schema + atomic Lua claim for horizontal scale.

## Quick start

```bash
cargo test                                   # unit tests + reduced-scale chaos test
cargo run --release -- demo                  # watch matches form over synthetic load
cargo run --release -- serve 127.0.0.1:7000  # TCP line-protocol service
```

### Service protocol (newline-delimited)

```
REGISTER <mmr> <home_region> <max_rtt_ms> <p1,p2,...>   -> OK <ticket_id>
CANCEL   <ticket_id>                                    -> OK <cancelled|deferred|toolate>
STATE    <ticket_id>                                    -> OK <state> | NOTFOUND
STATS                                                   -> OK formed=.. players=.. ...
QUIT
```

## Validation

```bash
# Full chaos stress: 160k+ tickets, 10k+ match cycles, 16 matchers, chaos injection.
cargo test --release --test bettermmr_stress_test -- --nocapture
# Live Redis integration — exercises all four Lua scripts end-to-end
# (validated against Redis 8.x):
BMMR_REDIS_URL=127.0.0.1:6379 cargo test --release -- --ignored live_redis
```

See **[PERFORMANCE_REPORT.md](PERFORMANCE_REPORT.md)** for the complexity analysis,
the deadlock-freedom argument, the Redis schema, and measured stress results.

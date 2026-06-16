//! BetterMMR service entrypoint.
//!
//! Two modes:
//!
//! * `bettermmr demo` — register synthetic tickets and print the matches the
//!   engine forms (no networking).
//! * `bettermmr serve [ADDR]` — run a line-protocol TCP server (default
//!   `127.0.0.1:7000`).
//!
//! ## Line protocol (newline-delimited, space-separated)
//!
//! ```text
//! REGISTER <mmr> <home_region> <max_rtt_ms> <p1,p2,...>   -> OK <ticket_id> | ERR <reason>
//! CANCEL   <ticket_id>                                    -> OK <cancelled|deferred|toolate>
//! STATE    <ticket_id>                                    -> OK <state> | NOTFOUND
//! STATS                                                   -> OK formed=.. players=.. ...
//! QUIT                                                    -> closes the connection
//! ```

use bettermmr::engine::{Engine, EngineConfig};
use bettermmr::matcher::Match;
use bettermmr::region::{LatencyMatrix, RegionId};
use bettermmr::ticket::PlayerId;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

/// A simple geo topology: `n` regions in a ring, neighbors 30 ms apart, the rest
/// far (250 ms), so each region's tight ping pool is itself plus its neighbors.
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

fn run_demo() {
    let regions = 4;
    let engine = Engine::new(EngineConfig::default(), ring_topology(regions));
    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel::<Match>();
    let handles = engine.spawn_matchers(1, tx, Arc::clone(&stop));

    // Consumer: print matches as they form.
    let printer = thread::spawn(move || {
        let mut count = 0u64;
        for m in rx {
            count += 1;
            let ids = m.player_ids();
            println!(
                "match #{} region={} players={} mmr_spread={}",
                m.id,
                m.region,
                ids.len(),
                m.mmr_spread
            );
        }
        count
    });

    // Register 200 synthetic tickets: a spread of MMRs, regions, and party sizes.
    let mut next_player: PlayerId = 1;
    for i in 0..200u64 {
        let party_size = match i % 7 {
            0 => 3,
            1 | 2 => 2,
            _ => 1,
        };
        let party: Vec<PlayerId> = (0..party_size)
            .map(|_| {
                let p = next_player;
                next_player += 1;
                p
            })
            .collect();
        let mmr = 1000 + ((i * 37) % 1200) as i32;
        let home = (i % regions as u64) as RegionId;
        let _ = engine.register(party, mmr, home, 50);
    }

    // Let the matchers run briefly, then drain and stop.
    thread::sleep(Duration::from_millis(200));
    stop.store(true, Ordering::Release);
    for h in handles {
        let _ = h.join();
    }
    // The matchers (which held the tx clones) are joined, so all senders are
    // dropped and the printer loop ends.
    let formed = printer.join().unwrap_or(0);

    let m = &engine.metrics;
    println!(
        "\n--- demo summary ---\nmatches_formed={formed} players_matched={} claim_contention={} aborts={}",
        m.players_matched.load(Ordering::Relaxed),
        m.claim_contention.load(Ordering::Relaxed),
        m.aborts.load(Ordering::Relaxed),
    );
    let c = engine.snapshot_states();
    println!("final states: {c:?}");
}

fn handle_conn(engine: Arc<Engine>, stream: TcpStream) {
    let mut writer = match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let reader = BufReader::new(stream);
    for line in reader.lines() {
        let line = match line {
            Ok(l) => l,
            Err(_) => break,
        };
        let resp = handle_line(&engine, line.trim());
        if resp == "__QUIT__" {
            break;
        }
        if writeln!(writer, "{resp}").is_err() {
            break;
        }
    }
}

fn handle_line(engine: &Engine, line: &str) -> String {
    let mut parts = line.split_whitespace();
    match parts.next().map(|s| s.to_ascii_uppercase()).as_deref() {
        Some("REGISTER") => {
            let mmr = parts.next().and_then(|s| s.parse::<i32>().ok());
            let home = parts.next().and_then(|s| s.parse::<RegionId>().ok());
            let rtt = parts.next().and_then(|s| s.parse::<u32>().ok());
            let players: Option<Vec<PlayerId>> = parts.next().map(|csv| {
                csv.split(',').filter_map(|p| p.parse::<PlayerId>().ok()).collect()
            });
            match (mmr, home, rtt, players) {
                (Some(mmr), Some(home), Some(rtt), Some(players)) if !players.is_empty() => {
                    match engine.register(players, mmr, home, rtt) {
                        Ok(id) => format!("OK {id}"),
                        Err(e) => format!("ERR {e:?}"),
                    }
                }
                _ => "ERR usage: REGISTER <mmr> <home> <max_rtt_ms> <p1,p2,..>".into(),
            }
        }
        Some("CANCEL") => match parts.next().and_then(|s| s.parse().ok()) {
            Some(id) => format!("OK {:?}", engine.cancel(id)),
            None => "ERR usage: CANCEL <ticket_id>".into(),
        },
        Some("STATE") => match parts.next().and_then(|s| s.parse().ok()) {
            Some(id) => match engine.ticket_state(id) {
                Some(s) => format!("OK {s:?}"),
                None => "NOTFOUND".into(),
            },
            None => "ERR usage: STATE <ticket_id>".into(),
        },
        Some("STATS") => {
            let m = &engine.metrics;
            let c = engine.snapshot_states();
            format!(
                "OK formed={} players={} contention={} aborts={} queued={} matched={} cancelled={}",
                m.matches_formed.load(Ordering::Relaxed),
                m.players_matched.load(Ordering::Relaxed),
                m.claim_contention.load(Ordering::Relaxed),
                m.aborts.load(Ordering::Relaxed),
                c.queued,
                c.matched,
                c.cancelled,
            )
        }
        Some("QUIT") => "__QUIT__".into(),
        _ => "ERR unknown command".into(),
    }
}

fn run_serve(addr: &str) {
    let regions = 4;
    let engine = Engine::new(EngineConfig::default(), ring_topology(regions));
    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel::<Match>();
    let _matchers = engine.spawn_matchers(2, tx, Arc::clone(&stop));

    // Background: drain formed matches (a real service would dispatch them to a
    // game-server allocator). We count and periodically prune terminal tickets.
    let engine_for_consumer = Arc::clone(&engine);
    let formed = Arc::new(AtomicU64::new(0));
    let formed_c = Arc::clone(&formed);
    thread::spawn(move || {
        let mut since_prune = 0u64;
        for _m in rx {
            formed_c.fetch_add(1, Ordering::Relaxed);
            since_prune += 1;
            if since_prune >= 1000 {
                engine_for_consumer.prune_terminal();
                since_prune = 0;
            }
        }
    });

    let listener = match TcpListener::bind(addr) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("bettermmr: failed to bind {addr}: {e}");
            std::process::exit(1);
        }
    };
    println!("bettermmr serving on {addr} ({regions} regions). Commands: REGISTER/CANCEL/STATE/STATS/QUIT");
    for stream in listener.incoming() {
        match stream {
            Ok(s) => {
                let engine = Arc::clone(&engine);
                thread::spawn(move || handle_conn(engine, s));
            }
            Err(e) => eprintln!("bettermmr: accept error: {e}"),
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("serve") => {
            let addr = args.get(2).cloned().unwrap_or_else(|| "127.0.0.1:7000".to_string());
            run_serve(&addr);
        }
        Some("demo") | None => run_demo(),
        Some(other) => {
            eprintln!("bettermmr: unknown mode '{other}'. Use 'demo' or 'serve [ADDR]'.");
            std::process::exit(2);
        }
    }
}

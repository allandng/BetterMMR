//! A tiny, dependency-free RESP2 client and the [`RedisStore`] implementation
//! of [`DistributedStore`].
//!
//! Only the handful of commands BetterMMR needs are implemented (HSET, EXPIRE,
//! ZADD, ZRANGEBYSCORE, EVAL). The protocol codec is split out and tested
//! against in-memory cursors, so it is validated even though this environment
//! has no live Redis. The live store itself is exercised by the ignored
//! integration test at the bottom when `BMMR_REDIS_URL` is set.

use crate::mmr::Mmr;
use crate::region::RegionId;
use crate::store::{
    DistributedStore, StoreError, StoreResult, TicketRecord, LUA_CANCEL, LUA_CLAIM, LUA_COMMIT,
    LUA_RELEASE,
};
use crate::ticket::TicketId;
use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::Mutex;

/// A parsed RESP2 reply.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Nil,
    Int(i64),
    Simple(String),
    Bulk(Vec<u8>),
    Array(Vec<Value>),
    Error(String),
}

impl Value {
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            Value::Bulk(b) => std::str::from_utf8(b).ok()?.trim().parse().ok(),
            Value::Simple(s) => s.trim().parse().ok(),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Simple(s) => Some(s),
            Value::Bulk(b) => std::str::from_utf8(b).ok(),
            _ => None,
        }
    }
}

/// Encode a command as a RESP array of bulk strings.
pub fn encode_command(args: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + args.iter().map(|a| a.len() + 16).sum::<usize>());
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Parse a single RESP2 reply from `r`. Generic over `BufRead` so it can be
/// tested with an in-memory cursor.
pub fn parse_reply<R: BufRead>(r: &mut R) -> io::Result<Value> {
    let mut line = Vec::new();
    let n = r.read_until(b'\n', &mut line)?;
    if n == 0 {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof reading reply"));
    }
    // Strip trailing \r\n.
    while matches!(line.last(), Some(b'\n') | Some(b'\r')) {
        line.pop();
    }
    if line.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "empty reply line"));
    }
    let kind = line[0];
    let payload = &line[1..];
    let payload_str = || String::from_utf8_lossy(payload).into_owned();
    match kind {
        b'+' => Ok(Value::Simple(payload_str())),
        b'-' => Ok(Value::Error(payload_str())),
        b':' => payload_str()
            .trim()
            .parse::<i64>()
            .map(Value::Int)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad integer")),
        b'$' => {
            let len: i64 = payload_str()
                .trim()
                .parse()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad bulk len"))?;
            if len < 0 {
                return Ok(Value::Nil);
            }
            let mut buf = vec![0u8; len as usize + 2]; // + trailing \r\n
            r.read_exact(&mut buf)?;
            buf.truncate(len as usize);
            Ok(Value::Bulk(buf))
        }
        b'*' => {
            let count: i64 = payload_str()
                .trim()
                .parse()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad array len"))?;
            if count < 0 {
                return Ok(Value::Nil);
            }
            let mut items = Vec::with_capacity(count as usize);
            for _ in 0..count {
                items.push(parse_reply(r)?);
            }
            Ok(Value::Array(items))
        }
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown RESP type byte: {other}"),
        )),
    }
}

/// A single Redis connection. Not `Sync`; for concurrent use, hold one per
/// thread or wrap in a pool. [`RedisStore`] wraps one in a `Mutex` for
/// simplicity — replace with a real connection pool in production.
pub struct RedisConnection {
    writer: TcpStream,
    reader: BufReader<TcpStream>,
}

impl RedisConnection {
    pub fn connect(addr: &str) -> StoreResult<Self> {
        let stream = TcpStream::connect(addr).map_err(|e| StoreError::Io(e.to_string()))?;
        stream.set_nodelay(true).map_err(|e| StoreError::Io(e.to_string()))?;
        let reader = BufReader::new(stream.try_clone().map_err(|e| StoreError::Io(e.to_string()))?);
        Ok(Self { writer: stream, reader })
    }

    /// Issue one command (slice of raw argument bytes) and read one reply.
    pub fn command(&mut self, args: &[&[u8]]) -> StoreResult<Value> {
        let buf = encode_command(args);
        self.writer.write_all(&buf).map_err(|e| StoreError::Io(e.to_string()))?;
        self.writer.flush().map_err(|e| StoreError::Io(e.to_string()))?;
        let v = parse_reply(&mut self.reader).map_err(|e| StoreError::Protocol(e.to_string()))?;
        if let Value::Error(msg) = &v {
            return Err(StoreError::Backend(msg.clone()));
        }
        Ok(v)
    }

    /// `EVAL script numkeys key... arg...`.
    pub fn eval(&mut self, script: &str, keys: &[Vec<u8>], argv: &[Vec<u8>]) -> StoreResult<Value> {
        let numkeys = keys.len().to_string();
        let mut args: Vec<&[u8]> = Vec::with_capacity(3 + keys.len() + argv.len());
        args.push(b"EVAL");
        args.push(script.as_bytes());
        args.push(numkeys.as_bytes());
        for k in keys {
            args.push(k);
        }
        for a in argv {
            args.push(a);
        }
        self.command(&args)
    }
}

fn ticket_key(id: TicketId) -> Vec<u8> {
    format!("bmmr:ticket:{id}").into_bytes()
}

fn pool_key(region: RegionId) -> Vec<u8> {
    format!("bmmr:pool:{region}").into_bytes()
}

/// Redis-backed distributed store. `ticket_ttl_secs` is the disconnect-eviction
/// timer; `claim_ttl_ms` is the store's *recommended default* claim lifetime
/// (the dead-matcher reclaim window), surfaced via [`RedisStore::default_claim_ttl_ms`]
/// — `claim` itself takes the TTL as an explicit argument so its semantics match
/// [`crate::store::InMemoryStore`] exactly.
pub struct RedisStore {
    conn: Mutex<RedisConnection>,
    ticket_ttl_secs: u64,
    claim_ttl_ms: u64,
}

impl RedisStore {
    pub fn connect(addr: &str) -> StoreResult<Self> {
        Ok(Self {
            conn: Mutex::new(RedisConnection::connect(addr)?),
            ticket_ttl_secs: 30,
            claim_ttl_ms: 5_000,
        })
    }

    pub fn with_ttls(mut self, ticket_ttl_secs: u64, claim_ttl_ms: u64) -> Self {
        self.ticket_ttl_secs = ticket_ttl_secs;
        self.claim_ttl_ms = claim_ttl_ms;
        self
    }

    /// The configured ticket-hash TTL (disconnect eviction), in seconds.
    pub fn ticket_ttl_secs(&self) -> u64 {
        self.ticket_ttl_secs
    }

    /// The recommended default claim lifetime (dead-matcher reclaim window), in
    /// milliseconds. Pass this to [`DistributedStore::claim`]'s `ttl_ms`.
    pub fn default_claim_ttl_ms(&self) -> u64 {
        self.claim_ttl_ms
    }
}

impl DistributedStore for RedisStore {
    fn register(&self, rec: &TicketRecord) -> StoreResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let key = ticket_key(rec.id);
        let id = rec.id.to_string();
        let mmr = rec.mmr.to_string();
        let home = rec.home.to_string();
        let party = rec.party_size.to_string();
        let pools_csv = rec
            .pools
            .iter()
            .map(|r| r.to_string())
            .collect::<Vec<_>>()
            .join(",");
        // HSET the ticket hash.
        conn.command(&[
            b"HSET", &key, b"id", id.as_bytes(), b"mmr", mmr.as_bytes(), b"region",
            home.as_bytes(), b"party", party.as_bytes(), b"pools", pools_csv.as_bytes(),
            b"state", b"queued", b"owner", b"", b"claim_exp", b"0", b"cancel_pending", b"0",
        ])?;
        // TTL -> disconnect eviction.
        let ttl = self.ticket_ttl_secs.to_string();
        conn.command(&[b"EXPIRE", &key, ttl.as_bytes()])?;
        // Add to each ping-pool ZSET, score = MMR.
        for &r in &rec.pools {
            conn.command(&[b"ZADD", &pool_key(r), mmr.as_bytes(), id.as_bytes()])?;
        }
        Ok(())
    }

    fn candidates(&self, region: RegionId, lo: Mmr, hi: Mmr, limit: usize) -> StoreResult<Vec<TicketId>> {
        let mut conn = self.conn.lock().unwrap();
        let lo = lo.to_string();
        let hi = hi.to_string();
        let limit = limit.to_string();
        let v = conn.command(&[
            b"ZRANGEBYSCORE", &pool_key(region), lo.as_bytes(), hi.as_bytes(), b"LIMIT", b"0",
            limit.as_bytes(),
        ])?;
        match v {
            // Surface malformed members instead of silently dropping them — a
            // non-numeric or negative ZSET member is a corrupt pool, not "no
            // candidates", and hiding it would mask a real bug.
            Value::Array(items) => items
                .iter()
                .map(|x| match x.as_int() {
                    Some(i) if i >= 0 => Ok(i as TicketId),
                    Some(neg) => Err(StoreError::Protocol(format!("negative ticket id in pool: {neg}"))),
                    None => Err(StoreError::Protocol(format!("non-numeric ZSET member: {x:?}"))),
                })
                .collect(),
            Value::Nil => Ok(Vec::new()),
            other => Err(StoreError::Protocol(format!("unexpected ZRANGEBYSCORE reply: {other:?}"))),
        }
    }

    fn claim(&self, node: NodeIdAlias, ids: &[TicketId], ttl_ms: u64, now_ms: u64) -> StoreResult<bool> {
        if ids.is_empty() {
            return Ok(true);
        }
        let mut conn = self.conn.lock().unwrap();
        let keys: Vec<Vec<u8>> = ids.iter().map(|&id| ticket_key(id)).collect();
        // `ttl_ms` is used literally — no "0 means default" magic, so the
        // semantics match InMemoryStore exactly. Callers wanting the store's
        // configured default pass `store.default_claim_ttl_ms()`.
        let argv = vec![
            node.to_string().into_bytes(),
            now_ms.to_string().into_bytes(),
            ttl_ms.to_string().into_bytes(),
        ];
        let v = conn.eval(LUA_CLAIM, &keys, &argv)?;
        Ok(v.as_int() == Some(1))
    }

    fn commit(&self, node: NodeIdAlias, ids: &[TicketId]) -> StoreResult<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().unwrap();
        let keys: Vec<Vec<u8>> = ids.iter().map(|&id| ticket_key(id)).collect();
        let argv = vec![node.to_string().into_bytes()];
        conn.eval(LUA_COMMIT, &keys, &argv)?;
        Ok(())
    }

    fn release(&self, node: NodeIdAlias, ids: &[TicketId]) -> StoreResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let argv = vec![node.to_string().into_bytes()];
        for &id in ids {
            conn.eval(LUA_RELEASE, &[ticket_key(id)], &argv)?;
        }
        Ok(())
    }

    fn cancel(&self, id: TicketId) -> StoreResult<()> {
        let mut conn = self.conn.lock().unwrap();
        conn.eval(LUA_CANCEL, &[ticket_key(id)], &[])?;
        Ok(())
    }
}

// Alias so the trait signature line stays readable; `NodeId` lives in `store`.
type NodeIdAlias = crate::store::NodeId;

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn encodes_resp_array() {
        let cmd = encode_command(&[b"HGET", b"key", b"field"]);
        assert_eq!(cmd, b"*3\r\n$4\r\nHGET\r\n$3\r\nkey\r\n$5\r\nfield\r\n");
    }

    #[test]
    fn parses_simple_string() {
        let mut c = Cursor::new(b"+OK\r\n".to_vec());
        assert_eq!(parse_reply(&mut c).unwrap(), Value::Simple("OK".into()));
    }

    #[test]
    fn parses_integer() {
        let mut c = Cursor::new(b":1\r\n".to_vec());
        assert_eq!(parse_reply(&mut c).unwrap(), Value::Int(1));
    }

    #[test]
    fn parses_bulk_and_nil() {
        let mut c = Cursor::new(b"$5\r\nhello\r\n".to_vec());
        assert_eq!(parse_reply(&mut c).unwrap(), Value::Bulk(b"hello".to_vec()));
        let mut c = Cursor::new(b"$-1\r\n".to_vec());
        assert_eq!(parse_reply(&mut c).unwrap(), Value::Nil);
    }

    #[test]
    fn parses_array_of_bulks() {
        // ZRANGEBYSCORE-style reply: ["12", "34"].
        let mut c = Cursor::new(b"*2\r\n$2\r\n12\r\n$2\r\n34\r\n".to_vec());
        let v = parse_reply(&mut c).unwrap();
        match v {
            Value::Array(items) => {
                let ids: Vec<i64> = items.iter().filter_map(|x| x.as_int()).collect();
                assert_eq!(ids, vec![12, 34]);
            }
            other => panic!("expected array, got {other:?}"),
        }
    }

    #[test]
    fn parses_error_reply() {
        let mut c = Cursor::new(b"-ERR commit denied\r\n".to_vec());
        assert_eq!(parse_reply(&mut c).unwrap(), Value::Error("ERR commit denied".into()));
    }

    #[test]
    fn binary_safe_bulk_with_embedded_crlf() {
        // Bulk strings are length-prefixed, so embedded \r\n must survive.
        let mut c = Cursor::new(b"$4\r\na\r\nb\r\n".to_vec());
        assert_eq!(parse_reply(&mut c).unwrap(), Value::Bulk(b"a\r\nb".to_vec()));
    }

    /// Live integration test against a real Redis, exercising **all four Lua
    /// scripts** and the review fixes end-to-end. Ignored by default; run with
    /// `BMMR_REDIS_URL=127.0.0.1:6379 cargo test --release -- --ignored live_redis`.
    ///
    /// FLUSHDBs at start, so it must be the only live test touching that DB.
    #[test]
    #[ignore]
    fn live_redis_full_lifecycle() {
        let Ok(url) = std::env::var("BMMR_REDIS_URL") else {
            eprintln!("BMMR_REDIS_URL not set; skipping");
            return;
        };
        // Clean slate.
        let mut admin = RedisConnection::connect(&url).expect("connect admin");
        admin.command(&[b"FLUSHDB"]).expect("flushdb");

        let store = RedisStore::connect(&url).expect("connect");
        let rec = |id: TicketId| TicketRecord { id, mmr: 1500, home: 0, pools: vec![0], party_size: 1 };

        // --- register + candidates (ZADD + ZRANGEBYSCORE) ---
        for id in 1..=3 {
            store.register(&rec(id)).unwrap();
        }
        assert_eq!(store.candidates(0, 1000, 2000, 10).unwrap(), vec![1, 2, 3]);

        // --- LUA_CLAIM: all-or-nothing exclusivity ---
        assert!(store.claim(100, &[1, 2], 5000, 1).unwrap());
        assert!(!store.claim(200, &[2, 3], 5000, 1).unwrap(), "overlap must fail atomically");
        assert!(store.claim(200, &[3], 5000, 1).unwrap());
        // candidates is a coarse pre-filter: claimed (uncommitted) ids still show
        // (matches InMemoryStore); the claim is the authority.
        assert_eq!(store.candidates(0, 1000, 2000, 10).unwrap(), vec![1, 2, 3]);

        // --- LUA_COMMIT: removes from the pool ZSET ---
        store.commit(100, &[1, 2]).unwrap();
        assert_eq!(store.candidates(0, 1000, 2000, 10).unwrap(), vec![3], "committed ids ZREM'd");
        assert!(store.commit(999, &[3]).is_err(), "commit by non-owner denied");

        // --- LUA_CANCEL (deferred) + commit veto + LUA_RELEASE -> cancelled ---
        store.register(&rec(4)).unwrap();
        assert!(store.claim(300, &[4], 5000, 1).unwrap());
        store.cancel(4).unwrap(); // claimed -> sets cancel_pending
        assert!(store.commit(300, &[4]).is_err(), "pending cancel must veto commit");
        store.release(300, &[4]).unwrap(); // honors the flag -> cancelled + ZREM
        assert!(
            !store.candidates(0, 1000, 2000, 10).unwrap().contains(&4),
            "cancelled-on-release ticket leaves the pool"
        );

        // --- expired-claim reclaim (claim_exp) ---
        store.register(&rec(5)).unwrap();
        assert!(store.claim(100, &[5], 100, 0).unwrap()); // exp = 100
        assert!(!store.claim(200, &[5], 100, 50).unwrap(), "still validly owned");
        assert!(store.claim(200, &[5], 100, 200).unwrap(), "expired claim is reclaimable");

        // --- LUA_CANCEL (idle) on a queued ticket ---
        store.register(&rec(6)).unwrap();
        store.cancel(6).unwrap();
        assert!(!store.candidates(0, 1000, 2000, 10).unwrap().contains(&6));

        admin.command(&[b"FLUSHDB"]).expect("cleanup flushdb");
        eprintln!("[bettermmr] live Redis full-lifecycle: PASS");
    }
}

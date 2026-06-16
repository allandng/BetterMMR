//! Regions / data-centers and the inter-region latency matrix that defines
//! "ping pools".
//!
//! A player's *ping pool* is the set of regions reachable within an acceptable
//! round-trip time from their home region. A ticket is registered into every
//! region in its ping pool; the lock-free claim then guarantees it is matched
//! in exactly one of them.

/// Index of a region / data-center. Small integer so it can index a `Vec`.
pub type RegionId = u16;

/// Dense symmetric (by construction) matrix of inter-region round-trip times in
/// milliseconds. `rtt(i, i)` is 0.
#[derive(Clone, Debug)]
pub struct LatencyMatrix {
    n: usize,
    /// Row-major `n * n` RTTs in ms.
    rtt: Vec<u32>,
}

impl LatencyMatrix {
    /// A matrix of `n` regions, all pairs initialized to `u32::MAX` (un-routable)
    /// except the diagonal which is 0.
    pub fn new(n: usize) -> Self {
        let mut rtt = vec![u32::MAX; n * n];
        for i in 0..n {
            rtt[i * n + i] = 0;
        }
        Self { n, rtt }
    }

    #[inline]
    pub fn region_count(&self) -> usize {
        self.n
    }

    /// Set the RTT between `a` and `b` (symmetric).
    pub fn set_rtt(&mut self, a: RegionId, b: RegionId, ms: u32) {
        let (a, b) = (a as usize, b as usize);
        assert!(a < self.n && b < self.n, "region out of range");
        self.rtt[a * self.n + b] = ms;
        self.rtt[b * self.n + a] = ms;
    }

    #[inline]
    pub fn rtt(&self, a: RegionId, b: RegionId) -> u32 {
        self.rtt[a as usize * self.n + b as usize]
    }

    /// The ping pool for a player homed in `home`: every region (including
    /// `home`) reachable within `max_rtt_ms`. Always contains `home` (RTT 0).
    pub fn ping_pool(&self, home: RegionId, max_rtt_ms: u32) -> Vec<RegionId> {
        (0..self.n as RegionId)
            .filter(|&r| self.rtt(home, r) <= max_rtt_ms)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ping_pool_respects_threshold() {
        // 3 regions: 0<->1 = 30ms, 1<->2 = 40ms, 0<->2 = 120ms.
        let mut m = LatencyMatrix::new(3);
        m.set_rtt(0, 1, 30);
        m.set_rtt(1, 2, 40);
        m.set_rtt(0, 2, 120);

        assert_eq!(m.ping_pool(0, 50), vec![0, 1]); // 2 is too far (120)
        assert_eq!(m.ping_pool(1, 50), vec![0, 1, 2]); // all within 50
        assert_eq!(m.ping_pool(0, 0), vec![0]); // only home
    }
}

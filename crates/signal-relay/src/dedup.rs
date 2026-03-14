//! Signal deduplication.
//!
//! A signal is considered a duplicate if:
//! - It carries the same `(symbol, direction)` pair, AND
//! - Its timestamp is within `ttl_ms` milliseconds of the most recently
//!   accepted signal for that pair.
//!
//! This prevents a burst of near-identical signals from spamming the
//! Pepperstone bot during high-volatility periods.

use dashmap::DashMap;
use std::sync::Arc;

use crate::proto::TradingSignal;

/// Thread-safe deduplication cache.
#[derive(Clone)]
pub struct DedupCache {
    /// Maps `"SYMBOL-DIRECTION"` → last accepted `timestamp_ns`.
    cache: Arc<DashMap<String, i64>>,
    /// Cooldown window in milliseconds.
    ttl_ms: i64,
}

impl DedupCache {
    /// Create a new cache with the given cooldown window.
    pub fn new(ttl_ms: i64) -> Self {
        Self {
            cache: Arc::new(DashMap::new()),
            ttl_ms,
        }
    }

    /// Returns `true` if the signal is a duplicate and should be dropped.
    pub fn is_duplicate(&self, signal: &TradingSignal) -> bool {
        let key = format!("{}-{}", signal.symbol, signal.direction);
        if let Some(last_ts) = self.cache.get(&key) {
            let age_ms = (signal.timestamp_ns - *last_ts) / 1_000_000;
            if age_ms < self.ttl_ms {
                return true;
            }
        }
        false
    }

    /// Record that this signal has been accepted.
    pub fn record(&self, signal: &TradingSignal) {
        let key = format!("{}-{}", signal.symbol, signal.direction);
        self.cache.insert(key, signal.timestamp_ns);
    }

    /// Evict entries older than `ttl_ms` relative to `now_ns` to prevent
    /// unbounded memory growth.  Call periodically.
    pub fn evict_stale(&self, now_ns: i64) {
        let cutoff_ns = now_ns - self.ttl_ms * 1_000_000;
        self.cache.retain(|_, &mut ts| ts >= cutoff_ns);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_signal(symbol: &str, direction: i32, ts_ns: i64) -> TradingSignal {
        TradingSignal {
            id:             uuid::Uuid::new_v4().to_string(),
            symbol:         symbol.into(),
            direction,
            strength:       2,
            source:         1,
            price:          50_000.0,
            obi_score:      0.6,
            momentum_score: 0.5,
            timestamp_ns:   ts_ns,
            priority:       70,
            signature:      vec![],
            exchange:       "BINANCE".into(),
        }
    }

    #[test]
    fn first_signal_is_not_duplicate() {
        let cache = DedupCache::new(500);
        let sig = make_signal("BTCUSDT", 1, 1_000_000_000);
        assert!(!cache.is_duplicate(&sig));
    }

    #[test]
    fn second_signal_within_ttl_is_duplicate() {
        let cache = DedupCache::new(500);
        let sig1 = make_signal("BTCUSDT", 1, 1_000_000_000);
        cache.record(&sig1);

        // 200 ms later (200 * 1_000_000 ns)
        let sig2 = make_signal("BTCUSDT", 1, 1_000_000_000 + 200 * 1_000_000);
        assert!(cache.is_duplicate(&sig2));
    }

    #[test]
    fn signal_after_ttl_is_not_duplicate() {
        let cache = DedupCache::new(500);
        let sig1 = make_signal("BTCUSDT", 1, 1_000_000_000);
        cache.record(&sig1);

        // 600 ms later – outside the 500 ms TTL
        let sig2 = make_signal("BTCUSDT", 1, 1_000_000_000 + 600 * 1_000_000);
        assert!(!cache.is_duplicate(&sig2));
    }

    #[test]
    fn opposite_direction_is_not_duplicate() {
        let cache = DedupCache::new(500);
        let long_sig = make_signal("BTCUSDT", 1, 1_000_000_000);
        cache.record(&long_sig);

        let short_sig = make_signal("BTCUSDT", 2, 1_000_000_000 + 100 * 1_000_000);
        assert!(!cache.is_duplicate(&short_sig));
    }
}

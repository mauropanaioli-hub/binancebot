//! The signal queue ties deduplication and priority together and exposes a
//! clean `push` / `pop` interface used by the gRPC server handler.

use chrono::Utc;
use tracing::debug;

use crate::{
    dedup::DedupCache,
    priority::SignalPriorityQueue,
    proto::TradingSignal,
};

/// Combined buffer: dedup + priority-ordered queue.
#[derive(Clone)]
pub struct SignalQueue {
    dedup: DedupCache,
    prio:  SignalPriorityQueue,
}

impl SignalQueue {
    /// `dedup_ttl_ms` – cooldown window in milliseconds.
    pub fn new(dedup_ttl_ms: i64) -> Self {
        Self {
            dedup: DedupCache::new(dedup_ttl_ms),
            prio:  SignalPriorityQueue::new(),
        }
    }

    /// Attempt to enqueue a signal.
    ///
    /// Returns `true` if accepted, `false` if rejected as a duplicate.
    pub fn push(&self, signal: TradingSignal) -> bool {
        if self.dedup.is_duplicate(&signal) {
            debug!(signal_id = %signal.id, "signal dropped (duplicate)");
            return false;
        }
        self.dedup.record(&signal);
        self.prio.push(signal);
        true
    }

    /// Pop the next signal (highest priority, then FIFO).
    pub fn pop(&self) -> Option<TradingSignal> {
        self.prio.pop()
    }

    /// Evict stale dedup entries – call every few seconds.
    pub fn evict_stale(&self) {
        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        self.dedup.evict_stale(now_ns);
    }

    pub fn len(&self) -> usize {
        self.prio.len()
    }

    pub fn is_empty(&self) -> bool {
        self.prio.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sig(id: &str, symbol: &str, direction: i32, priority: i32, ts_ns: i64) -> TradingSignal {
        TradingSignal {
            id:             id.into(),
            symbol:         symbol.into(),
            direction,
            strength:       2,
            source:         1,
            price:          50_000.0,
            obi_score:      0.6,
            momentum_score: 0.5,
            timestamp_ns:   ts_ns,
            priority,
            signature:      vec![],
            exchange:       "BINANCE".into(),
        }
    }

    #[test]
    fn accepts_first_signal() {
        let q = SignalQueue::new(500);
        assert!(q.push(sig("a", "BTCUSDT", 1, 80, 1_000_000_000)));
        assert_eq!(q.len(), 1);
    }

    #[test]
    fn rejects_duplicate_within_ttl() {
        let q = SignalQueue::new(500);
        q.push(sig("a", "BTCUSDT", 1, 80, 1_000_000_000));
        // Same symbol+direction, 100 ms later
        let accepted = q.push(sig("b", "BTCUSDT", 1, 80, 1_000_000_000 + 100 * 1_000_000));
        assert!(!accepted);
        assert_eq!(q.len(), 1);
    }

    #[test]
    fn pops_in_priority_order() {
        let q = SignalQueue::new(0); // zero TTL → no dedup
        q.push(sig("low",  "BTCUSDT", 1, 30, 1_000));
        q.push(sig("high", "BTCUSDT", 1, 90, 2_000));
        assert_eq!(q.pop().unwrap().id, "high");
        assert_eq!(q.pop().unwrap().id, "low");
    }
}

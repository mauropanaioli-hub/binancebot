//! Priority queue wrapper for `TradingSignal`.
//!
//! Signals are ordered by their `priority` field (higher priority first).
//! Equal-priority signals are FIFO thanks to a monotonic sequence counter.

use priority_queue::PriorityQueue;
use std::cmp::Ordering;
use std::sync::{Arc, Mutex};

use crate::proto::TradingSignal;

// ── Priority key ─────────────────────────────────────────────────────────────

/// Composite priority: primary = signal.priority, secondary = arrival order
/// (earlier arrival wins ties so we get FIFO within a priority band).
#[derive(Debug, Clone, PartialEq, Eq)]
struct PrioKey {
    priority: i32,
    /// Monotonically *decreasing* sequence so that earlier arrivals sort higher.
    seq_desc: i64,
}

impl Ord for PrioKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.priority
            .cmp(&other.priority)
            .then(self.seq_desc.cmp(&other.seq_desc))
    }
}

impl PartialOrd for PrioKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

// ── Queue ─────────────────────────────────────────────────────────────────────

/// Thread-safe priority queue for `TradingSignal`.
#[derive(Clone)]
pub struct SignalPriorityQueue {
    inner: Arc<Mutex<PriorityQueue<String, PrioKey>>>,
    /// We store signals separately (keyed by id) because PriorityQueue only
    /// holds the *key* plus *priority*; the full value needs a side-map.
    signals: Arc<Mutex<std::collections::HashMap<String, TradingSignal>>>,
    seq:     Arc<std::sync::atomic::AtomicI64>,
}

impl SignalPriorityQueue {
    pub fn new() -> Self {
        Self {
            inner:   Arc::new(Mutex::new(PriorityQueue::new())),
            signals: Arc::new(Mutex::new(std::collections::HashMap::new())),
            seq:     Arc::new(std::sync::atomic::AtomicI64::new(i64::MAX)),
        }
    }

    /// Push a signal onto the queue.
    pub fn push(&self, signal: TradingSignal) {
        // Decrement so that the *lowest* seq number corresponds to the *latest*
        // arrival (we want FIFO for equal priorities, i.e. earlier wins).
        let seq = self
            .seq
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);

        let key = PrioKey {
            priority: signal.priority,
            seq_desc: seq,
        };

        let id = signal.id.clone();
        self.signals.lock().unwrap().insert(id.clone(), signal);
        self.inner.lock().unwrap().push(id, key);
    }

    /// Pop the highest-priority signal, or `None` if the queue is empty.
    pub fn pop(&self) -> Option<TradingSignal> {
        let id = self.inner.lock().unwrap().pop().map(|(id, _)| id)?;
        self.signals.lock().unwrap().remove(&id)
    }

    /// Number of signals currently queued.
    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for SignalPriorityQueue {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_signal(id: &str, priority: i32) -> TradingSignal {
        TradingSignal {
            id:             id.into(),
            symbol:         "BTCUSDT".into(),
            direction:      1,
            strength:       2,
            source:         1,
            price:          50_000.0,
            obi_score:      0.5,
            momentum_score: 0.4,
            timestamp_ns:   0,
            priority,
            signature:      vec![],
            exchange:       "BINANCE".into(),
        }
    }

    #[test]
    fn higher_priority_pops_first() {
        let q = SignalPriorityQueue::new();
        q.push(make_signal("low",  30));
        q.push(make_signal("high", 90));
        q.push(make_signal("mid",  60));

        assert_eq!(q.pop().unwrap().id, "high");
        assert_eq!(q.pop().unwrap().id, "mid");
        assert_eq!(q.pop().unwrap().id, "low");
    }

    #[test]
    fn fifo_within_equal_priority() {
        let q = SignalPriorityQueue::new();
        q.push(make_signal("first",  50));
        q.push(make_signal("second", 50));
        q.push(make_signal("third",  50));

        assert_eq!(q.pop().unwrap().id, "first");
        assert_eq!(q.pop().unwrap().id, "second");
        assert_eq!(q.pop().unwrap().id, "third");
    }

    #[test]
    fn empty_queue_returns_none() {
        let q = SignalPriorityQueue::new();
        assert!(q.pop().is_none());
    }
}

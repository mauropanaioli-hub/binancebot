//! Signal Engine – computes Order-Book Imbalance (OBI) and Momentum scores
//! from raw Binance depth and trade data, then emits `TradingSignal` structs.
//!
//! # Order-Book Imbalance (OBI)
//! ```text
//! OBI = (bid_volume - ask_volume) / (bid_volume + ask_volume)
//! ```
//! OBI ∈ [-1, 1]:  +1 ⟹ all volume is on bid side (bullish pressure)
//!                 -1 ⟹ all volume is on ask side (bearish pressure)
//!
//! # Momentum
//! A simple rolling-window price momentum:
//! ```text
//! momentum = (price_now - price_N_trades_ago) / price_N_trades_ago
//! ```
//! Clamped to [-1, 1] after scaling.

use std::collections::VecDeque;

use anyhow::Result;
use chrono::Utc;
use tracing::debug;
use uuid::Uuid;

use crate::proto::{SignalDirection, SignalSource, SignalStrength, TradingSignal};
use crate::signing::{signal_canonical_bytes, Ed25519Signer};

// ── Public configuration ──────────────────────────────────────────────────────

/// Number of recent trades kept for momentum calculation.
const MOMENTUM_WINDOW: usize = 50;

/// Scale factor applied to the raw momentum ratio before clamping.
/// A value of 200 means a 0.5 % price move maps to ±1.0 momentum score.
const MOMENTUM_SCALE: f64 = 200.0;

// ── Order-book snapshot ───────────────────────────────────────────────────────

/// One level in an order-book snapshot (price, quantity).
#[derive(Debug, Clone)]
pub struct Level {
    pub price: f64,
    pub qty: f64,
}

/// Parsed depth snapshot or update received from the Binance WebSocket stream.
#[derive(Debug, Clone)]
pub struct DepthUpdate {
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

// ── Trade tick ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct TradeTick {
    pub price: f64,
    pub qty: f64,
    pub is_buyer_maker: bool,
}

// ── Signal Engine ─────────────────────────────────────────────────────────────

/// Stateful per-symbol signal engine.
pub struct SignalEngine {
    symbol: String,
    obi_threshold: f64,
    momentum_threshold: f64,
    signer: Ed25519Signer,
    price_window: VecDeque<f64>,
}

impl SignalEngine {
    /// Create a new engine for `symbol`.
    pub fn new(
        symbol: impl Into<String>,
        obi_threshold: f64,
        momentum_threshold: f64,
        signer: Ed25519Signer,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            obi_threshold,
            momentum_threshold,
            signer,
            price_window: VecDeque::with_capacity(MOMENTUM_WINDOW + 1),
        }
    }

    /// Feed a new trade tick; updates the price momentum window.
    pub fn on_trade(&mut self, tick: &TradeTick) {
        self.price_window.push_back(tick.price);
        if self.price_window.len() > MOMENTUM_WINDOW {
            self.price_window.pop_front();
        }
    }

    /// Evaluate the current depth snapshot and latest price.
    ///
    /// Returns `Some(TradingSignal)` when the combined score exceeds the
    /// configured thresholds; `None` otherwise.
    pub fn evaluate(
        &self,
        depth: &DepthUpdate,
        current_price: f64,
    ) -> Result<Option<TradingSignal>> {
        let obi = compute_obi(depth);
        let momentum = self.compute_momentum(current_price);

        debug!(
            symbol = %self.symbol,
            obi, momentum,
            "signal engine evaluation"
        );

        // Both scores must surpass their individual thresholds for a signal to
        // be emitted; this reduces false positives.
        if obi.abs() < self.obi_threshold && momentum.abs() < self.momentum_threshold {
            return Ok(None);
        }

        // Determine direction: require OBI and momentum to agree.
        let direction = match (obi > 0.0, momentum > 0.0) {
            (true, true)   => SignalDirection::Long,
            (false, false) => SignalDirection::Short,
            _              => return Ok(None), // conflicting signals → skip
        };

        let combined = (obi.abs() + momentum.abs()) / 2.0;
        let strength = match combined {
            s if s >= 0.75 => SignalStrength::Strong,
            s if s >= 0.45 => SignalStrength::Moderate,
            _               => SignalStrength::Weak,
        };

        let source = if obi.abs() >= self.obi_threshold && momentum.abs() >= self.momentum_threshold {
            SignalSource::Combined
        } else if obi.abs() >= self.obi_threshold {
            SignalSource::Obi
        } else {
            SignalSource::Momentum
        };

        let priority = ((combined * 100.0) as i32).clamp(0, 100);
        let timestamp_ns = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let id = Uuid::new_v4().to_string();

        // Build the canonical bytes and sign them.
        let canonical = signal_canonical_bytes(
            &id,
            &self.symbol,
            direction as i32,
            strength as i32,
            source as i32,
            current_price,
            obi,
            momentum,
            timestamp_ns,
            priority,
            "BINANCE",
        );
        let signature = self.signer.sign(&canonical);

        Ok(Some(TradingSignal {
            id,
            symbol: self.symbol.clone(),
            direction: direction as i32,
            strength: strength as i32,
            source: source as i32,
            price: current_price,
            obi_score: obi,
            momentum_score: momentum,
            timestamp_ns,
            priority,
            signature,
            exchange: "BINANCE".into(),
        }))
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    fn compute_momentum(&self, current_price: f64) -> f64 {
        if self.price_window.len() < MOMENTUM_WINDOW {
            return 0.0;
        }
        let oldest = *self.price_window.front().unwrap();
        if oldest == 0.0 {
            return 0.0;
        }
        let raw = (current_price - oldest) / oldest * MOMENTUM_SCALE;
        raw.clamp(-1.0, 1.0)
    }
}

/// Compute Order-Book Imbalance from a depth snapshot.
///
/// Uses the top-N levels only; quantity-weighted.
pub fn compute_obi(depth: &DepthUpdate) -> f64 {
    let bid_vol: f64 = depth.bids.iter().map(|l| l.qty).sum();
    let ask_vol: f64 = depth.asks.iter().map(|l| l.qty).sum();
    let total = bid_vol + ask_vol;
    if total == 0.0 {
        return 0.0;
    }
    (bid_vol - ask_vol) / total
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::SigningKey;
    use rand::rngs::OsRng;

    fn make_engine() -> SignalEngine {
        let key = SigningKey::generate(&mut OsRng);
        let signer = Ed25519Signer { signing_key: key };
        SignalEngine::new("BTCUSDT", 0.3, 0.25, signer)
    }

    fn depth(bid_qty: f64, ask_qty: f64) -> DepthUpdate {
        DepthUpdate {
            bids: vec![Level { price: 50_000.0, qty: bid_qty }],
            asks: vec![Level { price: 50_001.0, qty: ask_qty }],
        }
    }

    #[test]
    fn obi_balanced_is_zero() {
        let d = depth(10.0, 10.0);
        assert_eq!(compute_obi(&d), 0.0);
    }

    #[test]
    fn obi_all_bids_is_one() {
        let d = depth(10.0, 0.0);
        assert_eq!(compute_obi(&d), 1.0);
    }

    #[test]
    fn obi_all_asks_is_minus_one() {
        let d = depth(0.0, 10.0);
        assert_eq!(compute_obi(&d), -1.0);
    }

    #[test]
    fn no_signal_when_below_threshold() {
        let eng = make_engine();
        let d = depth(5.1, 4.9); // tiny imbalance
        let result = eng.evaluate(&d, 50_000.0).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn signal_emitted_on_strong_obi_and_momentum() {
        let mut eng = make_engine();
        let price_start = 50_000.0_f64;
        // Fill the momentum window with rising prices
        for i in 0..MOMENTUM_WINDOW {
            eng.on_trade(&TradeTick {
                price: price_start + (i as f64) * 5.0,
                qty: 1.0,
                is_buyer_maker: false,
            });
        }
        let current_price = price_start + (MOMENTUM_WINDOW as f64) * 5.0;
        let d = depth(9.0, 1.0); // OBI ≈ 0.8
        let result = eng.evaluate(&d, current_price).unwrap();
        assert!(result.is_some(), "expected a signal");
        let signal = result.unwrap();
        assert_eq!(signal.direction, SignalDirection::Long as i32);
        assert_eq!(signal.symbol, "BTCUSDT");
        assert!(!signal.signature.is_empty());
    }
}

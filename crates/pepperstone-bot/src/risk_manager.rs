//! Risk Manager – enforces position sizing, max drawdown, and open-position
//! limits before an order is sent to the cTrader / MT5 execution layer.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use thiserror::Error;
use tracing::warn;

// ── Errors ────────────────────────────────────────────────────────────────────

#[derive(Debug, Error, PartialEq)]
pub enum RiskError {
    #[error("maximum open positions reached ({0})")]
    TooManyPositions(usize),
    #[error("trade size ${size:.2} exceeds max position size ${max:.2}")]
    PositionTooLarge { size: f64, max: f64 },
    #[error("daily drawdown ${drawdown:.2} would exceed limit ${limit:.2}")]
    DrawdownExceeded { drawdown: f64, limit: f64 },
    #[error("trading halted by risk manager")]
    TradingHalted,
}

// ── Risk state ────────────────────────────────────────────────────────────────

/// Thread-safe risk manager.
#[derive(Clone)]
pub struct RiskManager {
    inner: Arc<RiskManagerInner>,
}

struct RiskManagerInner {
    max_position_usd:        f64,
    max_daily_drawdown_usd:  f64,
    max_open_positions:      usize,
    open_positions:          AtomicUsize,
    daily_pnl:               Mutex<f64>,   // cumulative today (negative = loss)
    halted:                  Mutex<bool>,
}

impl RiskManager {
    pub fn new(
        max_position_usd:       f64,
        max_daily_drawdown_usd: f64,
        max_open_positions:     usize,
    ) -> Self {
        Self {
            inner: Arc::new(RiskManagerInner {
                max_position_usd,
                max_daily_drawdown_usd,
                max_open_positions,
                open_positions: AtomicUsize::new(0),
                daily_pnl:      Mutex::new(0.0),
                halted:         Mutex::new(false),
            }),
        }
    }

    /// Check whether a new trade of `size_usd` is permitted.
    /// Returns `Ok(())` if allowed, or an appropriate `RiskError`.
    pub fn check_trade(&self, size_usd: f64) -> Result<(), RiskError> {
        let inner = &*self.inner;

        if *inner.halted.lock().unwrap() {
            return Err(RiskError::TradingHalted);
        }
        if inner.open_positions.load(Ordering::Relaxed) >= inner.max_open_positions {
            return Err(RiskError::TooManyPositions(inner.max_open_positions));
        }
        if size_usd > inner.max_position_usd {
            return Err(RiskError::PositionTooLarge {
                size: size_usd,
                max:  inner.max_position_usd,
            });
        }
        let daily_pnl = *inner.daily_pnl.lock().unwrap();
        if -daily_pnl >= inner.max_daily_drawdown_usd {
            warn!("daily drawdown limit reached; halting trading");
            *inner.halted.lock().unwrap() = true;
            return Err(RiskError::DrawdownExceeded {
                drawdown: -daily_pnl,
                limit:    inner.max_daily_drawdown_usd,
            });
        }
        Ok(())
    }

    /// Call when a position is opened.
    pub fn on_position_opened(&self) {
        self.inner.open_positions.fetch_add(1, Ordering::Relaxed);
    }

    /// Call when a position is closed; `pnl_usd` may be negative (loss).
    pub fn on_position_closed(&self, pnl_usd: f64) {
        self.inner.open_positions.fetch_sub(1, Ordering::Relaxed);
        *self.inner.daily_pnl.lock().unwrap() += pnl_usd;
    }

    /// Reset the daily PnL and re-enable trading (call at start of each day).
    pub fn reset_daily(&self) {
        *self.inner.daily_pnl.lock().unwrap() = 0.0;
        *self.inner.halted.lock().unwrap() = false;
    }

    pub fn open_position_count(&self) -> usize {
        self.inner.open_positions.load(Ordering::Relaxed)
    }

    pub fn daily_pnl(&self) -> f64 {
        *self.inner.daily_pnl.lock().unwrap()
    }

    pub fn is_halted(&self) -> bool {
        *self.inner.halted.lock().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rm() -> RiskManager {
        RiskManager::new(10_000.0, 500.0, 3)
    }

    #[test]
    fn allows_valid_trade() {
        assert!(rm().check_trade(5_000.0).is_ok());
    }

    #[test]
    fn rejects_oversized_trade() {
        let r = rm();
        assert!(matches!(
            r.check_trade(15_000.0),
            Err(RiskError::PositionTooLarge { .. })
        ));
    }

    #[test]
    fn rejects_when_max_positions_reached() {
        let r = rm();
        r.on_position_opened();
        r.on_position_opened();
        r.on_position_opened();
        assert!(matches!(
            r.check_trade(1_000.0),
            Err(RiskError::TooManyPositions(3))
        ));
    }

    #[test]
    fn halts_after_drawdown_limit() {
        let r = rm();
        // Simulate a 600 USD loss
        r.on_position_opened();
        r.on_position_closed(-600.0);
        assert!(matches!(
            r.check_trade(1_000.0),
            Err(RiskError::DrawdownExceeded { .. })
        ));
        assert!(r.is_halted());
    }

    #[test]
    fn reset_re_enables_trading() {
        let r = rm();
        r.on_position_opened();
        r.on_position_closed(-600.0);
        r.reset_daily();
        assert!(r.check_trade(1_000.0).is_ok());
        assert!(!r.is_halted());
    }
}

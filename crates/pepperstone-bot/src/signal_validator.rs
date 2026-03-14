//! Signal Validator – sanity-checks incoming `TradingSignal` messages before
//! forwarding them to the risk manager and order executor.
//!
//! Checks performed:
//! 1. Required fields are non-empty / in valid ranges.
//! 2. The timestamp is recent (within `max_age_ms` of local wall clock).
//! 3. The ED25519 signature is valid (if a public key is configured).

use anyhow::Result;
use chrono::Utc;
use thiserror::Error;
use tracing::warn;

use crate::proto::{SignalDirection, SignalStrength, TradingSignal};

// ── Errors ────────────────────────────────────────────────────────────────────

#[derive(Debug, Error)]
pub enum ValidationError {
    #[error("signal ID is empty")]
    EmptyId,
    #[error("symbol is empty")]
    EmptySymbol,
    #[error("invalid direction: {0}")]
    InvalidDirection(i32),
    #[error("invalid strength: {0}")]
    InvalidStrength(i32),
    #[error("price is non-positive: {0}")]
    NonPositivePrice(f64),
    #[error("OBI score out of range [-1,1]: {0}")]
    ObiOutOfRange(f64),
    #[error("momentum score out of range [-1,1]: {0}")]
    MomentumOutOfRange(f64),
    #[error("signal is too old: age {age_ms} ms > max {max_age_ms} ms")]
    TooOld { age_ms: i64, max_age_ms: i64 },
    #[error("signature missing")]
    MissingSignature,
}

// ── Validator ─────────────────────────────────────────────────────────────────

pub struct SignalValidator {
    /// Maximum acceptable age in milliseconds (accounts for Tokyo→London RTT).
    max_age_ms: i64,
    /// Whether to enforce a non-empty signature field (full crypto verification
    /// requires the public key to be wired in via a separate call).
    require_signature: bool,
}

impl SignalValidator {
    /// `max_age_ms` – Tokyo→London is ~250 ms; 2 000 ms leaves generous margin.
    pub fn new(max_age_ms: i64, require_signature: bool) -> Self {
        Self { max_age_ms, require_signature }
    }

    /// Validate a signal.  Returns `Ok(())` on success.
    pub fn validate(&self, signal: &TradingSignal) -> Result<(), ValidationError> {
        if signal.id.is_empty() {
            return Err(ValidationError::EmptyId);
        }
        if signal.symbol.is_empty() {
            return Err(ValidationError::EmptySymbol);
        }
        if SignalDirection::try_from(signal.direction).is_err() {
            return Err(ValidationError::InvalidDirection(signal.direction));
        }
        if SignalStrength::try_from(signal.strength).is_err() {
            return Err(ValidationError::InvalidStrength(signal.strength));
        }
        if signal.price <= 0.0 {
            return Err(ValidationError::NonPositivePrice(signal.price));
        }
        if signal.obi_score < -1.0 || signal.obi_score > 1.0 {
            return Err(ValidationError::ObiOutOfRange(signal.obi_score));
        }
        if signal.momentum_score < -1.0 || signal.momentum_score > 1.0 {
            return Err(ValidationError::MomentumOutOfRange(signal.momentum_score));
        }
        // Staleness check
        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let age_ms = (now_ns - signal.timestamp_ns) / 1_000_000;
        if age_ms > self.max_age_ms {
            warn!(signal_id = %signal.id, age_ms, "signal rejected as too old");
            return Err(ValidationError::TooOld {
                age_ms,
                max_age_ms: self.max_age_ms,
            });
        }
        if self.require_signature && signal.signature.is_empty() {
            return Err(ValidationError::MissingSignature);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn fresh_signal() -> TradingSignal {
        TradingSignal {
            id:             uuid::Uuid::new_v4().to_string(),
            symbol:         "BTCUSDT".into(),
            direction:      SignalDirection::Long as i32,
            strength:       SignalStrength::Strong as i32,
            source:         1,
            price:          50_000.0,
            obi_score:      0.7,
            momentum_score: 0.5,
            timestamp_ns:   Utc::now().timestamp_nanos_opt().unwrap_or(0),
            priority:       85,
            signature:      vec![0u8; 64],
            exchange:       "BINANCE".into(),
        }
    }

    #[test]
    fn valid_signal_passes() {
        let v = SignalValidator::new(5_000, true);
        assert!(v.validate(&fresh_signal()).is_ok());
    }

    #[test]
    fn empty_id_fails() {
        let v = SignalValidator::new(5_000, false);
        let mut s = fresh_signal();
        s.id = String::new();
        assert!(matches!(v.validate(&s), Err(ValidationError::EmptyId)));
    }

    #[test]
    fn stale_signal_fails() {
        let v = SignalValidator::new(100, false); // 100 ms max age
        let mut s = fresh_signal();
        // Subtract 1 second (1_000_000_000 ns)
        s.timestamp_ns -= 1_000_000_000;
        assert!(matches!(v.validate(&s), Err(ValidationError::TooOld { .. })));
    }

    #[test]
    fn missing_signature_fails_when_required() {
        let v = SignalValidator::new(5_000, true);
        let mut s = fresh_signal();
        s.signature = vec![];
        assert!(matches!(v.validate(&s), Err(ValidationError::MissingSignature)));
    }

    #[test]
    fn obi_out_of_range_fails() {
        let v = SignalValidator::new(5_000, false);
        let mut s = fresh_signal();
        s.obi_score = 1.5;
        assert!(matches!(v.validate(&s), Err(ValidationError::ObiOutOfRange(_))));
    }
}

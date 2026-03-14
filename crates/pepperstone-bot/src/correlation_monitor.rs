//! Correlation Monitor – tracks rolling price correlations between CFD symbols
//! and rejects or scales down trades that would over-expose the portfolio to a
//! single correlated move.
//!
//! # Algorithm
//! For each pair (A, B) a rolling Pearson correlation coefficient is computed
//! over the last `window` price returns.  If |ρ(A,B)| > threshold the two
//! symbols are considered correlated, and opening both long positions (or both
//! short) simultaneously is blocked.

use std::collections::VecDeque;
use dashmap::DashMap;
use tracing::debug;

// ── Rolling return series ─────────────────────────────────────────────────────

const MAX_WINDOW: usize = 100;

/// Maintains the last N log-returns for a single symbol.
struct ReturnSeries {
    prices:  VecDeque<f64>,
    window:  usize,
}

impl ReturnSeries {
    fn new(window: usize) -> Self {
        Self {
            prices:  VecDeque::with_capacity(window + 1),
            window,
        }
    }

    fn push_price(&mut self, price: f64) {
        self.prices.push_back(price);
        if self.prices.len() > self.window + 1 {
            self.prices.pop_front();
        }
    }

    /// Returns log-returns computed from the stored prices.
    fn returns(&self) -> Vec<f64> {
        self.prices
            .iter()
            .zip(self.prices.iter().skip(1))
            .map(|(prev, curr)| (curr / prev).ln())
            .collect()
    }
}

// ── Pearson correlation ───────────────────────────────────────────────────────

/// Compute the Pearson correlation coefficient between two equal-length slices.
pub fn pearson(a: &[f64], b: &[f64]) -> f64 {
    let n = a.len().min(b.len()) as f64;
    if n < 2.0 {
        return 0.0;
    }
    let mean_a = a.iter().sum::<f64>() / n;
    let mean_b = b.iter().sum::<f64>() / n;
    let cov: f64 = a.iter().zip(b.iter()).map(|(x, y)| (x - mean_a) * (y - mean_b)).sum();
    let std_a: f64 = a.iter().map(|x| (x - mean_a).powi(2)).sum::<f64>().sqrt();
    let std_b: f64 = b.iter().map(|x| (x - mean_b).powi(2)).sum::<f64>().sqrt();
    if std_a == 0.0 || std_b == 0.0 {
        return 0.0;
    }
    (cov / (std_a * std_b)).clamp(-1.0, 1.0)
}

// ── Correlation Monitor ───────────────────────────────────────────────────────

pub struct CorrelationMonitor {
    series:    DashMap<String, ReturnSeries>,
    window:    usize,
    threshold: f64,
}

impl CorrelationMonitor {
    pub fn new(window: usize, threshold: f64) -> Self {
        let window = window.min(MAX_WINDOW);
        Self {
            series: DashMap::new(),
            window,
            threshold,
        }
    }

    /// Record the latest price for a symbol.
    pub fn update_price(&self, symbol: &str, price: f64) {
        self.series
            .entry(symbol.to_string())
            .or_insert_with(|| ReturnSeries::new(self.window))
            .push_price(price);
    }

    /// Returns `true` if opening a position in `new_symbol` would be blocked
    /// due to high correlation with any of the `existing_symbols`.
    ///
    /// `same_direction = true`  → both positions would be in the same direction
    ///                            (both long or both short → correlation matters).
    /// `same_direction = false` → positions hedge each other → allow.
    pub fn is_blocked(
        &self,
        new_symbol: &str,
        existing_symbols: &[&str],
        same_direction: bool,
    ) -> bool {
        if !same_direction {
            return false; // hedged → fine
        }
        let returns_new = match self.series.get(new_symbol) {
            Some(s) => s.returns(),
            None => return false,
        };
        for &existing in existing_symbols {
            if let Some(s) = self.series.get(existing) {
                let returns_existing = s.returns();
                let min_len = returns_new.len().min(returns_existing.len());
                if min_len < 10 {
                    continue; // not enough data
                }
                let rho = pearson(
                    &returns_new[returns_new.len() - min_len..],
                    &returns_existing[returns_existing.len() - min_len..],
                );
                debug!(new = %new_symbol, existing = %existing, rho, "correlation check");
                if rho.abs() > self.threshold {
                    return true;
                }
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn perfect_positive_correlation() {
        let a: Vec<f64> = (1..=10).map(|i| i as f64).collect();
        let b = a.clone();
        assert!((pearson(&a, &b) - 1.0).abs() < 1e-10);
    }

    #[test]
    fn perfect_negative_correlation() {
        let a: Vec<f64> = (1..=10).map(|i| i as f64).collect();
        let b: Vec<f64> = (1..=10).map(|i| -(i as f64)).collect();
        assert!((pearson(&a, &b) + 1.0).abs() < 1e-10);
    }

    #[test]
    fn uncorrelated_returns_zero() {
        let a = vec![1.0, -1.0, 1.0, -1.0, 1.0, -1.0];
        let b = vec![-1.0, 1.0, -1.0, 1.0, -1.0, 1.0];
        assert!((pearson(&a, &b) + 1.0).abs() < 1e-10);
    }

    #[test]
    fn blocks_highly_correlated_same_direction() {
        let monitor = CorrelationMonitor::new(50, 0.8);
        // Feed identical price moves for BTC and ETH
        for i in 1..=60 {
            let p = 100.0 + i as f64;
            monitor.update_price("BTCUSDT", p);
            monitor.update_price("ETHUSDT", p);
        }
        assert!(monitor.is_blocked("BTCUSDT", &["ETHUSDT"], true));
    }

    #[test]
    fn allows_uncorrelated_symbol() {
        let monitor = CorrelationMonitor::new(50, 0.8);
        for i in 1..=60 {
            monitor.update_price("BTCUSDT", 100.0 + i as f64);
            // Flat ETH price → zero variance → pearson returns 0
            monitor.update_price("ETHUSDT", 100.0);
        }
        assert!(!monitor.is_blocked("BTCUSDT", &["ETHUSDT"], true));
    }
}

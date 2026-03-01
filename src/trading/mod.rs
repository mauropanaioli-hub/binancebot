//! High-frequency trading strategy implementation.
//!
//! The default strategy is a simple **spread market-maker**:
//! - Read the current best bid / ask from the Binance book-ticker REST endpoint.
//! - Post a limit buy order slightly below the mid-price and a limit sell order
//!   slightly above it, then cancel any stale open orders on the next iteration.
//!
//! In **dry-run** mode all order submissions are skipped and only logged.

use tracing::{info, warn};

use crate::client::rest::{
    BinanceClient, NewOrderRequest, OrderSide, OrderType, TimeInForce,
};
use crate::config::Config;
use crate::error::Result;

// ---------------------------------------------------------------------------
// Strategy state
// ---------------------------------------------------------------------------

/// Tracks any open orders placed by the bot so they can be cancelled.
#[derive(Debug, Default)]
pub struct StrategyState {
    open_buy_order: Option<u64>,
    open_sell_order: Option<u64>,
}

// ---------------------------------------------------------------------------
// One strategy tick
// ---------------------------------------------------------------------------

/// Execute a single strategy tick.
///
/// 1. Cancel any stale open orders from the previous tick.
/// 2. Fetch the current best bid / ask.
/// 3. Place new limit buy / sell orders around the mid-price.
pub async fn tick(
    client: &BinanceClient,
    config: &Config,
    state: &mut StrategyState,
) -> Result<()> {
    // --- Cancel stale orders ------------------------------------------------
    cancel_open_orders(client, config, state).await;

    // --- Fetch market data --------------------------------------------------
    let ticker = client.book_ticker(&config.symbol).await?;
    let bid: f64 = match ticker.bid_price.parse() {
        Ok(v) => v,
        Err(_) => {
            warn!(symbol = %config.symbol, bid = %ticker.bid_price, "failed to parse bid price");
            0.0
        }
    };
    let ask: f64 = match ticker.ask_price.parse() {
        Ok(v) => v,
        Err(_) => {
            warn!(symbol = %config.symbol, ask = %ticker.ask_price, "failed to parse ask price");
            0.0
        }
    };

    if bid <= 0.0 || ask <= 0.0 {
        warn!(symbol = %config.symbol, "invalid bid/ask prices, skipping tick");
        return Ok(());
    }

    let mid = (bid + ask) / 2.0;
    let half_spread = mid * config.spread / 2.0;
    let buy_price = mid - half_spread;
    let sell_price = mid + half_spread;

    // Determine order quantity in base asset using mid_price
    let order_value = config.min_order_size.max(config.max_order_size / 2.0);
    let quantity = order_value / mid;

    info!(
        symbol = %config.symbol,
        mid = mid,
        buy_price = buy_price,
        sell_price = sell_price,
        quantity = quantity,
        dry_run = config.dry_run,
        "strategy tick"
    );

    if config.dry_run {
        info!("[DRY-RUN] would place BUY {quantity:.8} @ {buy_price:.8}");
        info!("[DRY-RUN] would place SELL {quantity:.8} @ {sell_price:.8}");
        return Ok(());
    }

    // --- Check balances before ordering -------------------------------------
    let quote_balance = client.free_balance(&config.quote_asset).await?;
    let base_balance = client.free_balance(&config.base_asset).await?;

    let buy_cost = buy_price * quantity;
    if quote_balance < buy_cost {
        warn!(
            quote_balance,
            buy_cost,
            "insufficient quote balance for buy order – skipping buy"
        );
    } else {
        // Place buy limit order
        let buy_req = NewOrderRequest {
            symbol: config.symbol.clone(),
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            time_in_force: Some(TimeInForce::GoodTillCancel),
            quantity: Some(format!("{quantity:.8}")),
            quote_order_qty: None,
            price: Some(format!("{buy_price:.8}")),
        };
        match client.new_order(&buy_req).await {
            Ok(order) => {
                info!(order_id = order.order_id, "BUY order placed");
                state.open_buy_order = Some(order.order_id);
            }
            Err(e) => warn!("failed to place BUY order: {e}"),
        }
    }

    if base_balance < quantity {
        warn!(
            base_balance,
            required_quantity = quantity,
            "insufficient base balance for sell order – skipping sell"
        );
    } else {
        // Place sell limit order
        let sell_req = NewOrderRequest {
            symbol: config.symbol.clone(),
            side: OrderSide::Sell,
            order_type: OrderType::Limit,
            time_in_force: Some(TimeInForce::GoodTillCancel),
            quantity: Some(format!("{quantity:.8}")),
            quote_order_qty: None,
            price: Some(format!("{sell_price:.8}")),
        };
        match client.new_order(&sell_req).await {
            Ok(order) => {
                info!(order_id = order.order_id, "SELL order placed");
                state.open_sell_order = Some(order.order_id);
            }
            Err(e) => warn!("failed to place SELL order: {e}"),
        }
    }

    Ok(())
}

/// Cancel any open orders tracked in `state`.
async fn cancel_open_orders(
    client: &BinanceClient,
    config: &Config,
    state: &mut StrategyState,
) {
    if let Some(id) = state.open_buy_order.take() {
        match client.cancel_order(&config.symbol, id).await {
            Ok(_) => info!(order_id = id, "cancelled stale BUY order"),
            Err(e) => warn!(order_id = id, "failed to cancel BUY order: {e}"),
        }
    }
    if let Some(id) = state.open_sell_order.take() {
        match client.cancel_order(&config.symbol, id).await {
            Ok(_) => info!(order_id = id, "cancelled stale SELL order"),
            Err(e) => warn!(order_id = id, "failed to cancel SELL order: {e}"),
        }
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_strategy_state_default() {
        let state = StrategyState::default();
        assert!(state.open_buy_order.is_none());
        assert!(state.open_sell_order.is_none());
    }

    #[test]
    fn test_mid_price_calculation() {
        let bid = 30000.0_f64;
        let ask = 30010.0_f64;
        let mid = (bid + ask) / 2.0;
        assert!((mid - 30005.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_spread_prices() {
        let mid = 30000.0_f64;
        let spread = 0.001_f64; // 0.1 %
        let half_spread = mid * spread / 2.0;
        let buy_price = mid - half_spread;
        let sell_price = mid + half_spread;
        assert!(buy_price < mid);
        assert!(sell_price > mid);
        // Spread between buy and sell should equal `spread` fraction of mid
        let actual_spread = (sell_price - buy_price) / mid;
        assert!((actual_spread - spread).abs() < 1e-9);
    }
}

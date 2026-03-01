//! Binance REST API client with Ed25519 request signing.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use ed25519_dalek::SigningKey;
use reqwest::{Client, Method};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tracing::{debug, instrument};

use crate::client::auth;
use crate::config::Config;
use crate::error::{BotError, Result};

// ---------------------------------------------------------------------------
// Response types
// ---------------------------------------------------------------------------

/// Error envelope returned by the Binance REST API.
#[derive(Debug, Deserialize)]
pub struct BinanceErrorResponse {
    pub code: i64,
    pub msg: String,
}

/// Current best bid / ask from the order book.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct BookTicker {
    pub symbol: String,
    pub bid_price: String,
    pub bid_qty: String,
    pub ask_price: String,
    pub ask_qty: String,
}

/// A single asset balance inside an account snapshot.
#[derive(Debug, Deserialize, Clone)]
#[allow(dead_code)]
pub struct Balance {
    pub asset: String,
    pub free: String,
    pub locked: String,
}

/// Account information returned by `GET /api/v3/account`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountInfo {
    pub balances: Vec<Balance>,
}

/// Order placement request.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NewOrderRequest {
    pub symbol: String,
    pub side: OrderSide,
    #[serde(rename = "type")]
    pub order_type: OrderType,
    pub time_in_force: Option<TimeInForce>,
    pub quantity: Option<String>,
    pub quote_order_qty: Option<String>,
    pub price: Option<String>,
}

/// Order side.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrderSide {
    Buy,
    Sell,
}

impl std::fmt::Display for OrderSide {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OrderSide::Buy => write!(f, "BUY"),
            OrderSide::Sell => write!(f, "SELL"),
        }
    }
}

/// Order type.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrderType {
    Limit,
    Market,
}

/// Time-in-force policy.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub enum TimeInForce {
    #[serde(rename = "GTC")]
    GoodTillCancel,
    #[serde(rename = "IOC")]
    ImmediateOrCancel,
    #[serde(rename = "FOK")]
    FillOrKill,
}

/// Order response from Binance.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct OrderResponse {
    pub symbol: String,
    pub order_id: u64,
    pub client_order_id: String,
    pub transact_time: u64,
    pub status: String,
    pub side: OrderSide,
    #[serde(rename = "type")]
    pub order_type: OrderType,
}

/// Cancel order response.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct CancelOrderResponse {
    pub symbol: String,
    pub order_id: u64,
    pub status: String,
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

/// Async Binance REST API client.
#[derive(Debug, Clone)]
pub struct BinanceClient {
    http: Client,
    base_url: String,
    api_key: String,
    signing_key: SigningKey,
}

impl BinanceClient {
    /// Create a new client from the bot configuration.
    pub fn new(config: &Config) -> Result<Self> {
        let signing_key = auth::load_signing_key(&config.private_key_path)?;
        let http = Client::builder()
            .build()
            .map_err(BotError::Http)?;

        Ok(BinanceClient {
            http,
            base_url: config.rest_base_url.clone(),
            api_key: config.api_key.clone(),
            signing_key,
        })
    }

    /// Create a new client from explicit components (useful for testing).
    #[cfg(test)]
    pub fn with_components(
        base_url: impl Into<String>,
        api_key: impl Into<String>,
        signing_key: SigningKey,
    ) -> Result<Self> {
        let http = Client::builder().build().map_err(BotError::Http)?;
        Ok(BinanceClient {
            http,
            base_url: base_url.into(),
            api_key: api_key.into(),
            signing_key,
        })
    }

    // -----------------------------------------------------------------------
    // Public (unsigned) endpoints
    // -----------------------------------------------------------------------

    /// Fetch the best bid / ask for a symbol (`GET /api/v3/ticker/bookTicker`).
    #[instrument(skip(self))]
    pub async fn book_ticker(&self, symbol: &str) -> Result<BookTicker> {
        let url = format!("{}/api/v3/ticker/bookTicker?symbol={symbol}", self.base_url);
        debug!(%url, "fetching book ticker");
        let resp = self.http.get(&url).send().await?;
        self.parse_response(resp).await
    }

    // -----------------------------------------------------------------------
    // Signed (private) endpoints
    // -----------------------------------------------------------------------

    /// Fetch account information (`GET /api/v3/account`).
    #[instrument(skip(self))]
    pub async fn account_info(&self) -> Result<AccountInfo> {
        let params = self.signed_params(HashMap::new());
        let url = format!("{}/api/v3/account?{params}", self.base_url);
        debug!("fetching account info");
        let resp = self
            .http
            .get(&url)
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await?;
        self.parse_response(resp).await
    }

    /// Get the free balance for a specific asset.
    pub async fn free_balance(&self, asset: &str) -> Result<f64> {
        let info = self.account_info().await?;
        let bal = info
            .balances
            .iter()
            .find(|b| b.asset.eq_ignore_ascii_case(asset))
            .cloned()
            .unwrap_or(Balance {
                asset: asset.to_string(),
                free: "0.0".to_string(),
                locked: "0.0".to_string(),
            });
        bal.free
            .parse::<f64>()
            .map_err(|_| BotError::Config(format!("invalid balance value: {}", bal.free)))
    }

    /// Place a new order (`POST /api/v3/order`).
    #[instrument(skip(self))]
    pub async fn new_order(&self, order: &NewOrderRequest) -> Result<OrderResponse> {
        let mut params: HashMap<&str, String> = HashMap::new();
        params.insert("symbol", order.symbol.clone());
        params.insert("side", format!("{:?}", order.side).to_uppercase());
        params.insert("type", format!("{:?}", order.order_type).to_uppercase());
        if let Some(tif) = order.time_in_force {
            let tif_str = serde_json::to_value(tif)
                .map_err(BotError::Json)?
                .as_str()
                .ok_or_else(|| BotError::Config("failed to serialize TimeInForce".into()))?
                .to_string();
            params.insert("timeInForce", tif_str);
        }
        if let Some(qty) = &order.quantity {
            params.insert("quantity", qty.clone());
        }
        if let Some(quote_qty) = &order.quote_order_qty {
            params.insert("quoteOrderQty", quote_qty.clone());
        }
        if let Some(price) = &order.price {
            params.insert("price", price.clone());
        }

        let body = self.signed_params(params);
        debug!(?body, "placing new order");
        let url = format!("{}/api/v3/order", self.base_url);
        let resp = self
            .http
            .request(Method::POST, &url)
            .header("X-MBX-APIKEY", &self.api_key)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await?;
        self.parse_response(resp).await
    }

    /// Cancel an open order (`DELETE /api/v3/order`).
    #[instrument(skip(self))]
    pub async fn cancel_order(&self, symbol: &str, order_id: u64) -> Result<CancelOrderResponse> {
        let mut params: HashMap<&str, String> = HashMap::new();
        params.insert("symbol", symbol.to_string());
        params.insert("orderId", order_id.to_string());
        let body = self.signed_params(params);
        let url = format!("{}/api/v3/order", self.base_url);
        let resp = self
            .http
            .request(Method::DELETE, &url)
            .header("X-MBX-APIKEY", &self.api_key)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await?;
        self.parse_response(resp).await
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /// Build a query string that includes `timestamp` and `signature`.
    fn signed_params(&self, mut params: HashMap<&str, String>) -> String {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before epoch")
            .as_millis();
        params.insert("timestamp", ts.to_string());

        let qs: String = params
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");

        let signature = auth::sign(&self.signing_key, &qs);
        format!("{qs}&signature={signature}")
    }

    /// Parse a response, returning a typed value or a `BotError::BinanceApi`.
    async fn parse_response<T: DeserializeOwned>(&self, resp: reqwest::Response) -> Result<T> {
        let status = resp.status();
        let text = resp.text().await?;
        debug!(status = %status, body = %text, "received response");

        if status.is_success() {
            serde_json::from_str::<T>(&text).map_err(BotError::Json)
        } else {
            // Try to parse a Binance error envelope
            if let Ok(err) = serde_json::from_str::<BinanceErrorResponse>(&text) {
                Err(BotError::BinanceApi {
                    code: err.code,
                    msg: err.msg,
                })
            } else {
                Err(BotError::BinanceApi {
                    code: status.as_u16() as i64,
                    msg: text,
                })
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::OsRng;

    fn test_client() -> BinanceClient {
        let key = SigningKey::generate(&mut OsRng);
        BinanceClient::with_components("https://api.binance.com", "test-api-key", key).unwrap()
    }

    #[test]
    fn test_signed_params_contains_timestamp_and_signature() {
        let client = test_client();
        let mut params = HashMap::new();
        params.insert("symbol", "BTCUSDT".to_string());
        let qs = client.signed_params(params);
        assert!(qs.contains("timestamp="));
        assert!(qs.contains("signature="));
        assert!(qs.contains("symbol=BTCUSDT"));
    }

    #[test]
    fn test_signed_params_signature_non_empty() {
        let client = test_client();
        let qs = client.signed_params(HashMap::new());
        let sig = qs
            .split('&')
            .find(|p| p.starts_with("signature="))
            .unwrap()
            .trim_start_matches("signature=");
        assert!(!sig.is_empty());
        // Ed25519 signature → 64 bytes → Base64 = 88 chars
        assert_eq!(sig.len(), 88);
    }
}

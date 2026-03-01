use std::fmt;

#[derive(Debug)]
#[allow(dead_code)]
pub enum BotError {
    Http(reqwest::Error),
    Json(serde_json::Error),
    WebSocket(Box<tokio_tungstenite::tungstenite::Error>),
    Url(url::ParseError),
    Signing(String),
    Config(String),
    BinanceApi { code: i64, msg: String },
    InsufficientBalance { required: f64, available: f64 },
    Other(anyhow::Error),
}

impl fmt::Display for BotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BotError::Http(e) => write!(f, "HTTP request error: {e}"),
            BotError::Json(e) => write!(f, "JSON error: {e}"),
            BotError::WebSocket(e) => write!(f, "WebSocket error: {e}"),
            BotError::Url(e) => write!(f, "URL parse error: {e}"),
            BotError::Signing(s) => write!(f, "Ed25519 signing error: {s}"),
            BotError::Config(s) => write!(f, "Configuration error: {s}"),
            BotError::BinanceApi { code, msg } => {
                write!(f, "Binance API error: code={code}, msg={msg}")
            }
            BotError::InsufficientBalance { required, available } => write!(
                f,
                "Insufficient balance: required {required}, available {available}"
            ),
            BotError::Other(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for BotError {}

impl From<reqwest::Error> for BotError {
    fn from(e: reqwest::Error) -> Self {
        BotError::Http(e)
    }
}

impl From<serde_json::Error> for BotError {
    fn from(e: serde_json::Error) -> Self {
        BotError::Json(e)
    }
}

impl From<tokio_tungstenite::tungstenite::Error> for BotError {
    fn from(e: tokio_tungstenite::tungstenite::Error) -> Self {
        BotError::WebSocket(Box::new(e))
    }
}

impl From<url::ParseError> for BotError {
    fn from(e: url::ParseError) -> Self {
        BotError::Url(e)
    }
}

impl From<anyhow::Error> for BotError {
    fn from(e: anyhow::Error) -> Self {
        BotError::Other(e)
    }
}

pub type Result<T> = std::result::Result<T, BotError>;

# binancebot

A high-frequency trading (HFT) bot for Binance written in Rust, using **Ed25519 API authentication**.

## Features

- **Ed25519 signing** – all signed requests use PKCS#8 PEM keys as required by the Binance API
- **REST client** – book ticker, account info, place and cancel limit / market orders
- **WebSocket streaming** – real-time best-bid/ask via the individual symbol book-ticker stream
- **Market-making strategy** – posts limit buy and sell orders around the mid-price with a configurable spread
- **Dry-run mode** – logs every order without submitting it
- **Async** – built on [Tokio](https://tokio.rs/) for minimal latency
- **Structured logging** – [`tracing`](https://docs.rs/tracing) with `RUST_LOG` filter support

## Requirements

- Rust ≥ 1.80 (edition 2024)
- A Binance account with an **Ed25519** API key pair

## Key generation

```bash
# Generate Ed25519 private key (PKCS#8 PEM)
openssl genpkey -algorithm ed25519 -out private_key.pem

# Extract the public key (upload this to Binance)
openssl pkey -in private_key.pem -pubout -out public_key.pem
```

Upload the contents of `public_key.pem` when creating a new API key on Binance.

## Configuration

Copy `.env.example` to `.env` and fill in the required values:

```bash
cp .env.example .env
```

| Variable | Default | Description |
|---|---|---|
| `BINANCE_API_KEY` | **required** | Binance API key string |
| `BINANCE_PRIVATE_KEY_PATH` | **required** | Path to Ed25519 private key PEM |
| `TRADING_SYMBOL` | `BTCUSDT` | Trading pair |
| `BASE_ASSET` | `BTC` | Base asset of the pair |
| `QUOTE_ASSET` | `USDT` | Quote asset of the pair |
| `MIN_ORDER_SIZE` | `10.0` | Minimum order value (quote) |
| `MAX_ORDER_SIZE` | `100.0` | Maximum order value (quote) |
| `SPREAD` | `0.001` | Market-making spread (0.001 = 0.1 %) |
| `INTERVAL_MS` | `5000` | Strategy loop interval in ms |
| `DRY_RUN` | `false` | Log orders without submitting |
| `BINANCE_REST_URL` | `https://api.binance.com` | REST base URL |
| `BINANCE_WS_URL` | `wss://stream.binance.com:9443` | WebSocket base URL |

### Testnet

Point the URLs at the Binance testnet to test without real funds:

```env
BINANCE_REST_URL=https://testnet.binance.vision
BINANCE_WS_URL=wss://testnet.binance.vision
```

## Build & run

```bash
# Dry-run (no real orders)
cargo run -- --dry-run

# Live trading
cargo run

# Override symbol from CLI
cargo run -- --symbol ETHUSDT --dry-run
```

## Tests

```bash
cargo test
```

## Project structure

```
src/
├── main.rs            # CLI entry point, bot loop
├── config.rs          # Configuration from env vars
├── error.rs           # Unified error type
├── client/
│   ├── mod.rs         # Re-exports
│   ├── auth.rs        # Ed25519 signing helpers
│   ├── rest.rs        # Binance REST API client
│   └── websocket.rs   # WebSocket book-ticker stream
└── trading/
    └── mod.rs         # Market-making strategy
```

## Disclaimer

This software is provided for educational purposes only.  
Trading cryptocurrencies involves significant financial risk.  
Always test with a testnet and small amounts before live trading.

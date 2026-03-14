# BinanceBot

A production-ready, low-latency crypto trading system written in **Rust**.

Signals are generated on **AWS EC2 Tokyo** (close to Binance's matching engine)
and forwarded via an encrypted gRPC stream to **AWS EC2 London** (close to
Pepperstone's CFD infrastructure) for execution.

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│  AWS EC2 ap-northeast-1 (Tokyo) – m8a.xlarge            │
│                                                         │
│  ┌───────────────────────────────────────────────────┐  │
│  │  crates/binance-bot                               │  │
│  │  • WebSocket streams  (depth20@100ms + @trade)    │  │
│  │  • Signal Engine      (OBI + Momentum)            │  │
│  │  • ED25519 signing    (every signal is stamped)   │  │
│  │  • gRPC client        (publishes to relay)        │  │
│  └──────────────────────────┬────────────────────────┘  │
│                             │ gRPC / protobuf            │
│  ┌──────────────────────────▼────────────────────────┐  │
│  │  crates/signal-relay                              │  │
│  │  • PublishSignal  (receive from binance-bot)      │  │
│  │  • Priority queue (higher priority first, FIFO)   │  │
│  │  • Deduplication  (cooldown window per symbol)    │  │
│  │  • StreamSignals  (gRPC broadcast)                │  │
│  │  • UDP blast      (SIG1 + protobuf datagrams)     │  │
│  └────────┬─────────────────────┬───────────────────┘  │
└───────────│─────────────────────│──────────────────────┘
            │ TLS 1.3 gRPC        │ UDP (plain)
            │ (reliable)          │ (low-latency, best-effort)
            │ ~200-250 ms RTT     │ ~200-250 ms RTT
┌───────────▼─────────────────────▼──────────────────────┐
│  AWS EC2 eu-west-2 (London) – or Pepperstone VPS       │
│                                                        │
│  ┌──────────────────────────────────────────────────┐ │
│  │  crates/pepperstone-bot                          │ │
│  │  • gRPC receiver     (StreamSignals, reliable)   │ │
│  │  • UDP receiver      (port 5005, low-latency)    │ │
│  │  • Unified pipeline  (both → same processing)    │ │
│  │  • Signal Validator  (freshness, ranges, sig)    │ │
│  │  • Correlation Monitor (Pearson, rolling 50 bar) │ │
│  │  • Risk Manager      (sizing, drawdown, count)   │ │
│  │  • Order Executor stub (cTrader / MT5 bridge)    │ │
│  └──────────────────────────┬───────────────────────┘ │
│                             │                          │
│  ┌──────────────────────────▼───────────────────────┐ │
│  │  Pepperstone CFD Execution                       │ │
│  │  • BTC/USD, ETH/USD, etc.                        │ │
│  │  • Spread: 0.3-1.5 pip typical                   │ │
│  └──────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────┘
```

---

## Crate Overview

| Crate | Role |
|---|---|
| `binance-bot` | Connects to Binance WebSocket, computes OBI + Momentum, signs each signal with ED25519, and publishes to the relay |
| `signal-relay` | gRPC server: deduplicates, priority-queues, streams signals via gRPC **and** blasts them over UDP |
| `pepperstone-bot` | Receives signals via **both gRPC and UDP**; validates, checks correlations and risk limits, stubs order execution |

---

## Signal Engine

### Order-Book Imbalance (OBI)

```
OBI = (bid_volume − ask_volume) / (bid_volume + ask_volume)
```

- Range: **[−1, 1]**
- `+1` → all liquidity on the bid side (bullish pressure)
- `−1` → all liquidity on the ask side (bearish pressure)

### Momentum

```
momentum = clamp( (price_now − price_50_trades_ago) / price_50_trades_ago × 200, −1, 1 )
```

A signal is emitted **only when OBI and momentum agree in direction** and both
exceed their configured thresholds.  Conflicting indicators cancel out.

### Signal Strength

| Combined score | Strength |
|---|---|
| ≥ 0.75 | `STRONG` |
| ≥ 0.45 | `MODERATE` |
| < 0.45 | `WEAK` |

---

## ED25519 Signing

Every `TradingSignal` carries a **64-byte ED25519 signature** over a canonical
byte representation of its fields (UUID, symbol, direction, strength, source,
price, OBI, momentum, timestamp, priority, exchange).

This lets the Pepperstone bot (or any downstream consumer) verify that the
signal was produced by the authorised Binance bot and was not tampered with
in transit.

Generate a key pair with:

```bash
openssl genpkey -algorithm ed25519 -out private.pem
openssl pkey -in private.pem -pubout -out public.pem
# Extract the 32-byte seed as Base64 and set BINANCE_ED25519_SEED
```

---

## UDP Transport – Tokyo → London

### Why UDP?

UDP (User Datagram Protocol) is a connectionless, fire-and-forget transport.
It has **zero handshake overhead** — each datagram is sent immediately without
waiting for an ACK, and no per-packet kernel state is maintained.

For a signal pipeline where median latency matters more than perfect delivery
(the gRPC stream provides the reliable fallback), UDP can shave **0.5–2 ms**
off each signal's trip compared to the TCP/TLS path, because:

| Overhead eliminated | Detail |
|---|---|
| TCP handshake | No SYN/SYN-ACK/ACK round-trip needed |
| TLS record layer | No encryption framing on the hot path |
| ACK processing | No wait for acknowledgement from London |
| Head-of-line blocking | No stalling behind a retransmitting segment |

### Trade-offs

| Property | gRPC (TCP/TLS) | UDP |
|---|---|---|
| Delivery guarantee | **Yes** (TCP retransmits) | No – datagrams may be dropped |
| Order guarantee | **Yes** | No – datagrams may arrive out of order |
| Encryption | **TLS 1.3** | Plain by default (add DTLS if needed) |
| Latency | Low | **Lower** (no handshake / ACK overhead) |
| Connection state | Yes | None |

### Wire Format

Every datagram is `[4-byte magic "SIG1"][protobuf TradingSignal]`.

The magic header (`b"SIG1"`) lets the receiver distinguish genuine signals from
background noise without a full parse.  Protobuf is used directly (same schema
as gRPC) so no extra serialisation dependency is needed, and the payload is
typically **~130–160 bytes** on the wire.

### Dual-transport pipeline

The relay **sends every accepted signal twice**: once via the gRPC
server-streaming channel (reliable) and once via UDP to every configured
London address (fast).  The Pepperstone bot has two concurrent receiver tasks
that both forward into the same `mpsc` channel, ensuring identical
validate → correlate → risk → execute treatment regardless of which transport
wins the race.

In practice the UDP datagram usually arrives **first** (lower latency); the
identical gRPC copy is then silently processed again.  Because the signal
validator checks freshness and the risk manager enforces open-position limits,
processing the same signal twice is safe — the second copy simply fails the
risk check as a duplicate position attempt.

---

## gRPC – What It Is and What It Costs

### What is gRPC?

**gRPC** (Google Remote Procedure Call) is a high-performance, open-source
framework for inter-service communication developed by Google and donated to
the **Cloud Native Computing Foundation (CNCF)**.

Key properties:

| Property | Detail |
|---|---|
| **Protocol** | HTTP/2 (multiplexed, binary-framed, header-compressed) |
| **Serialisation** | Protocol Buffers (protobuf) – 3-10× smaller than JSON |
| **Streaming** | Unary, server-streaming, client-streaming, bidirectional |
| **Code generation** | `.proto` schemas generate client/server stubs automatically |
| **TLS** | First-class; mutual TLS supported |
| **Language support** | Rust (tonic), Go, Python, Java, C++, Node.js, … |

In this project, `proto/signals.proto` defines:

```protobuf
service SignalRelay {
    rpc PublishSignal(TradingSignal)          returns (SignalAck);
    rpc StreamSignals(SignalFilter)            returns (stream TradingSignal);
}
```

`StreamSignals` is a **server-streaming RPC**: the Pepperstone bot opens one
long-lived HTTP/2 connection and the relay pushes every accepted signal
directly over it, without polling overhead.

### Why gRPC instead of REST or plain WebSocket?

| Criterion | REST/JSON | WebSocket + JSON | **gRPC + protobuf** |
|---|---|---|---|
| Message size | Large | Medium | **Small (3-10×)** |
| Latency | Higher (HTTP/1.1) | Low | **Low (HTTP/2)** |
| Schema enforcement | No | No | **Yes (.proto)** |
| Streaming | Workaround | Yes | **Yes (native)** |
| Code generation | Manual | Manual | **Automatic** |
| Backpressure | No | Manual | **Built-in (H/2 flow control)** |

For a signal that must travel Tokyo→London in ≤ 250 ms, smaller messages and
multiplexed framing make a measurable difference.

### Does gRPC cost anything?

**gRPC itself is completely free and open-source** (Apache 2.0 licence).
The Rust implementation used here is
[`tonic`](https://github.com/hyperium/tonic), also MIT/Apache 2.0.

The only infrastructure costs are:

| Cost item | Estimate |
|---|---|
| AWS EC2 m8a.xlarge (Tokyo) | ~$0.19 / hr ≈ $137 / month |
| AWS EC2 t3.medium (London) | ~$0.05 / hr ≈ $36 / month |
| **Data transfer Tokyo → London** | **$0.09 / GB** (AWS cross-region) |
| Pepperstone VPS alternative (London) | ~$20–50 / month |

#### Data transfer estimate

A `TradingSignal` protobuf message is approximately **120–150 bytes** on the
wire (including HTTP/2 framing).  At 1 000 signals / hour:

```
1 000 signals/hr × 150 B × 24 hr × 30 days ≈ 108 MB / month ≈ $0.01
```

**gRPC data-transfer costs are negligible** at typical algorithmic trading
signal volumes.  The dominant cost is the EC2 instance.

---

## Configuration

Each binary is configured entirely through **environment variables**
(or a `.env` file).

### binance-bot

| Variable | Default | Description |
|---|---|---|
| `BINANCE_API_KEY` | – | Binance REST API key |
| `BINANCE_ED25519_SEED` | – | Base64 32-byte ED25519 seed |
| `BINANCE_WS_URL` | `wss://stream.binance.com:9443` | WebSocket base URL |
| `SYMBOLS` | `BTCUSDT,ETHUSDT` | Comma-separated symbols |
| `RELAY_GRPC_URL` | `http://127.0.0.1:50051` | Signal Relay endpoint |
| `DEPTH_LEVELS` | `20` | Depth book levels (5/10/20) |
| `OBI_THRESHOLD` | `0.3` | Minimum |OBI| to consider |
| `MOMENTUM_THRESHOLD` | `0.25` | Minimum |momentum| to consider |

### signal-relay

| Variable | Default | Description |
|---|---|---|
| `LISTEN_ADDR` | `0.0.0.0:50051` | gRPC listen address |
| `DEDUP_TTL_MS` | `500` | Duplicate cooldown (ms) |
| `MAX_QUEUE_DEPTH` | `10000` | Max queued signals |
| `EVICT_INTERVAL_SECS` | `10` | Stale-entry sweep interval |
| `UDP_TARGETS` | *(empty)* | Comma-separated `host:port` targets to blast signals over UDP, e.g. `"10.0.1.5:5005"` |

### pepperstone-bot

| Variable | Default | Description |
|---|---|---|
| `RELAY_GRPC_URL` | `http://127.0.0.1:50051` | Signal Relay endpoint |
| `SYMBOLS` | `BTCUSDT,ETHUSDT` | Symbols to trade |
| `MIN_PRIORITY` | `50` | Minimum signal priority (0–100) |
| `MIN_STRENGTH` | `2` | Minimum strength (1=WEAK, 2=MOD, 3=STRONG) |
| `MAX_POSITION_USD` | `10000` | Max single position size |
| `MAX_DAILY_DRAWDOWN_USD` | `500` | Daily loss limit before halt |
| `MAX_OPEN_POSITIONS` | `5` | Max concurrent positions |
| `CORRELATION_THRESHOLD` | `0.8` | Block same-direction trades above this ρ |
| `UDP_LISTEN_ADDR` | *(empty)* | UDP address to listen on for signals, e.g. `"0.0.0.0:5005"` |
| `UDP_ALLOWED_SENDER_IP` | *(empty)* | If set, only accept UDP datagrams from this IP (source allowlist), e.g. `"10.0.1.5"` |

---

## Building

```bash
# Requires Rust stable + protoc
sudo apt-get install -y protobuf-compiler   # Debian/Ubuntu
brew install protobuf                        # macOS

cargo build --release
```

Binaries land in `target/release/`:
- `binance-bot`
- `signal-relay`
- `pepperstone-bot`

---

## Tests

```bash
cargo test
```

46 unit tests covering:
- OBI computation (zero, all-bids, all-asks cases)
- Signal emission thresholds and direction logic
- ED25519 sign / verify round-trip and tamper detection
- Dedup cache (first, within-TTL, after-TTL, opposite-direction)
- Priority queue ordering (priority-first then FIFO)
- Combined queue (accept, reject-dup, priority-pop)
- Signal validator (valid, empty-id, stale, missing-sig, OBI range)
- Correlation monitor (perfect ρ, zero variance, block/allow)
- Risk manager (allow, oversize, max-positions, drawdown-halt, reset)
- **UDP sender**: encode/decode round-trip, bad magic, loopback send/receive
- **UDP receiver**: decode valid, bad magic, short packet, loopback, async delivery

---

## Deployment

### Tokyo (signal producer)

```bash
# 1. Start the relay (background) – gRPC + UDP output to London
LISTEN_ADDR=0.0.0.0:50051
UDP_TARGETS=10.0.1.5:5005             # NEW: blast signals over UDP
./signal-relay &

# 2. Start the Binance bot
BINANCE_API_KEY=...
BINANCE_ED25519_SEED=...
RELAY_GRPC_URL=http://localhost:50051
SYMBOLS=BTCUSDT,ETHUSDT
./binance-bot
```

### London (signal consumer)

```bash
RELAY_GRPC_URL=http://<tokyo-ip>:50051   # reliable gRPC stream
UDP_LISTEN_ADDR=0.0.0.0:5005             # NEW: low-latency UDP path
SYMBOLS=BTCUSDT,ETHUSDT
MAX_POSITION_USD=5000
./pepperstone-bot
```

> **TLS in production**: replace `http://` with `https://` in `RELAY_GRPC_URL`
> and configure the relay with a server TLS certificate.  `tonic` supports
> mutual TLS out of the box.

---

## Integrating cTrader / MT5

The `execute_order` stub in `crates/pepperstone-bot/src/main.rs` is the only
place you need to add broker-specific code.  Replace the `info!` log line with:

- **cTrader Open API** – use the official protobuf SDK and open a spot market
  order via `ProtoOANewOrderReq`.
- **MetaTrader 5** – call the MT5 bridge via its WebSocket or named-pipe API,
  or use the `mt5-connector` Rust crate.

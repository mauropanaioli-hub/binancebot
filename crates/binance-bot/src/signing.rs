//! ED25519 signing utilities for Binance API requests and signal authentication.
//!
//! Binance's WebSocket Order API requires every request to be signed with an
//! ED25519 private key.  The same key is used to stamp each `TradingSignal` so
//! the downstream Pepperstone bot can verify its provenance.

use anyhow::{bail, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey, Verifier};

/// Wraps an ED25519 signing key for reuse across the process lifetime.
#[derive(Clone)]
pub struct Ed25519Signer {
    pub(crate) signing_key: SigningKey,
}

impl Ed25519Signer {
    /// Build a signer from a Base64-encoded 32-byte seed.
    pub fn from_base64_seed(b64_seed: &str) -> Result<Self> {
        let seed_bytes = STANDARD
            .decode(b64_seed.trim())
            .context("ED25519 seed is not valid Base64")?;
        if seed_bytes.len() != 32 {
            bail!(
                "ED25519 seed must be 32 bytes; got {}",
                seed_bytes.len()
            );
        }
        let seed: [u8; 32] = seed_bytes.try_into().unwrap();
        Ok(Self {
            signing_key: SigningKey::from_bytes(&seed),
        })
    }

    /// Sign arbitrary bytes; returns the 64-byte raw signature.
    pub fn sign(&self, msg: &[u8]) -> Vec<u8> {
        self.signing_key.sign(msg).to_bytes().to_vec()
    }

    /// Return the Base64-encoded public key (suitable for Binance API registration).
    pub fn public_key_base64(&self) -> String {
        STANDARD.encode(self.signing_key.verifying_key().as_bytes())
    }

    /// Verify a signature produced by this signer (useful in tests).
    pub fn verify(&self, msg: &[u8], sig_bytes: &[u8]) -> Result<()> {
        let sig = Signature::from_slice(sig_bytes)
            .context("invalid signature length")?;
        self.signing_key
            .verifying_key()
            .verify(msg, &sig)
            .context("signature verification failed")?;
        Ok(())
    }

    /// Expose the raw `VerifyingKey` so the relay / pepperstone bot can
    /// independently verify signals.
    pub fn verifying_key(&self) -> VerifyingKey {
        self.signing_key.verifying_key()
    }
}

/// Canonical byte representation of a `TradingSignal` used for signing /
/// verification.  Only the deterministic fields are included.
///
/// Layout (fixed-width big-endian):
/// ```text
/// [uuid_bytes (16)] [symbol_len (1)] [symbol_utf8] [direction (1)]
/// [strength (1)] [source (1)] [price (8 f64-BE)] [obi (8 f64-BE)]
/// [momentum (8 f64-BE)] [timestamp_ns (8 i64-BE)] [priority (4 i32-BE)]
/// [exchange_len (1)] [exchange_utf8]
/// ```
pub fn signal_canonical_bytes(
    id: &str,
    symbol: &str,
    direction: i32,
    strength: i32,
    source: i32,
    price: f64,
    obi_score: f64,
    momentum_score: f64,
    timestamp_ns: i64,
    priority: i32,
    exchange: &str,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(128);
    // Parse the UUID and write the 16 raw bytes so the format is stable
    // regardless of hyphen placement.
    let id_clean = id.replace('-', "");
    if let Ok(id_bytes) = hex::decode(&id_clean) {
        buf.extend_from_slice(&id_bytes);
    } else {
        // Fallback: use the raw string bytes (should never happen with UUID v4)
        buf.extend_from_slice(id.as_bytes());
    }
    buf.push(symbol.len() as u8);
    buf.extend_from_slice(symbol.as_bytes());
    buf.push(direction as u8);
    buf.push(strength as u8);
    buf.push(source as u8);
    buf.extend_from_slice(&price.to_be_bytes());
    buf.extend_from_slice(&obi_score.to_be_bytes());
    buf.extend_from_slice(&momentum_score.to_be_bytes());
    buf.extend_from_slice(&timestamp_ns.to_be_bytes());
    buf.extend_from_slice(&priority.to_be_bytes());
    buf.push(exchange.len() as u8);
    buf.extend_from_slice(exchange.as_bytes());
    buf
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::OsRng;

    fn random_signer() -> Ed25519Signer {
        let key = SigningKey::generate(&mut OsRng);
        Ed25519Signer { signing_key: key }
    }

    #[test]
    fn sign_and_verify_roundtrip() {
        let signer = random_signer();
        let msg = b"hello binance";
        let sig = signer.sign(msg);
        assert!(signer.verify(msg, &sig).is_ok());
    }

    #[test]
    fn verify_fails_on_tampered_message() {
        let signer = random_signer();
        let sig = signer.sign(b"original");
        assert!(signer.verify(b"tampered", &sig).is_err());
    }

    #[test]
    fn canonical_bytes_is_deterministic() {
        let a = signal_canonical_bytes(
            "550e8400-e29b-41d4-a716-446655440000",
            "BTCUSDT", 1, 2, 1, 50_000.0, 0.7, 0.4, 1_700_000_000_000_000_000, 80, "BINANCE",
        );
        let b = signal_canonical_bytes(
            "550e8400-e29b-41d4-a716-446655440000",
            "BTCUSDT", 1, 2, 1, 50_000.0, 0.7, 0.4, 1_700_000_000_000_000_000, 80, "BINANCE",
        );
        assert_eq!(a, b);
    }
}

//! Ed25519 authentication for the Binance API.
//!
//! Binance supports Ed25519 keys for API request signing.  The private key
//! must be stored as a PKCS#8 PEM file.  The signature is computed over the
//! raw query-string / request body and then Base64-encoded (standard, no
//! padding according to Binance docs).

use base64::{engine::general_purpose::STANDARD, Engine as _};
use ed25519_dalek::{Signer, SigningKey};
use std::fs;

use crate::error::{BotError, Result};

/// Loads an Ed25519 signing key from a PKCS#8 PEM file.
pub fn load_signing_key(path: &str) -> Result<SigningKey> {
    let pem = fs::read_to_string(path)
        .map_err(|e| BotError::Signing(format!("cannot read key file '{path}': {e}")))?;
    parse_signing_key(&pem)
}

/// Parses an Ed25519 signing key from a PKCS#8 PEM string.
pub fn parse_signing_key(pem: &str) -> Result<SigningKey> {
    use ed25519_dalek::pkcs8::DecodePrivateKey;
    SigningKey::from_pkcs8_pem(pem)
        .map_err(|e| BotError::Signing(format!("failed to parse Ed25519 private key: {e}")))
}

/// Signs `payload` with the given key and returns the Base64-encoded signature.
pub fn sign(key: &SigningKey, payload: &str) -> String {
    let signature = key.sign(payload.as_bytes());
    STANDARD.encode(signature.to_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::VerifyingKey;

    /// Generate a test key pair and round-trip a signature.
    #[test]
    fn test_sign_and_verify() {
        use ed25519_dalek::{Signature, Verifier};
        use rand::rngs::OsRng;

        let signing_key = SigningKey::generate(&mut OsRng);
        let verifying_key: VerifyingKey = signing_key.verifying_key();

        let payload = "symbol=BTCUSDT&side=BUY&type=LIMIT&quantity=0.001&price=30000";
        let sig_b64 = sign(&signing_key, payload);

        // Decode and verify
        let sig_bytes = STANDARD.decode(&sig_b64).expect("valid base64");
        let sig_array: [u8; 64] = sig_bytes.try_into().expect("64 bytes");
        let sig = Signature::from_bytes(&sig_array);
        verifying_key
            .verify(payload.as_bytes(), &sig)
            .expect("signature should verify");
    }

    #[test]
    fn test_sign_produces_stable_length() {
        use rand::rngs::OsRng;

        let key = SigningKey::generate(&mut OsRng);
        let sig = sign(&key, "test payload");
        // Ed25519 signatures are 64 bytes → Base64 = 88 chars (with padding)
        assert_eq!(sig.len(), 88);
    }
}

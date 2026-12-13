//! Source credentials are stored as references, never as plain values in a
//! source's config:
//!
//! - `env:NAME` reads the environment variable `NAME` when a sync runs, for
//!   self-hosters who keep tokens in their own secret manager.
//! - `secret:NAME` reads a secret stored through `PUT /v1/secrets/{name}`,
//!   encrypted with XChaCha20-Poly1305 under `QUARRY_MASTER_KEY`.
//!
//! A literal value is accepted for local trials only.

use anyhow::{Context, Result, anyhow, bail};
use chacha20poly1305::XChaCha20Poly1305;
use chacha20poly1305::aead::{Aead, KeyInit};

pub const NONCE_LEN: usize = 24;

/// Resolve an `env:` reference or a literal. `secret:` references are
/// resolved by the engine before a connector runs.
pub fn resolve(reference: &str) -> Result<String> {
    if let Some(name) = reference.strip_prefix("env:") {
        let value = std::env::var(name)
            .with_context(|| format!("environment variable {name} is not set"))?;
        if value.is_empty() {
            bail!("environment variable {name} is empty");
        }
        return Ok(value);
    }
    if reference.starts_with("secret:") {
        bail!("secret reference {reference} was not resolved");
    }
    if reference.is_empty() {
        bail!("empty secret reference");
    }
    Ok(reference.to_string())
}

pub struct SecretBox {
    cipher: XChaCha20Poly1305,
}

impl SecretBox {
    /// A key from 64 hex characters (32 bytes); `openssl rand -hex 32` makes one.
    pub fn from_hex(hex_key: &str) -> Result<Self> {
        let bytes = hex::decode(hex_key.trim()).context("QUARRY_MASTER_KEY must be hex")?;
        if bytes.len() != 32 {
            bail!("QUARRY_MASTER_KEY must be 32 bytes (64 hex characters)");
        }
        let cipher =
            XChaCha20Poly1305::new_from_slice(&bytes).map_err(|_| anyhow!("invalid key length"))?;
        Ok(SecretBox { cipher })
    }

    /// Nonce followed by ciphertext. `aad` binds the value to its name and
    /// workspace, so a stored value can't be swapped for another row's.
    pub fn seal(&self, plain: &str, aad: &str) -> Result<Vec<u8>> {
        let nonce_bytes = hex::decode(crate::util::random_hex(NONCE_LEN))?;
        let nonce = chacha20poly1305::XNonce::try_from(nonce_bytes.as_slice())
            .map_err(|_| anyhow!("nonce length"))?;
        let ct = self
            .cipher
            .encrypt(
                &nonce,
                chacha20poly1305::aead::Payload {
                    msg: plain.as_bytes(),
                    aad: aad.as_bytes(),
                },
            )
            .map_err(|_| anyhow!("encryption failed"))?;
        let mut out = nonce_bytes;
        out.extend(ct);
        Ok(out)
    }

    pub fn open(&self, sealed: &[u8], aad: &str) -> Result<String> {
        if sealed.len() <= NONCE_LEN {
            bail!("stored secret is too short");
        }
        let (nonce_bytes, ct) = sealed.split_at(NONCE_LEN);
        let nonce =
            chacha20poly1305::XNonce::try_from(nonce_bytes).map_err(|_| anyhow!("nonce length"))?;
        let plain = self
            .cipher
            .decrypt(
                &nonce,
                chacha20poly1305::aead::Payload {
                    msg: ct,
                    aad: aad.as_bytes(),
                },
            )
            .map_err(|_| {
                anyhow!("stored secret could not be decrypted; was QUARRY_MASTER_KEY changed?")
            })?;
        Ok(String::from_utf8(plain)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_and_open() {
        let key = crate::util::random_hex(32);
        let b = SecretBox::from_hex(&key).unwrap();
        let sealed = b.seal("xoxb-123", "ten_1/slack").unwrap();
        assert!(!String::from_utf8_lossy(&sealed).contains("xoxb"));
        assert_eq!(b.open(&sealed, "ten_1/slack").unwrap(), "xoxb-123");
        assert!(b.open(&sealed, "ten_2/slack").is_err(), "bound to its name");
        let other = SecretBox::from_hex(&crate::util::random_hex(32)).unwrap();
        assert!(other.open(&sealed, "ten_1/slack").is_err());
        assert!(SecretBox::from_hex("abcd").is_err());
    }
}

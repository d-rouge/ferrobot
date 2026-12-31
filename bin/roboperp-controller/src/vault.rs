//! Encryption of exchange keys at rest.
use chacha20poly1305::aead::{Aead, AeadCore, KeyInit, OsRng, Payload};
use chacha20poly1305::{Key, XChaCha20Poly1305, XNonce};
use secrecy::{ExposeSecret, SecretString};
use sha2::{Digest, Sha256};

const MASTER_KEY_BYTES: usize = 32;

/// Holds the master key. It never leaves this process.
pub struct Vault {
    cipher: XChaCha20Poly1305,
    fingerprint: String,
}

#[derive(Clone)]
pub struct Sealed {
    /// Which master key opens it.
    pub master_key: String,
    pub nonce: Vec<u8>,
    pub ciphertext: Vec<u8>,
}

impl Vault {
    /// `master` is 32 random bytes in hexadecimal.
    pub fn new(master: &SecretString) -> Result<Self, String> {
        let invalid = || format!("the master key must be {MASTER_KEY_BYTES} bytes in hexadecimal");
        let mut bytes = [0_u8; MASTER_KEY_BYTES];
        hex::decode_to_slice(master.expose_secret(), &mut bytes).map_err(|_| invalid())?;
        let fingerprint = Sha256::new()
            .chain_update(b"roboperp-controller master key")
            .chain_update(bytes)
            .finalize();
        Ok(Self {
            cipher: XChaCha20Poly1305::new(Key::from_slice(&bytes)),
            fingerprint: fingerprint
                .iter()
                .take(8)
                .map(|b| format!("{b:02x}"))
                .collect(),
        })
    }

    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    /// `context` names what the secret belongs to. It is authenticated, so a
    /// ciphertext moved to another row does not open.
    pub fn seal(&self, secret: &SecretString, context: &str) -> Result<Sealed, String> {
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let payload = Payload {
            msg: secret.expose_secret().as_bytes(),
            aad: context.as_bytes(),
        };
        let ciphertext = self
            .cipher
            .encrypt(&nonce, payload)
            .map_err(|_| "could not encrypt the key")?;
        Ok(Sealed {
            master_key: self.fingerprint.clone(),
            nonce: nonce.to_vec(),
            ciphertext,
        })
    }

    pub fn open(&self, sealed: &Sealed, context: &str) -> Result<SecretString, String> {
        if sealed.master_key != self.fingerprint {
            return Err("this key was encrypted with another master key".into());
        }
        if sealed.nonce.len() != 24 {
            return Err("the saved key is damaged".into());
        }
        let payload = Payload {
            msg: &sealed.ciphertext,
            aad: context.as_bytes(),
        };
        let bytes = self
            .cipher
            .decrypt(XNonce::from_slice(&sealed.nonce), payload)
            .map_err(|_| "the saved key is damaged")?;
        String::from_utf8(bytes)
            .map(SecretString::new)
            .map_err(|_| "the saved key is damaged".into())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn vault(byte: &str) -> Vault {
        Vault::new(&SecretString::new(byte.repeat(32))).unwrap()
    }

    #[test]
    fn a_key_opens_only_in_its_place_and_with_its_master_key() {
        let (vault, secret) = (vault("ab"), SecretString::new("a-fake-key".into()));
        let sealed = vault.seal(&secret, "anna").unwrap();
        assert_eq!(
            vault.open(&sealed, "anna").unwrap().expose_secret(),
            "a-fake-key"
        );
        assert!(vault.open(&sealed, "marco").is_err());
        assert!(self::vault("cd").open(&sealed, "anna").is_err());
        let mut damaged = sealed.clone();
        damaged.ciphertext[0] ^= 1;
        assert!(vault.open(&damaged, "anna").is_err());
        damaged.nonce.clear();
        assert!(vault.open(&damaged, "anna").is_err());
        // The same key never looks the same twice.
        assert_ne!(
            vault.seal(&secret, "anna").unwrap().ciphertext,
            sealed.ciphertext
        );
        for wrong in ["", "ab", "zz"] {
            assert!(Vault::new(&SecretString::new(wrong.repeat(31))).is_err());
        }
    }
}

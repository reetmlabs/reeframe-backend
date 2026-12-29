use aes_gcm::{
    aead::{Aead, KeyInit, Payload},
    Aes256Gcm, Nonce,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use hkdf::Hkdf;
use rand::{rngs::OsRng, RngCore};
use sha2::Sha256;
use vms_core::VmsError;

const LEGACY_PREFIX: &str = "enc:v1:";
const PREFIX: &str = "enc:v2:";
const NONCE_LEN: usize = 12;

const CREDENTIALS_INFO: &[u8] = b"reeframe/credentials/v2";
const FILE_INFO: &[u8] = b"reeframe/encrypt-action/v2";
const KEY_ID_INFO: &[u8] = b"reeframe/key-id";

/// One 32-byte encryption key and what is derived from it.
#[derive(Clone)]
struct Key {
    master: [u8; 32],
    credentials: [u8; 32],
    id: String,
}

impl Key {
    fn new(master: [u8; 32]) -> Self {
        let id = hex8(&derive(&master, KEY_ID_INFO));
        Self {
            credentials: derive(&master, CREDENTIALS_INFO),
            master,
            id,
        }
    }
}

/// HKDF-SHA256 subkey of `master` for the purpose named by `info`.
fn derive(master: &[u8; 32], info: &[u8]) -> [u8; 32] {
    let mut out = [0u8; 32];
    Hkdf::<Sha256>::new(None, master)
        .expand(info, &mut out)
        .expect("32 bytes is a valid HKDF-SHA256 length");
    out
}

fn hex8(bytes: &[u8]) -> String {
    bytes[..4].iter().map(|b| format!("{b:02x}")).collect()
}

fn decode_key(b64: &str, what: &str) -> Result<[u8; 32], VmsError> {
    let bytes = STANDARD
        .decode(b64.trim())
        .map_err(|e| VmsError::Config(format!("{what} invalid base64: {e}")))?;
    bytes.try_into().map_err(|b: Vec<u8>| {
        VmsError::Config(format!("{what} must decode to 32 bytes, got {}", b.len()))
    })
}

/// AES-256-GCM encryption of credential fields stored in the database.
///
/// Values are stored as `enc:v2:<key id>:<base64(nonce || ciphertext+tag)>`.
/// The cipher key is an HKDF subkey of the configured key, and the caller's
/// context (table, row id, field) is the AAD, so a value copied to another
/// row or field no longer decrypts. Values from before this format,
/// `enc:v1:<base64>` under the raw key without AAD, still decrypt;
/// `vms-daemon reencrypt` rewrites them. Previous keys decrypt too, so the
/// key can be rotated.
#[derive(Clone)]
pub struct Crypto {
    current: Key,
    previous: Vec<Key>,
}

impl Crypto {
    /// Load the encryption key from the `VMS_ENCRYPTION_KEY` environment variable.
    ///
    /// The variable must be a base64-encoded 32-byte key.
    pub fn from_env() -> Result<Self, VmsError> {
        let raw = std::env::var("VMS_ENCRYPTION_KEY")
            .map_err(|_| VmsError::Config("VMS_ENCRYPTION_KEY not set".into()))?;
        Self::from_b64(&raw)
    }

    /// Decode a base64-encoded 32-byte key string (e.g. from a config file or env var).
    pub fn from_b64(b64: &str) -> Result<Self, VmsError> {
        Ok(Self::from_key(decode_key(b64, "encryption key")?))
    }

    /// Construct directly from raw key material (useful in tests).
    pub fn from_key(key: [u8; 32]) -> Self {
        Self {
            current: Key::new(key),
            previous: Vec::new(),
        }
    }

    /// Adds keys used before, as base64, that still decrypt old values.
    pub fn with_previous_b64<S: AsRef<str>>(mut self, keys: &[S]) -> Result<Self, VmsError> {
        for k in keys {
            let key = decode_key(k.as_ref(), "previous encryption key")?;
            self.previous.push(Key::new(key));
        }
        Ok(self)
    }

    /// The short id of the current key, stored in every value it encrypts.
    pub fn key_id(&self) -> &str {
        &self.current.id
    }

    /// The key for the `encrypt` pipeline action's files: its own HKDF
    /// subkey, so file and credential ciphertexts never share a key.
    pub fn file_key(&self) -> [u8; 32] {
        derive(&self.current.master, FILE_INFO)
    }

    /// Encrypt `plaintext` bound to `context`, such as `camera/<id>/password`.
    pub fn encrypt(&self, context: &str, plaintext: &str) -> Result<String, VmsError> {
        let mut nonce = [0u8; NONCE_LEN];
        OsRng.fill_bytes(&mut nonce);
        let ct = cipher(&self.current.credentials)?
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: plaintext.as_bytes(),
                    aad: context.as_bytes(),
                },
            )
            .map_err(|_| VmsError::Encryption("encryption failed".into()))?;
        let mut combined = nonce.to_vec();
        combined.extend_from_slice(&ct);
        Ok(format!(
            "{PREFIX}{}:{}",
            self.current.id,
            STANDARD.encode(combined)
        ))
    }

    /// Decrypt a value that [`Crypto::encrypt`] made for the same `context`,
    /// or a legacy `enc:v1:` value.
    pub fn decrypt(&self, context: &str, value: &str) -> Result<String, VmsError> {
        let plaintext = if let Some(rest) = value.strip_prefix(PREFIX) {
            let (kid, encoded) = rest
                .split_once(':')
                .ok_or_else(|| VmsError::Encryption("enc:v2 value without a key id".into()))?;
            let key = self.keys().find(|k| k.id == kid).ok_or_else(|| {
                VmsError::Encryption(format!(
                    "value was encrypted with key {kid}, which is not configured"
                ))
            })?;
            let (nonce, ct) = split(encoded)?;
            cipher(&key.credentials)?
                .decrypt(
                    Nonce::from_slice(&nonce),
                    Payload {
                        msg: &ct,
                        aad: context.as_bytes(),
                    },
                )
                .map_err(|_| {
                    VmsError::Encryption(
                        "decryption failed, corrupted data or a value moved from another field"
                            .into(),
                    )
                })?
        } else if let Some(encoded) = value.strip_prefix(LEGACY_PREFIX) {
            let (nonce, ct) = split(encoded)?;
            self.keys()
                .find_map(|k| {
                    cipher(&k.master)
                        .ok()?
                        .decrypt(Nonce::from_slice(&nonce), ct.as_slice())
                        .ok()
                })
                .ok_or_else(|| {
                    VmsError::Encryption("decryption failed, invalid key or corrupted data".into())
                })?
        } else {
            return Err(VmsError::Encryption("missing enc: prefix".into()));
        };
        String::from_utf8(plaintext)
            .map_err(|e| VmsError::Encryption(format!("plaintext is not valid UTF-8: {e}")))
    }

    /// Whether `value` should be encrypted again: a legacy value or one
    /// under a previous key.
    pub fn is_stale(&self, value: &str) -> bool {
        match value.strip_prefix(PREFIX) {
            Some(rest) => !rest.starts_with(&format!("{}:", self.current.id)),
            None => value.starts_with(LEGACY_PREFIX),
        }
    }

    /// Returns `true` if `value` is an encrypted string in either format.
    pub fn is_encrypted(value: &str) -> bool {
        value.starts_with(PREFIX) || value.starts_with(LEGACY_PREFIX)
    }

    fn keys(&self) -> impl Iterator<Item = &Key> {
        std::iter::once(&self.current).chain(&self.previous)
    }
}

fn cipher(key: &[u8; 32]) -> Result<Aes256Gcm, VmsError> {
    Aes256Gcm::new_from_slice(key)
        .map_err(|_| VmsError::Encryption("failed to initialise cipher".into()))
}

fn split(encoded: &str) -> Result<([u8; NONCE_LEN], Vec<u8>), VmsError> {
    let combined = STANDARD
        .decode(encoded)
        .map_err(|e| VmsError::Encryption(format!("base64 decode: {e}")))?;
    if combined.len() < NONCE_LEN {
        return Err(VmsError::Encryption("ciphertext too short".into()));
    }
    let (nonce, ct) = combined.split_at(NONCE_LEN);
    Ok((nonce.try_into().unwrap(), ct.to_vec()))
}

/// An `enc:v1:` value as versions before key ids wrote it.
#[cfg(test)]
pub(crate) fn legacy_value(key: [u8; 32], plaintext: &str) -> String {
    let nonce = [7u8; NONCE_LEN];
    let ct = cipher(&key)
        .unwrap()
        .encrypt(Nonce::from_slice(&nonce), plaintext.as_bytes())
        .unwrap();
    let mut combined = nonce.to_vec();
    combined.extend_from_slice(&ct);
    format!("{LEGACY_PREFIX}{}", STANDARD.encode(combined))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_key() -> [u8; 32] {
        [0x42u8; 32]
    }

    use super::legacy_value as legacy;

    #[test]
    fn round_trip() {
        let crypto = Crypto::from_key(test_key());
        let encrypted = crypto.encrypt("camera/1/password", "secret").unwrap();
        assert!(encrypted.starts_with(&format!("enc:v2:{}:", crypto.key_id())));
        assert_eq!(
            crypto.decrypt("camera/1/password", &encrypted).unwrap(),
            "secret"
        );
        assert!(!crypto.is_stale(&encrypted));
    }

    #[test]
    fn different_nonces_each_call() {
        let crypto = Crypto::from_key(test_key());
        let a = crypto.encrypt("c", "same").unwrap();
        let b = crypto.encrypt("c", "same").unwrap();
        assert_ne!(a, b, "each encryption should produce a unique ciphertext");
    }

    #[test]
    fn a_value_moved_to_another_row_or_field_does_not_decrypt() {
        let crypto = Crypto::from_key(test_key());
        let encrypted = crypto.encrypt("destination/1/password", "secret").unwrap();
        assert!(crypto
            .decrypt("destination/2/password", &encrypted)
            .is_err());
        assert!(crypto.decrypt("destination/1/token", &encrypted).is_err());
    }

    #[test]
    fn wrong_key_fails_and_names_the_key() {
        let a = Crypto::from_key([0xAAu8; 32]);
        let b = Crypto::from_key([0xBBu8; 32]);
        let encrypted = a.encrypt("c", "secret").unwrap();
        let err = b.decrypt("c", &encrypted).unwrap_err().to_string();
        assert!(err.contains(a.key_id()), "{err}");
    }

    #[test]
    fn legacy_values_decrypt_and_are_stale() {
        let crypto = Crypto::from_key(test_key());
        let old = legacy(test_key(), "secret");
        assert_eq!(crypto.decrypt("anything", &old).unwrap(), "secret");
        assert!(crypto.is_stale(&old));
        assert!(!crypto.is_stale("plain text"));
    }

    #[test]
    fn previous_keys_decrypt_after_a_rotation() {
        let old = Crypto::from_key([1u8; 32]);
        let v2 = old.encrypt("c", "secret").unwrap();
        let v1 = legacy([1u8; 32], "secret");
        let new = Crypto::from_key([2u8; 32])
            .with_previous_b64(&[STANDARD.encode([1u8; 32])])
            .unwrap();
        assert_eq!(new.decrypt("c", &v2).unwrap(), "secret");
        assert_eq!(new.decrypt("c", &v1).unwrap(), "secret");
        assert!(new.is_stale(&v2));
        assert!(Crypto::from_key([2u8; 32]).decrypt("c", &v2).is_err());
    }

    #[test]
    fn subkeys_differ_per_purpose() {
        let crypto = Crypto::from_key(test_key());
        assert_ne!(crypto.file_key(), test_key());
        assert_ne!(crypto.file_key(), crypto.current.credentials);
        assert_ne!(crypto.current.credentials, test_key());
    }

    #[test]
    fn missing_prefix_fails() {
        let crypto = Crypto::from_key(test_key());
        assert!(crypto.decrypt("c", "no-prefix-here").is_err());
    }
}

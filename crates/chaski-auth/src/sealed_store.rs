//! Control-plane snapshots encrypted with the operator's Master KEK.
//!
//! They hold webhook signing secrets and schedule payloads. Without an operator-supplied key the
//! snapshots stay readable, protected only by the owner-only file mode: a key stored beside the
//! data would add nothing.

use std::path::Path;

use aes_gcm::aead::{Aead as _, Generate as _, KeyInit as _, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use chaski_core::snapshot::StoreWriter;
use chaski_core::{RecordStore, RegistryStore};

use crate::privacy::configured_kek;
use crate::store::SecurityStore;

const SEALED_PREFIX: &[u8] = b"chaski:sealed:v1|";
const NONCE_LEN: usize = 12;

/// A [`SecurityStore`] whose values are sealed when a Master KEK is configured.
pub struct SealedStore {
    store: SecurityStore,
    cipher: Option<Aes256Gcm>,
}

impl std::fmt::Debug for SealedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealedStore")
            .field("sealed", &self.cipher.is_some())
            .finish_non_exhaustive()
    }
}

impl SealedStore {
    /// Opens the database at `path` with the KEK from the environment, if there is one.
    ///
    /// # Errors
    /// Returns an error if the database or the KEK cannot be read, or if the KEK does not open
    /// the saved values.
    pub fn open(path: &Path) -> Result<Self, String> {
        let kek = configured_kek().map_err(|e| e.to_string())?;
        Self::with_kek(path, kek.as_ref())
    }

    /// Opens the database at `path` with an explicit KEK. Values saved before a KEK existed are
    /// sealed right away.
    ///
    /// # Errors
    /// Same as [`Self::open`].
    pub fn with_kek(path: &Path, kek: Option<&[u8; 32]>) -> Result<Self, String> {
        let sealed = Self {
            store: SecurityStore::open(path)?,
            cipher: kek.map(|kek| Aes256Gcm::new(kek.into())),
        };
        for key in sealed.store.keys()? {
            let raw = sealed.store.read(&key)?.unwrap_or_default();
            let value = sealed.open_sealed(&key, raw.clone())?;
            if sealed.cipher.is_some() && !raw.starts_with(SEALED_PREFIX) {
                sealed.write(&key, &value)?;
            }
        }
        Ok(sealed)
    }

    fn open_sealed(&self, key: &str, raw: Vec<u8>) -> Result<Vec<u8>, String> {
        let Some(sealed) = raw.strip_prefix(SEALED_PREFIX) else {
            return Ok(raw);
        };
        let cipher = self.cipher.as_ref().ok_or(
            "saved registrations need the Master KEK in CHASKI_MASTER_KEK_B64 or CHASKI_MASTER_KEK_FILE",
        )?;
        let (nonce, msg) = sealed
            .split_at_checked(NONCE_LEN)
            .ok_or_else(|| format!("'{key}' is truncated"))?;
        let nonce: &Nonce<_> = nonce
            .try_into()
            .map_err(|_| format!("'{key}' is truncated"))?;
        cipher
            .decrypt(
                nonce,
                Payload {
                    msg,
                    aad: key.as_bytes(),
                },
            )
            .map_err(|_| format!("the configured Master KEK does not open '{key}'"))
    }
}

impl RegistryStore for SealedStore {
    fn export(&self, prefix: &str) -> Result<StoreWriter, String> {
        // Values stay sealed.
        self.store.export(prefix)
    }

    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.store
            .read(key)?
            .map(|raw| self.open_sealed(key, raw))
            .transpose()
    }

    fn write(&self, key: &str, value: &[u8]) -> Result<(), String> {
        self.store.write(key, &self.seal(key, value)?)
    }

    fn seal(&self, key: &str, value: &[u8]) -> Result<Vec<u8>, String> {
        let Some(cipher) = &self.cipher else {
            return Ok(value.to_vec());
        };
        let nonce = Nonce::generate();
        let sealed = cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: value,
                    aad: key.as_bytes(),
                },
            )
            .map_err(|e| e.to_string())?;
        Ok([SEALED_PREFIX, nonce.as_slice(), &sealed].concat())
    }

    fn unseal(&self, key: &str, value: Vec<u8>) -> Result<Vec<u8>, String> {
        self.open_sealed(key, value)
    }
}

impl RecordStore for SealedStore {
    fn keys(&self) -> Result<Vec<String>, String> {
        self.store.keys()
    }

    fn remove(&self, keys: &[String]) -> Result<(), String> {
        self.store.remove_all(keys)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::privacy::random_key;

    #[test]
    fn values_are_sealed_bound_to_their_key_and_refused_without_the_right_kek() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.redb");
        let (kek, other) = (random_key(), random_key());

        let open = SealedStore::with_kek(&path, None).unwrap();
        open.write("webhooks", b"signing-secret").unwrap();
        drop(open);

        // Configuring a KEK seals what was saved in the clear.
        let sealed = SealedStore::with_kek(&path, Some(&kek)).unwrap();
        let raw = sealed.store.read("webhooks").unwrap().unwrap();
        assert!(raw.starts_with(SEALED_PREFIX));
        assert!(!raw.windows(14).any(|w| w == b"signing-secret"));
        assert_eq!(sealed.read("webhooks").unwrap().unwrap(), b"signing-secret");
        assert!(sealed.open_sealed("pipes", raw).is_err());
        drop(sealed);

        assert!(SealedStore::with_kek(&path, Some(&other)).is_err());
        assert!(SealedStore::with_kek(&path, None).is_err());
        assert!(SealedStore::with_kek(&path, Some(&kek)).is_ok());
    }

    /// Data at rest must stay readable when the cipher library changes. The bytes come from
    /// another AES-256-GCM implementation.
    #[test]
    fn values_sealed_by_another_implementation_still_open() {
        const SEALED: [u8; 30] = [
            0x34, 0x6b, 0xb1, 0x75, 0xac, 0x8b, 0xa5, 0x36, 0xfe, 0x24, 0xf4, 0xf9, 0xd4, 0x9d,
            0x03, 0xee, 0xd7, 0x3b, 0xfc, 0x58, 0x65, 0xfd, 0x4c, 0xea, 0x26, 0x0f, 0xe0, 0x2b,
            0x18, 0x9b,
        ];
        let dir = tempfile::tempdir().unwrap();
        let kek: [u8; 32] = std::array::from_fn(|i| u8::try_from(i).unwrap());
        let nonce: [u8; NONCE_LEN] = std::array::from_fn(|i| u8::try_from(i).unwrap());
        let store = SealedStore::with_kek(&dir.path().join("control.redb"), Some(&kek)).unwrap();

        let raw = [SEALED_PREFIX, &nonce, &SEALED].concat();
        assert_eq!(
            store.open_sealed("webhooks", raw).unwrap(),
            b"signing-secret"
        );
        let truncated = [SEALED_PREFIX, &nonce[..5]].concat();
        assert!(store.open_sealed("webhooks", truncated).is_err());
    }
}

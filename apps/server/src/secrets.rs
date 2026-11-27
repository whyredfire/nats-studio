//! A file-backed [`SecretStore`] for the web server, which (in a container) has
//! no OS keychain to talk to.
// shortcut: secrets sit unencrypted (mode 0600) in the data dir; fine for local dev,
// swap for the encrypted vault (ADR-0013) before this serves anything shared.

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;

use ns_core::{CoreError, SecretStore, SecretString};
use ns_types::ErrorCode;

pub struct FileSecretStore {
    path: PathBuf,
    lock: Mutex<()>,
}

fn unavailable(err: impl std::fmt::Display) -> CoreError {
    CoreError::coded(
        ErrorCode::SecretStoreUnavailable,
        format!("secret file: {err}"),
        false,
    )
}

impl FileSecretStore {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            lock: Mutex::new(()),
        }
    }

    fn read(&self) -> Result<BTreeMap<String, String>, CoreError> {
        match std::fs::read(&self.path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(unavailable),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
            Err(e) => Err(unavailable(e)),
        }
    }

    /// Write via temp file + rename so a crash never leaves a half-written file.
    fn write(&self, map: &BTreeMap<String, String>) -> Result<(), CoreError> {
        if let Some(dir) = self.path.parent() {
            std::fs::create_dir_all(dir).map_err(unavailable)?;
        }
        let tmp = self.path.with_extension("json.tmp");
        let mut opts = OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
        let mut file = opts.open(&tmp).map_err(unavailable)?;
        file.write_all(&serde_json::to_vec(map).map_err(unavailable)?)
            .map_err(unavailable)?;
        file.sync_all().map_err(unavailable)?;
        std::fs::rename(&tmp, &self.path).map_err(unavailable)
    }

    fn locked<T>(&self, f: impl FnOnce() -> Result<T, CoreError>) -> Result<T, CoreError> {
        let _guard = self.lock.lock().map_err(|_| unavailable("lock poisoned"))?;
        f()
    }
}

#[async_trait::async_trait]
impl SecretStore for FileSecretStore {
    async fn set(&self, key: &str, secret: SecretString) -> Result<(), CoreError> {
        self.locked(|| {
            let mut map = self.read()?;
            map.insert(key.to_owned(), secret.expose().to_owned());
            self.write(&map)
        })
    }

    async fn get(&self, key: &str) -> Result<Option<SecretString>, CoreError> {
        self.locked(|| Ok(self.read()?.remove(key).map(SecretString::new)))
    }

    async fn delete(&self, key: &str) -> Result<(), CoreError> {
        self.locked(|| {
            let mut map = self.read()?;
            if map.remove(key).is_some() {
                self.write(&map)?;
            }
            Ok(())
        })
    }

    async fn available(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn round_trip_survives_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "ns-secrets-test-{}",
            ns_core::SubscriptionId::new()
        ));
        let path = dir.join("secrets.json");
        let store = FileSecretStore::new(path.clone());
        assert!(store.get("a").await.unwrap().is_none());
        store.set("a", SecretString::new("s3cret")).await.unwrap();
        store.set("b", SecretString::new("other")).await.unwrap();

        let reopened = FileSecretStore::new(path.clone());
        assert_eq!(reopened.get("a").await.unwrap().unwrap().expose(), "s3cret");
        reopened.delete("a").await.unwrap();
        reopened.delete("a").await.unwrap(); // idempotent
        assert!(reopened.get("a").await.unwrap().is_none());
        assert_eq!(reopened.get("b").await.unwrap().unwrap().expose(), "other");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let _ = std::fs::remove_dir_all(dir);
    }
}

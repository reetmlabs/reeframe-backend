//! The one-time token `POST /auth/setup` requires on a fresh install. The
//! daemon makes it and shows it on the console; only someone with access to
//! the machine can create the first admin.

use std::path::PathBuf;

use tokio::sync::{Mutex, MutexGuard};

/// The setup token and the file it is kept in, until first-run setup is done.
pub struct SetupToken {
    inner: Mutex<Option<Pending>>,
}

struct Pending {
    token: String,
    file: PathBuf,
}

impl SetupToken {
    /// A token waiting for first-run setup, kept in `file`.
    pub fn pending(token: String, file: PathBuf) -> Self {
        Self {
            inner: Mutex::new(Some(Pending { token, file })),
        }
    }

    /// Setup is done, or was never needed: every setup attempt is refused.
    pub fn none() -> Self {
        Self {
            inner: Mutex::new(None),
        }
    }

    /// Locks the token for one setup attempt. Holding the guard across the
    /// check and the user creation keeps two attempts from both succeeding.
    pub async fn lock(&self) -> SetupGuard<'_> {
        SetupGuard(self.inner.lock().await)
    }
}

pub struct SetupGuard<'a>(MutexGuard<'a, Option<Pending>>);

impl SetupGuard<'_> {
    /// Whether `candidate` is the pending token.
    pub fn matches(&self, candidate: &str) -> bool {
        self.0
            .as_ref()
            .is_some_and(|p| constant_time_eq(p.token.as_bytes(), candidate.as_bytes()))
    }

    /// Forgets the token and deletes its file, after the first admin exists.
    pub fn consume(mut self) {
        if let Some(pending) = self.0.take() {
            if let Err(e) = std::fs::remove_file(&pending.file) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    tracing::warn!(file = %pending.file.display(), error = %e, "Could not delete the used setup token file");
                }
            }
        }
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_token_works_once_and_its_file_is_deleted() {
        let file = std::env::temp_dir().join(format!("setup-token-{}", uuid::Uuid::new_v4()));
        std::fs::write(&file, "secret-token").unwrap();
        let token = SetupToken::pending("secret-token".into(), file.clone());

        let guard = token.lock().await;
        assert!(!guard.matches(""));
        assert!(!guard.matches("secret-tokem"));
        assert!(!guard.matches("secret-token-longer"));
        assert!(guard.matches("secret-token"));
        guard.consume();

        assert!(!file.exists());
        assert!(!token.lock().await.matches("secret-token"));
    }

    #[tokio::test]
    async fn without_a_token_nothing_matches() {
        assert!(!SetupToken::none().lock().await.matches(""));
    }
}

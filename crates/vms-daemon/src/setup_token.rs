//! Makes the one-time setup token on a fresh install and keeps it in a file
//! only the daemon's user can read, so only someone with access to the
//! machine can create the first admin.

use std::path::Path;

use base64::Engine;
use rand::RngCore;
use vms_api::setup_token::SetupToken;

use crate::private_file;

/// Where the token is kept until setup is done, in the data directory.
pub const FILE: &str = "setup-token";

/// The token for a database with `user_count` users. With no users, the
/// token in [`FILE`] is reused or a new one is made, and the file's path is
/// printed. With users,
/// a leftover file is deleted.
pub fn prepare(file: &Path, user_count: u64) -> anyhow::Result<SetupToken> {
    if user_count > 0 {
        match std::fs::remove_file(file) {
            Ok(()) => tracing::info!("Deleted the setup token, setup is done"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        return Ok(SetupToken::none());
    }
    let existing = private_file::read(file)?
        .map(|bytes| String::from_utf8_lossy(&bytes).trim().to_string())
        .filter(|token| !token.is_empty());
    let token = match existing {
        Some(token) => token,
        None => {
            let mut bytes = [0u8; 32];
            rand::rngs::OsRng.fill_bytes(&mut bytes);
            let token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
            private_file::write(file, format!("{token}\n").as_bytes())?;
            token
        }
    };
    // Only the path: the journal is readable by the adm group, the file only
    // by root and the daemon's user.
    let shown = absolute(file);
    eprintln!(
        "First-run setup: POST /auth/setup needs the one-time setup token to create the first admin.\n\
         Read it with: sudo cat {}\n\
         It stops working once the admin exists.",
        shown.display()
    );
    tracing::info!(file = %shown.display(), "Waiting for first-run setup; the setup token is in the file");
    Ok(SetupToken::pending(token, file.to_path_buf()))
}

/// `file` as an absolute path, so the hint works from any directory.
fn absolute(file: &Path) -> std::path::PathBuf {
    std::fs::canonicalize(file)
        .or_else(|_| std::path::absolute(file))
        .unwrap_or_else(|_| file.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_shown_path_is_absolute() {
        let shown = absolute(Path::new("./setup-token"));
        assert!(shown.is_absolute(), "{}", shown.display());
        assert!(shown.ends_with("setup-token"));
    }

    #[tokio::test]
    async fn a_fresh_install_gets_one_token_that_survives_a_restart() {
        let dir = private_file::scratch_dir("vms-setup-token");
        let file = dir.join(FILE);

        let first = prepare(&file, 0).unwrap();
        let stored = std::fs::read_to_string(&file).unwrap().trim().to_string();
        assert_eq!(stored.len(), 43);
        assert!(first.lock().await.matches(&stored));

        let again = prepare(&file, 0).unwrap();
        assert!(again.lock().await.matches(&stored));
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn once_a_user_exists_the_file_is_deleted_and_no_token_works() {
        let dir = private_file::scratch_dir("vms-setup-token");
        let file = dir.join(FILE);
        std::fs::write(&file, "left-over").unwrap();

        let token = prepare(&file, 1).unwrap();
        assert!(!file.exists());
        assert!(!token.lock().await.matches("left-over"));
        std::fs::remove_dir_all(dir).ok();
    }
}

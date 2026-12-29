//! Makes the one-time setup token on a fresh install and shows it on the
//! console, so only someone with access to the machine can create the first
//! admin.

use std::path::Path;

use base64::Engine;
use rand::RngCore;
use vms_api::setup_token::SetupToken;

use crate::private_file;

/// Where the token is kept until setup is done, in the data directory.
pub const FILE: &str = "setup-token";

/// The token for a database with `user_count` users. With no users, the
/// token in [`FILE`] is reused or a new one is made, and printed. With users,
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
    // Printed to the console (the journal under systemd) on purpose, as the
    // one way to read it besides the file. Not sent through tracing, so log
    // exporters never get it.
    eprintln!(
        "First-run setup token: {token}\n\
         POST /auth/setup needs it to create the first admin. It is also in {}; \
         it stops working once the admin exists.",
        file.display()
    );
    tracing::info!(file = %file.display(), "Waiting for first-run setup; the setup token is on the console and in the file");
    Ok(SetupToken::pending(token, file.to_path_buf()))
}

#[cfg(test)]
mod tests {
    use super::*;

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

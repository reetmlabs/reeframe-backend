//! CLI subcommands that run instead of starting the daemon.
//!
//! `vms-daemon` with no arguments starts the daemon. `vms-daemon token ...`
//! connects to the configured database, mints, lists or revokes an
//! [`vms_db::ApiKeyRepo`] token, and exits without starting media, pipelines
//! or the HTTP server. This lets an operator provision a credential for the
//! FE (or any other client) from a shell on the host, without logging in
//! through the HTTP API first. `vms-daemon enroll ...` registers this backend
//! with a Coordinator.

use std::path::Path;

use clap::{Args, Parser, Subcommand};
use sea_orm::Database;
use uuid::Uuid;
use vms_db::{entities::user, repos::api_key::CreateApiKey, ApiKeyRepo, UserRepo};

use crate::{config, enroll};

#[derive(Parser)]
#[command(name = "vms-daemon", version, about = "Reeframe VMS daemon")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Subcommand)]
pub enum Command {
    /// Mint, list, or revoke long-lived API tokens (e.g. for the FE) without starting the daemon.
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// Register this backend with a Coordinator using a one-time enrollment code.
    Enroll(EnrollArgs),
    /// Print the SHA-256 fingerprint of the API's TLS certificate, which clients pin.
    Fingerprint,
    /// Rewrite stored secrets under the current encryption key: values from
    /// older versions and values under a key in `encryption_key_previous`.
    Reencrypt,
    /// Decrypt a file the `encrypt` pipeline action wrote.
    DecryptFile(DecryptFileArgs),
}

#[derive(Args)]
pub struct DecryptFileArgs {
    /// The `.enc` file.
    pub input: std::path::PathBuf,
    /// Where to write the plaintext.
    pub output: std::path::PathBuf,
    /// The `key_ref` the pipeline used.
    #[arg(long, default_value = "default")]
    pub key_ref: String,
}

#[derive(Args)]
pub struct EnrollArgs {
    /// Base URL of the Coordinator, for example https://coordinator.example.com.
    #[arg(long)]
    pub coordinator: String,
    /// The enrollment code an admin created for this site in the Coordinator.
    // Codes are base64url, so one can start with `-`.
    #[arg(long, allow_hyphen_values = true)]
    pub code: String,
    /// Replace an existing site identity with a new key.
    #[arg(long)]
    pub force: bool,
}

#[derive(Subcommand)]
pub enum TokenAction {
    /// Mint a new token and print the raw value once.
    Generate(TokenGenerateArgs),
    /// List token metadata (id, name, created_at, last_used). The raw value
    /// is never stored anywhere after creation, so it can't be shown again.
    List(TokenListArgs),
    /// Revoke a token by id.
    Revoke { key_id: Uuid },
}

#[derive(Args)]
pub struct TokenGenerateArgs {
    /// User to mint the token for. Required unless exactly one user exists.
    #[arg(long)]
    pub username: Option<String>,
    /// Label stored alongside the token, shown by `token list`.
    #[arg(long, default_value = "cli")]
    pub name: String,
}

#[derive(Args)]
pub struct TokenListArgs {
    /// Restrict the listing to one user. Lists every user's tokens if omitted.
    #[arg(long)]
    pub username: Option<String>,
}

pub async fn run(command: Command) -> anyhow::Result<()> {
    let cfg = config::load().map_err(|e| anyhow::anyhow!(e))?;
    match command {
        Command::Token { action } => run_token(&cfg.database.url, action).await,
        Command::Fingerprint => {
            let cert = crate::api_tls::load(&cfg.api, &cfg.data_dir)?.ok_or_else(|| {
                anyhow::anyhow!(
                    "no API certificate yet; the daemon generates one on first start in {}",
                    cfg.data_dir.join(crate::api_tls::GENERATED_CERT).display()
                )
            })?;
            println!("{}", cert.fingerprint);
            Ok(())
        }
        Command::Reencrypt => {
            let crypto = crate::load_crypto(&cfg)?;
            let db = Database::connect(&cfg.database.url).await?;
            let done = vms_db::reencrypt::reencrypt_all(&db, &crypto).await?;
            println!(
                "Re-encrypted under key {}: {} camera passwords, {} sources, {} destinations, {} settings",
                crypto.key_id(),
                done.cameras,
                done.sources,
                done.destinations,
                done.settings
            );
            Ok(())
        }
        Command::DecryptFile(args) => {
            let default = crate::load_crypto(&cfg)?.file_key();
            let key = vms_actions::encrypted_file::resolve_key(&args.key_ref, Some(default))?;
            let data = std::fs::read(&args.input)?;
            let plain = vms_actions::encrypted_file::decrypt_file(&data, &key)?;
            std::fs::write(&args.output, plain)?;
            Ok(())
        }
        Command::Enroll(args) => {
            let coordinator = args.coordinator.clone();
            let result = enroll::run(
                args,
                Path::new(&cfg.identity.path),
                &cfg.coordinator.ca_file,
            )
            .await;
            let site = result
                .is_ok()
                .then(|| {
                    crate::identity::load(Path::new(&cfg.identity.path))
                        .ok()
                        .flatten()
                })
                .flatten()
                .map(|identity| identity.be_id.to_string());
            record_pairing(&cfg.database.url, &coordinator, site, &result).await;
            result
        }
    }
}

/// Records the pairing in the activity log. Enrollment runs on the machine
/// itself, so the actor is the local administrator. A database that can't be
/// reached only costs the entry, not the enrollment.
async fn record_pairing(
    database_url: &str,
    coordinator: &str,
    site: Option<String>,
    result: &anyhow::Result<()>,
) {
    use sea_orm_migration::MigratorTrait;
    use vms_core::{AuditEntry, AuditOutcome, AuditSink};

    let recorded = async {
        let db = Database::connect(database_url).await?;
        vms_db::Migrator::up(&db, None).await?;
        let mut metadata = serde_json::json!({ "coordinator": coordinator });
        if let Err(e) = result {
            metadata["reason"] = e.to_string().into();
        }
        let entry = AuditEntry {
            id: Uuid::new_v4(),
            occurred_at: chrono::Utc::now(),
            actor_id: None,
            actor_name: Some("local administrator (vms-daemon enroll)".into()),
            actor_role: None,
            client_addr: Some("local".into()),
            action: "site.pair".into(),
            resource_type: "site".into(),
            resource_id: site,
            resource_name: None,
            outcome: if result.is_ok() {
                AuditOutcome::Success
            } else {
                AuditOutcome::Failure
            },
            metadata,
        };
        vms_db::AuditRepo::new(db).record(entry).await?;
        anyhow::Ok(())
    };
    if let Err(e) = recorded.await {
        eprintln!("Warning: the pairing could not be written to the activity log: {e}");
    }
}

async fn run_token(database_url: &str, action: TokenAction) -> anyhow::Result<()> {
    let db = Database::connect(database_url).await?;
    let user_repo = UserRepo::new(db.clone());
    let api_key_repo = ApiKeyRepo::new(db);

    match action {
        TokenAction::Generate(args) => generate(&user_repo, &api_key_repo, args).await,
        TokenAction::List(args) => list(&user_repo, &api_key_repo, args).await,
        TokenAction::Revoke { key_id } => revoke(&api_key_repo, key_id).await,
    }
}

/// Resolves `--username` against the `users` table. Without it, falls back
/// to the only user if exactly one exists, which is the common single-admin
/// deployment.
async fn resolve_user(
    user_repo: &UserRepo,
    username: Option<String>,
) -> anyhow::Result<user::Model> {
    if let Some(username) = username {
        return user_repo
            .get_by_username(&username)
            .await?
            .ok_or_else(|| anyhow::anyhow!("no such user: {username}"));
    }

    let mut users = user_repo.list().await?;
    match users.len() {
        0 => Err(anyhow::anyhow!(
            "no users exist yet, complete first-run setup (POST /auth/setup) before minting a token"
        )),
        1 => Ok(users.remove(0)),
        _ => {
            let names: Vec<&str> = users.iter().map(|u| u.username.as_str()).collect();
            Err(anyhow::anyhow!(
                "multiple users exist, pass --username <name> (one of: {})",
                names.join(", ")
            ))
        }
    }
}

async fn generate(
    user_repo: &UserRepo,
    api_key_repo: &ApiKeyRepo,
    args: TokenGenerateArgs,
) -> anyhow::Result<()> {
    let user = resolve_user(user_repo, args.username).await?;
    let created = api_key_repo
        .create(CreateApiKey {
            user_id: user.id,
            name: args.name,
        })
        .await?;

    eprintln!(
        "Token minted for user '{}' (key id: {}), shown once, store it now. \
         The FE authenticates with it via the `x-api-key` header.",
        user.username, created.model.id
    );
    println!("{}", created.raw_key);
    Ok(())
}

async fn list(
    user_repo: &UserRepo,
    api_key_repo: &ApiKeyRepo,
    args: TokenListArgs,
) -> anyhow::Result<()> {
    let users = if let Some(username) = args.username {
        vec![user_repo
            .get_by_username(&username)
            .await?
            .ok_or_else(|| anyhow::anyhow!("no such user: {username}"))?]
    } else {
        user_repo.list().await?
    };

    let mut printed_any = false;
    for user in users {
        for key in api_key_repo.list_for_user(user.id).await? {
            printed_any = true;
            let last_used = key
                .last_used
                .map(|t| t.to_rfc3339())
                .unwrap_or_else(|| "never".to_string());
            println!(
                "{}  user={}  name={:?}  created_at={}  last_used={}",
                key.id,
                user.username,
                key.name,
                key.created_at.to_rfc3339(),
                last_used,
            );
        }
    }
    if !printed_any {
        eprintln!("No tokens found.");
    }
    Ok(())
}

async fn revoke(api_key_repo: &ApiKeyRepo, key_id: Uuid) -> anyhow::Result<()> {
    api_key_repo.delete_by_id(key_id).await?;
    eprintln!("Token {key_id} revoked.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::{CommandFactory, Parser};

    use super::{Cli, Command};

    fn enroll_code(args: &[&str]) -> String {
        let cli = Cli::try_parse_from(args).unwrap();
        match cli.command {
            Some(Command::Enroll(a)) => a.code,
            _ => panic!("not enroll"),
        }
    }

    #[test]
    fn enroll_takes_a_code_that_starts_with_a_hyphen() {
        Cli::command().debug_assert();
        let base = ["vms-daemon", "enroll", "--coordinator", "https://c.example"];
        assert_eq!(
            enroll_code(&[&base[..], &["--code", "-0abc"]].concat()),
            "-0abc"
        );
        assert_eq!(
            enroll_code(&[&base[..], &["--code", "--x_Y"]].concat()),
            "--x_Y"
        );
        assert_eq!(
            enroll_code(&[&base[..], &["--code=-0abc"]].concat()),
            "-0abc"
        );
        assert_eq!(
            enroll_code(&[
                "vms-daemon",
                "enroll",
                "--code",
                "-0abc",
                "--coordinator",
                "https://c.example"
            ]),
            "-0abc"
        );
        let forced =
            Cli::try_parse_from([&base[..], &["--code", "-0abc", "--force"]].concat()).unwrap();
        assert!(matches!(forced.command, Some(Command::Enroll(a)) if a.force && a.code == "-0abc"));
    }
}

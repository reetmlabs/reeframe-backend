//! Whether the RTSP restream is RTSPS. Installs made before the restream
//! served RTSPS keep plain RTSP unless `rtsp.tls` says otherwise, so their
//! viewers don't break on upgrade; new installs default to RTSPS.

use std::path::Path;

use vms_db::repos::SettingsRepo;
use vms_media::RestreamTls;

use crate::{api_tls, config};

/// Settings key holding the install's default restream scheme.
const DEFAULT_SCHEME_KEY: &str = "rtsp.default_scheme";

/// The install's default scheme, `rtsps` or `rtsp`, decided on its first
/// start with this version: `rtsps` for a new install (no users yet).
pub async fn install_default_is_rtsps(
    settings: &SettingsRepo,
    user_count: u64,
) -> anyhow::Result<bool> {
    if let Some(row) = settings.get(DEFAULT_SCHEME_KEY).await? {
        return Ok(serde_json::from_str::<String>(&row.value)? == "rtsps");
    }
    let rtsps = user_count == 0;
    let scheme = if rtsps { "rtsps" } else { "rtsp" };
    settings
        .upsert(DEFAULT_SCHEME_KEY, scheme.into(), false)
        .await?;
    Ok(rtsps)
}

/// Whether to serve RTSPS: `configured` if set, else the install default.
/// The warning, if any, tells an install kept on plain RTSP how to switch.
pub fn choose(
    configured: Option<bool>,
    install_default_rtsps: bool,
) -> (bool, Option<&'static str>) {
    match configured {
        Some(tls) => (tls, None),
        None if !install_default_rtsps => (
            false,
            Some("The RTSP restream stays plain RTSP for this upgraded install; set rtsp.tls = true (VMS_RTSP__TLS=true) to serve RTSPS with the API certificate"),
        ),
        None => (true, None),
    }
}

/// The restream's TLS settings when it serves RTSPS: the API certificate,
/// whose fingerprint clients pin.
pub fn restream_tls(
    cfg: &config::AppConfig,
    data_dir: &Path,
    install_default_rtsps: bool,
) -> anyhow::Result<Option<RestreamTls>> {
    let (tls, warning) = choose(cfg.rtsp.tls, install_default_rtsps);
    if let Some(w) = warning {
        tracing::warn!("{w}");
    }
    if !tls {
        return Ok(None);
    }
    let cert = api_tls::load_or_create(&cfg.api, data_dir)?;
    Ok(Some(RestreamTls {
        fingerprint_sha256: cert.fingerprint,
        allow_outside: cfg.rtsp.allow_outside,
        cert_pem: cert.cert_pem,
        key_pem: cert.key_pem,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rtsps_follows_the_setting_then_the_install_default() {
        assert_eq!(choose(Some(true), false), (true, None));
        assert_eq!(choose(Some(false), true), (false, None));
        assert_eq!(choose(None, true), (true, None));
        let (tls, warning) = choose(None, false);
        assert!(!tls && warning.unwrap().contains("rtsp.tls = true"));
    }

    #[tokio::test]
    async fn the_install_default_is_decided_once() {
        use sea_orm_migration::MigratorTrait;
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        vms_db::Migrator::up(&db, None).await.unwrap();
        let settings = SettingsRepo::new(db);
        assert!(install_default_is_rtsps(&settings, 0).await.unwrap());
        assert!(install_default_is_rtsps(&settings, 5).await.unwrap());
        let row = settings.get(DEFAULT_SCHEME_KEY).await.unwrap().unwrap();
        assert!(row.value.contains("rtsps"));

        let upgraded = SettingsRepo::new({
            let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
            vms_db::Migrator::up(&db, None).await.unwrap();
            db
        });
        assert!(!install_default_is_rtsps(&upgraded, 3).await.unwrap());
        assert!(!install_default_is_rtsps(&upgraded, 0).await.unwrap());
    }
}

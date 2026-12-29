//! Whether the RTSP restream is RTSPS. Installs made before the SDK served
//! RTSPS keep plain RTSP unless `rtsp.tls` says otherwise, so their viewers
//! don't break on upgrade; installs made after default to RTSPS.

use std::path::Path;

use vms_db::repos::SettingsRepo;
use vms_media::RestreamTls;

use crate::{api_tls, config};

/// Settings key holding the install's default restream scheme.
const DEFAULT_SCHEME_KEY: &str = "rtsp.default_scheme";

/// The install's default scheme, `rtsps` or `rtsp`, decided on its first
/// start: `rtsps` only for a new install on an SDK that serves it.
pub async fn install_default_is_rtsps(
    settings: &SettingsRepo,
    user_count: u64,
) -> anyhow::Result<bool> {
    if let Some(row) = settings.get(DEFAULT_SCHEME_KEY).await? {
        return Ok(serde_json::from_str::<String>(&row.value)? == "rtsps");
    }
    let rtsps = vms_media::RTSPS_SUPPORTED && user_count == 0;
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
    supported: bool,
) -> Result<(bool, Option<&'static str>), String> {
    match configured {
        Some(true) if !supported => Err(
            "rtsp.tls = true needs a reeflow SDK that serves RTSPS; this build serves plain RTSP"
                .into(),
        ),
        Some(tls) => Ok((tls, None)),
        None if supported && !install_default_rtsps => Ok((
            false,
            Some("The RTSP restream stays plain RTSP for this upgraded install; set rtsp.tls = true (VMS_RTSP__TLS=true) to serve RTSPS"),
        )),
        None => Ok((supported && install_default_rtsps, None)),
    }
}

/// The restream's TLS settings when it serves RTSPS: the API certificate,
/// whose fingerprint clients pin.
pub fn restream_tls(
    cfg: &config::AppConfig,
    data_dir: &Path,
    install_default_rtsps: bool,
) -> anyhow::Result<Option<RestreamTls>> {
    let (tls, warning) = choose(
        cfg.rtsp.tls,
        install_default_rtsps,
        vms_media::RTSPS_SUPPORTED,
    )
    .map_err(|e| {
        tracing::error!("{e}");
        anyhow::anyhow!(e)
    })?;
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
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rtsps_follows_the_setting_then_the_install_default() {
        assert!(choose(Some(true), false, false).is_err());
        assert_eq!(choose(Some(true), false, true), Ok((true, None)));
        assert_eq!(choose(Some(false), true, true), Ok((false, None)));
        assert_eq!(choose(None, true, true), Ok((true, None)));
        assert_eq!(choose(None, true, false), Ok((false, None)));
        let (tls, warning) = choose(None, false, true).unwrap();
        assert!(!tls && warning.unwrap().contains("rtsp.tls = true"));
        assert_eq!(choose(None, false, false), Ok((false, None)));
    }

    #[tokio::test]
    async fn the_install_default_is_decided_once() {
        use sea_orm_migration::MigratorTrait;
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        vms_db::Migrator::up(&db, None).await.unwrap();
        let settings = SettingsRepo::new(db);
        let first = install_default_is_rtsps(&settings, 0).await.unwrap();
        assert_eq!(first, vms_media::RTSPS_SUPPORTED);
        assert_eq!(install_default_is_rtsps(&settings, 5).await.unwrap(), first);
        let row = settings.get(DEFAULT_SCHEME_KEY).await.unwrap().unwrap();
        assert!(row.value.contains("rtsp"));
    }
}

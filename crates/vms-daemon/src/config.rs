use std::path::PathBuf;

use figment::{
    providers::{Env, Format, Serialized, Toml},
    Figment,
};
use serde::{Deserialize, Serialize};

// -- Sub-sections --

#[derive(Debug, Serialize, Deserialize)]
pub struct DatabaseConfig {
    /// SeaORM connection URL.
    /// Examples:
    ///   sqlite://./reeframe.db?mode=rwc  (creates file if absent)
    ///   mysql://user:pass@localhost/reeframe
    ///   postgres://user:pass@localhost/reeframe
    pub url: String,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            url: "sqlite://./reeframe.db?mode=rwc".into(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MediaConfig {
    /// Directory where MP4 chunk files are written.
    pub recording_dir: PathBuf,
    /// Duration of each recording chunk in seconds.
    pub chunk_duration_secs: u64,
    /// Minimum spacing between timeline thumbnail captures, in seconds.
    pub thumbnail_interval_secs: u64,
    /// Cisco's OpenH264 library, which turns on H.264 encoding. Downloaded
    /// on the machine (see dist/fetch-openh264.sh), never shipped. The
    /// `REEFLOW_OPENH264` environment variable wins when set.
    #[serde(default = "default_openh264_path")]
    pub openh264_path: PathBuf,
    /// Tokio worker threads of the reeflow engine, 1 to 64.
    #[serde(
        default = "default_reeflow_worker_threads",
        deserialize_with = "reeflow_worker_threads"
    )]
    pub reeflow_worker_threads: usize,
}

fn default_openh264_path() -> PathBuf {
    PathBuf::from("/var/lib/reeframe/openh264/libopenh264.so")
}

fn default_reeflow_worker_threads() -> usize {
    1
}

fn reeflow_worker_threads<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<usize, D::Error> {
    let threads = usize::deserialize(deserializer)?;
    if !(1..=64).contains(&threads) {
        return Err(serde::de::Error::custom(format!(
            "media.reeflow_worker_threads must be between 1 and 64, got {threads}"
        )));
    }
    Ok(threads)
}

impl Default for MediaConfig {
    fn default() -> Self {
        Self {
            recording_dir: PathBuf::from("/var/lib/reeframe/recordings"),
            chunk_duration_secs: 300,
            thumbnail_interval_secs: 30,
            openh264_path: default_openh264_path(),
            reeflow_worker_threads: default_reeflow_worker_threads(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RecordingsConfig {
    /// Delete finalized recordings older than this many days. `0` disables
    /// age-based cleanup.
    pub retention_days: u32,
    /// Once disk usage on the recording directory's filesystem crosses this
    /// percentage, delete the oldest finalized recordings first until it
    /// drops back under it. `0` disables disk-threshold cleanup.
    pub retention_disk_threshold_percent: f64,
    /// IANA timezone (e.g. "Europe/Berlin") used to compute daily recording
    /// coverage day boundaries for any camera with no timezone override of
    /// its own. Empty means the server's own time zone.
    pub timezone: String,
}

impl RecordingsConfig {
    /// The zone recording days are counted in for cameras without their own:
    /// `timezone`, else the server's.
    pub fn default_timezone(&self) -> String {
        match self.timezone.trim() {
            "" => vms_engine::tz::host_zone_name(),
            zone => zone.to_owned(),
        }
    }
}

impl Default for RecordingsConfig {
    fn default() -> Self {
        Self {
            retention_days: 30,
            retention_disk_threshold_percent: 90.0,
            timezone: String::new(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ApiConfig {
    /// Address and port the HTTP server binds to.
    pub bind: String,
    /// Reverse proxies, as addresses or CIDR networks, whose `Forwarded` and
    /// `X-Forwarded-For` headers name the client. Empty: the TCP peer is the
    /// client. Set via VMS_API__TRUSTED_PROXIES='["10.0.0.5"]'.
    #[serde(default)]
    pub trusted_proxies: Vec<String>,
    /// Serve HTTPS. Turning it off is allowed on a loopback bind address, or
    /// anywhere with `allow_insecure_http`.
    #[serde(default = "default_true")]
    pub tls: bool,
    /// PEM certificate chain to serve. Empty: a self-signed certificate is
    /// generated on first start and kept in the data directory.
    #[serde(default)]
    pub tls_cert_file: String,
    /// PEM private key for `tls_cert_file`.
    #[serde(default)]
    pub tls_key_file: String,
    /// Allow `tls = false` on an address other than loopback.
    #[serde(default)]
    pub allow_insecure_http: bool,
}

fn default_restream_networks() -> Vec<String> {
    vms_core::net::DEFAULT_RESTREAM_NETWORKS
        .iter()
        .map(|s| s.to_string())
        .collect()
}

fn default_true() -> bool {
    true
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            bind: "0.0.0.0:8080".into(),
            trusted_proxies: Vec::new(),
            tls: true,
            tls_cert_file: String::new(),
            tls_key_file: String::new(),
            allow_insecure_http: false,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RtspConfig {
    /// Address and port the RTSP restream server binds to.
    /// Each camera is served at rtsp://{host}:{port}/{camera_id}.
    /// Set via config file or VMS_RTSP__BIND env var.
    pub bind: String,
    /// Host advertised in restream URLs, for when clients can't reach the bind
    /// address (e.g. Docker). Set via VMS_RTSP__PUBLIC_HOST.
    pub public_host: Option<String>,
    /// Port advertised in restream URLs, when it differs from the bind port.
    /// Set via VMS_RTSP__PUBLIC_PORT.
    pub public_port: Option<u16>,
    /// Serve the restream as RTSPS with the API's certificate. Unset: the
    /// install's default, plain RTSP for installs from before RTSPS.
    /// Set via VMS_RTSP__TLS.
    #[serde(default)]
    pub tls: Option<bool>,
    /// Let RTSPS viewers connect from any address, not only from
    /// `allowed_networks`. Plain RTSP never does. Set via
    /// VMS_RTSP__ALLOW_OUTSIDE.
    #[serde(default)]
    pub allow_outside: bool,
    /// Addresses and CIDR networks that may connect to the restream port.
    /// Default: private, loopback, link-local, 100.64.0.0/10 (Tailscale,
    /// CGNAT) and IPv6 unique local. Set via
    /// VMS_RTSP__ALLOWED_NETWORKS='["192.168.1.0/24"]'.
    #[serde(default = "default_restream_networks")]
    pub allowed_networks: Vec<String>,
    /// Also take Digest viewers that send no `qop` (RFC 2069), whose requests
    /// can be replayed. Off by default. Set via VMS_RTSP__ALLOW_DIGEST_RFC2069.
    #[serde(default)]
    pub allow_digest_rfc2069: bool,
}

impl Default for RtspConfig {
    fn default() -> Self {
        Self {
            bind: "0.0.0.0:8554".into(),
            public_host: None,
            public_port: None,
            tls: None,
            allow_outside: false,
            allowed_networks: default_restream_networks(),
            allow_digest_rfc2069: false,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AuthConfig {
    /// `"local"`: the BE issues and validates its own JWTs with `jwt_secret`.
    /// `"oidc"`: also trusts JWTs issued by the Coordinator at `jwks_url`,
    /// verified locally against its cached public keys.
    pub mode: String,
    /// HMAC-SHA256 signing secret for locally issued JWTs, at least 32 bytes.
    /// Set via config file or VMS_AUTH__JWT_SECRET env var. Empty: the daemon
    /// generates one into `jwt-secret` in the data directory.
    pub jwt_secret: String,
    /// Access token lifetime, in seconds.
    pub access_token_ttl_secs: i64,
    /// Refresh token lifetime, in seconds.
    pub refresh_token_ttl_secs: i64,
    /// URL of Coordinator's `GET /.well-known/jwks.json` endpoint. Required
    /// when `mode = "oidc"`; ignored otherwise. Set via config file or
    /// VMS_AUTH__JWKS_URL env var.
    pub jwks_url: Option<String>,
    /// How long a fetched JWKS key set is trusted before being refetched.
    pub jwks_refresh_interval_secs: u64,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            mode: "local".into(),
            jwt_secret: String::new(),
            access_token_ttl_secs: 900,        // 15 minutes
            refresh_token_ttl_secs: 2_592_000, // 30 days
            jwks_url: None,
            jwks_refresh_interval_secs: 300, // 5 minutes
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct CoordinatorConfig {
    /// The ID this BE is registered under in the Coordinator's `sites` table,
    /// and the expected `aud` of Coordinator-issued tokens. Required when
    /// `[auth] mode = "oidc"`. Set via config file or VMS_COORDINATOR__BE_ID env var.
    pub be_id: Option<uuid::Uuid>,
    /// `host:port` of the Coordinator's QUIC control channel. Empty means the
    /// host of the enrolled `coordinator_url` on port 443. Set via config file
    /// or VMS_COORDINATOR__CONTROL_ADDR env var.
    #[serde(default)]
    pub control_addr: String,
    /// PEM file with extra CA certificates to trust for the Coordinator, for a
    /// Coordinator whose certificate comes from a private or company CA. They
    /// are added to the public roots. Empty trusts the public roots only. Set
    /// via config file or VMS_COORDINATOR__CA_FILE env var.
    #[serde(default)]
    pub ca_file: String,
}

/// Where the site identity from `vms-daemon enroll` is kept.
#[derive(Debug, Serialize, Deserialize)]
pub struct IdentityConfig {
    /// Path of the identity file, relative to the working directory unless
    /// absolute. Set via config file or VMS_IDENTITY__PATH env var.
    pub path: String,
}

impl Default for IdentityConfig {
    fn default() -> Self {
        Self {
            path: "site_identity.json".into(),
        }
    }
}

/// Outbound network access.
#[derive(Default, Serialize, Deserialize)]
pub struct NetworkConfig {
    /// HTTP proxy in the site own network that outgoing connections must go
    /// through (HTTP CONNECT). Leave empty for direct access. This is not the
    /// reverse proxy in front of the Coordinator. Format
    /// `http://[user:pass@]host:port`. Set via config file or
    /// VMS_NETWORK__OUTBOUND_PROXY_URL env var.
    #[serde(default)]
    pub outbound_proxy_url: String,
    /// Internal addresses or CIDR networks that webhooks, polled APIs, SFTP,
    /// SMTP, S3, MQTT and Home Assistant may still connect to. Loopback and
    /// link-local addresses are refused otherwise; LAN addresses are allowed.
    /// Set via VMS_NETWORK__OUTBOUND_ALLOWLIST='["127.0.0.1"]'.
    #[serde(default)]
    pub outbound_allowlist: Vec<String>,
}

// Hand-written so the proxy password never reaches a log line.
impl std::fmt::Debug for NetworkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NetworkConfig")
            .field(
                "outbound_proxy_url",
                &crate::proxy::redact(&self.outbound_proxy_url),
            )
            .field("outbound_allowlist", &self.outbound_allowlist)
            .finish()
    }
}

/// Where pipelines may read and write local files.
#[derive(Debug, Serialize, Deserialize)]
pub struct FilesConfig {
    pub allowed_roots: Vec<PathBuf>,
}

impl Default for FilesConfig {
    fn default() -> Self {
        Self {
            allowed_roots: vec![PathBuf::from("/var/lib/reeframe")],
        }
    }
}

/// Refuses a `jwks_url` that isn't https, since the keys it serves decide
/// which tokens are trusted.
pub fn check_jwks_url(url: Option<&str>) -> Result<(), String> {
    match url {
        Some(u) if !u.starts_with("https://") => {
            Err(format!("auth.jwks_url must start with https://, got {u}"))
        }
        _ => Ok(()),
    }
}

/// WebRTC sessions, from apps and from the Coordinator.
#[derive(Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct WebRtcConfig {
    /// Sessions beyond this many are refused. Video is passed through, so this
    /// mostly bounds the upload bandwidth viewers can take.
    /// VMS_WEBRTC__MAX_SESSIONS.
    pub max_sessions: usize,
    /// UDP address for the media of every session on the reeflow engine.
    /// VMS_WEBRTC__UDP_BIND.
    pub udp_bind: String,
    /// Addresses offered to clients for that socket, comma-separated; the
    /// primary LAN address when unset and `udp_bind` is unspecified.
    /// VMS_WEBRTC__ANNOUNCE_IP.
    pub announce_ip: Option<String>,
}

impl WebRtcConfig {
    /// The addresses in `announce_ip`; empty when it is unset or blank.
    pub fn announce_ips(&self) -> anyhow::Result<Vec<std::net::IpAddr>> {
        let Some(list) = self.announce_ip.as_deref() else {
            return Ok(Vec::new());
        };
        list.split(',')
            .map(str::trim)
            .filter(|ip| !ip.is_empty())
            .map(|ip| {
                ip.parse()
                    .map_err(|_| anyhow::anyhow!("webrtc.announce_ip: {ip:?} is not an IP address"))
            })
            .collect()
    }
}

impl Default for WebRtcConfig {
    fn default() -> Self {
        Self {
            max_sessions: 32,
            udp_bind: "0.0.0.0:8556".into(),
            announce_ip: None,
        }
    }
}

/// The activity log.
#[derive(Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct AuditConfig {
    /// Days an entry is kept, 1 to Community's 90. VMS_AUDIT__RETENTION_DAYS.
    pub retention_days: u32,
}

impl Default for AuditConfig {
    fn default() -> Self {
        Self {
            retention_days: vms_core::audit::DEFAULT_RETENTION_DAYS,
        }
    }
}

/// When the backend raises system events.
#[derive(Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct EventsConfig {
    /// Seconds a camera stream stays down before `camera_offline`.
    pub camera_offline_after_secs: u64,
    /// `disk_low` below this percentage of free space on the recording disk.
    pub disk_low_percent: f64,
    /// `license_expiring` this many days before a Pro license ends.
    pub license_warning_days: u32,
}

impl Default for EventsConfig {
    fn default() -> Self {
        let d = vms_engine::SystemEventSettings::default();
        Self {
            camera_offline_after_secs: d.offline_after.as_secs(),
            disk_low_percent: d.disk_low_percent,
            license_warning_days: d.license_warning_days,
        }
    }
}

impl EventsConfig {
    pub fn settings(&self) -> vms_engine::SystemEventSettings {
        vms_engine::SystemEventSettings {
            offline_after: std::time::Duration::from_secs(self.camera_offline_after_secs),
            disk_low_percent: self.disk_low_percent.clamp(0.0, 100.0),
            license_warning_days: self.license_warning_days,
        }
    }
}

// -- Root config --

#[derive(Debug, Serialize, Deserialize)]
pub struct AppConfig {
    pub database: DatabaseConfig,
    pub media: MediaConfig,
    pub recordings: RecordingsConfig,
    pub api: ApiConfig,
    pub rtsp: RtspConfig,
    pub auth: AuthConfig,
    pub coordinator: CoordinatorConfig,
    pub identity: IdentityConfig,
    #[serde(default)]
    pub network: NetworkConfig,
    #[serde(default)]
    pub webrtc: WebRtcConfig,
    #[serde(default)]
    pub audit: AuditConfig,
    #[serde(default)]
    pub events: EventsConfig,
    /// Base64-encoded 32-byte AES-256-GCM encryption key.
    /// Set via config file or VMS_ENCRYPTION_KEY env var.
    /// Generate with: openssl rand -base64 32
    pub encryption_key: String,
    /// Keys used before a rotation, which still decrypt old values until
    /// `vms-daemon reencrypt` has run.
    /// Set via VMS_ENCRYPTION_KEY_PREVIOUS='["<base64>"]'.
    #[serde(default)]
    pub encryption_key_previous: Vec<String>,
    /// Folders local destinations may write to and file watchers may watch.
    /// Set via VMS_FILES__ALLOWED_ROOTS='["/srv/exports"]'.
    pub files: FilesConfig,
    /// Directory for files the daemon makes itself: the generated API
    /// certificate and key, and the first-run setup token. Relative paths are
    /// taken from the working directory. Set via VMS_DATA_DIR.
    pub data_dir: PathBuf,
    /// Stderr log filter, as a level (trace | debug | info | warn | error) or
    /// any `EnvFilter` directive. A non-empty RUST_LOG overrides it.
    pub log_level: String,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            database: DatabaseConfig::default(),
            media: MediaConfig::default(),
            recordings: RecordingsConfig::default(),
            api: ApiConfig::default(),
            rtsp: RtspConfig::default(),
            auth: AuthConfig::default(),
            coordinator: CoordinatorConfig::default(),
            identity: IdentityConfig::default(),
            network: NetworkConfig::default(),
            webrtc: WebRtcConfig::default(),
            audit: AuditConfig::default(),
            events: EventsConfig::default(),
            encryption_key: String::new(),
            encryption_key_previous: Vec::new(),
            data_dir: PathBuf::from("."),
            files: FilesConfig::default(),
            log_level: "info".into(),
        }
    }
}

// -- Loader --

/// Relative path of the local config-file override. `load()` merges it, and
/// `POST /system/config-file` backs it up and replaces it on disk.
pub const CONFIG_FILE_PATH: &str = "reeframe.toml";

/// Load `AppConfig` from a layered set of sources (lowest -> highest priority):
///
/// 1. Built-in defaults (`AppConfig::default()`)
/// 2. `/etc/reeframe/config.toml`: system-wide config (skipped if absent)
/// 3. `./reeframe.toml`: local override for development (skipped if absent)
/// 4. `VMS_*` environment variables
///
/// Environment variable mapping uses a `VMS_` prefix and `__` as the nested
/// key separator:
///
/// | Env var                    | Config key                  |
/// |----------------------------|-----------------------------|
/// | `VMS_ENCRYPTION_KEY`       | `encryption_key`            |
/// | `VMS_ENCRYPTION_KEY_PREVIOUS` | `encryption_key_previous` |
/// | `VMS_DATABASE__URL`        | `database.url`              |
/// | `VMS_MEDIA__RECORDING_DIR` | `media.recording_dir`       |
/// | `VMS_RECORDINGS__RETENTION_DAYS` | `recordings.retention_days` |
/// | `VMS_RECORDINGS__RETENTION_DISK_THRESHOLD_PERCENT` | `recordings.retention_disk_threshold_percent` |
/// | `VMS_API__BIND`            | `api.bind`                  |
/// | `VMS_API__TLS`             | `api.tls`                   |
/// | `VMS_API__TLS_CERT_FILE`   | `api.tls_cert_file`         |
/// | `VMS_API__TLS_KEY_FILE`    | `api.tls_key_file`          |
/// | `VMS_API__ALLOW_INSECURE_HTTP` | `api.allow_insecure_http` |
/// | `VMS_RTSP__BIND`           | `rtsp.bind`                 |
/// | `VMS_RTSP__PUBLIC_HOST`    | `rtsp.public_host`          |
/// | `VMS_RTSP__PUBLIC_PORT`    | `rtsp.public_port`          |
/// | `VMS_RTSP__TLS`            | `rtsp.tls`                  |
/// | `VMS_RTSP__ALLOW_OUTSIDE`  | `rtsp.allow_outside`        |
/// | `VMS_RTSP__ALLOWED_NETWORKS` | `rtsp.allowed_networks`   |
/// | `VMS_RTSP__ALLOW_DIGEST_RFC2069` | `rtsp.allow_digest_rfc2069` |
/// | `VMS_AUTH__MODE`           | `auth.mode`                 |
/// | `VMS_AUTH__JWT_SECRET`     | `auth.jwt_secret`           |
/// | `VMS_AUTH__JWKS_URL`       | `auth.jwks_url`             |
/// | `VMS_COORDINATOR__BE_ID`   | `coordinator.be_id`         |
/// | `VMS_COORDINATOR__CONTROL_ADDR` | `coordinator.control_addr` |
/// | `VMS_COORDINATOR__CA_FILE` | `coordinator.ca_file` |
/// | `VMS_IDENTITY__PATH`       | `identity.path`             |
/// | `VMS_NETWORK__OUTBOUND_PROXY_URL` | `network.outbound_proxy_url` |
/// | `VMS_WEBRTC__MAX_SESSIONS` | `webrtc.max_sessions` |
/// | `VMS_WEBRTC__UDP_BIND` | `webrtc.udp_bind` |
/// | `VMS_WEBRTC__ANNOUNCE_IP` | `webrtc.announce_ip` |
/// | `VMS_MEDIA__OPENH264_PATH` | `media.openh264_path` |
/// | `VMS_MEDIA__REEFLOW_WORKER_THREADS` | `media.reeflow_worker_threads` |
/// | `VMS_AUDIT__RETENTION_DAYS` | `audit.retention_days` |
/// | `VMS_DATA_DIR`             | `data_dir`                  |
/// | `VMS_FILES__ALLOWED_ROOTS` | `files.allowed_roots`       |
/// | `VMS_NETWORK__OUTBOUND_ALLOWLIST` | `network.outbound_allowlist` |
/// | `VMS_LOG_LEVEL`            | `log_level`                 |
// `figment::Error` is large, but it is returned once, at startup.
#[allow(clippy::result_large_err)]
pub fn load() -> Result<AppConfig, figment::Error> {
    Figment::new()
        .merge(Serialized::defaults(AppConfig::default()))
        .merge(Toml::file("/etc/reeframe/config.toml"))
        .merge(Toml::file(CONFIG_FILE_PATH))
        .merge(Env::prefixed("VMS_").split("__"))
        .extract()
}

// -- Dynamic settings mapping --
//
// Hand-written mapping between `vms_core::KNOWN_SETTINGS` keys and
// `AppConfig` fields. The set of dynamic settings is small and fixed, so
// reflection isn't worth it. It lives here because `AppConfig` is defined in
// this crate; `vms-api`'s settings routes only use the `settings` table.

/// Read the current value of a known setting from `cfg` as JSON. Used to
/// seed the `settings` table for keys with no override yet, so
/// `GET /system/settings` can answer without re-reading the config file.
///
/// Returns `None` for an unknown key.
pub fn get_setting_value(cfg: &AppConfig, key: &str) -> Option<serde_json::Value> {
    use serde_json::json;
    Some(match key {
        "recordings.retention_days" => json!(cfg.recordings.retention_days),
        "recordings.retention_disk_threshold_percent" => {
            json!(cfg.recordings.retention_disk_threshold_percent)
        }
        "audit.retention_days" => json!(cfg.audit.retention_days),
        "media.chunk_duration_secs" => json!(cfg.media.chunk_duration_secs),
        "media.thumbnail_interval_secs" => json!(cfg.media.thumbnail_interval_secs),
        "media.recording_dir" => json!(cfg.media.recording_dir.to_string_lossy()),
        "auth.access_token_ttl_secs" => json!(cfg.auth.access_token_ttl_secs),
        "auth.refresh_token_ttl_secs" => json!(cfg.auth.refresh_token_ttl_secs),
        _ => return None,
    })
}

/// The config-file/env value of one of [`vms_core::STARTUP_ONLY_SETTINGS`].
fn startup_only_value(cfg: &AppConfig, key: &str) -> Option<serde_json::Value> {
    use serde_json::json;
    Some(match key {
        "auth.mode" => json!(cfg.auth.mode),
        "rtsp.bind" => json!(cfg.rtsp.bind),
        "api.bind" => json!(cfg.api.bind),
        "log_level" => json!(cfg.log_level),
        _ => return None,
    })
}

/// Startup-only settings an older version stored in the database and that
/// differ from the config file or environment, as `(key, stored, used)`.
/// Runs before the migration that drops those rows; a database without a
/// `settings` table yet has none.
pub async fn stale_startup_settings(
    cfg: &AppConfig,
    settings_repo: &vms_db::SettingsRepo,
) -> Vec<(&'static str, serde_json::Value, serde_json::Value)> {
    let mut out = Vec::new();
    for key in vms_core::STARTUP_ONLY_SETTINGS {
        let Ok(Some(row)) = settings_repo.get(key).await else {
            continue;
        };
        let Ok(stored) = serde_json::from_str::<serde_json::Value>(&row.value) else {
            continue;
        };
        let used = startup_only_value(cfg, key).expect("every startup-only key has a value");
        if stored != used {
            out.push((*key, stored, used));
        }
    }
    out
}

/// Patch `cfg` in place from a DB-stored override value. This is the last
/// step of the `defaults < file < env < DB` precedence chain.
pub fn apply_setting_value(
    cfg: &mut AppConfig,
    key: &str,
    value: &serde_json::Value,
) -> Result<(), String> {
    fn as_str(v: &serde_json::Value, key: &str) -> Result<String, String> {
        v.as_str()
            .map(str::to_owned)
            .ok_or_else(|| format!("setting '{key}': expected a string"))
    }
    fn as_u64(v: &serde_json::Value, key: &str) -> Result<u64, String> {
        v.as_u64()
            .ok_or_else(|| format!("setting '{key}': expected a non-negative integer"))
    }
    fn as_u32(v: &serde_json::Value, key: &str) -> Result<u32, String> {
        as_u64(v, key)?
            .try_into()
            .map_err(|_| format!("setting '{key}': value out of range for u32"))
    }
    fn as_i64(v: &serde_json::Value, key: &str) -> Result<i64, String> {
        v.as_i64()
            .ok_or_else(|| format!("setting '{key}': expected an integer"))
    }
    fn as_f64(v: &serde_json::Value, key: &str) -> Result<f64, String> {
        v.as_f64()
            .ok_or_else(|| format!("setting '{key}': expected a number"))
    }

    match key {
        "recordings.retention_days" => cfg.recordings.retention_days = as_u32(value, key)?,
        "recordings.retention_disk_threshold_percent" => {
            cfg.recordings.retention_disk_threshold_percent = as_f64(value, key)?
        }
        "audit.retention_days" => cfg.audit.retention_days = as_u32(value, key)?,
        "media.chunk_duration_secs" => cfg.media.chunk_duration_secs = as_u64(value, key)?,
        "media.thumbnail_interval_secs" => cfg.media.thumbnail_interval_secs = as_u64(value, key)?,
        "media.recording_dir" => cfg.media.recording_dir = PathBuf::from(as_str(value, key)?),
        "auth.access_token_ttl_secs" => cfg.auth.access_token_ttl_secs = as_i64(value, key)?,
        "auth.refresh_token_ttl_secs" => cfg.auth.refresh_token_ttl_secs = as_i64(value, key)?,
        _ => return Err(format!("setting '{key}': not a known dynamic setting")),
    }
    Ok(())
}

/// Resolve dynamic settings against the `settings` table at startup. A
/// stored override wins over the file/env value and has its
/// `pending_restart` flag cleared; a key with no stored row is seeded from
/// `cfg`. Must run after migrations and before anything is built from `cfg`.
pub async fn resolve_dynamic_settings(
    cfg: &mut AppConfig,
    settings_repo: &vms_db::SettingsRepo,
) -> Result<(), vms_core::VmsError> {
    for meta in vms_core::KNOWN_SETTINGS {
        match settings_repo.get(meta.key).await? {
            Some(row) => {
                let value: serde_json::Value = serde_json::from_str(&row.value)?;
                if let Err(e) = apply_setting_value(cfg, meta.key, &value) {
                    tracing::warn!(key = meta.key, error = %e, "Stored setting value is invalid, keeping the config-file/env value instead");
                    continue;
                }
                if row.pending_restart {
                    settings_repo.clear_pending(meta.key).await?;
                    tracing::info!(key = meta.key, "Applied pending setting change on startup");
                }
            }
            None => {
                if let Some(current) = get_setting_value(cfg, meta.key) {
                    settings_repo.upsert(meta.key, current, false).await?;
                }
            }
        }
    }
    Ok(())
}

/// Validate an uploaded `POST /system/config-file` body. It may only hold
/// known dynamic settings, as TOML tables in the shape of `reeframe.toml`;
/// any other key fails the whole upload, so secrets, paths and network rules
/// can't be changed this way. Returns the value of each uploaded setting,
/// type-checked against `AppConfig`, for the caller to store the way
/// `PATCH /system/settings` does. Settings the file leaves out keep their
/// value.
///
/// Passed to `vms-api` as a function value (`AppState::config_parser`)
/// because `vms-daemon` depends on `vms-api`, so `vms-api` can't name
/// `AppConfig` without a dependency cycle.
pub fn parse_uploaded_config(
    bytes: &[u8],
) -> Result<Vec<(&'static str, serde_json::Value)>, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
    let tree: serde_json::Value = Figment::from(Toml::string(text))
        .extract()
        .map_err(|e| e.to_string())?;
    let mut keys = Vec::new();
    flatten("", &tree, &mut keys);
    let unknown: Vec<&str> = keys
        .iter()
        .map(String::as_str)
        .filter(|k| vms_core::setting_meta(k).is_none())
        .collect();
    if !unknown.is_empty() {
        return Err(format!(
            "only dynamic settings can be uploaded; not allowed: {}",
            unknown.join(", ")
        ));
    }
    let cfg: AppConfig = Figment::new()
        .merge(Serialized::defaults(AppConfig::default()))
        .merge(Toml::string(text))
        .extract()
        .map_err(|e| e.to_string())?;
    Ok(vms_core::KNOWN_SETTINGS
        .iter()
        .filter(|meta| keys.iter().any(|k| k == meta.key))
        .filter_map(|meta| get_setting_value(&cfg, meta.key).map(|v| (meta.key, v)))
        .collect())
}

/// The dotted paths of the leaves of a TOML document.
fn flatten(prefix: &str, value: &serde_json::Value, out: &mut Vec<String>) {
    match value {
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                let path = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                flatten(&path, v, out);
            }
        }
        _ => out.push(prefix.to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recording_days_default_to_the_configured_zone_else_the_servers() {
        let mut recordings = RecordingsConfig::default();
        assert_eq!(recordings.timezone, "");
        assert_eq!(
            recordings.default_timezone(),
            vms_engine::tz::host_zone_name()
        );
        recordings.timezone = " Asia/Tokyo ".into();
        assert_eq!(recordings.default_timezone(), "Asia/Tokyo");
    }

    /// A fresh install defaults to "local" auth with no `jwks_url`, so it can
    /// boot and authenticate without any Coordinator setup.
    #[test]
    fn default_auth_config_requires_no_coordinator_setup() {
        let auth = AuthConfig::default();

        assert_eq!(auth.mode, "local");
        assert!(auth.jwks_url.is_none());
    }

    fn from_toml(toml: &str) -> AppConfig {
        Figment::new()
            .merge(Serialized::defaults(AppConfig::default()))
            .merge(Toml::string(toml))
            .extract()
            .unwrap()
    }

    #[test]
    fn reeflow_uses_one_worker_thread_unless_set_and_old_engine_settings_are_ignored() {
        let cfg = from_toml("");
        assert_eq!(cfg.media.reeflow_worker_threads, 1);

        let cfg = from_toml(
            "[media]\nengine = \"gstreamer\"\nreeflow_worker_threads = 4\n\
             [rtsp]\nclient_threads = 8\nalt_bind = \"0.0.0.0:8555\"\n",
        );
        assert_eq!(cfg.media.reeflow_worker_threads, 4);
    }

    #[test]
    fn an_upload_holds_only_known_settings_and_returns_just_those() {
        let ok = parse_uploaded_config(
            b"[media]\nchunk_duration_secs = 30\n[recordings]\nretention_days = 7\n",
        )
        .unwrap();
        assert_eq!(
            ok,
            vec![
                ("recordings.retention_days", serde_json::json!(7)),
                ("media.chunk_duration_secs", serde_json::json!(30)),
            ]
        );

        let err = parse_uploaded_config(b"log_level = \"debug\"\n[api]\nbind = \"0.0.0.0:1\"\n")
            .unwrap_err();
        assert!(
            err.contains("log_level") && err.contains("api.bind"),
            "{err}"
        );

        let err = parse_uploaded_config(
            b"encryption_key = \"x\"\n[network]\noutbound_allowlist = [\"0.0.0.0/0\"]\n[recordings]\nretention_days = 7\n",
        )
        .unwrap_err();
        assert!(err.contains("encryption_key"), "{err}");
        assert!(err.contains("network.outbound_allowlist"), "{err}");
        assert!(!err.contains("retention_days"), "{err}");

        assert!(parse_uploaded_config(b"[recordings]\nretention_days = \"soon\"\n").is_err());
        assert!(parse_uploaded_config(b"not toml = = =").is_err());
        assert!(parse_uploaded_config(b"").unwrap().is_empty());
    }

    #[tokio::test]
    async fn only_stored_startup_settings_that_differ_from_the_config_are_reported() {
        use sea_orm_migration::MigratorTrait;
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        let repo = vms_db::SettingsRepo::new(db.clone());
        let cfg = AppConfig::default();
        assert!(
            stale_startup_settings(&cfg, &repo).await.is_empty(),
            "no settings table yet"
        );

        vms_db::Migrator::up(&db, Some(46)).await.unwrap();
        repo.upsert("api.bind", serde_json::json!("127.0.0.1:9"), false)
            .await
            .unwrap();
        repo.upsert("log_level", serde_json::json!(cfg.log_level), false)
            .await
            .unwrap();
        let stale = stale_startup_settings(&cfg, &repo).await;
        assert_eq!(
            stale,
            vec![(
                "api.bind",
                serde_json::json!("127.0.0.1:9"),
                serde_json::json!(cfg.api.bind)
            )]
        );

        vms_db::Migrator::up(&db, None).await.unwrap();
        assert!(stale_startup_settings(&cfg, &repo).await.is_empty());
    }

    #[test]
    fn jwks_url_must_be_https() {
        assert!(check_jwks_url(None).is_ok());
        assert!(check_jwks_url(Some("https://id.example.com/jwks.json")).is_ok());
        assert!(check_jwks_url(Some("http://id.example.com/jwks.json")).is_err());
    }

    #[test]
    fn openh264_is_looked_for_in_the_data_dir_unless_set() {
        assert_eq!(
            from_toml("").media.openh264_path,
            PathBuf::from("/var/lib/reeframe/openh264/libopenh264.so")
        );
        let cfg = from_toml("[media]\nopenh264_path = \"/opt/cisco/libopenh264.so\"\n");
        assert_eq!(
            cfg.media.openh264_path,
            PathBuf::from("/opt/cisco/libopenh264.so")
        );
    }

    #[test]
    fn worker_threads_outside_1_to_64_are_rejected() {
        for line in ["reeflow_worker_threads = 0", "reeflow_worker_threads = 65"] {
            let result = Figment::new()
                .merge(Serialized::defaults(AppConfig::default()))
                .merge(Toml::string(&format!("[media]\n{line}\n")))
                .extract::<AppConfig>();
            assert!(result.is_err(), "{line} was accepted");
        }
    }

    #[test]
    fn digest_rfc2069_viewers_are_refused_unless_turned_on() {
        assert!(!from_toml("").rtsp.allow_digest_rfc2069);
        assert!(
            from_toml("[rtsp]\nallow_digest_rfc2069 = true\n")
                .rtsp
                .allow_digest_rfc2069
        );
    }

    #[test]
    fn restream_networks_default_to_local_ones_and_can_be_set() {
        let cfg = from_toml("");
        assert!(cfg
            .rtsp
            .allowed_networks
            .contains(&"100.64.0.0/10".to_string()));
        assert!(cfg
            .rtsp
            .allowed_networks
            .contains(&"192.168.0.0/16".to_string()));
        let cfg = from_toml("[rtsp]\nallowed_networks = [\"192.168.1.0/24\"]\n");
        assert_eq!(cfg.rtsp.allowed_networks, ["192.168.1.0/24"]);
    }

    #[test]
    fn webrtc_media_uses_udp_8556_and_the_lan_address_unless_set() {
        assert_eq!(from_toml("").webrtc.max_sessions, 32);
        let cfg = from_toml("[webrtc]\nmax_sessions = 4\n");
        assert_eq!(cfg.webrtc.max_sessions, 4);
        assert_eq!(cfg.webrtc.udp_bind, "0.0.0.0:8556");
        assert_eq!(cfg.webrtc.announce_ip, None);

        let cfg =
            from_toml("[webrtc]\nudp_bind = \"10.0.0.2:9000\"\nannounce_ip = \"203.0.113.7\"\n");
        assert_eq!(cfg.webrtc.udp_bind, "10.0.0.2:9000");
        assert_eq!(cfg.webrtc.announce_ip.as_deref(), Some("203.0.113.7"));
    }

    #[test]
    fn announce_ip_takes_a_comma_separated_list() {
        let cfg = from_toml("[webrtc]\nannounce_ip = \"192.168.1.5, 10.0.0.2,fd00::5\"\n");
        let ips: Vec<String> = cfg
            .webrtc
            .announce_ips()
            .unwrap()
            .iter()
            .map(|ip| ip.to_string())
            .collect();
        assert_eq!(ips, ["192.168.1.5", "10.0.0.2", "fd00::5"]);
        assert!(WebRtcConfig::default().announce_ips().unwrap().is_empty());
        let bad = from_toml("[webrtc]\nannounce_ip = \"192.168.1.5,lan\"\n");
        assert!(bad.webrtc.announce_ips().is_err());
    }

    #[test]
    fn be_id_is_read_from_the_coordinator_section() {
        let be_id = uuid::Uuid::new_v4();
        let cfg = from_toml(&format!("[coordinator]\nbe_id = \"{be_id}\"\n"));
        assert_eq!(cfg.coordinator.be_id, Some(be_id));
    }

    #[test]
    fn a_gateway_section_does_not_set_be_id() {
        let cfg = from_toml(&format!(
            "[gateway]\nbe_id = \"{}\"\n",
            uuid::Uuid::new_v4()
        ));
        assert_eq!(cfg.coordinator.be_id, None);
    }

    #[test]
    fn control_addr_is_read_from_the_coordinator_section_and_defaults_to_empty() {
        assert_eq!(from_toml("").coordinator.control_addr, "");
        let cfg = from_toml("[coordinator]\ncontrol_addr = \"c.example:4433\"\n");
        assert_eq!(cfg.coordinator.control_addr, "c.example:4433");
    }

    #[test]
    fn outbound_proxy_url_defaults_to_empty_and_debug_hides_its_password() {
        assert_eq!(from_toml("").network.outbound_proxy_url, "");

        let cfg = from_toml(
            "[network]\noutbound_proxy_url = \"http://alice:s3cret@proxy.example:3128\"\n",
        );
        assert_eq!(
            cfg.network.outbound_proxy_url,
            "http://alice:s3cret@proxy.example:3128"
        );
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("s3cret"), "{debug}");
        assert!(debug.contains("proxy.example"), "{debug}");
    }
}

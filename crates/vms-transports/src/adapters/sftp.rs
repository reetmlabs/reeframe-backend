use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use minijinja::Environment;
use russh::keys::{HashAlg, PrivateKeyWithHashAlg, PublicKeyOrCertificate};
use russh_sftp::client::SftpSession;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::sync::mpsc::UnboundedSender;
use uuid::Uuid;
use vms_core::{
    action::TransportConfig,
    node::{NodeInput, NodeOutput, TransferProgress},
    pipeline::NodeId,
};
use vms_db::entities::destination;

/// The destination config key holding the server's pinned host key, as
/// `SHA256:<base64>` like `ssh-keygen -l` prints it.
pub const HOST_KEY_FIELD: &str = "host_key_sha256";

const CHUNK_SIZE: usize = 256 * 1024;

/// Read the remote directory from an SFTP destination config. Accepts
/// "path" as an alias for "remote_path" since at least one client submits
/// it under that name.
fn resolve_remote_path(cfg: &serde_json::Value) -> Option<String> {
    cfg.get("remote_path")
        .or_else(|| cfg.get("path"))
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

// -- Adapter --

/// Upload the upstream artifact (or text) to a remote host via SFTP.
///
/// Destination config (stored in `dest.config`, credentials already decrypted):
/// ```json
/// {
///   "host":                  "sftp.example.com",
///   "port":                  22,
///   "username":              "reeframe",
///   "password":              "s3cr3t",
///   "private_key":           "-----BEGIN OPENSSH PRIVATE KEY-----\n...",
///   "private_key_passphrase": "",
///   "remote_path":           "/var/exports/reeframe",
///   "host_key_sha256":       "SHA256:..."
/// }
/// ```
///
/// Either `password` or `private_key` must be present. A server whose host key
/// does not match `host_key_sha256` is refused before any credential is sent.
/// Without a pin, a successful upload reports the server's key in the output
/// metadata under `host_key_sha256` so the caller can pin it. Files are
/// streamed in 256 KB chunks, with progress after each.
pub async fn deliver(
    node_id: NodeId,
    dest: &destination::Model,
    transport_cfg: Option<&TransportConfig>,
    input: &NodeInput,
    progress_tx: Option<&UnboundedSender<TransferProgress>>,
) -> NodeOutput {
    // -- Resolve required config fields --
    let cfg = &dest.config;

    let host = match cfg.get("host").and_then(|v| v.as_str()) {
        Some(h) => h.to_string(),
        None => {
            return NodeOutput::failure(
                node_id,
                "sftp transport: destination config missing \"host\"",
            )
        }
    };
    let port = cfg.get("port").and_then(|v| v.as_u64()).unwrap_or(22) as u16;
    let username = match cfg.get("username").and_then(|v| v.as_str()) {
        Some(u) => u.to_string(),
        None => {
            return NodeOutput::failure(
                node_id,
                "sftp transport: destination config missing \"username\"",
            )
        }
    };
    let password = cfg
        .get("password")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let private_key = cfg
        .get("private_key")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let key_passphrase = cfg
        .get("private_key_passphrase")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let remote_base = match resolve_remote_path(cfg) {
        Some(p) => p,
        None => {
            return NodeOutput::failure(
                node_id,
                "sftp transport: destination config missing \"remote_path\"",
            )
        }
    };

    if password.is_none() && private_key.is_none() {
        return NodeOutput::failure(
            node_id,
            "sftp transport: destination config must have \"password\" or \"private_key\"",
        );
    }

    // -- Template context --
    let ctx = &input.trigger_ctx;
    let artifact = input.first_artifact();

    let artifact_name = artifact
        .and_then(|p| p.file_name())
        .and_then(|n| n.to_str())
        .unwrap_or("artifact");
    let artifact_stem = artifact
        .and_then(|p| p.file_stem())
        .and_then(|n| n.to_str())
        .unwrap_or("artifact");
    let artifact_ext = artifact
        .and_then(|p| p.extension())
        .and_then(|n| n.to_str())
        .unwrap_or("");

    let tpl_ctx = minijinja::context! {
        camera_id     => ctx.camera_id.map(|id| id.to_string()).unwrap_or_default(),
        camera_name   => ctx.camera_name.as_deref().unwrap_or(""),
        fired_at      => ctx.fired_at.to_rfc3339(),
        trigger_type  => format!("{:?}", ctx.trigger_type),
        run_id        => ctx.run_id.map(|id| id.to_string()).unwrap_or_default(),
        artifact_name => artifact_name,
        artifact_stem => artifact_stem,
        artifact_ext  => artifact_ext,
    };

    let env = Environment::new();

    // -- Render subdir --
    let subdir = match transport_cfg.and_then(|c| c.path_template.as_deref()) {
        Some(tpl) => match env.render_str(tpl, &tpl_ctx) {
            Ok(s) => s,
            Err(e) => {
                return NodeOutput::failure(
                    node_id,
                    format!("sftp transport: path_template render failed: {e}"),
                )
            }
        },
        None => String::new(),
    };

    // -- Render filename --
    let filename = match transport_cfg.and_then(|c| c.filename_template.as_deref()) {
        Some(tpl) => match env.render_str(tpl, &tpl_ctx) {
            Ok(s) => s,
            Err(e) => {
                return NodeOutput::failure(
                    node_id,
                    format!("sftp transport: filename_template render failed: {e}"),
                )
            }
        },
        None => artifact_name.to_string(),
    };

    // -- Build remote paths --
    let mut remote_dir = PathBuf::from(&remote_base);
    if !subdir.is_empty() {
        remote_dir.push(&subdir);
    }
    let remote_file = remote_dir.join(&filename);

    // -- Resolve payload --
    //
    // For artifact files we pass the source path and read it in chunks while
    // uploading (no pre-loading into memory).
    // For text we pass the bytes directly, since text payloads are small.
    let payload = if let Some(src) = artifact {
        // Get file size for progress reporting without reading the file.
        let total_bytes = tokio::fs::metadata(src).await.map(|m| m.len()).ok();
        SftpPayload::File {
            path: src.clone(),
            total_bytes,
        }
    } else if let Some(text) = input.first_text() {
        let content = match transport_cfg.and_then(|c| c.message_template.as_deref()) {
            Some(tpl) => match env.render_str(tpl, &tpl_ctx) {
                Ok(s) => s,
                Err(e) => {
                    return NodeOutput::failure(
                        node_id,
                        format!("sftp transport: message_template render failed: {e}"),
                    )
                }
            },
            None => text.to_string(),
        };
        SftpPayload::Text(content.into_bytes())
    } else {
        return NodeOutput::failure(
            node_id,
            "sftp transport: no artifact or text in parent outputs",
        );
    };

    let pinned = cfg
        .get(HOST_KEY_FIELD)
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let login = Login {
        username,
        password,
        private_key,
        key_passphrase,
    };
    let result = upload(
        (&host, port),
        pinned.as_deref(),
        &login,
        &remote_dir,
        &remote_file,
        payload,
        node_id,
        ctx.run_id,
        progress_tx,
    )
    .await;

    match result {
        Ok((remote_path, host_key)) => {
            tracing::info!(
                node_id = %node_id,
                dest_id = %dest.id,
                host    = %host,
                path    = %remote_path,
                "SFTP transport: artifact uploaded"
            );
            let sftp_url = format!("sftp://{host}{remote_path}");
            let mut metadata =
                serde_json::json!({ "sftp_url": sftp_url, "remote_path": remote_path });
            if pinned.is_none() {
                metadata[HOST_KEY_FIELD] = host_key.into();
            }
            NodeOutput::success(node_id).with_metadata(metadata)
        }
        Err(e) => NodeOutput::failure(node_id, format!("sftp transport: {e}")),
    }
}

// -- Payload enum --

enum SftpPayload {
    File {
        path: PathBuf,
        total_bytes: Option<u64>,
    },
    Text(Vec<u8>),
}

// -- Upload --

struct Login {
    username: String,
    password: Option<String>,
    private_key: Option<String>,
    key_passphrase: String,
}

/// The SHA-256 fingerprint of a server's host key, `SHA256:<base64>`. A
/// certificate is identified by the key it certifies.
fn host_key_fingerprint(key: &PublicKeyOrCertificate) -> String {
    match key {
        PublicKeyOrCertificate::PublicKey { key, .. } => key.fingerprint(HashAlg::Sha256),
        PublicKeyOrCertificate::Certificate(cert) => cert.public_key().fingerprint(HashAlg::Sha256),
    }
    .to_string()
}

/// Accepts the server only when its key matches `pinned`, or any key without
/// a pin, and remembers the key it saw.
struct HostKeyCheck {
    pinned: Option<String>,
    seen: Arc<Mutex<Option<String>>>,
}

impl russh::client::Handler for HostKeyCheck {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        server_public_key: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        let fingerprint = host_key_fingerprint(server_public_key);
        let ok = self.pinned.as_ref().is_none_or(|p| *p == fingerprint);
        *self.seen.lock().unwrap() = Some(fingerprint);
        Ok(ok)
    }
}

/// Connects, checks the host key, logs in and writes the payload. Returns the
/// remote path and the server's host key fingerprint.
#[allow(clippy::too_many_arguments)]
async fn upload(
    addr: (&str, u16),
    pinned: Option<&str>,
    login: &Login,
    remote_dir: &Path,
    remote_file: &Path,
    payload: SftpPayload,
    node_id: NodeId,
    run_id: Option<Uuid>,
    progress_tx: Option<&UnboundedSender<TransferProgress>>,
) -> Result<(String, String), String> {
    let seen = Arc::new(Mutex::new(None));
    let check = HostKeyCheck {
        pinned: pinned.map(str::to_string),
        seen: seen.clone(),
    };
    let mut config = russh::client::Config::default();
    config.inactivity_timeout = Some(std::time::Duration::from_secs(60));
    let config = Arc::new(config);
    let addrs = vms_core::outbound::policy().resolve(addr.0, addr.1).await?;
    let connected = russh::client::connect(config, addrs.as_slice(), check).await;
    let host_key = seen.lock().unwrap().clone().unwrap_or_default();
    let mut session = match connected {
        Ok(session) => session,
        Err(russh::Error::UnknownKey) => {
            return Err(format!(
                "the server's host key {host_key} does not match the pinned {}; \
                 if the server's key really changed, update host_key_sha256",
                pinned.unwrap_or_default()
            ))
        }
        Err(e) => return Err(format!("connect {}:{}: {e}", addr.0, addr.1)),
    };

    // -- Authenticate --
    let auth = if let Some(pem) = &login.private_key {
        let passphrase = Some(login.key_passphrase.as_str()).filter(|p| !p.is_empty());
        let key = russh::keys::decode_secret_key(pem, passphrase)
            .map_err(|e| format!("private key: {e}"))?;
        let hash = session
            .best_supported_rsa_hash()
            .await
            .map_err(|e| format!("pubkey auth: {e}"))?
            .flatten();
        session
            .authenticate_publickey(
                &login.username,
                PrivateKeyWithHashAlg::new(Arc::new(key), hash),
            )
            .await
            .map_err(|e| format!("pubkey auth: {e}"))?
    } else {
        let password = login.password.clone().unwrap_or_default();
        session
            .authenticate_password(&login.username, password)
            .await
            .map_err(|e| format!("password auth: {e}"))?
    };
    if !auth.success() {
        return Err("authentication failed".into());
    }

    // -- Open SFTP subsystem --
    let channel = session
        .channel_open_session()
        .await
        .map_err(|e| format!("open session channel: {e}"))?;
    channel
        .request_subsystem(true, "sftp")
        .await
        .map_err(|e| format!("open sftp subsystem: {e}"))?;
    let sftp = SftpSession::new(channel.into_stream())
        .await
        .map_err(|e| format!("open sftp subsystem: {e}"))?;

    mkdir_all(&sftp, remote_dir).await?;

    // -- Write in chunks --
    let remote_name = remote_file.to_string_lossy().into_owned();
    let mut remote = sftp
        .create(remote_name.clone())
        .await
        .map_err(|e| format!("create remote file {remote_name}: {e}"))?;

    let report = |bytes_sent, total_bytes| {
        if let Some(tx) = progress_tx {
            let _ = tx.send(TransferProgress {
                node_id,
                run_id,
                bytes_sent,
                total_bytes,
            });
        }
    };
    match payload {
        SftpPayload::File { path, total_bytes } => {
            let mut file = tokio::fs::File::open(&path)
                .await
                .map_err(|e| format!("open local file: {e}"))?;
            let mut buf = vec![0u8; CHUNK_SIZE];
            let mut bytes_sent: u64 = 0;
            loop {
                let n = file
                    .read(&mut buf)
                    .await
                    .map_err(|e| format!("read: {e}"))?;
                if n == 0 {
                    break;
                }
                remote
                    .write_all(&buf[..n])
                    .await
                    .map_err(|e| format!("write: {e}"))?;
                bytes_sent += n as u64;
                report(bytes_sent, total_bytes);
            }
        }
        SftpPayload::Text(bytes) => {
            remote
                .write_all(&bytes)
                .await
                .map_err(|e| format!("write text: {e}"))?;
            let total = bytes.len() as u64;
            report(total, Some(total));
        }
    }
    remote
        .shutdown()
        .await
        .map_err(|e| format!("close remote file: {e}"))?;
    sftp.close().await.ok();
    session
        .disconnect(russh::Disconnect::ByApplication, "", "en")
        .await
        .ok();

    Ok((remote_name, host_key))
}

// -- mkdir -p over SFTP --

async fn mkdir_all(sftp: &SftpSession, path: &Path) -> Result<(), String> {
    let mut current = PathBuf::new();
    for component in path.components() {
        current.push(component);
        let name = current.to_string_lossy().into_owned();
        if sftp.try_exists(name.clone()).await.unwrap_or(false) {
            continue;
        }
        sftp.create_dir(name.clone())
            .await
            .map_err(|e| format!("mkdir {name}: {e}"))?;
    }
    Ok(())
}

#[cfg(test)]
mod resolve_remote_path_tests {
    use super::*;

    #[test]
    fn reads_remote_path() {
        let cfg = serde_json::json!({ "remote_path": "/srv/uploads" });
        assert_eq!(resolve_remote_path(&cfg).as_deref(), Some("/srv/uploads"));
    }

    #[test]
    fn falls_back_to_path() {
        let cfg = serde_json::json!({ "path": "/srv/uploads" });
        assert_eq!(resolve_remote_path(&cfg).as_deref(), Some("/srv/uploads"));
    }

    #[test]
    fn prefers_remote_path_over_path_when_both_are_present() {
        let cfg = serde_json::json!({ "remote_path": "/right", "path": "/wrong" });
        assert_eq!(resolve_remote_path(&cfg).as_deref(), Some("/right"));
    }

    #[test]
    fn returns_none_when_neither_key_is_present() {
        let cfg = serde_json::json!({ "host": "sftp.example.com" });
        assert_eq!(resolve_remote_path(&cfg), None);
    }
}

#[cfg(test)]
mod upload_tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use russh::keys::ssh_key::private::Ed25519Keypair;
    use russh::keys::PrivateKey;
    use russh::server::{Auth, Msg, Session};
    use russh::{Channel, ChannelId};
    use russh_sftp::protocol::{
        Attrs, FileAttributes, Handle, OpenFlags, SftpHandle, Status, StatusCode, Version,
    };

    use super::*;

    /// Files and directories an in-memory SFTP server holds.
    #[derive(Default)]
    struct Disk {
        files: HashMap<String, Vec<u8>>,
        dirs: HashSet<String>,
    }

    struct TestServer {
        port: u16,
        disk: Arc<Mutex<Disk>>,
        logins: Arc<AtomicUsize>,
        fingerprint: String,
    }

    fn host_key(seed: u8) -> PrivateKey {
        PrivateKey::from(Ed25519Keypair::from_seed(&[seed; 32]))
    }

    /// An SSH server on localhost with the host key from `seed`, taking user
    /// `u` with password `pw`.
    async fn serve(seed: u8) -> TestServer {
        let key = host_key(seed);
        let fingerprint = key.public_key().fingerprint(HashAlg::Sha256).to_string();
        let mut config = russh::server::Config::default();
        config.keys = vec![key];
        config.auth_rejection_time = std::time::Duration::from_millis(10);
        let config = Arc::new(config);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let disk = Arc::new(Mutex::new(Disk::default()));
        let logins = Arc::new(AtomicUsize::new(0));
        let (d, l) = (disk.clone(), logins.clone());
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let handler = SshHandler {
                    disk: d.clone(),
                    logins: l.clone(),
                    channels: HashMap::new(),
                };
                let _ = russh::server::run_stream(config.clone(), tcp, handler).await;
            }
        });
        TestServer {
            port,
            disk,
            logins,
            fingerprint,
        }
    }

    struct SshHandler {
        disk: Arc<Mutex<Disk>>,
        logins: Arc<AtomicUsize>,
        channels: HashMap<ChannelId, Channel<Msg>>,
    }

    impl russh::server::Handler for SshHandler {
        type Error = russh::Error;

        async fn auth_password(&mut self, user: &str, password: &str) -> Result<Auth, Self::Error> {
            self.logins.fetch_add(1, Ordering::SeqCst);
            Ok(if user == "u" && password == "pw" {
                Auth::Accept
            } else {
                Auth::reject()
            })
        }

        async fn channel_open_session(
            &mut self,
            channel: Channel<Msg>,
            reply: russh::server::ChannelOpenHandle,
            _session: &mut Session,
        ) -> Result<(), Self::Error> {
            self.channels.insert(channel.id(), channel);
            reply.accept().await;
            Ok(())
        }

        async fn subsystem_request(
            &mut self,
            channel_id: ChannelId,
            name: &str,
            session: &mut Session,
        ) -> Result<(), Self::Error> {
            match self.channels.remove(&channel_id) {
                Some(channel) if name == "sftp" => {
                    session.channel_success(channel_id)?;
                    let sftp = SftpHandler {
                        disk: self.disk.clone(),
                    };
                    russh_sftp::server::run(channel.into_stream(), sftp).await;
                }
                _ => session.channel_failure(channel_id)?,
            }
            Ok(())
        }
    }

    struct SftpHandler {
        disk: Arc<Mutex<Disk>>,
    }

    fn ok(id: u32) -> Status {
        Status {
            id,
            status_code: StatusCode::Ok,
            error_message: String::new(),
            language_tag: "en".into(),
        }
    }

    impl russh_sftp::server::Handler for SftpHandler {
        type Error = StatusCode;

        fn unimplemented(&self) -> Self::Error {
            StatusCode::OpUnsupported
        }

        async fn init(
            &mut self,
            _version: u32,
            _extensions: HashMap<String, String>,
        ) -> Result<Version, Self::Error> {
            Ok(Version::new())
        }

        async fn stat(&mut self, id: u32, path: String) -> Result<Attrs, Self::Error> {
            let disk = self.disk.lock().unwrap();
            if path == "/" || disk.dirs.contains(&path) || disk.files.contains_key(&path) {
                Ok(Attrs {
                    id,
                    attrs: FileAttributes::default(),
                })
            } else {
                Err(StatusCode::NoSuchFile)
            }
        }

        async fn mkdir(
            &mut self,
            id: u32,
            path: String,
            _attrs: FileAttributes,
        ) -> Result<Status, Self::Error> {
            self.disk.lock().unwrap().dirs.insert(path);
            Ok(ok(id))
        }

        async fn open(
            &mut self,
            id: u32,
            filename: String,
            _pflags: OpenFlags,
            _attrs: FileAttributes,
        ) -> Result<Handle, Self::Error> {
            self.disk
                .lock()
                .unwrap()
                .files
                .insert(filename.clone(), Vec::new());
            Ok(Handle {
                id,
                handle: SftpHandle::from(filename),
            })
        }

        async fn write(
            &mut self,
            id: u32,
            handle: SftpHandle,
            offset: u64,
            data: Vec<u8>,
        ) -> Result<Status, Self::Error> {
            let name = String::from_utf8_lossy(handle.as_bytes()).into_owned();
            let mut disk = self.disk.lock().unwrap();
            let file = disk.files.get_mut(&name).ok_or(StatusCode::NoSuchFile)?;
            let end = offset as usize + data.len();
            if file.len() < end {
                file.resize(end, 0);
            }
            file[offset as usize..end].copy_from_slice(&data);
            Ok(ok(id))
        }

        async fn close(&mut self, id: u32, _handle: SftpHandle) -> Result<Status, Self::Error> {
            Ok(ok(id))
        }
    }

    fn login() -> Login {
        Login {
            username: "u".into(),
            password: Some("pw".into()),
            private_key: None,
            key_passphrase: String::new(),
        }
    }

    async fn send(server: &TestServer, pinned: Option<&str>) -> Result<(String, String), String> {
        upload(
            ("127.0.0.1", server.port),
            pinned,
            &login(),
            Path::new("/exports/cam"),
            Path::new("/exports/cam/clip.txt"),
            SftpPayload::Text(b"hello".to_vec()),
            NodeId::new_v4(),
            None,
            None,
        )
        .await
    }

    #[tokio::test]
    async fn an_unpinned_upload_reports_the_host_key_to_pin() {
        let server = serve(1).await;
        let (path, host_key) = send(&server, None).await.unwrap();
        assert_eq!(path, "/exports/cam/clip.txt");
        assert_eq!(host_key, server.fingerprint);
        assert!(host_key.starts_with("SHA256:"), "{host_key}");
        let disk = server.disk.lock().unwrap();
        assert_eq!(disk.files["/exports/cam/clip.txt"], b"hello");
        assert!(disk.dirs.contains("/exports/cam"));
    }

    #[tokio::test]
    async fn a_pinned_key_that_matches_uploads() {
        let server = serve(2).await;
        let pin = server.fingerprint.clone();
        send(&server, Some(&pin)).await.unwrap();
        assert_eq!(
            server.disk.lock().unwrap().files["/exports/cam/clip.txt"],
            b"hello"
        );
    }

    #[tokio::test]
    async fn a_changed_host_key_is_refused_before_any_login() {
        let server = serve(3).await;
        let other = host_key(4)
            .public_key()
            .fingerprint(HashAlg::Sha256)
            .to_string();
        let err = send(&server, Some(&other)).await.unwrap_err();
        assert!(err.contains("does not match"), "{err}");
        assert!(err.contains(&server.fingerprint), "{err}");
        assert_eq!(server.logins.load(Ordering::SeqCst), 0);
        assert!(server.disk.lock().unwrap().files.is_empty());
    }
}

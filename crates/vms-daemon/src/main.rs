mod api_tls;
mod audit_purge;
mod cli;
mod config;
mod control;
mod coordinator;
mod enroll;
mod fd_limit;
mod identity;
mod jwt_secret;
mod private_file;
mod proxy;
mod reconnect;
mod rtsp_tls;
mod setup_token;
mod system_events;
#[cfg(test)]
mod test_ca;
mod tls;

use std::path::Path;
use std::sync::Arc;

use clap::Parser;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_sdk::{logs::SdkLoggerProvider, trace::SdkTracerProvider, Resource};
use salvo::conn::TcpListener;
use salvo::server::Server;
use salvo::Listener;
use sea_orm::Database;
use sea_orm_migration::MigratorTrait;
use tracing_subscriber::{
    filter::ParseError, fmt, layer::SubscriberExt, reload, util::SubscriberInitExt, EnvFilter,
    Layer, Registry,
};
use vms_api::{
    auth::LocalJwtAuthProvider,
    coordinator_auth::{self, CoordinatorJwksAuthProvider},
    routes::build_router,
    state::AppState,
};
use vms_db::{
    ApiKeyRepo, AuditRepo, CameraRepo, ContactListRepo, ContactRepo, Crypto,
    DailyRecordingCoverageRepo, DestinationRepo, EventsRepo, ExportJobRepo, Migrator, PipelineRepo,
    PipelineRunRepo, RecordingRepo, SettingsRepo, SourceRepo, TileLayoutRepo, UserRepo,
};
use vms_engine::{
    CoverageConfig, EventBus, Metrics, PipelineExecutor, PipelineRegistry, RecordingIntentConfig,
    ResourceManager, RetentionConfig, StatMonitor, TransportRepos, TriggerEvaluator,
};
use vms_media::{MediaConfig, MediaManager, RingBufferManager};
use vms_sources::SourceManager;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tls::install_default();
    // A subcommand (`token ...` or `enroll ...`) does one thing and exits. With no subcommand the full daemon starts, which is
    // how systemd and docker invoke the binary.
    if let Some(command) = cli::Cli::parse().command {
        return cli::run(command).await;
    }

    eprintln!(
        "Reeframe VMS daemon v{}, starting",
        env!("CARGO_PKG_VERSION")
    );

    // -- Observability --
    let (_otel_guard, log_filter_handle) = init_tracing();
    match fd_limit::raise() {
        Ok((old, new)) if new != old => tracing::info!(old, new, "Raised the open-file soft limit"),
        Ok((old, _)) if old < fd_limit::WANTED => {
            tracing::warn!(
                limit = old,
                "Open-file limit is low; many cameras and viewers may hit it"
            )
        }
        Ok(_) => {}
        Err(e) => tracing::warn!(error = %e, "Could not raise the open-file soft limit"),
    }

    // -- Config --
    // `mut` because dynamic settings resolution patches in DB-stored
    // overrides once the DB is up, before the auth provider and everything
    // else is built from it.
    let mut cfg = config::load().map_err(|e| {
        tracing::error!(error = %e, "Failed to load configuration");
        anyhow::anyhow!(e)
    })?;

    tracing::info!(
        db  = db_kind(&cfg.database.url),
        dir = %cfg.media.recording_dir.display(),
        api = %cfg.api.bind,
        "Configuration loaded",
    );

    if cfg.encryption_key.is_empty() {
        tracing::error!(
            "VMS_ENCRYPTION_KEY is not set. \
             Generate one with: openssl rand -base64 32"
        );
        return Err(anyhow::anyhow!("missing encryption key"));
    }

    let outbound_policy = vms_core::outbound::OutboundPolicy::new(
        &cfg.network.outbound_allowlist,
        cfg.files.allowed_roots.clone(),
    )
    .map_err(|e| {
        tracing::error!(error = %e, "Invalid [network] outbound_allowlist");
        anyhow::anyhow!(e)
    })?;
    vms_core::outbound::install(outbound_policy);
    config::check_jwks_url(cfg.auth.jwks_url.as_deref()).map_err(|e| {
        tracing::error!("{e}");
        anyhow::anyhow!(e)
    })?;

    let outbound_proxy =
        proxy::OutboundProxy::parse(&cfg.network.outbound_proxy_url).map_err(|e| {
            tracing::error!(error = %e, "Invalid [network] outbound_proxy_url");
            e
        })?;
    if let Some(proxy) = &outbound_proxy {
        tracing::info!(proxy = %proxy, "Outbound connections go through an HTTP proxy");
    }

    // -- Database --
    tracing::info!(db = db_kind(&cfg.database.url), "Connecting to database");

    let db = Database::connect(&cfg.database.url).await.map_err(|e| {
        tracing::error!(error = %e, "Database connection failed");
        anyhow::anyhow!(e)
    })?;

    tracing::info!("Database connected");

    // Older versions stored these in the database, where they beat the config
    // file. A migration below drops them, so name the ones that differed.
    for (key, stored, used) in
        config::stale_startup_settings(&cfg, &SettingsRepo::new(db.clone())).await
    {
        tracing::warn!(
            key,
            %stored,
            %used,
            "Ignoring and removing the value stored for this setting; it is now read only from the config file or environment"
        );
    }

    // -- Migrations --
    let pending = Migrator::get_pending_migrations(&db).await.map_err(|e| {
        tracing::error!(error = %e, "Failed to check pending migrations");
        anyhow::anyhow!(e)
    })?;

    if pending.is_empty() {
        tracing::info!("Database schema is up to date");
    } else {
        tracing::info!(count = pending.len(), "Applying migrations");
        Migrator::up(&db, None).await.map_err(|e| {
            tracing::error!(error = %e, "Migration failed");
            anyhow::anyhow!(e)
        })?;
        tracing::info!(count = pending.len(), "Migrations applied");
    }

    // -- Dynamic settings --
    // Must run before anything below is built from `cfg`. A DB-stored
    // override (from `PATCH /system/settings` or a config-file upload) wins
    // over the file/env value; a key with no override is seeded from it.
    let settings_repo = SettingsRepo::new(db.clone());
    config::resolve_dynamic_settings(&mut cfg, &settings_repo)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "Failed to resolve dynamic settings");
            anyhow::anyhow!(e)
        })?;
    apply_log_level(&log_filter_handle, &cfg.log_level);

    // -- API TLS --
    let api_tls_config = prepare_api_tls(&cfg.api, &cfg.data_dir)?;

    // -- Activity log --
    // Community keeps a plain history in the database; the Pro build swaps
    // the sink and the compliance features.
    let audit_repo = AuditRepo::new(db.clone());
    let audit_sink: Arc<dyn vms_core::AuditSink> = Arc::new(audit_repo.clone());
    let audit_compliance: Arc<dyn vms_core::audit::AuditCompliance> =
        Arc::new(vms_core::audit::CommunityAudit);
    let max_audit_days = audit_compliance.max_retention_days();
    if !(1..=max_audit_days).contains(&cfg.audit.retention_days) {
        let capped = cfg.audit.retention_days.clamp(1, max_audit_days);
        tracing::warn!(
            configured = cfg.audit.retention_days,
            used = capped,
            "audit.retention_days is outside 1 to {max_audit_days} days; longer needs Reeframe Pro"
        );
        cfg.audit.retention_days = capped;
        settings_repo
            .upsert("audit.retention_days", capped.into(), false)
            .await?;
    }
    audit_purge::start(
        audit_repo.clone(),
        settings_repo.clone(),
        audit_compliance.clone(),
    );

    tracing::info!(
        audit_retention_days = cfg.audit.retention_days,
        retention_days = cfg.recordings.retention_days,
        retention_disk_threshold_percent = cfg.recordings.retention_disk_threshold_percent,
        "Dynamic settings resolved",
    );

    // -- Auth config --
    if cfg.auth.mode != "local" && cfg.auth.mode != "oidc" {
        tracing::error!(
            mode = %cfg.auth.mode,
            "Unsupported [auth] mode, must be 'local' or 'oidc'"
        );
        return Err(anyhow::anyhow!("unsupported auth mode: {}", cfg.auth.mode));
    }
    let jwt_secret_file = cfg.data_dir.join(jwt_secret::FILE);
    let jwt_secret_configured = !cfg.auth.jwt_secret.is_empty();
    let jwt_secret = jwt_secret::resolve(&cfg.auth.jwt_secret, &jwt_secret_file, &settings_repo)
        .await
        .inspect_err(|e| tracing::error!(error = %e, "Cannot load the JWT secret"))?;
    let auth_provider = LocalJwtAuthProvider::new(
        jwt_secret,
        cfg.auth.access_token_ttl_secs,
        cfg.auth.refresh_token_ttl_secs,
    );
    tracing::info!("Auth provider ready (local JWT)");

    // -- Site identity --
    let identity = identity::load(Path::new(&cfg.identity.path)).map_err(|e| {
        tracing::error!(error = %e, "Cannot load the site identity");
        e
    })?;
    let be_id = identity::resolve_be_id(identity.as_ref().map(|i| i.be_id), cfg.coordinator.be_id)
        .map_err(|e| {
            tracing::error!(error = %e, "Conflicting site IDs");
            anyhow::anyhow!(e)
        })?;
    let coordinator_roots = coordinator::trusted_roots(&cfg.coordinator.ca_file).map_err(|e| {
        tracing::error!(error = format!("{e:#}"), "Invalid [coordinator] ca_file");
        e
    })?;
    let control_client = match &identity {
        Some(identity) => Some(build_control_client(
            identity,
            &cfg.coordinator.control_addr,
            outbound_proxy,
            coordinator_roots.clone(),
        )?),
        None => {
            tracing::info!("Not enrolled with a Coordinator, the control channel stays off");
            None
        }
    };

    // Users whose access the Coordinator revoked. Every verifier of
    // Coordinator-issued tokens checks it; the control channel fills it.
    let revocations = Arc::new(coordinator_auth::AccessRevocations::new(
        reeframe_protocol::ACCESS_REVOCATION_TTL,
    ));

    // Local auth stays active in every `mode`. Trusting Coordinator tokens
    // is added on top, and the BE works without any `jwks_url`.
    let coordinator_auth_provider = if cfg.auth.mode == "oidc" {
        let jwks_url = cfg.auth.jwks_url.clone().ok_or_else(|| {
            tracing::error!("[auth] mode = \"oidc\" requires [auth] jwks_url to be set");
            anyhow::anyhow!("missing jwks_url for oidc auth mode")
        })?;
        let be_id = be_id.ok_or_else(|| {
            tracing::error!(
                "[auth] mode = \"oidc\" requires a site ID, the expected `aud` for every \
                 Coordinator-issued token this BE accepts. Run `vms-daemon enroll` or set \
                 [coordinator] be_id"
            );
            anyhow::anyhow!("missing site ID for oidc auth mode")
        })?;
        let client =
            coordinator::http_client(coordinator_roots.clone(), coordinator::JWKS_TIMEOUT)?;
        let provider = Arc::new(
            CoordinatorJwksAuthProvider::new(
                jwks_url.clone(),
                client,
                std::time::Duration::from_secs(cfg.auth.jwks_refresh_interval_secs),
                be_id,
            )
            .with_revocations(revocations.clone()),
        );
        // The Coordinator may start after this server, so its keys load in
        // the background instead of holding up startup.
        tokio::spawn({
            let provider = provider.clone();
            async move { provider.load_with_retry().await }
        });
        tracing::info!(jwks_url = %jwks_url, "Coordinator tokens accepted once its JWKS loads");
        Some(provider)
    } else {
        None
    };

    // -- Crypto --
    let crypto = load_crypto(&cfg)?;
    tracing::info!(key_id = crypto.key_id(), "Encryption key loaded");
    let restream_credentials = restream_credentials(&settings_repo, &crypto).await?;

    // -- Repositories --
    let encryption_key = crypto.file_key();
    let camera_repo = CameraRepo::new(db.clone(), crypto.clone());
    let source_repo = SourceRepo::new(db.clone(), crypto.clone());
    let dest_repo = DestinationRepo::new(db.clone(), crypto);
    let contact_repo = ContactRepo::new(db.clone());
    let contact_list_repo = ContactListRepo::new(db.clone());
    let pipeline_repo = PipelineRepo::new(db.clone());
    let pipeline_run_repo = PipelineRunRepo::new(db.clone());
    let recording_repo = RecordingRepo::new(db.clone());
    let daily_coverage_repo = DailyRecordingCoverageRepo::new(db.clone());
    let export_job_repo = ExportJobRepo::new(db.clone());
    let user_repo = UserRepo::new(db.clone());
    let user_count = user_repo.count().await?;
    let setup_token = Arc::new(setup_token::prepare(
        &cfg.data_dir.join(setup_token::FILE),
        user_count,
    )?);
    let rtsps_default = rtsp_tls::install_default_is_rtsps(&settings_repo, user_count).await?;
    let restream_tls = rtsp_tls::restream_tls(&cfg, &cfg.data_dir, rtsps_default)?;
    let api_key_repo = ApiKeyRepo::new(db.clone());
    let tile_layout_repo = TileLayoutRepo::new(db.clone());
    let events_repo = EventsRepo::new(db.clone());
    tracing::info!("Repository layer ready");

    // -- Media Manager --
    // `media_event_tx` is created up front because `vms-media` (motion,
    // scene-change and tamper detection) and `vms-sources` adapters both
    // publish onto it. The bridge task below forwards each event onto the
    // Event Bus by the ID it carries, so neither crate depends on
    // vms-engine. `chunk_event_tx` carries recording-chunk lifecycle events;
    // `vms-media` has no DB access, so a consumer task turns them into
    // `RecordingRepo` calls.
    let restream_networks = Arc::new(
        vms_core::net::Networks::parse(&cfg.rtsp.allowed_networks).map_err(|e| {
            tracing::error!(error = %e, "Invalid rtsp.allowed_networks");
            anyhow::anyhow!("rtsp.allowed_networks: {e}")
        })?,
    );
    let trusted_proxies = Arc::new(
        vms_core::net::TrustedProxies::parse(&cfg.api.trusted_proxies).map_err(|e| {
            tracing::error!(error = %e, "Invalid api.trusted_proxies");
            anyhow::anyhow!(e)
        })?,
    );
    tracing::info!(bind = %cfg.rtsp.bind, "Starting RTSP restream server");
    if cfg.rtsp.allow_digest_rfc2069 {
        tracing::warn!(
            "rtsp.allow_digest_rfc2069 is on: restream viewers whose Digest login sends no qop \
             (RFC 2069) are taken, and their requests can be replayed"
        );
    }
    let (media_event_tx, mut media_event_rx) = tokio::sync::mpsc::unbounded_channel();
    let (chunk_event_tx, mut chunk_event_rx) = tokio::sync::mpsc::unbounded_channel();
    let (pipeline_live_tx, mut pipeline_live_rx) = tokio::sync::mpsc::unbounded_channel();
    openh264(&cfg.media.openh264_path);
    let media_manager = Arc::new(
        MediaManager::new(
            MediaConfig {
                recording_dir: cfg.media.recording_dir.clone(),
                chunk_duration_secs: cfg.media.chunk_duration_secs,
                rtsp_bind: cfg.rtsp.bind.clone(),
                rtsp_public_host: cfg.rtsp.public_host.clone(),
                rtsp_public_port: cfg.rtsp.public_port,
                thumbnail_interval_secs: cfg.media.thumbnail_interval_secs,
                reeflow_worker_threads: cfg.media.reeflow_worker_threads,
                restream_credentials: Some(restream_credentials),
                trusted_proxies: trusted_proxies.clone(),
                restream_networks,
                restream_digest_rfc2069: cfg.rtsp.allow_digest_rfc2069,
                restream_tls,
                ..Default::default()
            },
            media_event_tx.clone(),
            chunk_event_tx,
            pipeline_live_tx,
        )
        .map_err(|e| {
            tracing::error!(error = %e, "Failed to initialise media manager");
            anyhow::anyhow!(e)
        })?,
    );
    tracing::info!("Media manager and RTSP restream server ready");

    // -- WebRTC sessions --
    // reeflow's WebRTC server always runs, for `/live/sessions` on the API.
    // With a Coordinator, its sessions' signaling also comes over the
    // control channel.
    let session_roles = Arc::new(vms_media::SessionRoles::default());
    let live = live_sessions(
        &media_manager,
        &cfg.webrtc,
        audit_sink.clone(),
        session_roles.clone(),
    )
    .await?;
    tracing::info!(
        max_sessions = cfg.webrtc.max_sessions,
        "WebRTC sessions enabled"
    );
    // On the Coordinator's `access_revoked`, the user's older site tokens are
    // refused and the sessions opened with them close.
    let on_access_revoked: control::OnAccessRevoked = {
        let (revocations, live, roles) = (revocations.clone(), live.clone(), session_roles.clone());
        Arc::new(move |user, revoked_at| {
            revocations.revoke(user, revoked_at);
            let (live, roles) = (live.clone(), roles.clone());
            tokio::spawn(async move {
                vms_webrtc::close_revoked_sessions(&live, &roles, user, revoked_at).await;
            });
        })
    };
    let webrtc_shutdown = tokio_util::sync::CancellationToken::new();
    let (control_client, webrtc_task) = match (control_client, &identity) {
        (Some(client), Some(identity)) => {
            let verifier: Arc<dyn vms_core::AuthProvider> = match &coordinator_auth_provider {
                Some(provider) => provider.clone(),
                None => site_token_verifier(
                    identity,
                    &cfg.auth,
                    coordinator_roots,
                    revocations.clone(),
                )?,
            };
            let (to_sessions, inbound) = tokio::sync::mpsc::unbounded_channel();
            let (outbound, from_sessions) = tokio::sync::mpsc::unbounded_channel();
            let manager = vms_webrtc::SessionManager::new(
                verifier,
                outbound,
                live.clone(),
                session_roles.clone(),
            );
            let task = tokio::spawn(manager.run(inbound, webrtc_shutdown.clone()));
            let client = client
                .with_sessions(control::SessionLink {
                    to_sessions,
                    from_sessions,
                })
                .on_access_revoked(on_access_revoked);
            (Some(client), Some(task))
        }
        (client, _) => {
            // Nobody reports ended sessions to a Coordinator; drain them.
            if let Some(mut ended) = live.ended() {
                tokio::spawn(async move {
                    while let Some((session_id, reason)) = ended.recv().await {
                        tracing::info!(session_id, reason, "WebRTC session ended");
                    }
                });
            }
            (client.map(|c| c.on_access_revoked(on_access_revoked)), None)
        }
    };

    // -- Recording-chunk indexing bridge --
    // Turns each `RecordingChunkEvent` into a `recordings` row: insert on
    // open, fill in end_time and size_bytes on close. The playback catalog
    // follows the same events.
    {
        let recording_repo = recording_repo.clone();
        let catalog = media_manager.playback_catalog();
        tokio::spawn(async move {
            use vms_core::RecordingChunkEvent;

            while let Some(event) = chunk_event_rx.recv().await {
                match event {
                    RecordingChunkEvent::Opened {
                        camera_id,
                        file_path,
                        chunk_index,
                        start_time,
                        codec,
                    } => {
                        catalog.insert(camera_id, &file_path, start_time.into());
                        if let Err(e) = recording_repo
                            .open_chunk(vms_db::OpenChunk {
                                camera_id,
                                file_path,
                                chunk_index,
                                start_time: start_time.fixed_offset(),
                                codec,
                            })
                            .await
                        {
                            tracing::error!(camera_id = %camera_id, error = %e, "Failed to record chunk open");
                        }
                    }
                    RecordingChunkEvent::Closed {
                        camera_id,
                        file_path,
                        end_time,
                        size_bytes,
                    } => {
                        if let Err(e) = recording_repo
                            .close_chunk_by_path(
                                camera_id,
                                &file_path,
                                end_time.fixed_offset(),
                                size_bytes,
                            )
                            .await
                        {
                            tracing::error!(camera_id = %camera_id, error = %e, "Failed to record chunk close");
                        }
                    }
                    RecordingChunkEvent::Discarded {
                        camera_id,
                        file_path,
                    } => {
                        catalog.remove(camera_id, &file_path);
                        if let Err(e) = recording_repo
                            .discard_open_chunk(camera_id, &file_path)
                            .await
                        {
                            tracing::error!(camera_id = %camera_id, error = %e, "Failed to discard empty chunk row");
                        }
                    }
                }
            }
        });
    }

    // -- Recording-intent reconciliation bridge --
    // Fires each time a camera's pipeline comes up or reconnects
    // (`MediaManager::pipeline_live_tx`) and resumes recording if
    // `desired_recording` is set, without waiting for the periodic sweep.
    {
        let camera_repo = camera_repo.clone();
        let media_manager = media_manager.clone();
        tokio::spawn(async move {
            while let Some(camera_id) = pipeline_live_rx.recv().await {
                vms_engine::reconcile_recording_intent(&camera_repo, &media_manager, camera_id)
                    .await;
            }
        });
    }

    // -- Camera certificates --
    // rtsps:// cameras that didn't answer when saved are pinned on their
    // first successful handshake.
    tokio::spawn(vms_engine::camera_tls::run(
        camera_repo.clone(),
        media_manager.clone(),
        std::time::Duration::from_secs(60),
    ));

    // -- Stream facts --
    // Stores each stream's codec and size as it opens, so the API has them
    // while the camera is offline and after a restart.
    if let Some(mut facts_rx) = media_manager.take_stream_facts() {
        let camera_repo = camera_repo.clone();
        tokio::spawn(async move {
            while let Some(f) = facts_rx.recv().await {
                let kind = match f.quality {
                    vms_media::StreamQuality::Main => vms_db::repos::camera::StreamKind::Main,
                    vms_media::StreamQuality::Sub => vms_db::repos::camera::StreamKind::Sub,
                };
                if let Err(e) = camera_repo
                    .set_stream_facts(f.camera_id, kind, &f.codec, f.width, f.height)
                    .await
                {
                    tracing::warn!(camera_id = %f.camera_id, error = %e, "Failed to store the stream's codec and size");
                }
            }
        });
    }

    // -- Ring Buffer Manager --
    let ring_buffer_manager = RingBufferManager::new(media_manager.clone());
    tracing::info!("Ring buffer manager ready");

    // -- Metrics --
    let metrics = Metrics::new();

    // -- Event Bus --
    let event_bus = EventBus::new_with_metrics(vms_engine::DEFAULT_CAPACITY, metrics.clone());
    tracing::info!(capacity = vms_engine::DEFAULT_CAPACITY, "Event bus ready");

    // -- Source Manager --
    // Camera-scoped events are persisted into the `events` table here, at
    // the same tap point as the topic bridge, because `TopicKey::Camera`
    // has no wildcard and a separate subscriber couldn't see every camera.
    let source_manager = SourceManager::new(media_event_tx);
    let bridge_event_bus = event_bus.clone();
    let bridge_events_repo = events_repo.clone();
    let bridge_media = media_manager.clone();
    tokio::spawn(async move {
        while let Some(event) = media_event_rx.recv().await {
            let topic = if let Some(source_id) = event.source_id {
                vms_core::TopicKey::Source(source_id)
            } else if let Some(camera_id) = event.camera_id {
                match bridge_events_repo
                    .record(vms_db::repos::event::CreateEvent {
                        camera_id,
                        event_type: event.event_type.clone(),
                        payload: event.payload.clone(),
                        occurred_at: event.occurred_at.fixed_offset(),
                    })
                    .await
                {
                    // The picture is taken off this loop, so events keep flowing
                    // while it waits for a keyframe.
                    Ok(row) => {
                        let media = bridge_media.clone();
                        tokio::spawn(async move {
                            if let Err(e) = media.save_event_snapshot(camera_id, row.id).await {
                                tracing::debug!(camera_id = %camera_id, error = %e, "No picture for the event");
                            }
                        });
                    }
                    Err(e) => {
                        tracing::error!(camera_id = %camera_id, error = %e, "Failed to record event history")
                    }
                }
                vms_core::TopicKey::Camera(camera_id)
            } else {
                continue;
            };
            bridge_event_bus.publish(&topic, event);
        }
    });
    tracing::info!("Source manager ready");

    // -- Pipeline Registry --
    let pipeline_registry = PipelineRegistry::new(pipeline_repo.clone());
    pipeline_registry.load().await.map_err(|e| {
        tracing::error!(error = %e, "Failed to load pipeline registry");
        anyhow::anyhow!(e)
    })?;

    // Loaded before anything can start a camera, so no pipeline comes up
    // with motion detection its camera has turned off.
    for cam in camera_repo.list().await.unwrap_or_default() {
        media_manager
            .set_motion_detection_mode(
                cam.id,
                vms_api::routes::media_motion_mode(cam.motion_detection_mode),
            )
            .await;
        media_manager
            .set_motion_detection_enabled(cam.id, cam.motion_detection_enabled)
            .await;
        media_manager
            .set_thumbnails_enabled(cam.id, cam.thumbnails_enabled)
            .await;
    }

    // -- Resource Manager --
    let resource_manager = ResourceManager::new(
        media_manager.clone(),
        camera_repo.clone(),
        ring_buffer_manager.clone(),
        source_repo.clone(),
        source_manager,
    );
    resource_manager
        .recover(&pipeline_registry)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "Failed to recover resource manager");
            anyhow::anyhow!(e)
        })?;
    tracing::info!("Resource manager ready");

    // -- Auto-start restreams for cameras that have a cached codec --
    // Only for cameras `resource_manager.recover()` already started; each
    // start runs in its own task, since it waits for that camera's video.
    {
        let all_cameras = camera_repo.list().await.unwrap_or_default();
        let cached: Vec<_> = all_cameras
            .into_iter()
            .filter(|c| c.enabled && c.codec.as_deref().is_some_and(|c| !c.is_empty()))
            .collect();

        if !cached.is_empty() {
            tracing::info!(
                count = cached.len(),
                "Auto-starting restreams for cameras with cached codec"
            );
            for cam in cached {
                let id = cam.id;
                let codec = cam.codec.unwrap();

                if !media_manager.is_running(id) {
                    tracing::debug!(
                        camera_id = %id,
                        "Skipping restream auto-start, camera pipeline is not running"
                    );
                    continue;
                }

                // The pipeline is already running, so `start_restream` won't
                // use these URLs. They are still built properly in case
                // that guard ever changes.
                let Some((decrypted, password)) =
                    camera_repo.get_decrypted(id).await.unwrap_or(None)
                else {
                    continue;
                };
                let rtsp_url = build_rtsp_url(
                    &decrypted.rtsp_url,
                    decrypted.username.as_deref(),
                    password.as_deref(),
                );
                let sub_rtsp_url = decrypted.sub_rtsp_url.as_deref().map(|sub| {
                    build_rtsp_url(sub, decrypted.username.as_deref(), password.as_deref())
                });

                // Start only the stream live view will request, so a camera
                // viewed through its sub stream doesn't hold its main restream.
                let quality = vms_api::routes::live_view_quality(&decrypted, None);
                // Each start waits for its camera's video, so one slow
                // camera doesn't hold up the others or the startup.
                let media_manager = media_manager.clone();
                tokio::spawn(async move {
                    match media_manager
                        .start_restream(id, quality, &rtsp_url, sub_rtsp_url.as_deref())
                        .await
                    {
                        Ok(_) => {
                            tracing::info!(camera_id = %id, codec, ?quality, "Live view restream auto-started")
                        }
                        Err(e) => tracing::warn!(
                            camera_id = %id,
                            error = %e,
                            ?quality,
                            "Failed to auto-start live view restream",
                        ),
                    }
                });
            }
        }
    }

    // -- Reconcile orphaned recording chunks from a previous process lifetime --
    // Must run before the resume loop below opens new chunks, so every
    // `end_time IS NULL` row found here is a leftover from a previous run.
    vms_engine::reconcile_orphaned_chunks(&recording_repo, &cfg.media.recording_dir).await;
    load_playback_catalog(&media_manager, &camera_repo, &recording_repo).await;

    // -- Resume recordings the operator started manually --
    // Kept out of `resource_manager.recover()`, which only covers cameras
    // referenced by an enabled automation pipeline. A camera recording
    // because an operator clicked "start" has no such reference, so it
    // needs its own pass over `desired_recording`.
    vms_engine::live_offer::sync_all(&camera_repo, &media_manager).await;
    {
        let wanted: Vec<_> = camera_repo
            .list()
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|c| c.enabled && c.desired_recording)
            .collect();

        if !wanted.is_empty() {
            tracing::info!(
                count = wanted.len(),
                "Resuming manually-started recordings from persisted intent"
            );
            for cam in wanted {
                vms_engine::reconcile_recording_intent(&camera_repo, &media_manager, cam.id).await;
            }
        }
    }

    // -- System events --
    let license: Arc<dyn vms_core::license::License> =
        Arc::new(vms_core::license::CommunityLicense);
    let system_events = system_events::start(
        cfg.events.settings(),
        system_events::Sources {
            media: media_manager.clone(),
            cameras: camera_repo.clone(),
            events: events_repo.clone(),
            recording_dir: cfg.media.recording_dir.clone(),
            license: license.clone(),
        },
    );
    tracing::info!("System events ready");

    // -- Pipeline Executor --
    let pipeline_executor = PipelineExecutor::new(
        pipeline_run_repo.clone(),
        TransportRepos {
            destinations: dest_repo.clone(),
            contact_lists: contact_list_repo.clone(),
        },
        media_manager.clone(),
        ring_buffer_manager.clone(),
        cfg.media.recording_dir.clone(),
        Some(encryption_key),
        metrics.clone(),
    );
    pipeline_executor.raise_system_events(system_events);
    tracing::info!("Pipeline executor ready");

    // -- Trigger Evaluator --
    let trigger_evaluator = TriggerEvaluator::new(
        pipeline_registry.clone(),
        event_bus.clone(),
        pipeline_executor,
        pipeline_repo.clone(),
    );

    trigger_evaluator.clone().start_event_listener();
    tracing::info!("Trigger evaluator event listeners started");

    trigger_evaluator
        .clone()
        .start_schedulers()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "Failed to start trigger schedulers");
            anyhow::anyhow!(e)
        })?;
    tracing::info!("Trigger evaluator schedulers started");

    let default_timezone = cfg.recordings.default_timezone();
    tracing::info!(timezone = %default_timezone, "Recording days use this zone for cameras without their own");

    // -- Stat Monitor --
    let stat_monitor = StatMonitor::new(trigger_evaluator.clone(), pipeline_registry.clone());
    stat_monitor.set_retention(RetentionConfig {
        recording_repo: recording_repo.clone(),
        camera_repo: camera_repo.clone(),
        recording_dir: cfg.media.recording_dir.clone(),
        retention_days: cfg.recordings.retention_days,
        retention_disk_threshold_percent: cfg.recordings.retention_disk_threshold_percent,
    });
    stat_monitor.set_coverage(CoverageConfig {
        recording_repo: recording_repo.clone(),
        camera_repo: camera_repo.clone(),
        coverage_repo: daily_coverage_repo.clone(),
        retention_days: cfg.recordings.retention_days,
        default_timezone: default_timezone.clone(),
    });
    stat_monitor.set_recording_intent(RecordingIntentConfig {
        camera_repo: camera_repo.clone(),
        media_manager: media_manager.clone(),
    });
    stat_monitor.clone().start();
    tracing::info!("Stat monitor started");

    // -- HTTP API --
    let trigger_evaluator_shutdown = trigger_evaluator.clone();
    let ctl_cameras = Arc::new(
        vms_api::ctl_cameras::CtlCameras::new(
            Arc::new(vms_api::ctl_cameras::RepoCameras {
                repo: camera_repo.clone(),
                status: {
                    let media = media_manager.clone();
                    Arc::new(move |id| media.camera_status(id))
                },
                default_timezone: default_timezone.clone(),
                recording: {
                    let media = media_manager.clone();
                    Arc::new(move |id| media.is_recording(id))
                },
            }),
            session_roles.clone(),
            live.clone(),
        )
        .with_recordings(Arc::new(vms_api::ctl_recordings::CtlRecordings::new(
            Arc::new(vms_api::ctl_recordings::RepoDays {
                cameras: camera_repo.clone(),
                coverage: daily_coverage_repo.clone(),
                recordings: recording_repo.clone(),
                default_timezone: default_timezone.clone(),
                recording: {
                    let media = media_manager.clone();
                    Arc::new(move |id| media.is_recording(id))
                },
            }),
            session_roles.clone(),
        ))),
    );
    vms_api::ctl_cameras::serve(&ctl_cameras, &live, tokio::runtime::Handle::current());
    let state = AppState {
        db: db.clone(),
        camera_repo,
        source_repo,
        dest_repo,
        contact_repo,
        contact_list_repo,
        pipeline_repo,
        pipeline_run_repo,
        recording_repo,
        daily_coverage_repo,
        export_job_repo,
        settings_repo,
        tile_layout_repo,
        events_repo,
        media_recording_dir: cfg.media.recording_dir.clone(),
        config_parser: Arc::new(config::parse_uploaded_config),
        user_repo,
        setup_token,
        jwt_secret_writer: (!jwt_secret_configured).then(|| {
            let writer: Arc<vms_api::state::SecretWriter> = Arc::new(move |secret: &str| {
                jwt_secret::check(secret)?;
                jwt_secret::store(&jwt_secret_file, secret).map_err(|e| e.to_string())
            });
            writer
        }),
        login_throttle: Default::default(),
        api_key_repo,
        audit_repo,
        audit_sink,
        audit_compliance,
        custom_roles: Arc::new(vms_core::rbac::FixedRoles),
        trusted_proxies,
        disk_low_percent: cfg.events.settings().disk_low_percent,
        license,
        auth_provider,
        coordinator_auth_provider,
        media_manager: media_manager.clone(),
        live_sessions: live.clone(),
        session_roles,
        ctl_cameras,
        ring_buffer_manager,
        event_bus,
        pipeline_registry,
        resource_manager,
        trigger_evaluator,
        stat_monitor,
        metrics,
    };

    let router = build_router(state);

    let listener = TcpListener::new(cfg.api.bind.clone());
    let (server_handle, server_task) = match api_tls_config {
        Some(config) => {
            tracing::info!(bind = %cfg.api.bind, "Starting HTTPS API server");
            let server = Server::new(listener.rustls(config).bind().await);
            (server.handle(), tokio::spawn(server.serve(router)))
        }
        None => {
            tracing::warn!(bind = %cfg.api.bind, "Starting the API server on plain HTTP (api.tls = false)");
            let server = Server::new(listener.bind().await);
            (server.handle(), tokio::spawn(server.serve(router)))
        }
    };

    let control_shutdown = tokio_util::sync::CancellationToken::new();
    let control_task =
        control_client.map(|client| tokio::spawn(client.run(control_shutdown.clone())));

    tracing::info!("VMS Daemon started, press Ctrl+C or send SIGTERM to stop");
    eprintln!(
        "Reeframe VMS daemon v{}, listening on {}://{}",
        env!("CARGO_PKG_VERSION"),
        if cfg.api.tls { "https" } else { "http" },
        cfg.api.bind
    );

    // -- Wait for shutdown signal --
    shutdown_signal().await;
    tracing::info!("Shutdown signal received, draining HTTP connections (10 s timeout)");

    webrtc_shutdown.cancel();
    control_shutdown.cancel();

    server_handle.stop_graceful(std::time::Duration::from_secs(10));
    server_task.await.ok();
    tracing::info!("HTTP server stopped");

    if let Some(task) = webrtc_task {
        task.await.ok();
    }
    for session_id in live.answered() {
        live.close(&session_id).await;
    }
    if let Some(task) = control_task {
        task.await.ok();
    }

    // -- Graceful shutdown: trigger schedulers and event listeners --
    trigger_evaluator_shutdown.stop_schedulers().await;
    trigger_evaluator_shutdown.stop_event_listener();
    tracing::info!("Trigger evaluator schedulers and event listeners stopped");

    // -- Graceful shutdown: media pipelines --
    media_manager.shutdown().await.map_err(|e| {
        tracing::error!(error = %e, "Error during media manager shutdown");
        anyhow::anyhow!(e)
    })?;

    tracing::info!("VMS Daemon stopped");
    Ok(())
}

// -- Helpers --

/// The configured encryption key plus the previous ones that still decrypt.
pub(crate) fn load_crypto(cfg: &config::AppConfig) -> anyhow::Result<Crypto> {
    Crypto::from_b64(&cfg.encryption_key)
        .and_then(|c| c.with_previous_b64(&cfg.encryption_key_previous))
        .map_err(|e| {
            tracing::error!(error = %e, "Invalid encryption key");
            anyhow::anyhow!(e)
        })
}

/// Settings key of the site's restream credentials, kept out of the
/// settings API.
const RESTREAM_CREDENTIALS_KEY: &str = "restream.credentials";

/// The site's credentials for RTSP restream viewers, created on the first
/// start and stored encrypted.
async fn restream_credentials(
    settings: &SettingsRepo,
    crypto: &Crypto,
) -> anyhow::Result<vms_media::RestreamCredentials> {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Stored {
        username: String,
        password: String,
    }
    let context = vms_db::reencrypt::setting_context(RESTREAM_CREDENTIALS_KEY);
    if let Some(row) = settings.get(RESTREAM_CREDENTIALS_KEY).await? {
        let sealed: String = serde_json::from_str(&row.value)?;
        let stored: Stored = serde_json::from_str(&crypto.decrypt(&context, &sealed)?)?;
        return Ok(vms_media::RestreamCredentials {
            username: stored.username,
            password: stored.password,
        });
    }
    let stored = Stored {
        username: "restream".into(),
        password: uuid::Uuid::new_v4().simple().to_string(),
    };
    let sealed = crypto.encrypt(&context, &serde_json::to_string(&stored)?)?;
    settings
        .upsert(
            RESTREAM_CREDENTIALS_KEY,
            serde_json::Value::String(sealed),
            false,
        )
        .await?;
    tracing::info!("Restream credentials created");
    Ok(vms_media::RestreamCredentials {
        username: stored.username,
        password: stored.password,
    })
}
/// Fills the playback catalog with every recorded Chunk.
async fn load_playback_catalog(
    media: &MediaManager,
    cameras: &CameraRepo,
    recordings: &RecordingRepo,
) {
    let catalog = media.playback_catalog();
    let from = chrono::DateTime::<chrono::Utc>::UNIX_EPOCH.fixed_offset();
    let to = (chrono::Utc::now() + chrono::TimeDelta::days(1)).fixed_offset();
    let mut loaded = 0;
    for camera in cameras.list().await.unwrap_or_default() {
        match recordings.list_for_camera(camera.id, from, to).await {
            Ok(chunks) => {
                for c in chunks {
                    catalog.insert(c.camera_id, &c.file_path, c.start_time.into());
                    loaded += 1;
                }
            }
            Err(e) => {
                tracing::error!(camera_id = %camera.id, error = %e, "Cannot load the camera's chunks for playback");
            }
        }
    }
    tracing::info!(chunks = loaded, "Playback catalog loaded");
}
/// Points H.264 encoding at Cisco's OpenH264 at `path`, unless
/// `REEFLOW_OPENH264` names another file, and says whether it is there.
fn openh264(path: &std::path::Path) {
    if std::env::var_os("REEFLOW_OPENH264").is_none() {
        vms_media::reeflow_encode::set_openh264_path(path.to_path_buf());
    }
    match vms_media::reeflow_encode::h264_missing() {
        None => tracing::info!("H.264 encoding is on (a GPU encoder or Cisco's OpenH264)"),
        Some(why) => tracing::warn!(
            reason = %why,
            "H.264 encoding is off: transcode to H.264 fails, and watermark and merge_clips \
             write AV1. Run /usr/lib/reeframe/fetch-openh264 to download Cisco's OpenH264"
        ),
    }
}

/// The reeflow WebRTC server for sessions.
/// Talk starts and stops go to the activity log through `audit`.
async fn live_sessions(
    media: &MediaManager,
    cfg: &config::WebRtcConfig,
    audit: Arc<dyn vms_core::AuditSink>,
    access: Arc<vms_media::SessionRoles>,
) -> anyhow::Result<vms_webrtc::Reeflow> {
    let live = vms_media::LiveConfig {
        bind: cfg.udp_bind.parse()?,
        announce: cfg.announce_ips()?,
        max_sessions: cfg.max_sessions,
        ..vms_media::LiveConfig::default()
    };
    let sessions = media
        .start_live_sessions(live, vms_media::LiveHosts { access, audit })
        .await?;
    Ok(Arc::new(sessions))
}

/// Verifies the site tokens of WebRTC offers when Coordinator login is off.
/// Without `[auth] jwks_url`, the keys come from the enrolled Coordinator.
fn site_token_verifier(
    identity: &identity::SiteIdentity,
    auth: &config::AuthConfig,
    roots: rustls::RootCertStore,
    revocations: Arc<coordinator_auth::AccessRevocations>,
) -> anyhow::Result<Arc<CoordinatorJwksAuthProvider>> {
    let jwks_url = auth.jwks_url.clone().unwrap_or_else(|| {
        format!(
            "{}/.well-known/jwks.json",
            identity.coordinator_url.trim_end_matches('/')
        )
    });
    let provider = Arc::new(
        CoordinatorJwksAuthProvider::new(
            jwks_url.clone(),
            coordinator::http_client(roots, coordinator::JWKS_TIMEOUT)?,
            std::time::Duration::from_secs(auth.jwks_refresh_interval_secs),
            identity.be_id,
        )
        .with_revocations(revocations),
    );
    tokio::spawn({
        let provider = provider.clone();
        async move { provider.load_with_retry().await }
    });
    tracing::info!(jwks_url = %jwks_url, "Site tokens of WebRTC offers checked against this JWKS");
    Ok(provider)
}

fn build_control_client(
    identity: &identity::SiteIdentity,
    control_addr: &str,
    proxy: Option<proxy::OutboundProxy>,
    roots: rustls::RootCertStore,
) -> anyhow::Result<control::ControlClient> {
    let quic_target =
        control::Target::quic(control_addr, &identity.coordinator_url).map_err(|e| {
            tracing::error!(
                error = format!("{e:#}"),
                "Invalid [coordinator] control_addr"
            );
            e
        })?;
    let wss_target = control::Target::wss(&identity.coordinator_url).map_err(|e| {
        tracing::error!(
            error = format!("{e:#}"),
            "Invalid Coordinator URL in the site identity, enroll again with an https:// URL"
        );
        e
    })?;
    tracing::info!(
        quic = format!("{}:{}", quic_target.host, quic_target.port),
        wss = format!("{}:{}", wss_target.host, wss_target.port),
        "Control channel enabled"
    );
    control::ControlClient::new(
        &identity.signing_key()?,
        quic_target,
        wss_target,
        proxy,
        roots,
        control::Timings::default(),
    )
}

/// Installs the global `tracing` subscriber: a JSON layer to stderr, plus
/// OTLP export of spans and log events when `OTEL_EXPORTER_OTLP_ENDPOINT`
/// or `OTEL_EXPORTER_OTLP_{TRACES,LOGS}_ENDPOINT` is set.
///
/// The stderr filter starts at `RUST_LOG` (or `info`) and is swapped for the
/// configured `log_level` through the returned handle once settings resolve.
///
/// Returns a guard that must live as long as `main`. Dropping it, including
/// on an early `?` return, flushes pending OTLP batches and shuts the
/// exporters down.
fn init_tracing() -> (OtelGuard, LogFilterHandle) {
    let otlp_enabled = [
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
    ]
    .iter()
    .any(|var| std::env::var(var).is_ok());

    let fmt_layer = fmt::layer()
        .json()
        .with_writer(std::io::stderr)
        .with_current_span(true)
        .with_span_list(true);

    let (startup_filter, _) = parse_log_filter(&log_directive(rust_log_env(), DEFAULT_LOG_FILTER));
    let (log_filter, log_filter_handle) = reload::Layer::new(startup_filter);

    if !otlp_enabled {
        tracing_subscriber::registry()
            .with(log_filter)
            .with(fmt_layer)
            .with(vms_api::logs::layer())
            .init();
        return (OtelGuard::Disabled, log_filter_handle);
    }

    // Keeps the OTLP HTTP client's own spans and logs out of the export,
    // otherwise each export call would generate more data to export. Only
    // the OTel layers use this filter; stderr output follows the log filter.
    let otel_noise_filter = || {
        EnvFilter::new("info")
            .add_directive("hyper=off".parse().expect("valid directive"))
            .add_directive("reqwest=off".parse().expect("valid directive"))
            .add_directive("h2=off".parse().expect("valid directive"))
    };

    let resource = Resource::builder()
        .with_service_name("reeframe-vms-daemon")
        .build();

    let span_exporter = opentelemetry_otlp::SpanExporter::builder()
        .build()
        .expect("failed to build OTLP span exporter");
    let tracer_provider = SdkTracerProvider::builder()
        .with_resource(resource.clone())
        .with_batch_exporter(span_exporter)
        .build();
    let tracer = tracer_provider.tracer("reeframe-vms-daemon");
    let otel_trace_layer = tracing_opentelemetry::layer()
        .with_tracer(tracer)
        .with_filter(otel_noise_filter());

    let log_exporter = opentelemetry_otlp::LogExporter::builder()
        .build()
        .expect("failed to build OTLP log exporter");
    let logger_provider = SdkLoggerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(log_exporter)
        .build();
    let otel_log_layer =
        OpenTelemetryTracingBridge::new(&logger_provider).with_filter(otel_noise_filter());

    tracing_subscriber::registry()
        .with(log_filter)
        .with(fmt_layer)
        .with(vms_api::logs::layer())
        .with(otel_trace_layer)
        .with(otel_log_layer)
        .init();

    let guard = OtelGuard::Enabled {
        tracer_provider,
        logger_provider,
    };
    (guard, log_filter_handle)
}

type LogFilterHandle = reload::Handle<EnvFilter, Registry>;

const DEFAULT_LOG_FILTER: &str = "info";

/// `RUST_LOG`, treating an empty value as unset.
fn rust_log_env() -> Option<String> {
    std::env::var("RUST_LOG").ok().filter(|v| !v.is_empty())
}

/// Dependency targets held at `warn` whatever the level, unless the filter
/// names them: they log at info per packet, request or SQL statement. The
/// engine's own dependencies (TURN, STUN, str0m) log under `reeflow::deps`.
const QUIET_TARGETS: &[&str] = &[
    "reeflow::deps",
    "turn_client_proto",
    "turn_types",
    "stun_proto",
    "stun_types",
    "str0m",
    "webrtc",
    "rustls",
    "tokio_rustls",
    "hyper",
    "hyper_util",
    "h2",
    "reqwest",
    "tower",
    "tower_http",
    "sqlx",
    "rumqttc",
    "tungstenite",
    "tokio_tungstenite",
];

/// A non-empty `RUST_LOG` overrides the configured `log_level`. Each of
/// [`QUIET_TARGETS`] the directive doesn't name is added at `warn`, or at the
/// directive's default level when that is quieter (`error`, `off`).
fn log_directive(rust_log: Option<String>, log_level: &str) -> String {
    let directive = rust_log
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| log_level.to_string());
    let parts: Vec<&str> = directive.split(',').map(str::trim).collect();
    let quiet = match parts
        .iter()
        .rev()
        .find(|p| !p.contains('=') && !p.is_empty())
    {
        Some(level) if level.eq_ignore_ascii_case("error") || level.eq_ignore_ascii_case("off") => {
            level.to_ascii_lowercase()
        }
        _ => "warn".to_owned(),
    };
    // A directive's target is what precedes `=` or a span filter `[`.
    let named: Vec<&str> = parts
        .iter()
        .filter_map(|p| p.split_once('=').map(|(t, _)| t))
        .map(|t| t.split('[').next().unwrap_or(t).trim())
        .collect();
    let mut out = directive.clone();
    for target in QUIET_TARGETS {
        let is_named = named
            .iter()
            .any(|n| n == target || n.strip_prefix(target).is_some_and(|r| r.starts_with("::")));
        if !is_named {
            out.push_str(&format!(",{target}={quiet}"));
        }
    }
    out
}

/// Parses an `EnvFilter` directive, falling back to `info` if it is invalid.
fn parse_log_filter(directive: &str) -> (EnvFilter, Option<ParseError>) {
    match EnvFilter::try_new(directive) {
        Ok(filter) => (filter, None),
        Err(e) => (EnvFilter::new(DEFAULT_LOG_FILTER), Some(e)),
    }
}

/// Swaps the stderr filter for the resolved `log_level`, unless `RUST_LOG`
/// overrides it.
fn apply_log_level(handle: &LogFilterHandle, log_level: &str) {
    let directive = log_directive(rust_log_env(), log_level);
    let (filter, parse_error) = parse_log_filter(&directive);
    if let Err(e) = handle.reload(filter) {
        tracing::warn!(error = %e, "Failed to apply log filter");
        return;
    }
    if let Some(e) = parse_error {
        tracing::warn!(directive, error = %e, "Invalid log filter, using \"info\" instead");
    }
}

/// Held for the process lifetime by `main`. See [`init_tracing`].
enum OtelGuard {
    Disabled,
    Enabled {
        tracer_provider: SdkTracerProvider,
        logger_provider: SdkLoggerProvider,
    },
}

impl Drop for OtelGuard {
    fn drop(&mut self) {
        if let Self::Enabled {
            tracer_provider,
            logger_provider,
        } = self
        {
            // eprintln because the tracing infrastructure itself is what is
            // shutting down here.
            if let Err(e) = tracer_provider.shutdown() {
                eprintln!("Error shutting down OTLP tracer provider: {e}");
            }
            if let Err(e) = logger_provider.shutdown() {
                eprintln!("Error shutting down OTLP logger provider: {e}");
            }
        }
    }
}

/// The API's TLS config, or `None` for plain HTTP where that is allowed.
/// Logs the certificate fingerprint clients pin.
fn prepare_api_tls(
    api: &config::ApiConfig,
    data_dir: &Path,
) -> anyhow::Result<Option<api_tls::FixedConfig>> {
    if !api.tls {
        api_tls::check_plain_http(api).map_err(|e| {
            tracing::error!("{e}");
            anyhow::anyhow!(e)
        })?;
        return Ok(None);
    }
    let cert = api_tls::load_or_create(api, data_dir).inspect_err(|e| {
        tracing::error!(error = %e, "Cannot load the API TLS certificate");
    })?;
    tracing::info!(
        fingerprint_sha256 = %cert.fingerprint,
        self_signed = cert.self_signed,
        "API TLS certificate"
    );
    eprintln!("API certificate SHA-256 fingerprint: {}", cert.fingerprint);
    let config = api_tls::server_config(cert)?;
    Ok(Some(api_tls::FixedConfig(Arc::new(config))))
}

/// Wait for SIGINT (Ctrl+C) or SIGTERM (systemd / docker stop).
/// Whichever arrives first triggers a clean shutdown.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let sigterm = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    // On non-Unix platforms (Windows) only Ctrl+C is available.
    #[cfg(not(unix))]
    let sigterm = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c  => tracing::info!("Received SIGINT"),
        _ = sigterm => tracing::info!("Received SIGTERM"),
    }
}

/// Extract the database scheme from a connection URL for safe logging.
/// Strips credentials: logs `"postgres"` instead of `"postgres://user:pass@host/db"`.
fn db_kind(url: &str) -> &str {
    url.split("://").next().unwrap_or("unknown")
}

use vms_core::rtsp_url::with_credentials as build_rtsp_url;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn restream_credentials_are_made_once_and_stored_encrypted() {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, None).await.unwrap();
        let settings = SettingsRepo::new(db);
        let crypto = Crypto::from_key([7u8; 32]);

        let first = restream_credentials(&settings, &crypto).await.unwrap();
        assert_eq!(first.username, "restream");
        assert!(first.password.len() >= 32);
        let again = restream_credentials(&settings, &crypto).await.unwrap();
        assert_eq!(again, first);

        let stored = settings
            .get(RESTREAM_CREDENTIALS_KEY)
            .await
            .unwrap()
            .unwrap();
        assert!(!stored.value.contains(&first.password));
        assert!(!vms_core::KNOWN_SETTINGS
            .iter()
            .any(|m| m.key == RESTREAM_CREDENTIALS_KEY));
    }

    /// The directive without the quiet targets [`log_directive`] adds.
    fn own_part(directive: &str) -> String {
        directive
            .split(',')
            .filter(|p| {
                !QUIET_TARGETS
                    .iter()
                    .any(|t| *p == format!("{t}=warn") || *p == format!("{t}=error"))
            })
            .collect::<Vec<_>>()
            .join(",")
    }

    #[test]
    fn log_level_applies_when_rust_log_is_unset() {
        assert_eq!(own_part(&log_directive(None, "debug")), "debug");
    }

    #[test]
    fn rust_log_overrides_log_level() {
        assert_eq!(
            own_part(&log_directive(Some("warn".into()), "debug")),
            "warn"
        );
    }

    #[test]
    fn empty_rust_log_counts_as_unset() {
        assert_eq!(
            own_part(&log_directive(Some(String::new()), "debug")),
            "debug"
        );
    }

    #[test]
    fn a_directive_naming_a_quiet_target_keeps_it() {
        let d = log_directive(None, "info,sqlx=debug,turn_client_proto::protocol=info");
        assert!(d.contains(",sqlx=debug") && !d.contains("sqlx=warn"), "{d}");
        assert!(!d.contains("turn_client_proto=warn"), "{d}");
        assert!(d.contains("hyper=warn"), "{d}");
        // `vms_webrtc` is not `webrtc`.
        assert!(log_directive(None, "vms_webrtc=debug").contains(",webrtc=warn"));
    }

    #[test]
    fn a_quieter_level_quiets_the_dependencies_too() {
        let d = log_directive(None, "error");
        assert!(d.contains("hyper=error") && !d.contains("=warn"), "{d}");
        assert!(log_directive(None, "off").contains("h2=off"));
    }

    /// The default filter, and `debug`, keep dependencies' info and debug
    /// lines out, the engine's TURN lines included, but not their warnings
    /// or the backend's own lines.
    #[test]
    fn the_default_filter_silences_noisy_dependencies() {
        use std::sync::{Arc, Mutex};
        use tracing_subscriber::layer::Context;

        #[derive(Clone, Default)]
        struct Seen(Arc<Mutex<Vec<String>>>);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Seen {
            fn on_event(&self, e: &tracing::Event<'_>, _: Context<'_, S>) {
                let m = e.metadata();
                self.0
                    .lock()
                    .unwrap()
                    .push(format!("{} {}", m.level(), m.target()));
            }
        }

        for level in [DEFAULT_LOG_FILTER, "debug"] {
            let seen = Seen::default();
            let (filter, error) = parse_log_filter(&log_directive(None, level));
            assert!(error.is_none());
            let subscriber = tracing_subscriber::registry()
                .with(filter)
                .with(seen.clone());
            tracing::subscriber::with_default(subscriber, || {
                tracing::info!(target: "reeflow::deps", from = "turn_client_proto::protocol", " return=None");
                tracing::info!(target: "turn_client_proto::protocol", " return=None");
                tracing::info!(target: "str0m::ice", "x");
                tracing::info!(target: "webrtc_ice::agent", "x");
                tracing::info!(target: "rustls::client", "x");
                tracing::debug!(target: "hyper::proto", "x");
                tracing::info!(target: "h2::codec", "x");
                tracing::info!(target: "sqlx::query", "x");
                tracing::warn!(target: "reeflow::deps", "kept");
                tracing::warn!(target: "turn_client_proto::protocol", "kept");
                tracing::info!(target: "reeflow", "kept");
                tracing::info!(target: "vms_daemon", "kept");
            });
            assert_eq!(
                *seen.0.lock().unwrap(),
                [
                    "WARN reeflow::deps",
                    "WARN turn_client_proto::protocol",
                    "INFO reeflow",
                    "INFO vms_daemon"
                ],
                "{level}"
            );
        }
    }

    #[test]
    fn valid_directive_is_kept() {
        let (filter, error) = parse_log_filter("warn,vms_media=debug");

        assert!(error.is_none());
        assert_eq!(filter.to_string(), "vms_media=debug,warn");
    }

    #[test]
    fn invalid_directive_falls_back_to_info() {
        let (filter, error) = parse_log_filter("info,vms_media=loud");

        assert!(error.is_some());
        assert_eq!(filter.to_string(), "info");
    }
}

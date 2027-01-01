mod audit;
mod auth;
mod cameras;
mod contact_lists;
mod contacts;
mod destinations;
mod discovery;
mod events;
mod export_jobs;
mod health;
pub(crate) mod live;
mod metrics;
mod pipeline_edges;
mod pipeline_graph;
mod pipeline_nodes;
mod pipeline_triggers;
mod pipelines;
mod ptz;
mod recordings;
mod restream;
mod retention;
mod roles;
mod settings;
mod sources;
mod system;
mod thumbnails;
mod tile_profiles;
mod timezone;
mod users;
mod webhooks;

pub use audit::{AuditActionDto, AuditEventDto, AuditPageDto, AuditSettingsDto};
pub use auth::{
    AccessTokenResponse, AuthResponse, LoginBody, MeDto, RefreshBody, SetupBody, UserDto,
};
pub use cameras::{
    live_view_quality, media_motion_mode, CameraDto, CreateCameraBody, UpdateCameraBody,
};
pub use contact_lists::{ContactListDto, CreateContactListBody, UpdateContactListBody};
pub use contacts::{ContactDto, CreateContactBody, UpdateContactBody};
pub use destinations::{CreateDestinationBody, DestinationDto, UpdateDestinationBody};
pub use discovery::{DiscoveredDeviceDto, ResolvedStreamsDto};
pub use events::{
    AcknowledgeBody, AcknowledgeManyBody, AcknowledgeManyDto, AcknowledgementDto, EventDto,
    EventPageDto,
};
pub use export_jobs::{CreateExportBody, ExportJobDto};
pub use pipeline_edges::{CreateEdgeBody, UpdateEdgeBody};
pub use pipeline_nodes::{CreateNodeBody, UpdateNodeBody};
pub use pipeline_triggers::{CreateTriggerBody, UpdateTriggerBody};
pub use pipelines::{CreatePipelineBody, PipelineDto, UpdatePipelineBody};
pub use recordings::{DailyCoverageDto, PlaybackDto, RecordingDto};
pub use retention::{RetentionPolicyDto, UpdateRetentionPolicyBody};
pub use settings::SettingDto;
pub use sources::{CreateSourceBody, SourceDto, UpdateSourceBody};
pub use system::{CameraHealthDto, ComponentDto, LogPageDto, StorageDto, SystemHealthDto};
pub use thumbnails::ThumbnailDto;
pub use tile_profiles::{
    AssignSiteBody, CreateTileFormationBody, CreateTileProfileBody, SetBindingBody,
    TileCameraBindingDto, TileFormationDto, TileProfileDto, UpdateTileFormationBody,
    UpdateTileProfileBody,
};
pub use timezone::{CameraTimezoneDto, UpdateCameraTimezoneBody};
pub use users::{ApiKeyDto, CreateApiKeyBody, CreateUserBody, CreatedApiKeyDto, UpdateUserBody};

use salvo::prelude::*;

use crate::{
    access::AccessMiddleware,
    audit::AuditMiddleware,
    middleware::{AuthMiddleware, MetricsMiddleware},
    state::AppState,
};

/// Routes reachable without a valid access token: health, metrics from
/// loopback, inbound
/// webhooks (which do their own accept/reject check), and the three auth
/// endpoints that obtain or refresh a token.
fn public_routes() -> Router {
    Router::new()
        .push(
            Router::with_path("health")
                .get(health::health)
                .push(Router::with_path("ready").get(health::ready)),
        )
        .push(
            Router::with_path("metrics")
                .hoop(crate::middleware::LoopbackOrAuth)
                .get(metrics::scrape),
        )
        .push(
            Router::with_path("webhooks")
                .push(Router::with_path("{id}").post(webhooks::receive_webhook)),
        )
        .push(
            Router::with_path("auth")
                .push(Router::with_path("setup").post(auth::setup))
                .push(Router::with_path("login").post(auth::login))
                .push(Router::with_path("refresh").post(auth::refresh)),
        )
}

/// Everything else, gated behind [`AuthMiddleware`].
fn protected_routes() -> Router {
    Router::new().hoop(AuthMiddleware).push(guarded_routes())
}

/// The protected routes, each checked against the caller's role by
/// [`AccessMiddleware`] (see `crate::access::rule`). [`AuditMiddleware`]
/// runs first, so the activity log also records refusals.
fn guarded_routes() -> Router {
    Router::new()
        .hoop(AuditMiddleware::default())
        .hoop(AccessMiddleware)
        .push(
            Router::with_path("auth")
                .push(Router::with_path("me").get(auth::me))
                .push(Router::with_path("logout").post(auth::logout))
                .push(Router::with_path("logout/all").post(auth::logout_all)),
        )
        .push(
            Router::with_path("audit")
                .push(Router::with_path("events").get(audit::list_events))
                .push(Router::with_path("actions").get(audit::list_actions))
                .push(
                    Router::with_path("settings")
                        .get(audit::get_settings)
                        .patch(audit::update_settings),
                )
                .push(Router::with_path("export").post(audit::export))
                .push(Router::with_path("reports").get(audit::reports))
                .push(Router::with_path("redactions").post(audit::redact)),
        )
        .push(
            Router::with_path("roles")
                .get(roles::list_roles)
                .post(roles::create_role)
                .push(
                    Router::with_path("{id}")
                        .get(roles::get_role)
                        .patch(roles::update_role)
                        .delete(roles::delete_role),
                ),
        )
        .push(
            Router::with_path("events")
                .get(events::list_events)
                .push(Router::with_path("acknowledge").post(events::acknowledge_events))
                .push(
                    Router::with_path("{id}")
                        .push(Router::with_path("acknowledge").post(events::acknowledge_event))
                        .push(Router::with_path("snapshot").get(events::get_event_snapshot)),
                ),
        )
        .push(
            Router::with_path("users")
                .get(users::list_users)
                .post(users::create_user)
                .push(
                    Router::with_path("{id}")
                        .get(users::get_user)
                        .patch(users::update_user)
                        .delete(users::delete_user)
                        .push(
                            Router::with_path("api-keys")
                                .get(users::list_api_keys)
                                .post(users::create_api_key)
                                .push(Router::with_path("{key_id}").delete(users::delete_api_key)),
                        ),
                ),
        )
        .push(
            Router::with_path("restream")
                .push(Router::with_path("credentials").get(restream::get_credentials)),
        )
        .push(
            Router::with_path("live/sessions")
                .post(live::create_session)
                .push(
                    Router::with_path("{id}")
                        .patch(live::restart_session)
                        .delete(live::delete_session),
                ),
        )
        .push(
            Router::with_path("cameras")
                .get(cameras::list_cameras)
                .post(cameras::create_camera)
                .push(Router::with_path("probe").post(cameras::probe_camera))
                .push(
                    Router::with_path("{id}")
                        .get(cameras::get_camera)
                        .patch(cameras::update_camera)
                        .delete(cameras::delete_camera)
                        .push(
                            Router::with_path("recording")
                                .push(Router::with_path("start").post(cameras::start_recording))
                                .push(Router::with_path("stop").post(cameras::stop_recording)),
                        )
                        .push(
                            Router::with_path("restream")
                                .push(Router::with_path("start").post(cameras::start_restream))
                                .push(Router::with_path("stop").post(cameras::stop_restream)),
                        )
                        .push(
                            Router::with_path("recordings")
                                .get(recordings::list_recordings)
                                .push(
                                    Router::with_path("daily-summary")
                                        .get(recordings::list_daily_summary),
                                )
                                .push(
                                    Router::with_path("{recording_id}").push(
                                        Router::with_path("thumbnails")
                                            .get(thumbnails::list_thumbnails),
                                    ),
                                ),
                        )
                        .push(Router::with_path("playback").get(recordings::get_playback))
                        .push(
                            Router::with_path("ptz").post(ptz::ptz).push(
                                Router::with_path("presets")
                                    .get(ptz::list_presets)
                                    .post(ptz::save_preset),
                            ),
                        )
                        .push(Router::with_path("events").get(events::list_camera_events))
                        .push(
                            Router::with_path("retention-policy")
                                .get(retention::get_retention_policy)
                                .patch(retention::update_retention_policy),
                        )
                        .push(
                            Router::with_path("timezone")
                                .get(timezone::get_camera_timezone)
                                .patch(timezone::update_camera_timezone),
                        )
                        .push(
                            Router::with_path("thumbnails").push(
                                Router::with_path("{filename}").get(thumbnails::get_thumbnail),
                            ),
                        ),
                ),
        )
        .push(
            Router::with_path("sources")
                .get(sources::list_sources)
                .post(sources::create_source)
                .push(
                    Router::with_path("{id}")
                        .get(sources::get_source)
                        .patch(sources::update_source)
                        .delete(sources::delete_source),
                ),
        )
        .push(
            Router::with_path("tile-profiles")
                .get(tile_profiles::list_profiles)
                .post(tile_profiles::create_profile)
                .push(
                    Router::with_path("{id}")
                        .get(tile_profiles::get_profile)
                        .patch(tile_profiles::rename_profile)
                        .delete(tile_profiles::delete_profile)
                        .push(
                            Router::with_path("site-assignments")
                                .post(tile_profiles::assign_to_site),
                        )
                        .push(Router::with_path("bindings").get(tile_profiles::list_bindings))
                        .push(
                            Router::with_path("tiles")
                                .get(tile_profiles::list_tiles)
                                .post(tile_profiles::create_tile)
                                .push(
                                    Router::with_path("{tile_id}")
                                        .get(tile_profiles::get_tile)
                                        .patch(tile_profiles::update_tile)
                                        .delete(tile_profiles::delete_tile)
                                        .push(
                                            Router::with_path("bindings").push(
                                                Router::with_path("{site_id}")
                                                    .put(tile_profiles::set_binding)
                                                    .delete(tile_profiles::clear_binding),
                                            ),
                                        ),
                                ),
                        ),
                ),
        )
        .push(
            Router::with_path("destinations")
                .get(destinations::list_destinations)
                .post(destinations::create_destination)
                .push(
                    Router::with_path("{id}")
                        .get(destinations::get_destination)
                        .patch(destinations::update_destination)
                        .delete(destinations::delete_destination),
                ),
        )
        .push(
            Router::with_path("contacts")
                .get(contacts::list_contacts)
                .post(contacts::create_contact)
                .push(
                    Router::with_path("{id}")
                        .get(contacts::get_contact)
                        .patch(contacts::update_contact)
                        .delete(contacts::delete_contact),
                ),
        )
        .push(
            Router::with_path("contact-lists")
                .get(contact_lists::list_contact_lists)
                .post(contact_lists::create_contact_list)
                .push(
                    Router::with_path("{id}")
                        .get(contact_lists::get_contact_list)
                        .patch(contact_lists::update_contact_list)
                        .delete(contact_lists::delete_contact_list)
                        .push(
                            Router::with_path("members")
                                .get(contact_lists::list_members)
                                .push(
                                    Router::with_path("{contact_id}")
                                        .post(contact_lists::add_member)
                                        .delete(contact_lists::remove_member),
                                ),
                        ),
                ),
        )
        .push(
            Router::with_path("pipelines")
                .get(pipelines::list_pipelines)
                .post(pipelines::create_pipeline)
                .push(
                    Router::with_path("{id}")
                        .get(pipelines::get_pipeline)
                        .patch(pipelines::update_pipeline)
                        .delete(pipelines::delete_pipeline)
                        .push(Router::with_path("enable").post(pipelines::enable_pipeline))
                        .push(Router::with_path("disable").post(pipelines::disable_pipeline))
                        .push(Router::with_path("trigger").post(pipelines::trigger_pipeline))
                        .push(
                            Router::with_path("validation").get(pipelines::get_pipeline_validation),
                        )
                        .push(
                            Router::with_path("runs")
                                .get(pipelines::list_runs)
                                .push(Router::with_path("{run_id}").get(pipelines::get_run)),
                        )
                        .push(Router::with_path("graph").put(pipeline_graph::save_graph))
                        .push(
                            Router::with_path("nodes")
                                .get(pipeline_nodes::list_nodes)
                                .post(pipeline_nodes::create_node)
                                .push(
                                    Router::with_path("{node_id}")
                                        .get(pipeline_nodes::get_node)
                                        .patch(pipeline_nodes::update_node)
                                        .delete(pipeline_nodes::delete_node),
                                ),
                        )
                        .push(
                            Router::with_path("edges")
                                .get(pipeline_edges::list_edges)
                                .post(pipeline_edges::create_edge)
                                .push(
                                    Router::with_path("{edge_id}")
                                        .get(pipeline_edges::get_edge)
                                        .patch(pipeline_edges::update_edge)
                                        .delete(pipeline_edges::delete_edge),
                                ),
                        )
                        .push(
                            Router::with_path("triggers")
                                .get(pipeline_triggers::list_triggers)
                                .post(pipeline_triggers::create_trigger)
                                .push(
                                    Router::with_path("{trigger_id}")
                                        .get(pipeline_triggers::get_trigger)
                                        .patch(pipeline_triggers::update_trigger)
                                        .delete(pipeline_triggers::delete_trigger),
                                ),
                        ),
                ),
        )
        .push(
            Router::with_path("recordings")
                .push(Router::with_path("export").post(export_jobs::create_export))
                .push(Router::with_path("daily-summary").get(recordings::list_daily_summary_bulk))
                .push(Router::with_path("coverage").get(recordings::list_recording_coverage))
                .push(
                    Router::with_path("{id}")
                        .push(Router::with_path("stream").get(recordings::stream_recording)),
                ),
        )
        .push(
            Router::with_path("export-jobs").push(
                Router::with_path("{id}")
                    .get(export_jobs::get_export_job)
                    .push(Router::with_path("download").get(export_jobs::download_export)),
            ),
        )
        .push(
            Router::with_path("system")
                .push(
                    Router::with_path("settings")
                        .get(settings::list_settings)
                        .patch(settings::update_settings),
                )
                .push(Router::with_path("config-file").post(settings::upload_config_file))
                .push(Router::with_path("health").get(system::health))
                .push(Router::with_path("logs").get(system::logs))
                .push(Router::with_path("license").get(system::license)),
        )
        .push(
            Router::with_path("discovery").push(
                Router::with_path("onvif")
                    .push(Router::with_path("probe").post(discovery::probe))
                    .push(Router::with_path("resolve").post(discovery::resolve)),
            ),
        )
}

pub fn build_router(state: AppState) -> Router {
    system::mark_started();
    Router::new()
        .hoop(crate::audit::ClientAddrMiddleware(
            state.trusted_proxies.clone(),
        ))
        .hoop(MetricsMiddleware::new(state.metrics.clone()))
        .hoop(salvo::affix_state::inject(state))
        .push(api_routes())
}

/// Every route, without the state and the outer middleware; the OpenAPI
/// spec is generated from it.
pub fn api_routes() -> Router {
    Router::new().push(public_routes()).push(protected_routes())
}

/// Paths reachable without credentials, for the spec's security.
pub const PUBLIC_PATHS: &[&str] = &[
    "/health",
    "/health/ready",
    "/metrics",
    "/webhooks/{id}",
    "/auth/setup",
    "/auth/login",
    "/auth/refresh",
];

#[cfg(test)]
mod tests {
    use salvo::catch_panic::CatchPanic;
    use salvo::test::TestClient;
    use vms_core::rbac::{Permission, Role};
    use vms_core::AuthClaims;

    use super::*;

    const ID: &str = "00000000-0000-0000-0000-000000000001";

    /// Signs the request in with the role in the `x-test-role` header.
    struct FakeAuth;

    #[async_trait]
    impl Handler for FakeAuth {
        async fn handle(
            &self,
            req: &mut Request,
            depot: &mut Depot,
            _res: &mut Response,
            _ctrl: &mut FlowCtrl,
        ) {
            let role = req.header::<String>("x-test-role").unwrap_or_default();
            depot.inject(AuthClaims {
                user_id: uuid::Uuid::new_v4(),
                username: "tester".into(),
                roles: vec![role],
                expires_at: i64::MAX,
                sign_in: None,
                issued_at: None,
            });
        }
    }

    /// What a request needs: a permission, any signed-in user, or admin.
    enum Needs {
        P(Permission),
        Anyone,
    }

    /// Every protected endpoint with what it needs, written out apart from
    /// `crate::access::rule` so the two check each other.
    fn endpoints() -> Vec<(&'static str, String, Needs)> {
        use Needs::*;
        use Permission::*;
        let c = format!("cameras/{ID}");
        let p = format!("pipelines/{ID}");
        vec![
            ("GET", "auth/me".into(), Anyone),
            ("POST", "auth/logout".into(), Anyone),
            ("POST", "auth/logout/all".into(), Anyone),
            ("GET", "audit/events".into(), P(AuditRead)),
            ("GET", "audit/actions".into(), P(AuditRead)),
            ("GET", "audit/settings".into(), P(AuditRead)),
            ("PATCH", "audit/settings".into(), P(SettingsWrite)),
            ("POST", "audit/export".into(), P(AuditRead)),
            ("GET", "audit/reports".into(), P(AuditRead)),
            ("POST", "audit/redactions".into(), P(SettingsWrite)),
            ("GET", "roles".into(), P(UsersRead)),
            ("POST", "roles".into(), P(UsersManage)),
            ("GET", "roles/night".into(), P(UsersRead)),
            ("PATCH", "roles/night".into(), P(UsersManage)),
            ("DELETE", "roles/night".into(), P(UsersManage)),
            ("GET", "users".into(), P(UsersRead)),
            ("POST", "users".into(), P(UsersManage)),
            ("GET", format!("users/{ID}"), Anyone),
            ("PATCH", format!("users/{ID}"), Anyone),
            ("DELETE", format!("users/{ID}"), P(UsersManage)),
            ("GET", format!("users/{ID}/api-keys"), Anyone),
            ("POST", format!("users/{ID}/api-keys"), Anyone),
            ("DELETE", format!("users/{ID}/api-keys/{ID}"), Anyone),
            ("GET", "restream/credentials".into(), P(LiveView)),
            ("POST", "live/sessions".into(), P(LiveView)),
            ("PATCH", "live/sessions/{id}".into(), P(LiveView)),
            ("DELETE", "live/sessions/{id}".into(), P(LiveView)),
            ("GET", "cameras".into(), P(CamerasRead)),
            ("POST", "cameras".into(), P(CamerasWrite)),
            ("GET", c.clone(), P(CamerasRead)),
            ("PATCH", c.clone(), P(CamerasWrite)),
            ("DELETE", c.clone(), P(CamerasWrite)),
            ("POST", format!("{c}/recording/start"), P(CamerasWrite)),
            ("POST", format!("{c}/recording/stop"), P(CamerasWrite)),
            ("POST", format!("{c}/restream/start"), P(LiveView)),
            ("POST", format!("{c}/restream/stop"), P(LiveView)),
            ("GET", format!("{c}/recordings"), P(RecordingsRead)),
            (
                "GET",
                format!("{c}/recordings/daily-summary"),
                P(RecordingsRead),
            ),
            (
                "GET",
                format!("{c}/recordings/{ID}/thumbnails"),
                P(RecordingsRead),
            ),
            ("GET", format!("{c}/playback"), P(RecordingsRead)),
            ("GET", format!("{c}/events"), P(EventsRead)),
            ("GET", "events".into(), P(EventsRead)),
            ("POST", "events/acknowledge".into(), P(EventsAcknowledge)),
            (
                "POST",
                format!("events/{ID}/acknowledge"),
                P(EventsAcknowledge),
            ),
            ("GET", format!("{c}/retention-policy"), P(CamerasRead)),
            ("PATCH", format!("{c}/retention-policy"), P(CamerasWrite)),
            ("GET", format!("{c}/timezone"), P(CamerasRead)),
            ("PATCH", format!("{c}/timezone"), P(CamerasWrite)),
            ("GET", format!("{c}/thumbnails/a.jpg"), P(RecordingsRead)),
            ("GET", "sources".into(), P(SourcesRead)),
            ("POST", "sources".into(), P(SourcesWrite)),
            ("PATCH", format!("sources/{ID}"), P(SourcesWrite)),
            ("DELETE", format!("sources/{ID}"), P(SourcesWrite)),
            ("GET", "tile-profiles".into(), P(LayoutsRead)),
            ("POST", "tile-profiles".into(), P(LayoutsWrite)),
            (
                "GET",
                format!("tile-profiles/{ID}/tiles/{ID}"),
                P(LayoutsRead),
            ),
            (
                "PUT",
                format!("tile-profiles/{ID}/tiles/{ID}/bindings/{ID}"),
                P(LayoutsWrite),
            ),
            ("GET", "destinations".into(), P(DestinationsRead)),
            ("POST", "destinations".into(), P(DestinationsWrite)),
            ("GET", "contacts".into(), P(ContactsRead)),
            ("DELETE", format!("contacts/{ID}"), P(ContactsWrite)),
            (
                "GET",
                format!("contact-lists/{ID}/members"),
                P(ContactsRead),
            ),
            (
                "POST",
                format!("contact-lists/{ID}/members/{ID}"),
                P(ContactsWrite),
            ),
            ("GET", "pipelines".into(), P(PipelinesRead)),
            ("POST", "pipelines".into(), P(PipelinesWrite)),
            ("PATCH", p.clone(), P(PipelinesWrite)),
            ("DELETE", p.clone(), P(PipelinesWrite)),
            ("POST", format!("{p}/enable"), P(PipelinesWrite)),
            ("POST", format!("{p}/trigger"), P(PipelinesRun)),
            ("GET", format!("{p}/runs/{ID}"), P(PipelinesRead)),
            ("PUT", format!("{p}/graph"), P(PipelinesWrite)),
            ("POST", format!("{p}/nodes"), P(PipelinesWrite)),
            ("PATCH", format!("{p}/edges/{ID}"), P(PipelinesWrite)),
            ("DELETE", format!("{p}/triggers/{ID}"), P(PipelinesWrite)),
            ("POST", "recordings/export".into(), P(RecordingsExport)),
            ("GET", "recordings/daily-summary".into(), P(RecordingsRead)),
            ("GET", "recordings/coverage".into(), P(RecordingsRead)),
            ("GET", format!("recordings/{ID}/stream"), P(RecordingsRead)),
            ("GET", format!("export-jobs/{ID}"), P(RecordingsExport)),
            (
                "GET",
                format!("export-jobs/{ID}/download"),
                P(RecordingsExport),
            ),
            ("GET", "system/settings".into(), P(SettingsRead)),
            ("PATCH", "system/settings".into(), P(SettingsWrite)),
            ("POST", "system/config-file".into(), P(SettingsWrite)),
            ("GET", "system/health".into(), P(HealthRead)),
            ("GET", "system/logs".into(), P(HealthRead)),
            ("POST", format!("{c}/ptz"), P(PtzControl)),
            ("GET", format!("{c}/ptz/presets"), P(PtzControl)),
            ("POST", format!("{c}/ptz/presets"), P(PtzControl)),
            ("POST", "cameras/probe".into(), P(CamerasWrite)),
            ("GET", format!("events/{ID}/snapshot"), P(EventsRead)),
            ("POST", "discovery/onvif/probe".into(), P(CamerasWrite)),
            ("POST", "discovery/onvif/resolve".into(), P(CamerasWrite)),
        ]
    }

    /// Requests that pass the role check reach a handler, which panics
    /// without an `AppState` (500); refused ones get 403 first.
    #[tokio::test]
    async fn every_endpoint_refuses_exactly_the_roles_without_its_permission() {
        let service = Service::new(
            Router::new()
                .hoop(CatchPanic::new())
                .hoop(FakeAuth)
                .push(guarded_routes()),
        );
        for role in Role::ALL {
            for (method, path, needs) in endpoints() {
                let allowed = match needs {
                    Needs::P(p) => role.can(p),
                    Needs::Anyone => true,
                };
                let url = format!("http://localhost/{path}");
                let request = match method {
                    "GET" => TestClient::get(&url),
                    "POST" => TestClient::post(&url),
                    "PUT" => TestClient::put(&url),
                    "PATCH" => TestClient::patch(&url),
                    "DELETE" => TestClient::delete(&url),
                    _ => unreachable!(),
                };
                let res = request
                    .add_header("x-test-role", role.as_str(), true)
                    .send(&service)
                    .await;
                let status = res.status_code.unwrap_or(StatusCode::OK);
                assert_ne!(
                    status,
                    StatusCode::NOT_FOUND,
                    "{method} {path} isn't routed"
                );
                assert_eq!(
                    status == StatusCode::FORBIDDEN,
                    !allowed,
                    "{role:?} {method} {path}: {status}"
                );
            }
        }
    }

    /// Keeps the activity log entries it gets.
    #[derive(Default)]
    struct Memory(std::sync::Mutex<Vec<vms_core::AuditEntry>>);

    #[async_trait]
    impl vms_core::AuditSink for Memory {
        async fn record(&self, entry: vms_core::AuditEntry) -> Result<(), vms_core::VmsError> {
            self.0.lock().unwrap().push(entry);
            Ok(())
        }

        fn sink_name(&self) -> &'static str {
            "memory"
        }
    }

    /// Puts the memory sink in the `Depot`.
    struct WithSink(std::sync::Arc<Memory>);

    #[async_trait]
    impl Handler for WithSink {
        async fn handle(
            &self,
            _req: &mut Request,
            depot: &mut Depot,
            _res: &mut Response,
            _ctrl: &mut FlowCtrl,
        ) {
            depot.inject(crate::audit::Recorder(self.0.clone()));
        }
    }

    #[handler]
    async fn created(req: &mut Request, res: &mut Response) {
        let _ = req.payload().await;
        res.status_code(StatusCode::CREATED);
        res.render(Json(serde_json::json!({"id": "new-id", "token": "t0k3n"})));
    }

    #[handler]
    async fn ok(req: &mut Request) {
        let _ = req.payload().await;
    }

    async fn send(
        service: &Service,
        method: &str,
        path: &str,
        role: &str,
        body: Option<serde_json::Value>,
        range: Option<&str>,
    ) -> StatusCode {
        let url = format!("http://localhost/{path}");
        let mut request = match method {
            "GET" => TestClient::get(&url),
            "POST" => TestClient::post(&url),
            "PATCH" => TestClient::patch(&url),
            _ => unreachable!(),
        }
        .add_header("x-test-role", role, true);
        if let Some(range) = range {
            request = request.add_header("range", range, true);
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        request
            .send(service)
            .await
            .status_code
            .unwrap_or(StatusCode::OK)
    }

    #[tokio::test]
    async fn the_activity_log_records_refusals_sign_outs_and_changes_without_secrets() {
        let memory = std::sync::Arc::new(Memory::default());
        let real = Service::new(
            Router::new()
                .hoop(CatchPanic::new())
                .hoop(FakeAuth)
                .hoop(WithSink(memory.clone()))
                .push(guarded_routes()),
        );
        // Stand-in handlers on real route patterns, behind the same hoops.
        let stubs = Service::new(
            Router::new()
                .hoop(FakeAuth)
                .hoop(WithSink(memory.clone()))
                .hoop(crate::audit::AuditMiddleware::default())
                .hoop(crate::access::AccessMiddleware)
                .push(Router::with_path("cameras").post(created))
                .push(Router::with_path("users/{id}").patch(ok))
                .push(Router::with_path("recordings/{id}/stream").get(ok)),
        );

        let s = send(&real, "POST", "cameras", "viewer", None, None).await;
        assert_eq!(s, StatusCode::FORBIDDEN);
        let s = send(&real, "POST", "auth/logout", "operator", None, None).await;
        assert_eq!(s, StatusCode::NO_CONTENT);
        let s = send(
            &stubs,
            "POST",
            "cameras",
            "admin",
            Some(serde_json::json!({"name": "Door", "password": "camera-secret"})),
            None,
        )
        .await;
        assert_eq!(s, StatusCode::CREATED);
        let s = send(
            &stubs,
            "PATCH",
            &format!("users/{ID}"),
            "admin",
            Some(serde_json::json!({"role": "operator", "password": "new-secret-1"})),
            None,
        )
        .await;
        assert_eq!(s, StatusCode::OK);
        // Only a clip's first range counts as a download.
        let clip = format!("recordings/{ID}/stream");
        send(&stubs, "GET", &clip, "viewer", None, Some("bytes=0-")).await;
        send(&stubs, "GET", &clip, "viewer", None, Some("bytes=5000-")).await;
        // Reads aren't recorded.
        send(&stubs, "GET", "cameras", "admin", None, None).await;

        let entries = memory.0.lock().unwrap().clone();
        let seen: Vec<_> = entries
            .iter()
            .map(|e| {
                (
                    e.action.as_str(),
                    e.outcome.as_str(),
                    e.actor_role.as_deref().unwrap_or(""),
                    e.resource_id.clone(),
                )
            })
            .collect();
        assert_eq!(seen.len(), 5, "{seen:?}");
        assert_eq!(seen[0], ("camera.create", "denied", "viewer", None));
        assert_eq!(seen[1].0, "auth.sign_out");
        assert_eq!(seen[1].1, "success");
        assert_eq!(seen[1].3, Some(entries[1].actor_id.unwrap().to_string()));
        assert_eq!(
            seen[2],
            ("camera.create", "success", "admin", Some("new-id".into()))
        );
        assert_eq!(
            seen[3],
            ("user.update", "success", "admin", Some(ID.into()))
        );
        assert_eq!(
            seen[4],
            ("clip.download", "success", "viewer", Some(ID.into()))
        );

        assert_eq!(
            entries[0].metadata["reason"],
            "your role does not have the cameras.write permission"
        );
        assert_eq!(entries[3].metadata["role"], "operator");
        assert_eq!(
            entries[3].metadata["fields"],
            serde_json::json!(["password", "role"])
        );
        let all = format!("{entries:?}");
        for secret in ["camera-secret", "new-secret-1", "t0k3n"] {
            assert!(!all.contains(secret), "{secret} was logged");
        }
    }

    #[tokio::test]
    async fn acknowledgements_are_logged_with_their_events() {
        let memory = std::sync::Arc::new(Memory::default());
        let stubs = Service::new(
            Router::new()
                .hoop(FakeAuth)
                .hoop(WithSink(memory.clone()))
                .hoop(crate::audit::AuditMiddleware::default())
                .hoop(crate::access::AccessMiddleware)
                .push(Router::with_path("events/acknowledge").post(ok))
                .push(Router::with_path("events/{id}/acknowledge").post(ok)),
        );
        let body = serde_json::json!({"event_ids": [ID], "note": "seen"});
        let s = send(
            &stubs,
            "POST",
            "events/acknowledge",
            "viewer",
            Some(body.clone()),
            None,
        )
        .await;
        assert_eq!(s, StatusCode::FORBIDDEN);
        let s = send(
            &stubs,
            "POST",
            "events/acknowledge",
            "operator",
            Some(body),
            None,
        )
        .await;
        assert_eq!(s, StatusCode::OK);
        let one = format!("events/{ID}/acknowledge");
        let s = send(&stubs, "POST", &one, "admin", None, None).await;
        assert_eq!(s, StatusCode::OK);

        let entries = memory.0.lock().unwrap().clone();
        let seen: Vec<_> = entries
            .iter()
            .map(|e| (e.action.as_str(), e.outcome.as_str(), e.resource_id.clone()))
            .collect();
        assert_eq!(
            seen,
            [
                ("event.acknowledge", "denied", None),
                ("event.acknowledge", "success", None),
                ("event.acknowledge", "success", Some(ID.into())),
            ]
        );
        assert_eq!(entries[1].metadata["event_ids"], serde_json::json!([ID]));
        assert_eq!(entries[1].resource_type, "event");
    }

    #[tokio::test]
    async fn an_unknown_role_is_refused_everything_but_its_own_account() {
        let service = Service::new(
            Router::new()
                .hoop(CatchPanic::new())
                .hoop(FakeAuth)
                .push(guarded_routes()),
        );
        let res = TestClient::get("http://localhost/cameras")
            .add_header("x-test-role", "owner", true)
            .send(&service)
            .await;
        assert_eq!(res.status_code, Some(StatusCode::FORBIDDEN));
    }
}

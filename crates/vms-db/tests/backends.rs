//! Migrations and the main repositories against PostgreSQL and MySQL.
//!
//! Set `REEFRAME_TEST_DATABASE_URLS` to one or more space-separated URLs of
//! empty databases; without it the test does nothing. CI sets it from service
//! containers. The test drops every table it finds, so never point it at real data.

use chrono::{Duration, Utc};
use sea_orm::{Database, DatabaseConnection};
use sea_orm_migration::MigratorTrait;
use uuid::Uuid;
use vms_db::{
    entities::camera::{LiveViewStream, MotionDetectionMode, RingBufferStorage},
    repos::{
        camera::CreateCamera,
        event::{CreateEvent, EventFilter},
        user::CreateUser,
    },
    AuditFilter, AuditRepo, CameraRepo, Crypto, EventsRepo, Migrator, OpenChunk, RecordingRepo,
    SettingsRepo, UserRepo,
};

#[tokio::test]
async fn migrations_and_repositories_work_on_external_databases() {
    let Ok(urls) = std::env::var("REEFRAME_TEST_DATABASE_URLS") else {
        eprintln!("REEFRAME_TEST_DATABASE_URLS is not set, skipping");
        return;
    };
    for url in urls.split_whitespace() {
        let backend = url.split(':').next().unwrap_or_default().to_owned();
        let db = Database::connect(url).await.expect("connect");
        // Down then up, so every migration's down path runs too.
        Migrator::fresh(&db).await.expect("fresh migrate");
        Migrator::refresh(&db)
            .await
            .unwrap_or_else(|e| panic!("{backend}: refresh: {e}"));
        exercise(&db).await;
        eprintln!("{backend}: ok");
    }
}

async fn exercise(db: &DatabaseConnection) {
    let users = UserRepo::new(db.clone());
    let admin = users
        .create_first(CreateUser {
            username: "admin".into(),
            password: "a-long-enough-password".into(),
            role: vms_db::entities::user::UserRole::Admin,
        })
        .await
        .unwrap()
        .expect("first admin");
    assert_eq!(users.count().await.unwrap(), 1);
    assert_eq!(
        users.get_by_username("admin").await.unwrap().unwrap().id,
        admin.id
    );
    let sign_in = Uuid::new_v4();
    let until = (Utc::now() + Duration::days(30)).fixed_offset();
    users
        .revoke_sign_in(sign_in, admin.id, until)
        .await
        .unwrap();
    assert!(users.is_sign_in_revoked(sign_in).await.unwrap());
    assert!(!users.is_sign_in_revoked(Uuid::new_v4()).await.unwrap());

    let cameras = CameraRepo::new(db.clone(), Crypto::from_key([7u8; 32]));
    let cam = cameras
        .create(CreateCamera {
            name: "Front door".into(),
            description: None,
            rtsp_url: "rtsp://192.0.2.10/stream".into(),
            sub_rtsp_url: None,
            manufacturer: None,
            model: None,
            username: Some("viewer".into()),
            password: Some("secret".into()),
            extra_config: serde_json::json!({}),
            ring_buffer_duration_secs: 300,
            ring_buffer_storage: RingBufferStorage::Memory,
            enabled: true,
            motion_detection_enabled: true,
            thumbnails_enabled: false,
            live_view_stream: LiveViewStream::Sub,
            motion_detection_mode: MotionDetectionMode::Keyframes,
            groups: vec!["Lobby".into(), " Lobby ".into(), "Floor 2".into()],
        })
        .await
        .unwrap();
    assert_eq!(cam.group_names(), ["Lobby", "Floor 2"]);
    cameras
        .set_stream_facts(
            cam.id,
            vms_db::repos::camera::StreamKind::Main,
            "H264",
            1920,
            1080,
        )
        .await
        .unwrap();
    let streams = cameras.get(cam.id).await.unwrap().unwrap().streams();
    assert_eq!(streams.main.map(|m| m.width), Some(1920));
    let decrypted = cameras.get_decrypted(cam.id).await.unwrap().unwrap();
    assert_eq!(decrypted.1.as_deref(), Some("secret"));

    let settings = SettingsRepo::new(db.clone());
    settings
        .upsert("recording.retention_days", serde_json::json!(14), false)
        .await
        .unwrap();
    settings
        .upsert("recording.retention_days", serde_json::json!(30), false)
        .await
        .unwrap();
    let row = settings
        .get("recording.retention_days")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.value, "30");

    let now = Utc::now().fixed_offset();
    let events = EventsRepo::new(db.clone());
    for i in 0..3 {
        events
            .record(CreateEvent {
                camera_id: cam.id,
                event_type: "motion".into(),
                payload: serde_json::json!({ "i": i }),
                occurred_at: now - Duration::seconds(i),
            })
            .await
            .unwrap();
    }
    let page = events
        .list(&EventFilter {
            camera_ids: vec![cam.id],
            acknowledged: Some(false),
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.events.len(), 2);
    assert!(page.next_cursor.is_some());

    let recordings = RecordingRepo::new(db.clone());
    let chunk = recordings
        .open_chunk(OpenChunk {
            camera_id: cam.id,
            file_path: format!("/var/lib/reeframe/{}/0.mp4", cam.id),
            chunk_index: 0,
            start_time: now - Duration::minutes(5),
            codec: Some("h264".into()),
        })
        .await
        .unwrap();
    let spans = recordings
        .spans_for_cameras(&[cam.id], now - Duration::hours(1), now)
        .await
        .unwrap();
    assert_eq!(spans.len(), 1);
    recordings.delete(chunk.id).await.unwrap();

    let audit = AuditRepo::new(db.clone());
    audit
        .append(&vms_core::AuditEntry {
            id: Uuid::new_v4(),
            occurred_at: Utc::now(),
            actor_id: Some(admin.id),
            actor_name: Some("admin".into()),
            actor_role: Some("admin".into()),
            client_addr: None,
            action: "camera.create".into(),
            resource_type: "camera".into(),
            resource_id: Some(cam.id.to_string()),
            resource_name: Some("Front door".into()),
            outcome: vms_core::AuditOutcome::Success,
            metadata: serde_json::json!({}),
        })
        .await
        .unwrap();
    let page = audit.list(&AuditFilter::default()).await.unwrap();
    assert_eq!(page.events.len(), 1);

    cameras.delete(cam.id).await.unwrap();
    assert!(cameras.list().await.unwrap().is_empty());
}

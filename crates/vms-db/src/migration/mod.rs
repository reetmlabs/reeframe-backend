use sea_orm_migration::prelude::*;

mod m20260101_000001_create_cameras;
mod m20260101_000002_create_sources;
mod m20260101_000003_create_destinations;
mod m20260101_000004_create_contacts;
mod m20260101_000005_create_contact_lists;
mod m20260101_000006_create_contact_list_members;
mod m20260101_000007_create_pipelines;
mod m20260101_000008_create_pipeline_triggers;
mod m20260101_000009_create_pipeline_nodes;
mod m20260101_000010_create_pipeline_edges;
mod m20260101_000011_create_pipeline_runs;
mod m20260101_000012_create_run_node_results;
mod m20260101_000013_create_pipeline_source_refs;
mod m20260101_000014_create_pipeline_camera_refs;
mod m20260101_000015_add_sub_rtsp_url;
mod m20260101_000016_add_camera_codec;
mod m20260101_000017_create_users;
mod m20260101_000018_create_api_keys;
mod m20260101_000019_create_recordings;
mod m20260101_000020_create_export_jobs;
mod m20260101_000021_create_settings;
mod m20260101_000022_create_tile_profiles;
mod m20260101_000023_create_tile_formations;
mod m20260101_000024_create_tile_camera_bindings;
mod m20260101_000025_create_profile_site_assignments;
mod m20260101_000026_create_events;
mod m20260101_000027_add_camera_retention_policy;
mod m20260101_000028_create_daily_recording_coverage;
mod m20260101_000029_add_desired_recording;
mod m20260101_000030_add_pipeline_trigger_last_error;
mod m20260101_000031_add_pipeline_validation_issues;
mod m20260101_000032_add_pipeline_trigger_unresolved_reference;
mod m20260101_000033_add_pipeline_node_unresolved_reference;
mod m20260101_000034_add_pipeline_camera_ref_ring_buffer_secs;
mod m20260101_000035_add_camera_timezone;
mod m20260101_000036_add_camera_motion_detection_enabled;
mod m20260101_000037_add_camera_thumbnails_enabled;
mod m20260101_000038_turn_off_motion_detection_by_default;
mod m20260101_000039_add_camera_live_view_stream;
mod m20260101_000040_add_camera_motion_detection_mode;
mod m20260101_000041_four_user_roles;
mod m20260101_000042_create_audit_events;
mod m20260101_000043_add_event_acknowledgement;
mod m20260101_000044_add_audit_target_name;
mod m20260101_000045_add_system_events;
mod m20260101_000046_add_user_tokens_revoked_at;
mod m20260101_000047_drop_startup_only_settings;
mod m20260101_000048_add_camera_groups_and_stream_facts;
mod m20260101_000049_create_revoked_sign_ins;

pub struct Migrator;

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(m20260101_000001_create_cameras::Migration),
            Box::new(m20260101_000002_create_sources::Migration),
            Box::new(m20260101_000003_create_destinations::Migration),
            Box::new(m20260101_000004_create_contacts::Migration),
            Box::new(m20260101_000005_create_contact_lists::Migration),
            Box::new(m20260101_000006_create_contact_list_members::Migration),
            Box::new(m20260101_000007_create_pipelines::Migration),
            Box::new(m20260101_000008_create_pipeline_triggers::Migration),
            Box::new(m20260101_000009_create_pipeline_nodes::Migration),
            Box::new(m20260101_000010_create_pipeline_edges::Migration),
            Box::new(m20260101_000011_create_pipeline_runs::Migration),
            Box::new(m20260101_000012_create_run_node_results::Migration),
            Box::new(m20260101_000013_create_pipeline_source_refs::Migration),
            Box::new(m20260101_000014_create_pipeline_camera_refs::Migration),
            Box::new(m20260101_000015_add_sub_rtsp_url::Migration),
            Box::new(m20260101_000016_add_camera_codec::Migration),
            Box::new(m20260101_000017_create_users::Migration),
            Box::new(m20260101_000018_create_api_keys::Migration),
            Box::new(m20260101_000019_create_recordings::Migration),
            Box::new(m20260101_000020_create_export_jobs::Migration),
            Box::new(m20260101_000021_create_settings::Migration),
            Box::new(m20260101_000022_create_tile_profiles::Migration),
            Box::new(m20260101_000023_create_tile_formations::Migration),
            Box::new(m20260101_000024_create_tile_camera_bindings::Migration),
            Box::new(m20260101_000025_create_profile_site_assignments::Migration),
            Box::new(m20260101_000026_create_events::Migration),
            Box::new(m20260101_000027_add_camera_retention_policy::Migration),
            Box::new(m20260101_000028_create_daily_recording_coverage::Migration),
            Box::new(m20260101_000029_add_desired_recording::Migration),
            Box::new(m20260101_000030_add_pipeline_trigger_last_error::Migration),
            Box::new(m20260101_000031_add_pipeline_validation_issues::Migration),
            Box::new(m20260101_000032_add_pipeline_trigger_unresolved_reference::Migration),
            Box::new(m20260101_000033_add_pipeline_node_unresolved_reference::Migration),
            Box::new(m20260101_000034_add_pipeline_camera_ref_ring_buffer_secs::Migration),
            Box::new(m20260101_000035_add_camera_timezone::Migration),
            Box::new(m20260101_000036_add_camera_motion_detection_enabled::Migration),
            Box::new(m20260101_000037_add_camera_thumbnails_enabled::Migration),
            Box::new(m20260101_000038_turn_off_motion_detection_by_default::Migration),
            Box::new(m20260101_000039_add_camera_live_view_stream::Migration),
            Box::new(m20260101_000040_add_camera_motion_detection_mode::Migration),
            Box::new(m20260101_000041_four_user_roles::Migration),
            Box::new(m20260101_000042_create_audit_events::Migration),
            Box::new(m20260101_000043_add_event_acknowledgement::Migration),
            Box::new(m20260101_000044_add_audit_target_name::Migration),
            Box::new(m20260101_000045_add_system_events::Migration),
            Box::new(m20260101_000046_add_user_tokens_revoked_at::Migration),
            Box::new(m20260101_000047_drop_startup_only_settings::Migration),
            Box::new(m20260101_000048_add_camera_groups_and_stream_facts::Migration),
            Box::new(m20260101_000049_create_revoked_sign_ins::Migration),
        ]
    }
}

/// Default for a TEXT or JSON column. MySQL takes those only as an expression
/// default, which SQLite refuses in `ADD COLUMN`, so only MySQL gets the parentheses.
fn text_default(manager: &SchemaManager<'_>, value: &str) -> Expr {
    if manager.get_database_backend() == sea_orm::DbBackend::MySql {
        Expr::cust(format!("('{}')", value.replace('\'', "''")))
    } else {
        Expr::value(value)
    }
}

/// TEXT, or VARCHAR(191) on MySQL, which can't index a TEXT column without a prefix length.
fn indexed_text<'a>(manager: &SchemaManager<'_>, def: &'a mut ColumnDef) -> &'a mut ColumnDef {
    if manager.get_database_backend() == sea_orm::DbBackend::MySql {
        def.string_len(191)
    } else {
        def.text()
    }
}

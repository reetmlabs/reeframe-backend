use salvo::prelude::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use vms_db::{
    entities::source::{self, SourceType},
    repos::source::{CreateSource, UpdateSource},
    repos::CREDENTIAL_FIELDS,
};

use crate::{
    error::{parse_body, parse_id, ApiError},
    reply::Created,
    state::AppState,
};

/// A trigger left with an unresolved reference by a source delete/disable.
#[derive(Serialize, salvo::oapi::ToSchema)]
struct AffectedTriggerDto {
    trigger_id: Uuid,
    pipeline_id: Uuid,
}

impl From<vms_core::pipeline::PipelineTrigger> for AffectedTriggerDto {
    fn from(t: vms_core::pipeline::PipelineTrigger) -> Self {
        Self {
            trigger_id: t.id,
            pipeline_id: t.pipeline_id,
        }
    }
}

// -- Credential masking --

fn mask_config(mut config: serde_json::Value) -> serde_json::Value {
    if let serde_json::Value::Object(ref mut map) = config {
        for &key in CREDENTIAL_FIELDS {
            if map.contains_key(key) {
                map.insert(key.to_owned(), serde_json::Value::String("***".to_owned()));
            }
        }
    }
    config
}

// -- DTOs --

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct SourceDto {
    pub id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub source_type: SourceType,
    /// Credential fields are replaced with `"***"`.
    pub config: serde_json::Value,
    pub enabled: bool,
    pub created_at: chrono::DateTime<chrono::FixedOffset>,
    pub updated_at: chrono::DateTime<chrono::FixedOffset>,
}

/// Config key of a webhook source's secret, sent in `X-Webhook-Secret`.
const WEBHOOK_SECRET: &str = "shared_secret";
/// Shortest webhook secret accepted from a user.
const MIN_WEBHOOK_SECRET_LEN: usize = 16;

fn check_webhook_secret(secret: &str) -> Result<(), ApiError> {
    if secret.chars().count() < MIN_WEBHOOK_SECRET_LEN {
        return Err(ApiError::bad_request(format!(
            "shared_secret must be at least {MIN_WEBHOOK_SECRET_LEN} characters"
        )));
    }
    Ok(())
}

/// Checks the webhook secret in `config`, or puts a generated one there and
/// returns it when there is none.
fn ensure_webhook_secret(config: &mut serde_json::Value) -> Result<Option<String>, ApiError> {
    let map = config
        .as_object_mut()
        .ok_or_else(|| ApiError::bad_request("config must be a JSON object"))?;
    match map.get(WEBHOOK_SECRET).and_then(|v| v.as_str()) {
        Some(s) if !s.is_empty() => check_webhook_secret(s).map(|_| None),
        _ => {
            // Two random v4 UUIDs: 244 bits from the OS generator.
            let secret = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
            map.insert(WEBHOOK_SECRET.into(), secret.clone().into());
            Ok(Some(secret))
        }
    }
}

impl From<source::Model> for SourceDto {
    fn from(m: source::Model) -> Self {
        Self {
            id: m.id,
            name: m.name,
            description: m.description,
            source_type: m.source_type,
            config: mask_config(m.config),
            enabled: m.enabled,
            created_at: m.created_at,
            updated_at: m.updated_at,
        }
    }
}

#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct CreateSourceBody {
    pub name: String,
    pub description: Option<String>,
    pub source_type: SourceType,
    /// Credential fields should be plaintext; the server encrypts before storage.
    pub config: Option<serde_json::Value>,
    pub enabled: Option<bool>,
}

/// All fields are optional; only supplied fields are updated.
#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct UpdateSourceBody {
    pub name: Option<String>,
    pub description: Option<String>,
    pub source_type: Option<SourceType>,
    pub config: Option<serde_json::Value>,
    pub enabled: Option<bool>,
}

// -- Handlers --

/// GET /sources
#[endpoint]
pub async fn list_sources(depot: &mut Depot) -> Result<Json<Vec<SourceDto>>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let sources = state.source_repo.list().await?;
    Ok(Json(sources.into_iter().map(SourceDto::from).collect()))
}

/// POST /sources
#[endpoint(request_body = CreateSourceBody)]
pub async fn create_source(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Created<SourceDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let body: CreateSourceBody = parse_body(req).await?;
    let mut config = body.config.unwrap_or_else(|| serde_json::json!({}));
    let generated = if body.source_type == SourceType::Webhook {
        ensure_webhook_secret(&mut config)?
    } else {
        None
    };

    let input = CreateSource {
        name: body.name,
        description: body.description,
        source_type: body.source_type,
        config,
        enabled: body.enabled.unwrap_or(true),
    };

    let source = state.source_repo.create(input).await?;
    let mut dto = SourceDto::from(source);
    // Shown once, so the sender can be set up; reads mask it like any credential.
    if let Some(secret) = generated {
        dto.config[WEBHOOK_SECRET] = secret.into();
    }
    Ok(Created(dto))
}

/// GET /sources/{id}
#[endpoint]
pub async fn get_source(req: &mut Request, depot: &mut Depot) -> Result<Json<SourceDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    let source = state
        .source_repo
        .get(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("source {id} not found")))?;
    Ok(Json(SourceDto::from(source)))
}

/// Response for `PATCH /sources/{id}`: the updated source, plus any
/// triggers whose unresolved-reference status changed as a side effect of
/// this update (only non-empty when `enabled` was flipped).
#[derive(Serialize, salvo::oapi::ToSchema)]
struct UpdateSourceResponse {
    #[serde(flatten)]
    source: SourceDto,
    affected_triggers: Vec<AffectedTriggerDto>,
}

/// PATCH /sources/{id}
#[endpoint(request_body = UpdateSourceBody)]
pub async fn update_source(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<UpdateSourceResponse>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    let body: UpdateSourceBody = parse_body(req).await?;
    if let Some(secret) = body
        .config
        .as_ref()
        .and_then(|c| c.get(WEBHOOK_SECRET))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty() && *s != "***")
    {
        check_webhook_secret(secret)?;
    }

    let was_enabled = state
        .source_repo
        .get(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("source {id} not found")))?
        .enabled;

    let input = UpdateSource {
        name: body.name,
        description: body.description.map(Some),
        source_type: body.source_type,
        config: body.config,
        enabled: body.enabled,
    };

    let source = state.source_repo.update(id, input).await?;

    // Only an actual enabled/disabled transition marks or clears dependent
    // triggers and gates the source's resource. Other field changes leave
    // them alone.
    let affected = match (was_enabled, source.enabled) {
        (true, false) => {
            state.resource_manager.disable_source(id).await;
            state.pipeline_repo.mark_source_disabled(id).await?
        }
        (false, true) => {
            state.resource_manager.enable_source(id).await?;
            state.pipeline_repo.clear_source_unresolved(id).await?
        }
        _ => Vec::new(),
    };
    state.refresh_pipelines().await?;

    Ok(Json(UpdateSourceResponse {
        source: SourceDto::from(source),
        affected_triggers: affected.into_iter().map(AffectedTriggerDto::from).collect(),
    }))
}

/// DELETE /sources/{id}
#[endpoint]
pub async fn delete_source(
    req: &mut Request,
    depot: &mut Depot,
    res: &mut Response,
) -> Result<(), ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;

    // Triggers that pointed at this source are unlinked and marked
    // unresolved, so they neither block the delete nor get dropped.
    let affected = state.pipeline_repo.unlink_deleted_source(id).await?;
    state.source_repo.delete(id).await?;
    state.refresh_pipelines().await?;

    res.render(Json(
        affected
            .into_iter()
            .map(AffectedTriggerDto::from)
            .collect::<Vec<_>>(),
    ));
    Ok(())
}

#[cfg(test)]
mod webhook_secret_tests {
    use super::*;

    #[test]
    fn a_missing_secret_is_generated_and_a_short_one_refused() {
        let mut config = serde_json::json!({});
        let generated = ensure_webhook_secret(&mut config).unwrap().unwrap();
        assert_eq!(generated.len(), 64);
        assert_eq!(config[WEBHOOK_SECRET], generated);

        let mut blank = serde_json::json!({ "shared_secret": "" });
        assert!(ensure_webhook_secret(&mut blank).unwrap().is_some());

        let mut own = serde_json::json!({ "shared_secret": "a-long-enough-secret" });
        assert!(ensure_webhook_secret(&mut own).unwrap().is_none());
        assert_eq!(own[WEBHOOK_SECRET], "a-long-enough-secret");

        let mut short = serde_json::json!({ "shared_secret": "short" });
        assert!(ensure_webhook_secret(&mut short).is_err());
    }
}

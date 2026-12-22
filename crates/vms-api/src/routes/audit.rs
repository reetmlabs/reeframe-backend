//! The activity log for the desktop app's Audit area (`audit.read`: Admin,
//! Auditor), and the Pro endpoints, which answer with the `pro_required`
//! error on Community through [`vms_core::audit::AuditCompliance`].

use salvo::prelude::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use vms_core::audit::{
    check_retention, find_action, AuditExportRequest, RedactionRequest, ACTIONS,
    DEFAULT_RETENTION_DAYS,
};
use vms_db::entities::audit_event;
use vms_db::AuditFilter;

use crate::{
    error::{parse_body, ApiError},
    state::AppState,
};

/// The setting that holds the activity log's retention in days.
pub const RETENTION_SETTING: &str = "audit.retention_days";

/// The page size when `limit` isn't given.
const DEFAULT_PAGE: u64 = 50;

// -- DTOs --

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct AuditEventDto {
    pub id: Uuid,
    pub occurred_at: chrono::DateTime<chrono::FixedOffset>,
    pub user_id: Option<Uuid>,
    pub user_name: Option<String>,
    pub user_role: Option<String>,
    pub action: String,
    /// The action's display label; the action name for an unknown action.
    pub action_label: String,
    pub target_type: String,
    pub target_id: Option<String>,
    /// The target's name when the entry was written, such as a camera's name.
    pub target_name: Option<String>,
    /// `"success"`, `"denied"` or `"failed"`.
    pub result: String,
    pub client_addr: Option<String>,
    /// Names of the fields a request sent, a few safe values, and the reason
    /// for a refusal or failure. Never passwords, tokens or secrets.
    pub detail: serde_json::Value,
}

impl From<audit_event::Model> for AuditEventDto {
    fn from(m: audit_event::Model) -> Self {
        let action_label = find_action(&m.action)
            .map(|a| a.label.to_owned())
            .unwrap_or_else(|| m.action.clone());
        Self {
            id: m.id,
            occurred_at: m.occurred_at,
            user_id: m.actor_id,
            user_name: m.actor_name,
            user_role: m.actor_role,
            action: m.action,
            action_label,
            target_type: m.target_type,
            target_id: m.target_id,
            target_name: m.target_name,
            result: m.result,
            client_addr: m.client_addr,
            detail: m.detail,
        }
    }
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct AuditPageDto {
    /// Newest first.
    pub events: Vec<AuditEventDto>,
    /// Pass as `cursor` for the next page; `null` on the last page.
    pub next_cursor: Option<String>,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct AuditActionDto {
    pub name: &'static str,
    pub label: &'static str,
    pub target_type: &'static str,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct AuditSettingsDto {
    pub retention_days: u32,
    /// The longest retention this edition allows; longer answers
    /// `pro_required`.
    pub max_retention_days: u32,
    pub tamper_proof: bool,
}

#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct UpdateAuditSettingsBody {
    pub retention_days: u64,
}

// -- Handlers --

/// GET /audit/events
#[endpoint(parameters(
    ("from" = Option<String>, Query, description = "Entries at or after this time (RFC 3339)."),
    ("to" = Option<String>, Query, description = "Entries before this time (RFC 3339)."),
    ("user" = Option<String>, Query, description = "A user id, or a user name as the entry shows it."),
    ("action" = Option<String>, Query, description = "One action name, or several separated by commas (see /audit/actions)."),
    ("target_type" = Option<String>, Query, description = "Such as camera or user."),
    ("target_id" = Option<String>, Query, description = "The target id."),
    ("result" = Option<String>, Query, description = "success, denied or failed."),
    ("q" = Option<String>, Query, description = "Text in the user name, action, target or client address, ignoring case; also matches action labels."),
    ("cursor" = Option<String>, Query, description = "The next_cursor of the previous page."),
    ("limit" = Option<u32>, Query, description = "Page size, 1 to 200 (default 50)."),
))]
pub async fn list_events(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<AuditPageDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let filter = filter_from(req)?;
    let page = state.audit_repo.list(&filter).await?;
    Ok(Json(AuditPageDto {
        events: page.events.into_iter().map(AuditEventDto::from).collect(),
        next_cursor: page.next_cursor.map(|c| c.to_string()),
    }))
}

/// GET /audit/actions
#[endpoint]
pub async fn list_actions() -> Json<Vec<AuditActionDto>> {
    Json(
        ACTIONS
            .iter()
            .map(|a| AuditActionDto {
                name: a.name,
                label: a.label,
                target_type: a.target_type,
            })
            .collect(),
    )
}

/// GET /audit/settings
#[endpoint]
pub async fn get_settings(depot: &mut Depot) -> Result<Json<AuditSettingsDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    Ok(Json(settings(state).await?))
}

/// PATCH /audit/settings
///
/// A retention past the edition's limit answers `pro_required`.
#[endpoint(request_body = UpdateAuditSettingsBody)]
pub async fn update_settings(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<AuditSettingsDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let body: UpdateAuditSettingsBody = parse_body(req).await?;
    let days = check_retention(state.audit_compliance.as_ref(), body.retention_days)
        .map_err(config_or_pro_error)?;
    state
        .settings_repo
        .upsert(RETENTION_SETTING, days.into(), false)
        .await?;
    Ok(Json(settings(state).await?))
}

/// POST /audit/export (Pro), with an [`AuditExportRequest`]
///
/// The matching entries as a file download: CSV, or a JSON array of entries
/// shaped like those of `GET /audit/events`. Community answers 403
/// `pro_required` with feature `audit.export`.
#[endpoint(request_body = AuditExportRequest)]
pub async fn export(req: &mut Request, depot: &mut Depot) -> Result<ExportFile, ApiError> {
    let body: AuditExportRequest = parse_body(req).await?;
    body.check().map_err(config_or_pro_error)?;
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    Ok(ExportFile(state.audit_compliance.export(&body).await?))
}

/// The export as a download.
pub struct ExportFile(pub vms_core::audit::AuditExportFile);

impl Scribe for ExportFile {
    fn render(self, res: &mut Response) {
        let file = self.0;
        // The name comes from the Pro build, but keep it a plain header value.
        let name: String = file
            .file_name
            .chars()
            .filter(|c| c.is_ascii_graphic() && *c != '"' && *c != '\\')
            .collect();
        let _ = res.add_header(
            salvo::http::header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{name}\""),
            true,
        );
        let _ = res.add_header(salvo::http::header::CONTENT_TYPE, file.content_type, true);
        let _ = res.write_body(file.body);
    }
}

impl salvo::oapi::EndpointOutRegister for ExportFile {
    fn register(components: &mut salvo::oapi::Components, operation: &mut salvo::oapi::Operation) {
        use salvo::oapi::{BasicType, Content, Object, Response, ToSchema};
        let entries = Vec::<AuditEventDto>::to_schema(components);
        let response = Response::new("The export file, as an attachment")
            .add_content(
                "text/csv",
                Content::new(Object::with_type(BasicType::String)),
            )
            .add_content("application/json", Content::new(entries));
        operation.responses.insert("200", response);
    }
}

/// GET /audit/reports (Pro)
///
/// Community answers 403 `pro_required` with feature
/// `audit.compliance_reports`.
#[endpoint]
pub async fn reports(
    depot: &mut Depot,
) -> Result<Json<vms_core::audit::ComplianceReports>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    Ok(Json(state.audit_compliance.reports().await?))
}

/// POST /audit/redactions (Pro), with a [`RedactionRequest`]
#[endpoint(request_body = RedactionRequest)]
pub async fn redact(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<serde_json::Value>, ApiError> {
    let body: RedactionRequest = parse_body(req).await?;
    body.check().map_err(config_or_pro_error)?;
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    Ok(Json(state.audit_compliance.redact(&body).await?))
}

// -- Helpers --

/// The retention in days the activity log keeps now.
pub async fn retention_days(state: &AppState) -> Result<u32, ApiError> {
    let stored = state.settings_repo.get(RETENTION_SETTING).await?;
    Ok(stored
        .and_then(|row| serde_json::from_str::<serde_json::Value>(&row.value).ok())
        .and_then(|v| v.as_u64())
        .and_then(|v| u32::try_from(v).ok())
        .unwrap_or(DEFAULT_RETENTION_DAYS))
}

async fn settings(state: &AppState) -> Result<AuditSettingsDto, ApiError> {
    Ok(AuditSettingsDto {
        retention_days: retention_days(state).await?,
        max_retention_days: state.audit_compliance.max_retention_days(),
        tamper_proof: state.audit_compliance.tamper_proof(),
    })
}

/// A rejected retention or Pro request: `pro_required` past the limit, else 400.
pub fn config_or_pro_error(e: vms_core::VmsError) -> ApiError {
    match e {
        vms_core::VmsError::Config(message) => ApiError::bad_request(message),
        other => ApiError::from(other),
    }
}

/// The filter from the query string.
fn filter_from(req: &Request) -> Result<AuditFilter, ApiError> {
    let text = |name: &str| {
        req.query::<String>(name)
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
    };
    let time = |name: &str| -> Result<_, ApiError> {
        text(name)
            .map(|v| {
                chrono::DateTime::parse_from_rfc3339(&v).map_err(|_| {
                    ApiError::bad_request(format!("{name}: expected an RFC 3339 time"))
                })
            })
            .transpose()
    };
    let result = text("result");
    if let Some(r) = &result {
        if vms_core::AuditOutcome::parse(r).is_none() {
            return Err(ApiError::bad_request(
                "result: expected success, denied or failed",
            ));
        }
    }
    let before = text("cursor")
        .map(|c| {
            c.parse::<i64>()
                .map_err(|_| ApiError::bad_request("cursor: not a cursor from this API"))
        })
        .transpose()?;
    let limit = text("limit")
        .map(|l| {
            l.parse::<u64>()
                .ok()
                .filter(|l| (1..=vms_db::repos::audit::MAX_PAGE).contains(l))
                .ok_or_else(|| {
                    ApiError::bad_request(format!(
                        "limit: expected 1 to {}",
                        vms_db::repos::audit::MAX_PAGE
                    ))
                })
        })
        .transpose()?
        .unwrap_or(DEFAULT_PAGE);
    Ok(AuditFilter {
        from: time("from")?,
        to: time("to")?,
        user: text("user"),
        actions: text("action")
            .map(|a| {
                a.split(',')
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default(),
        target_type: text("target_type"),
        target_id: text("target_id"),
        result,
        search: text("q"),
        before,
        limit,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(query: &str) -> Request {
        let mut req = Request::default();
        *req.uri_mut() = format!("http://localhost/audit/events?{query}")
            .parse()
            .unwrap();
        req
    }

    #[test]
    fn the_query_string_becomes_a_filter() {
        let f = filter_from(&request(
            "from=2026-12-01T00:00:00Z&user=alice&action=camera.update,camera.delete\
             &result=denied&q=door&cursor=42&limit=10",
        ))
        .unwrap();
        assert_eq!(f.user.as_deref(), Some("alice"));
        assert_eq!(f.actions, ["camera.update", "camera.delete"]);
        assert_eq!(f.result.as_deref(), Some("denied"));
        assert_eq!(f.search.as_deref(), Some("door"));
        assert_eq!((f.before, f.limit), (Some(42), 10));
        assert!(f.from.is_some() && f.to.is_none());
        assert_eq!(filter_from(&request("")).unwrap().limit, DEFAULT_PAGE);
    }

    #[test]
    fn bad_query_values_answer_400() {
        for q in [
            "from=yesterday",
            "result=maybe",
            "cursor=abc",
            "limit=0",
            "limit=1000",
        ] {
            let e = filter_from(&request(q)).unwrap_err();
            assert_eq!(e.status, StatusCode::BAD_REQUEST, "{q}");
        }
    }
}

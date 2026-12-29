use salvo::prelude::*;
use uuid::Uuid;
use vms_core::VmsError;

/// API-level error: an HTTP status code plus a JSON body.
///
/// Most errors are `{"error": "..."}`. A role that lacks a permission gets
/// 403 `{"error": "...", "code": "forbidden", "permission": "cameras.write"}`,
/// and a Pro feature on Community gets 403 `{"code": "pro_required",
/// "message": "...", "feature": "...", "learn_more_url": "..."}` (the URL only
/// when set), which the desktop app shows as it is.
///
/// Implements `Writer` so handlers can return it as the `Err` arm of their
/// `Result` and Salvo renders it directly.
#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub message: String,
    pub kind: ErrorKind,
}

/// Which body an [`ApiError`] renders.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorKind {
    Plain,
    /// The role lacks this permission (its dotted name), when known.
    Forbidden {
        permission: Option<&'static str>,
    },
    /// A Pro feature, by id.
    ProRequired {
        feature: String,
        learn_more_url: Option<String>,
    },
    /// Try again after this many seconds, sent as `Retry-After`.
    RetryAfter {
        secs: u64,
    },
    /// A machine-readable reason, sent as `code`.
    Code(&'static str),
}

/// Where the `pro_required` error points for more about Pro; `None` leaves
/// `learn_more_url` out until there is a page for it.
pub const PRO_LEARN_MORE_URL: Option<&str> = None;

impl ApiError {
    fn plain(status: StatusCode, msg: impl Into<String>) -> Self {
        Self {
            status,
            message: msg.into(),
            kind: ErrorKind::Plain,
        }
    }

    /// `status` with `{"error": msg, "code": code}`.
    pub fn with_code(status: StatusCode, code: &'static str, msg: impl Into<String>) -> Self {
        Self {
            status,
            message: msg.into(),
            kind: ErrorKind::Code(code),
        }
    }

    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self::plain(StatusCode::BAD_REQUEST, msg)
    }

    /// 403 for a role without `permission`.
    pub fn missing_permission(permission: vms_core::rbac::Permission) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            message: format!(
                "your role does not have the {} permission",
                permission.as_str()
            ),
            kind: ErrorKind::Forbidden {
                permission: Some(permission.as_str()),
            },
        }
    }

    /// 403 `pro_required` for a Pro feature.
    pub fn pro_required(feature: vms_core::pro::ProFeature) -> Self {
        Self::from(feature.error())
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        Self::plain(StatusCode::NOT_FOUND, msg)
    }

    pub fn unauthorized(msg: impl Into<String>) -> Self {
        Self::plain(StatusCode::UNAUTHORIZED, msg)
    }

    pub fn conflict(msg: impl Into<String>) -> Self {
        Self::plain(StatusCode::CONFLICT, msg)
    }

    pub fn forbidden(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            message: msg.into(),
            kind: ErrorKind::Forbidden { permission: None },
        }
    }

    pub fn too_many_requests(msg: impl Into<String>, retry_after_secs: u64) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            message: msg.into(),
            kind: ErrorKind::RetryAfter {
                secs: retry_after_secs,
            },
        }
    }

    pub fn internal(msg: impl Into<String>) -> Self {
        let message = msg.into();
        tracing::error!(error = %message, "internal server error");
        Self::plain(StatusCode::INTERNAL_SERVER_ERROR, message)
    }

    /// The JSON body.
    pub fn body(&self) -> serde_json::Value {
        match &self.kind {
            ErrorKind::Plain | ErrorKind::RetryAfter { .. } => {
                serde_json::json!({"error": self.message})
            }
            ErrorKind::Code(code) => serde_json::json!({"error": self.message, "code": code}),
            ErrorKind::Forbidden { permission } => {
                let mut body = serde_json::json!({"error": self.message, "code": "forbidden"});
                if let Some(p) = permission {
                    body["permission"] = (*p).into();
                }
                body
            }
            ErrorKind::ProRequired {
                feature,
                learn_more_url,
            } => {
                let mut body = serde_json::json!({
                    "code": "pro_required",
                    "message": self.message,
                    "feature": feature,
                });
                if let Some(url) = learn_more_url {
                    body["learn_more_url"] = url.clone().into();
                }
                body
            }
        }
    }
}

#[async_trait]
impl Writer for ApiError {
    async fn write(self, _req: &mut Request, _depot: &mut Depot, res: &mut Response) {
        res.status_code(self.status);
        if let ErrorKind::RetryAfter { secs } = self.kind {
            let _ = res.add_header("retry-after", secs.to_string(), true);
        }
        res.render(Json(self.body()));
    }
}

/// Every endpoint that can fail lists the shared error responses, which
/// [`crate::openapi`] defines once under `components/responses`.
impl salvo::oapi::EndpointOutRegister for ApiError {
    fn register(_components: &mut salvo::oapi::Components, operation: &mut salvo::oapi::Operation) {
        for (status, name) in [
            ("400", "BadRequest"),
            ("401", "Unauthorized"),
            ("403", "ForbiddenOrPro"),
            ("404", "NotFound"),
            ("409", "Conflict"),
            ("500", "Internal"),
        ] {
            operation
                .responses
                .insert(status, salvo::oapi::Ref::from_response_name(name));
        }
    }
}

impl From<VmsError> for ApiError {
    fn from(e: VmsError) -> Self {
        match e {
            VmsError::ProRequired { feature, message } => {
                return Self {
                    status: StatusCode::FORBIDDEN,
                    message,
                    kind: ErrorKind::ProRequired {
                        feature,
                        learn_more_url: PRO_LEARN_MORE_URL.map(str::to_owned),
                    },
                }
            }
            VmsError::Forbidden(message) => return Self::forbidden(message),
            _ => {}
        }
        let status = match &e {
            VmsError::CameraNotFound(_)
            | VmsError::SourceNotFound(_)
            | VmsError::DestinationNotFound(_)
            | VmsError::PipelineNotFound(_)
            | VmsError::UserNotFound(_)
            | VmsError::ApiKeyNotFound(_)
            | VmsError::NodeNotFound(_)
            | VmsError::EdgeNotFound(_)
            | VmsError::TriggerNotFound(_)
            | VmsError::ContactNotFound(_)
            | VmsError::ContactListNotFound(_)
            | VmsError::RecordingNotFound(_)
            | VmsError::TileProfileNotFound(_)
            | VmsError::TileFormationNotFound(_)
            | VmsError::NotFound(_) => StatusCode::NOT_FOUND,

            VmsError::Unauthorized(_) => StatusCode::UNAUTHORIZED,

            VmsError::Forbidden(_) | VmsError::ProRequired { .. } => StatusCode::FORBIDDEN,

            VmsError::Conflict(_) => StatusCode::CONFLICT,

            VmsError::DagValidation(_) | VmsError::ExpressionEval(_) => {
                StatusCode::UNPROCESSABLE_ENTITY
            }

            VmsError::Serialization(_) => StatusCode::BAD_REQUEST,

            VmsError::Transport { .. } => StatusCode::BAD_GATEWAY,

            VmsError::ActorDied => StatusCode::SERVICE_UNAVAILABLE,

            VmsError::Database(_)
            | VmsError::Media(_)
            | VmsError::Source(_)
            | VmsError::Encryption(_)
            | VmsError::Config(_)
            | VmsError::Io(_)
            | VmsError::Template(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };

        if status == StatusCode::INTERNAL_SERVER_ERROR {
            tracing::error!(error = %e, "internal server error");
        }

        Self::plain(status, e.to_string())
    }
}

// -- Shared handler helpers --

/// Extract and parse the `{id}` path parameter as a UUID.
pub(crate) fn parse_id(req: &mut Request) -> Result<Uuid, ApiError> {
    let s: String = req.param("id").unwrap_or_default();
    s.parse::<Uuid>()
        .map_err(|_| ApiError::bad_request("invalid id: expected UUID"))
}

/// Deserialize the request body as JSON, returning a 400 on parse failure.
pub(crate) async fn parse_body<T: serde::de::DeserializeOwned>(
    req: &mut Request,
) -> Result<T, ApiError> {
    req.parse_json::<T>()
        .await
        .map_err(|e| ApiError::bad_request(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pro_feature_answers_403_with_the_stable_pro_required_body() {
        let e = ApiError::pro_required(vms_core::pro::AUDIT_EXPORT);
        assert_eq!(e.status, StatusCode::FORBIDDEN);
        assert_eq!(
            e.body(),
            serde_json::json!({
                "code": "pro_required",
                "message": "Exporting the activity log requires Reeframe Pro.",
                "feature": "audit.export",
            })
        );
    }

    #[test]
    fn a_missing_permission_names_it_and_other_errors_stay_plain() {
        let e = ApiError::missing_permission(vms_core::rbac::Permission::CamerasWrite);
        assert_eq!(e.status, StatusCode::FORBIDDEN);
        assert_eq!(e.body()["code"], "forbidden");
        assert_eq!(e.body()["permission"], "cameras.write");
        assert_eq!(
            ApiError::not_found("no").body(),
            serde_json::json!({"error": "no"})
        );
    }
}

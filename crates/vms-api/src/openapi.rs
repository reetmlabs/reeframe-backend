//! The OpenAPI spec of the whole API, generated from the router, the
//! `#[endpoint]` attributes and the schema derives. `docs/openapi.yaml` is
//! its output, and a test fails when the committed file is stale; refresh it
//! with `UPDATE_OPENAPI=1 cargo test -p vms-api --lib openapi`.
//!
//! What the code can't say is added here once: the roles table (built from
//! [`vms_core::rbac`]), the shared error shapes, security and path
//! parameters.

use salvo::oapi::OpenApi;
use serde_json::{json, Map, Value};
use vms_core::rbac::Role;

const INTRO: &str = "The backend's REST API, generated from its code.

**Pro features.** The desktop app always shows every feature; the backend \
decides. A Pro feature on a Community backend answers `403` with the \
`ProRequired` body: key on `code`, show `message` as it is. Every Pro-gated \
endpoint uses this shape.

**Errors.** Most errors are `{\"error\": \"...\"}`. A role that lacks a \
permission gets `403` with the `Forbidden` body. An endpoint not in the \
backend's access table is Admin only.

**Roles.** Every user has one of four fixed roles, each with a fixed set of \
permissions (`GET /auth/me` lists the caller's; `GET /roles` lists them all). \
Every endpoint checks the caller's role and answers `403` when it lacks the \
permission.
";

/// The spec as YAML, as committed in `docs/openapi.yaml`.
pub fn yaml() -> String {
    serde_norway::to_string(&spec()).expect("the spec serializes")
}

/// The spec as JSON.
pub fn spec() -> Value {
    let doc = OpenApi::new("Reeframe backend API", env!("CARGO_PKG_VERSION"))
        .merge_router(&crate::routes::api_routes());
    let mut spec = serde_json::to_value(&doc).expect("the spec serializes");
    finish(&mut spec);
    spec
}

/// The session flow and DataChannel protocol, added to `POST /live/sessions`.
const LIVE_SESSIONS: &str = include_str!("routes/live_sessions.md");

fn finish(spec: &mut Value) {
    spec["info"]["description"] = format!("{INTRO}\n{}", roles_table()).into();
    spec["info"]["license"] = json!({"name": "Apache-2.0", "identifier": "Apache-2.0"});
    spec["servers"] = json!([{"url": "https://localhost:8080"}]);
    spec["security"] = json!([{"bearer": []}, {"apiKey": []}]);

    let components = object(&mut spec["components"]);
    let schemas = object(components.entry("schemas").or_insert_with(|| json!({})));
    schemas.extend(shared_schemas());
    components.insert(
        "responses".into(),
        Value::Object(shared_responses().into_iter().collect()),
    );
    components.insert(
        "securitySchemes".into(),
        json!({
            "bearer": {"type": "http", "scheme": "bearer", "bearerFormat": "JWT"},
            "apiKey": {"type": "apiKey", "in": "header", "name": "X-API-Key"}
        }),
    );

    rename_schemas(spec);
    let paths = object(&mut spec["paths"]);
    // Handler names used by more than one module get the module in front.
    let mut handlers: Vec<String> = Vec::new();
    for item in paths.values() {
        for op in item.as_object().into_iter().flat_map(|o| o.values()) {
            let id = op["operationId"].as_str().unwrap_or("");
            handlers.push(id.rsplit('.').next().unwrap_or("").to_owned());
        }
    }
    for (path, item) in paths.iter_mut() {
        let public = crate::routes::PUBLIC_PATHS.contains(&path.as_str());
        let params = path_params(path);
        for (method, operation) in object(item).iter_mut() {
            let op = object(operation);
            tidy(op);
            if public {
                op.insert("security".into(), json!([]));
            } else {
                describe_access(op, method, path);
            }
            add_path_params(op, &params);
            name_operation(op, &handlers);
            if path == "/live/sessions" && method == "post" {
                let d = op.get("description").and_then(Value::as_str).unwrap_or("");
                let d = format!("{d}\n\n{LIVE_SESSIONS}");
                op.insert("description".into(), d.into());
            }
        }
    }
}

/// Notes who may call an operation, from the access table: the permission
/// and the roles that have it, also as `x-permission`.
fn describe_access(op: &mut Map<String, Value>, method: &str, path: &str) {
    use crate::access::{rule, Rule};
    let Ok(method) = method.to_uppercase().parse::<salvo::http::Method>() else {
        return;
    };
    let (note, permission) = match rule(&method, path) {
        Rule::SignedIn => ("Any signed-in user.".to_owned(), None),
        Rule::AdminOnly => ("Admin only.".to_owned(), None),
        Rule::Need(p) => {
            let roles: Vec<&str> = Role::ALL
                .iter()
                .filter(|r| r.can(p))
                .map(|r| r.name())
                .collect();
            (
                format!("Needs `{}` ({}).", p.as_str(), roles.join(", ")),
                Some(p.as_str()),
            )
        }
    };
    let description = match op.get("description").and_then(Value::as_str) {
        Some(d) if !d.is_empty() => format!("{note}\n\n{d}"),
        _ => note,
    };
    op.insert("description".into(), description.into());
    if let Some(p) = permission {
        op.insert("x-permission".into(), p.into());
    }
}

/// Short operation ids from the handler's name (`list_cameras` becomes
/// `listCameras`), with the module in front when two handlers share a name,
/// and a summary from the name when the handler's docs give none.
fn name_operation(op: &mut Map<String, Value>, handlers: &[String]) {
    let full = op
        .get("operationId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let mut parts = full.rsplit('.');
    let handler = parts.next().unwrap_or("");
    let module = parts.next().unwrap_or("");
    let shared = handlers.iter().filter(|h| *h == handler).count() > 1;
    let id = if shared {
        camel(&format!("{module}_{handler}"))
    } else {
        camel(handler)
    };
    op.insert("operationId".into(), id.into());
    if !op.contains_key("summary") {
        let words = handler.replace('_', " ");
        let mut chars = words.chars();
        let summary = match chars.next() {
            Some(c) => c.to_uppercase().chain(chars).collect::<String>(),
            None => String::new(),
        };
        op.insert("summary".into(), summary.into());
    }
}

fn camel(snake: &str) -> String {
    let mut out = String::new();
    for (i, word) in snake.split('_').filter(|w| !w.is_empty()).enumerate() {
        let mut chars = word.chars();
        if let Some(c) = chars.next() {
            if i == 0 {
                out.push(c);
            } else {
                out.extend(c.to_uppercase());
            }
            out.push_str(chars.as_str());
        }
    }
    out
}

/// Schema names without their Rust module path and `Dto` suffix, such as
/// `Camera` for `vms_api.routes.cameras.CameraDto`. Two types that would
/// share a name keep their crate in front.
fn rename_schemas(spec: &mut Value) {
    let Some(schemas) = spec["components"]["schemas"].as_object() else {
        return;
    };
    let short = |full: &str| {
        let last = full.rsplit('.').next().unwrap_or(full);
        last.strip_suffix("Dto")
            .filter(|s| !s.is_empty())
            .unwrap_or(last)
            .to_owned()
    };
    let mut renames: Vec<(String, String)> = Vec::new();
    for full in schemas.keys() {
        let name = short(full);
        let shared = schemas.keys().filter(|k| short(k) == name).count() > 1;
        let name = if shared {
            let krate = full.split('.').next().unwrap_or("");
            camel(&format!("{}_{name}", krate.trim_start_matches("vms_")))
                .replace(|c: char| !c.is_alphanumeric(), "")
        } else {
            name
        };
        let name = {
            let mut c = name.chars();
            match c.next() {
                Some(first) => first.to_uppercase().chain(c).collect(),
                None => name,
            }
        };
        if name != *full {
            renames.push((full.clone(), name));
        }
    }
    let text = serde_json::to_string(spec).expect("the spec serializes");
    let mut text = text;
    for (from, to) in &renames {
        text = text.replace(
            &format!("\"#/components/schemas/{from}\""),
            &format!("\"#/components/schemas/{to}\""),
        );
    }
    *spec = serde_json::from_str(&text).expect("the spec parses");
    let schemas = object(&mut spec["components"]["schemas"]);
    for (from, to) in renames {
        if let Some(schema) = schemas.remove(&from) {
            schemas.insert(to, schema);
        }
    }
}

/// The value as an object, turning anything else into an empty one.
fn object(value: &mut Value) -> &mut Map<String, Value> {
    if !value.is_object() {
        *value = json!({});
    }
    value.as_object_mut().expect("an object")
}

/// The `{name}` segments of a path.
fn path_params(path: &str) -> Vec<String> {
    path.split('/')
        .filter_map(|s| s.strip_prefix('{')?.strip_suffix('}'))
        .map(str::to_owned)
        .collect()
}

/// Declares the path parameters an operation doesn't: ids as UUIDs, other
/// names (such as a file name) as strings.
fn add_path_params(op: &mut Map<String, Value>, names: &[String]) {
    let params = op.entry("parameters").or_insert_with(|| json!([]));
    let list = params.as_array_mut().expect("parameters are a list");
    for name in names {
        let declared = list
            .iter()
            .any(|p| p["name"] == name.as_str() && p["in"] == "path");
        if declared {
            continue;
        }
        let schema = if name == "id" || name.ends_with("_id") {
            json!({"type": "string", "format": "uuid"})
        } else {
            json!({"type": "string"})
        };
        list.push(json!({"name": name, "in": "path", "required": true, "schema": schema}));
    }
    if list.is_empty() {
        op.remove("parameters");
    }
}

/// Handler docs start with their route, such as `GET /cameras`, which the
/// spec already says; the next line becomes the summary instead.
fn tidy(op: &mut Map<String, Value>) {
    let summary = op.get("summary").and_then(Value::as_str).unwrap_or("");
    let is_route = summary.split_once(' ').is_some_and(|(m, rest)| {
        m.chars().all(|c| c.is_ascii_uppercase()) && rest.starts_with('/')
    });
    if !is_route {
        return;
    }
    let description = op
        .get("description")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let mut paragraphs = description.splitn(2, "\n\n");
    let first = paragraphs.next().unwrap_or("").replace('\n', " ");
    let rest = paragraphs.next().unwrap_or("").trim().to_owned();
    if first.is_empty() {
        op.remove("summary");
    } else {
        op.insert("summary".into(), first.into());
    }
    if rest.is_empty() {
        op.remove("description");
    } else {
        op.insert("description".into(), rest.into());
    }
}

/// Which roles have each permission, as a Markdown table.
fn roles_table() -> String {
    let mut table = String::from(
        "| Permission | Admin | Auditor | Operator | Viewer |\n|---|---|---|---|---|\n",
    );
    for p in Role::Admin.permissions() {
        let marks: Vec<&str> = Role::ALL
            .iter()
            .map(|r| if r.can(*p) { "yes" } else { "no" })
            .collect();
        table.push_str(&format!("| {} | {} |\n", p.as_str(), marks.join(" | ")));
    }
    table
}

fn shared_schemas() -> Vec<(String, Value)> {
    let features: Vec<&str> = vms_core::pro::ALL.iter().map(|f| f.id).collect();
    vec![
        (
            "Error".into(),
            json!({
                "type": "object",
                "required": ["error"],
                "properties": {"error": {"type": "string"}}
            }),
        ),
        (
            "Forbidden".into(),
            json!({
                "type": "object",
                "description": "The caller's role lacks a permission.",
                "required": ["error", "code"],
                "properties": {
                    "error": {"type": "string"},
                    "code": {"type": "string", "const": "forbidden"},
                    "permission": {
                        "description": "The permission the role lacks, when one does.",
                        "allOf": [{"$ref": "#/components/schemas/Permission"}]
                    }
                }
            }),
        ),
        (
            "ProRequired".into(),
            json!({
                "type": "object",
                "description": "A Pro feature on a Community backend. Stable: the app keys on `code` and shows `message` as it is.",
                "required": ["code", "message", "feature"],
                "properties": {
                    "code": {"type": "string", "const": "pro_required"},
                    "message": {"type": "string", "description": "Human text to show as it is."},
                    "feature": {"type": "string", "description": "The feature's stable id.", "enum": features},
                    "learn_more_url": {"type": "string", "format": "uri"}
                }
            }),
        ),
    ]
}

fn shared_responses() -> Vec<(String, Value)> {
    let error = |description: &str| {
        json!({
            "description": description,
            "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Error"}}}
        })
    };
    vec![
        ("BadRequest".into(), error("The request is invalid")),
        (
            "Unauthorized".into(),
            error("Missing or invalid credentials"),
        ),
        (
            "ForbiddenOrPro".into(),
            json!({
                "description": "The caller's role lacks the permission, or the feature requires Reeframe Pro",
                "content": {"application/json": {"schema": {"oneOf": [
                    {"$ref": "#/components/schemas/Forbidden"},
                    {"$ref": "#/components/schemas/ProRequired"}
                ]}}}
            }),
        ),
        ("NotFound".into(), error("No such resource")),
        (
            "Conflict".into(),
            error("The change conflicts with the current state"),
        ),
        ("Internal".into(), error("The backend failed")),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    const COMMITTED: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/openapi.yaml");

    #[test]
    fn the_committed_spec_is_current() {
        let now = yaml();
        if std::env::var_os("UPDATE_OPENAPI").is_some() {
            std::fs::write(COMMITTED, &now).unwrap();
        }
        let committed = std::fs::read_to_string(COMMITTED).unwrap_or_default();
        assert!(
            committed == now,
            "docs/openapi.yaml is stale; run UPDATE_OPENAPI=1 cargo test -p vms-api --lib openapi"
        );
    }

    #[test]
    fn every_reference_resolves_and_every_route_is_in_the_spec() {
        let spec = spec();
        let mut refs = Vec::new();
        collect_refs(&spec, &mut refs);
        for r in refs {
            let pointer = r.trim_start_matches('#');
            assert!(spec.pointer(pointer).is_some(), "unresolved {r}");
        }
        let paths = spec["paths"].as_object().unwrap();
        for path in [
            "/cameras/{id}/events",
            "/events/acknowledge",
            "/audit/events",
            "/roles/{id}",
            "/system/logs",
            "/health",
        ] {
            assert!(paths.contains_key(path), "{path}");
        }
        assert_eq!(paths["/health"]["get"]["security"], json!([]));
        let id = &paths["/cameras/{id}"]["get"]["parameters"][0];
        assert_eq!(
            (id["name"].as_str(), id["in"].as_str()),
            (Some("id"), Some("path"))
        );
    }

    #[test]
    fn every_operation_documents_the_status_it_answers() {
        // Other success statuses go through `crate::reply`, which puts them in
        // the spec; a handler setting one itself would leave the spec at 200.
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/src/routes");
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let src = std::fs::read_to_string(&path).unwrap();
            let code = src.split("#[cfg(test)]").next().unwrap_or("");
            for status in ["CREATED", "ACCEPTED", "NO_CONTENT"] {
                assert!(
                    !code.contains(&format!("StatusCode::{status}")),
                    "{} sets {status} itself; return a crate::reply type",
                    path.display()
                );
            }
        }

        let spec = spec();
        for (path, item) in spec["paths"].as_object().unwrap() {
            for (method, op) in item.as_object().unwrap() {
                let codes: Vec<&String> = op["responses"].as_object().unwrap().keys().collect();
                assert!(
                    codes.iter().any(|c| c.starts_with('2') || *c == "501"),
                    "{method} {path} has no success status: {codes:?}"
                );
            }
        }
        let status = |path: &str, method: &str| -> Vec<String> {
            spec["paths"][path][method]["responses"]
                .as_object()
                .unwrap()
                .keys()
                .filter(|c| c.starts_with('2'))
                .cloned()
                .collect()
        };
        assert_eq!(status("/users", "post"), ["201"]);
        assert_eq!(status("/users/{id}", "delete"), ["204"]);
        assert_eq!(status("/auth/logout", "post"), ["204"]);
        assert_eq!(status("/recordings/export", "post"), ["202"]);
        assert_eq!(status("/users", "get"), ["200"]);
        assert!(spec["paths"]["/users/{id}"]["delete"]["responses"]["204"]
            .get("content")
            .is_none());
    }

    #[test]
    fn roles_license_acknowledge_and_audit_bodies_are_typed() {
        let spec = spec();
        let paths = &spec["paths"];
        for method in ["get", "patch", "delete"] {
            let id = &paths["/roles/{id}"][method]["parameters"][0];
            assert_eq!(id["name"], "id");
            assert_eq!(id["schema"], json!({"type": "string"}), "{method}");
        }
        assert_eq!(
            paths["/events/{id}/acknowledge"]["post"]["requestBody"]["required"],
            json!(false)
        );
        let license = &paths["/system/license"]["get"];
        assert_eq!(license["x-permission"], Value::Null);
        assert!(license["description"]
            .as_str()
            .unwrap()
            .starts_with("Any signed-in user."));
        let schema = &license["responses"]["200"]["content"]["application/json"]["schema"];
        assert_eq!(schema["$ref"], "#/components/schemas/LicenseInfo");
        let export = &paths["/audit/export"]["post"]["responses"]["200"]["content"];
        assert!(export.get("text/csv").is_some());
        assert_eq!(
            export["application/json"]["schema"]["items"]["$ref"],
            "#/components/schemas/AuditEvent"
        );
        let reports = &paths["/audit/reports"]["get"]["responses"]["200"]["content"];
        assert_eq!(
            reports["application/json"]["schema"]["$ref"],
            "#/components/schemas/ComplianceReports"
        );
    }

    #[test]
    fn recording_coverage_is_documented_with_its_permission() {
        let spec = spec();
        let op = &spec["paths"]["/recordings/coverage"]["get"];
        assert_eq!(op["x-permission"], "recordings.read");
        let params: Vec<(&str, bool)> = op["parameters"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| (p["name"].as_str().unwrap(), p["required"] == json!(true)))
            .collect();
        assert_eq!(params, [("camera_id", false), ("from", true), ("to", true)]);
        let schema = &op["responses"]["200"]["content"]["application/json"]["schema"];
        assert_eq!(schema["$ref"], "#/components/schemas/RecordingCoverage");
        let interval = &spec["components"]["schemas"]["RecordedInterval"]["properties"];
        for field in ["start", "end", "open"] {
            assert!(interval.get(field).is_some(), "{field}");
        }
    }

    #[test]
    fn live_sessions_document_sdp_location_and_the_protocol() {
        let spec = spec();
        let post = &spec["paths"]["/live/sessions"]["post"];
        assert!(post["requestBody"]["content"]["application/sdp"].is_object());
        let created = &post["responses"]["201"];
        assert!(created["content"]["application/sdp"].is_object());
        assert!(created["headers"]["Location"].is_object());
        let description = post["description"].as_str().unwrap();
        for needle in [
            "live.view",
            "`ctl` messages",
            "`frames` messages",
            "talk.request",
        ] {
            assert!(description.contains(needle), "{needle}");
        }
        let delete = &spec["paths"]["/live/sessions/{id}"]["delete"];
        assert!(delete["responses"]["204"].is_object());
        let patch = &spec["paths"]["/live/sessions/{id}"]["patch"];
        assert!(patch["requestBody"]["content"]["application/sdp"].is_object());
        assert!(patch["responses"]["200"]["content"]["application/sdp"].is_object());
        for status in ["400", "403", "404", "409"] {
            assert!(patch["responses"][status].is_object(), "{status}");
        }
        assert_eq!(patch["x-permission"], "live.view");
        assert_eq!(post["x-permission"], "live.view");
    }

    #[test]
    fn restream_start_reply_is_typed() {
        let spec = spec();
        let op = &spec["paths"]["/cameras/{id}/restream/start"]["post"];
        let schema = &op["responses"]["200"]["content"]["application/json"]["schema"];
        assert_eq!(schema["$ref"], "#/components/schemas/RestreamStart");
        let props = &spec["components"]["schemas"]["RestreamStart"]["properties"];
        for field in ["restream_url", "quality", "codec", "live"] {
            assert!(props.get(field).is_some(), "{field}");
        }
    }

    #[test]
    fn health_reports_the_host_timezone() {
        let spec = spec();
        let health = &spec["components"]["schemas"]["SystemHealth"];
        assert_eq!(health["properties"]["timezone"]["type"], "string");
        assert!(health["required"]
            .as_array()
            .unwrap()
            .contains(&json!("timezone")));
    }

    #[test]
    fn every_system_event_kind_is_in_the_spec() {
        let spec = spec();
        let kinds = &spec["components"]["schemas"]["SystemEventKind"]["enum"];
        let expected: Vec<&str> = vms_core::system_event::SystemEventKind::ALL
            .iter()
            .map(|k| k.as_str())
            .collect();
        assert_eq!(kinds, &json!(expected));
    }

    fn collect_refs(v: &Value, out: &mut Vec<String>) {
        match v {
            Value::Object(m) => {
                for (k, v) in m {
                    match (k.as_str(), v) {
                        ("$ref", Value::String(r)) => out.push(r.clone()),
                        _ => collect_refs(v, out),
                    }
                }
            }
            Value::Array(a) => a.iter().for_each(|v| collect_refs(v, out)),
            _ => {}
        }
    }
}

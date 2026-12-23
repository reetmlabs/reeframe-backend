//! Success replies other than `200 OK`. Handlers return these instead of
//! setting the status themselves, so the OpenAPI spec shows the status each
//! one answers.

use salvo::oapi::{Components, EndpointOutRegister, Operation, ToResponse, ToSchema};
use salvo::prelude::*;
use serde::Serialize;

/// `201 Created` with the new resource as JSON.
pub struct Created<T>(pub T);

/// `202 Accepted` with the queued job as JSON.
pub struct Accepted<T>(pub T);

/// `202 Accepted` without a body.
pub struct AcceptedEmpty;

/// `204 No Content`.
pub struct NoContent;

impl<T: Serialize + Send> Scribe for Created<T> {
    fn render(self, res: &mut Response) {
        res.status_code(StatusCode::CREATED);
        res.render(Json(self.0));
    }
}

impl<T: Serialize + Send> Scribe for Accepted<T> {
    fn render(self, res: &mut Response) {
        res.status_code(StatusCode::ACCEPTED);
        res.render(Json(self.0));
    }
}

impl Scribe for AcceptedEmpty {
    fn render(self, res: &mut Response) {
        res.status_code(StatusCode::ACCEPTED);
    }
}

impl Scribe for NoContent {
    fn render(self, res: &mut Response) {
        res.status_code(StatusCode::NO_CONTENT);
    }
}

impl<T: ToSchema> EndpointOutRegister for Created<T> {
    fn register(components: &mut Components, operation: &mut Operation) {
        let response = Json::<T>::to_response(components);
        operation.responses.insert("201", response);
    }
}

impl<T: ToSchema> EndpointOutRegister for Accepted<T> {
    fn register(components: &mut Components, operation: &mut Operation) {
        let response = Json::<T>::to_response(components);
        operation.responses.insert("202", response);
    }
}

impl EndpointOutRegister for AcceptedEmpty {
    fn register(_components: &mut Components, operation: &mut Operation) {
        operation
            .responses
            .insert("202", salvo::oapi::Response::new("Accepted"));
    }
}

impl EndpointOutRegister for NoContent {
    fn register(_components: &mut Components, operation: &mut Operation) {
        operation
            .responses
            .insert("204", salvo::oapi::Response::new("No content"));
    }
}

use axum::{
    http::{HeaderName, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
};

use crate::{
    auth::Pool,
    cache::CacheStatus,
    error::ApiError,
    load::LoadFailure,
    upstream::{Answer, Source},
};

const X_CACHE: HeaderName = HeaderName::from_static("x-cache");

/// The upstream's answer as it came, marked `X-Cache`.
pub fn respond(answer: &Answer, cache: CacheStatus) -> Response {
    let mut response = (answer.status, answer.body.clone()).into_response();
    let headers = response.headers_mut();
    match &answer.content_type {
        Some(content_type) => {
            headers.insert(CONTENT_TYPE, content_type.clone());
        }
        None => {
            headers.remove(CONTENT_TYPE);
        }
    }
    headers.insert(X_CACHE, cache.header());
    response
}

/// The answer to a request whose load of `source` failed: the upstream's own answer, or the gateway's error.
pub fn failed(failure: LoadFailure, pool: &Pool, source: Source) -> Response {
    match failure {
        LoadFailure::Answered(answer) => respond(&answer, CacheStatus::Miss),
        LoadFailure::Refused(refusal) => {
            ApiError::refused(refusal, &pool.name, source.name()).into_response()
        }
        LoadFailure::Upstream(failure) => {
            ApiError::upstream(failure, source.name()).into_response()
        }
        LoadFailure::Lost => ApiError::internal().into_response(),
    }
}

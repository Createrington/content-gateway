use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{FromRequest, FromRequestParts, Path},
    http::{HeaderMap, Method, StatusCode, Uri, header::CACHE_CONTROL},
    response::{IntoResponse, Response},
};

use crate::{
    app::AppState,
    auth::Pool,
    cache::{CacheStatus, Entry},
    error::ApiError,
    keys,
    load::{self, How, LoadFailure, Outcome, load_key},
    reply::{failed, respond},
    upstream::Source,
};

/// How long an answer of a route stays fresh, found and (when a 404 is kept) not found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Freshness {
    pub found_ms: u64,
    pub not_found_ms: Option<u64>,
}

pub const fn fresh(found_ms: u64, not_found_ms: Option<u64>) -> Option<Freshness> {
    Some(Freshness {
        found_ms,
        not_found_ms,
    })
}

fn valid_segment(source: Source, segment: &str) -> bool {
    let slug_byte = |byte: u8| source.slug_characters().as_bytes().contains(&byte);
    !segment.is_empty()
        && segment != "."
        && segment != ".."
        && segment.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_' || slug_byte(byte)
        })
}

fn cache_key(path: &str, query: Option<&str>) -> String {
    let mut pairs: Vec<(String, String)> = query
        .unwrap_or_default()
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(canonical_pair)
        .collect();
    pairs.sort_by(|(a, _), (b, _)| a.cmp(b));
    let pairs: Vec<String> = pairs.into_iter().map(|(_, pair)| pair).collect();
    format!("{path}?{}", pairs.join("&"))
}

fn canonical_pair(pair: &str) -> (String, String) {
    let (name, value) = match pair.split_once('=') {
        Some((name, value)) => (name, Some(value)),
        None => (pair, None),
    };
    let Some(name) = canonical(name) else {
        return (name.to_owned(), pair.to_owned());
    };
    let canonical = match value {
        Some(value) => canonical(value).map(|value| format!("{name}={value}")),
        None => Some(name.clone()),
    };
    (name, canonical.unwrap_or_else(|| pair.to_owned()))
}

fn canonical(text: &str) -> Option<String> {
    Some(encoded(&decoded(text)?))
}

fn decoded(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len());
    let mut rest = text.bytes();
    while let Some(byte) = rest.next() {
        out.push(match byte {
            b'+' => b' ',
            b'%' => {
                let high = char::from(rest.next()?).to_digit(16)?;
                let low = char::from(rest.next()?).to_digit(16)?;
                u8::try_from(high * 16 + low).ok()?
            }
            byte => byte,
        });
    }
    Some(out)
}

/// The text of a path segment or a query value, with everything but letters, digits and `-_.~` percent-encoded.
pub fn encoded(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len());
    for &byte in bytes {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

pub fn wants_fresh(headers: &HeaderMap) -> bool {
    headers.get_all(CACHE_CONTROL).iter().any(|value| {
        value.to_str().is_ok_and(|value| {
            value
                .split(',')
                .any(|directive| directive.trim().eq_ignore_ascii_case("no-cache"))
        })
    })
}

/// One request to pass through: the path under the upstream's API, as the consumer sent it.
pub struct Request {
    pub path: String,
    pub pool: Pool,
    pub method: Method,
    pub uri: Uri,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Request {
    pub fn query(&self) -> Option<&str> {
        self.uri.query()
    }

    pub fn has_query(&self) -> bool {
        self.query().is_some_and(|query| !query.is_empty())
    }

    pub fn forced(&self) -> bool {
        wants_fresh(&self.headers)
    }
}

impl FromRequest<Arc<AppState>> for Request {
    type Rejection = Response;

    async fn from_request(
        request: axum::extract::Request,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        let (mut parts, body) = request.into_parts();
        let Path(path) = Path::<String>::from_request_parts(&mut parts, state)
            .await
            .map_err(IntoResponse::into_response)?;
        let pool = Pool::from_request_parts(&mut parts, state)
            .await
            .map_err(IntoResponse::into_response)?;
        let method = match parts.method {
            Method::HEAD => Method::GET,
            ref method => method.clone(),
        };
        let (uri, headers) = (parts.uri.clone(), parts.headers.clone());
        let body = if method == Method::POST {
            Bytes::from_request(axum::extract::Request::from_parts(parts, body), state)
                .await
                .map_err(IntoResponse::into_response)?
        } else {
            Bytes::new()
        };
        Ok(Self {
            path,
            pool,
            method,
            uri,
            headers,
            body,
        })
    }
}

/// How the answers of a route are kept.
pub struct Keeping {
    pub freshness: Freshness,
    /// The key the answer is kept under, when it is not the path and its query.
    pub key: Option<String>,
    /// Reads the row of a found answer and its owner, so the upstream's batch route can answer from the entry.
    pub row_of: Option<RowOf>,
    /// An entry kept for another route that answers this one while it is found and belongs to the owner.
    pub owned: Option<Owned>,
}

pub type RowOf = fn(&Bytes) -> Option<(Bytes, Option<u64>)>;

#[derive(Debug, Clone)]
pub struct Owned {
    pub key: String,
    pub owner: u64,
}

/// The routes of one upstream: those it answers per id, and how its other answers are kept.
pub trait Routes {
    const SOURCE: Source;

    /// The answer to a route kept per id, or `None` when the request goes through the passthrough.
    fn special(
        state: &Arc<AppState>,
        request: &Request,
        segments: &[&str],
    ) -> impl Future<Output = Option<Response>> + Send;

    /// How a `GET` of the route is kept, or `None` when it is asked each time.
    fn keeping(segments: &[&str], query: Option<&str>) -> Option<Keeping>;
}

/// What `{method} {path}` of the upstream of `R` answers, from the cache while it is fresh.
pub async fn answer<R: Routes>(state: Arc<AppState>, request: Request) -> Response {
    let source = R::SOURCE;
    let segments: Vec<&str> = request.path.split('/').collect();
    if !segments
        .iter()
        .all(|segment| valid_segment(source, segment))
    {
        return ApiError::invalid_path(source).into_response();
    }
    if let Some(response) = R::special(&state, &request, &segments).await {
        return response;
    }
    let keeping = match request.method {
        Method::GET => R::keeping(&segments, request.query()),
        _ => None,
    };
    let forced = request.forced();
    let query = request.query().map(str::to_owned);
    let Request {
        path,
        pool,
        method,
        body,
        ..
    } = request;
    let Some(keeping) = keeping else {
        return uncached(state, source, pool, method, path, query, body).await;
    };
    let key = keeping
        .key
        .unwrap_or_else(|| keys::passthrough(source, cache_key(&path, query.as_deref())));
    let get = Get {
        state,
        source,
        pool,
        key,
        path,
        query,
        freshness: keeping.freshness,
        row_of: keeping.row_of,
        owned: keeping.owned,
        how: How {
            forced,
            deadline: None,
        },
    };
    get.answer().await
}

async fn uncached(
    state: Arc<AppState>,
    source: Source,
    pool: Pool,
    method: Method,
    path: String,
    query: Option<String>,
    body: Bytes,
) -> Response {
    let call = {
        let pool = pool.clone();
        tokio::spawn(async move {
            state
                .call(source, &pool, method, &path, query.as_deref(), body)
                .await
                .unwrap_or_else(|refusal| Err(LoadFailure::Refused(refusal)))
        })
    };
    match call.await {
        Ok(Ok(answer)) => respond(&answer, CacheStatus::Miss),
        Ok(Err(failure)) => failed(failure, &pool, source),
        Err(error) => {
            tracing::warn!(upstream = source.name(), %pool, %error, "an uncached call ended without an answer");
            failed(LoadFailure::Lost, &pool, source)
        }
    }
}

#[derive(Clone)]
struct Get {
    state: Arc<AppState>,
    source: Source,
    pool: Pool,
    key: String,
    path: String,
    query: Option<String>,
    freshness: Freshness,
    row_of: Option<RowOf>,
    owned: Option<Owned>,
    how: How,
}

fn owned_by(owner: u64, entry: &Arc<Entry>) -> bool {
    entry.answer.status == StatusCode::OK && entry.owner == Some(owner)
}

impl Get {
    async fn answer(mut self) -> Response {
        let (state, source, pool) = (self.state.clone(), self.source, self.pool.clone());
        let budget = state.budget_of(source);
        let mut reading_owned = None;
        if let Some(Owned { key: shared, owner }) = self.owned.clone() {
            let now = state.clock.now_ms();
            let kept = state.cache.lookup(&shared, now).await;
            let kept = kept.filter(|entry| owned_by(owner, entry));
            let given = match kept {
                Some(entry) if !self.how.forced && entry.is_fresh(now) => Some(Ok(entry)),
                Some(_) => {
                    self.key = shared;
                    reading_owned = Some(owner);
                    None
                }
                None => self.owner_loading(&shared).await,
            };
            match given {
                Some(Ok(entry)) if owned_by(owner, &entry) => {
                    budget.record_hit(&pool);
                    return respond(&entry.answer, CacheStatus::Hit);
                }
                Some(Err(failure)) if !load::is_another_request_s_refusal(&failure) => {
                    return failed(failure, &pool, source);
                }
                _ => {}
            }
        }
        let read = move |entry: &Arc<Entry>| {
            let readable = entry.answer.status == StatusCode::NOT_FOUND
                || reading_owned.is_none_or(|owner| owned_by(owner, entry));
            readable.then(|| entry.clone())
        };
        let (key, how) = (self.key.clone(), self.how);
        match load::one(&state, key, how, read, || self.fetch()).await {
            Ok(given) => {
                let given = given.counted(budget, &pool);
                respond(&given.value.answer, given.cache)
            }
            Err(failure) => failed(failure, &pool, source),
        }
    }

    async fn owner_loading(&self, shared: &str) -> Option<Result<Arc<Entry>, LoadFailure>> {
        let load_key = load_key(shared.to_owned(), self.how.forced);
        let waiting = self.state.loads.running(&load_key)?;
        Some(
            load::wait(waiting)
                .await
                .map_or(Err(LoadFailure::Lost), |outcome| outcome.loaded),
        )
    }

    async fn fetch(self) -> Outcome {
        let state = &self.state;
        if !self.how.forced
            && let Some(owned) = &self.owned
            && let Some(entry) = state.cache.get(&owned.key)
            && entry.is_fresh(state.clock.now_ms())
            && owned_by(owned.owner, &entry)
        {
            return Outcome::not_called(Ok(entry));
        }
        let sent = state
            .call(
                self.source,
                &self.pool,
                Method::GET,
                &self.path,
                self.query.as_deref(),
                Bytes::new(),
            )
            .await;
        let sent = match sent {
            Ok(sent) => sent,
            Err(refusal) => return Outcome::not_called(Err(LoadFailure::Refused(refusal))),
        };
        let answer = match sent {
            Ok(answer) => answer,
            Err(failure) => return Outcome::called(Err(failure)),
        };
        let fresh_ms = match answer.status {
            StatusCode::OK => Some(self.freshness.found_ms),
            StatusCode::NOT_FOUND => self.freshness.not_found_ms,
            _ => None,
        };
        let Some(fresh_ms) = fresh_ms else {
            return Outcome::called(Err(LoadFailure::Answered(answer)));
        };
        let found = answer.status == StatusCode::OK;
        let mut entry = Entry::new(answer, state.clock.now_ms(), fresh_ms);
        if found
            && let Some(row_of) = self.row_of
            && let Some((row, owner)) = row_of(&entry.answer.body)
        {
            entry.row = Some(row);
            entry.owner = owner;
        }
        let entry = Arc::new(entry);
        let key = match &self.owned {
            Some(owned) if entry.row.is_some() && entry.owner == Some(owned.owner) => &owned.key,
            _ => &self.key,
        };
        state.cache.insert(key, entry.clone());
        Outcome::called(Ok(entry))
    }
}

#[cfg(test)]
mod tests;

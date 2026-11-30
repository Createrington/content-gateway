use std::sync::Arc;

use axum::{
    body::Bytes,
    http::{
        HeaderMap, HeaderName, Method, StatusCode, Uri,
        header::{CACHE_CONTROL, CONTENT_TYPE},
    },
    response::{IntoResponse, Response},
};

use crate::{
    app::AppState,
    auth::Pool,
    batch::{self, Batch},
    cache::{Answer, AnswerCache, CacheStatus, Entry, LoadFailure, Outcome, load_key},
    curseforge::{self, Share},
    error::ApiError,
    load::{self, How, PerId},
    modrinth,
    upstream::Source,
};

pub const SHA1_LENGTH: usize = 40;
const X_CACHE: HeaderName = HeaderName::from_static("x-cache");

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

/// A lowercase SHA-1, or none when the text is not one.
pub fn sha1_of(text: &str) -> Option<String> {
    (text.len() == SHA1_LENGTH && text.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| text.to_ascii_lowercase())
}

pub fn is_id(segment: &str) -> bool {
    !segment.is_empty() && segment.bytes().all(|b| b.is_ascii_digit())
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

/// What `{method} {path}` of `source` answers, from the cache while it is fresh.
pub async fn passthrough(state: Arc<AppState>, source: Source, request: Request) -> Response {
    let Request {
        path,
        pool,
        method,
        uri,
        headers,
        body,
    } = request;
    let segments: Vec<&str> = path.split('/').collect();
    if !segments
        .iter()
        .all(|segment| valid_segment(source, segment))
    {
        return ApiError::invalid_path(source).into_response();
    }
    let query = uri.query().map(str::to_owned);
    let forced = wants_fresh(&headers);
    let no_query = query.as_deref().is_none_or(str::is_empty);

    match (source, method.clone(), segments.as_slice()) {
        (Source::CurseForge, Method::POST, _) if no_query => {
            if let Some(batch) = Batch::of(&segments)
                && let Some(ids) = batch.ids(&body)
            {
                return batch::answer(state, pool, batch, ids, forced).await;
            }
        }
        (Source::Modrinth, Method::POST, ["version_files"])
            if no_query && modrinth::sha1_body(&body) =>
        {
            return modrinth::version_files(state, pool, &body, forced).await;
        }
        (Source::Modrinth, Method::GET, ["version_file", hash])
            if modrinth::sha1_query(query.as_deref()) =>
        {
            return modrinth::version_file(state, pool, hash, forced).await;
        }
        _ => {}
    }

    let freshness = match (method == Method::GET, source) {
        (true, Source::CurseForge) => curseforge::freshness(&segments),
        (true, Source::Modrinth) => modrinth::freshness(&segments),
        (false, _) => None,
    };
    let Some(freshness) = freshness else {
        return uncached(state, source, pool, method, path, query, body).await;
    };
    let share = match source {
        Source::CurseForge => curseforge::share_of(&segments, query.as_deref()),
        Source::Modrinth => None,
    };
    let key = match share {
        Some(Share::Mod(project)) => Batch::Mods.key(&project),
        _ => source.key(&cache_key(&path, query.as_deref())),
    };
    let get = Get {
        state,
        source,
        pool,
        key,
        path,
        query,
        freshness,
        share,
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
                .budget_of(source)
                .admit(&pool, 1)
                .await
                .map_err(LoadFailure::Refused)?;
            send_recorded(&state, source, &pool, method, &path, query.as_deref(), body).await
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
    share: Option<Share>,
    how: How,
}

fn file_of(project: u64, entry: &Arc<Entry>) -> bool {
    entry.answer.status == StatusCode::OK && entry.owner == Some(project)
}

impl Get {
    async fn answer(mut self) -> Response {
        let (state, source, pool) = (self.state.clone(), self.source, self.pool.clone());
        let budget = state.budget_of(source);
        let mut project = None;
        if let Some(Share::File {
            project: owner,
            file,
        }) = self.share
        {
            let shared = Batch::Files.key(&file);
            let now = state.clock.now_ms();
            let kept = state.cache.lookup(&shared, now).await;
            let kept = kept.filter(|entry| file_of(owner, entry));
            let given = match kept {
                Some(entry) if !self.how.forced && entry.is_fresh(now) => Some(Ok(entry)),
                Some(_) => {
                    self.key = shared;
                    project = Some(owner);
                    None
                }
                None => self.batch_loading(&shared).await,
            };
            match given {
                Some(Ok(entry)) if file_of(owner, &entry) => {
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
                || project.is_none_or(|project| file_of(project, entry));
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

    async fn batch_loading(&self, shared: &str) -> Option<Result<Arc<Entry>, LoadFailure>> {
        let load_key = load_key(shared.to_owned(), self.how.forced);
        let waiting = self.state.cache.running(&load_key)?;
        Some(
            AnswerCache::wait(waiting)
                .await
                .map_or(Err(LoadFailure::Lost), |outcome| outcome.loaded),
        )
    }

    async fn fetch(self) -> Outcome {
        let state = &self.state;
        let shared = match self.share {
            Some(Share::File { project, file }) => Some((project, Batch::Files.key(&file))),
            _ => None,
        };
        if !self.how.forced
            && let Some((project, key)) = &shared
            && let Some(entry) = state.cache.get(key)
            && entry.is_fresh(state.clock.now_ms())
            && file_of(*project, &entry)
        {
            return Outcome::not_called(Ok(entry));
        }
        if let Err(refusal) = state.budget_of(self.source).admit(&self.pool, 1).await {
            return Outcome::not_called(Err(LoadFailure::Refused(refusal)));
        }
        let sent = send_recorded(
            state,
            self.source,
            &self.pool,
            Method::GET,
            &self.path,
            self.query.as_deref(),
            Bytes::new(),
        )
        .await;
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
            && self.share.is_some()
            && let Some((row, owner)) = batch::row_of(&entry.answer.body)
        {
            entry.row = Some(row);
            entry.owner = owner;
        }
        let entry = Arc::new(entry);
        let key = match &shared {
            Some((project, key)) if entry.row.is_some() && entry.owner == Some(*project) => key,
            _ => &self.key,
        };
        state.cache.insert(key, entry.clone());
        Outcome::called(Ok(entry))
    }
}

/// Sends one call the budget of `source` already admitted and records it. A 429 comes back as the hold it starts.
pub async fn send_recorded(
    state: &AppState,
    source: Source,
    pool: &Pool,
    method: Method,
    path: &str,
    query: Option<&str>,
    body: Bytes,
) -> Result<Answer, LoadFailure> {
    let budget = state.budget_of(source);
    match state
        .upstream_of(source)
        .send(method, path, query, body)
        .await
    {
        Ok(sent) => {
            let hold = budget
                .record(
                    pool,
                    Some(sent.answer.status.as_u16()),
                    sent.retry_after.as_deref(),
                )
                .await;
            match hold {
                Some(hold) => Err(LoadFailure::Refused(hold)),
                None => Ok(sent.answer),
            }
        }
        Err(failure) => {
            budget.record(pool, None, None).await;
            Err(LoadFailure::Upstream(failure))
        }
    }
}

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

#[cfg(test)]
mod tests;

mod cdn;

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use axum::{
    Json,
    extract::{State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::ToSchema;

pub use cdn::{CDN_TIMEOUT, CDN_WAIT, CURSEFORGE_CDN, Cdn};
use cdn::{Candidate, CdnVerdict, cdn_links};

use crate::{
    app::AppState,
    auth::Pool,
    batch::Batch,
    budget::Refusal,
    error::ApiError,
    ids::{distinct, sha1_of},
    load::{self, LoadFailure},
    modrinth::VersionFiles,
    passthrough, reply,
    upstream::Source,
};

const MODRINTH_CDN_HOST: &str = "cdn.modrinth.com";
const SHA1_ALGO: u8 = 1;
const MOST_FILES: usize = 1000;

/// The body of `POST /v1/resolve`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ResolveRequest {
    /// CurseForge file ids, up to 1000.
    #[schema(example = json!([4567890, 4567891]))]
    file_ids: Vec<u64>,
    /// Whether a file's built address on CurseForge's CDN may be checked and given when neither CurseForge nor
    /// Modrinth has a link. On unless set to false.
    #[serde(default = "yes")]
    #[schema(default = true)]
    cdn: bool,
}

fn yes() -> bool {
    true
}

/// Where a file's download address comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "kebab-case")]
pub enum FileSource {
    Curseforge,
    Modrinth,
    CurseforgeCdn,
}

/// What `POST /v1/resolve` answers for each file asked for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedFile {
    file_id: u64,
    /// Where `url` comes from, or null when no source has the file.
    #[schema(required)]
    source: Option<FileSource>,
    /// The address to download the file from, or null when no source has it.
    #[schema(required)]
    url: Option<String>,
    /// The file's SHA-1 as CurseForge lists it, null when CurseForge does not know the file.
    #[schema(required)]
    pub sha1: Option<String>,
    /// The file's name as CurseForge lists it, null when CurseForge does not know the file.
    #[schema(required)]
    file_name: Option<String>,
    /// The file's size in bytes as CurseForge lists it, null when CurseForge does not know the file.
    #[schema(required)]
    size: Option<u64>,
    /// True when a source could not be asked for the file, so that a null `source` is worth asking again later
    /// rather than remembering.
    retry: bool,
}

/// What `POST /v1/resolve` answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct Resolved {
    /// One entry per file id asked for, in the order asked, each id once.
    files: Vec<ResolvedFile>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FileRow {
    file_name: Option<String>,
    file_length: Option<u64>,
    download_url: Option<String>,
    hashes: Option<Vec<Value>>,
}

impl FileRow {
    fn sha1(&self) -> Option<String> {
        self.hashes
            .iter()
            .flatten()
            .filter_map(|hash| FileHash::deserialize(hash).ok())
            .find(|hash| hash.algo == SHA1_ALGO)
            .and_then(|hash| sha1_of(&hash.value))
    }
}

#[derive(Deserialize)]
struct FileHash {
    value: String,
    algo: u8,
}

#[derive(Deserialize)]
struct Version {
    #[serde(default)]
    files: Vec<VersionFile>,
}

#[derive(Deserialize)]
struct VersionFile {
    hashes: VersionHashes,
    url: String,
}

#[derive(Deserialize)]
struct VersionHashes {
    sha1: Option<String>,
}

enum Listed {
    File(ListedFile),
    Unreadable,
}

impl Listed {
    fn file(&self) -> Option<&ListedFile> {
        match self {
            Self::File(file) => Some(file),
            Self::Unreadable => None,
        }
    }
}

struct ListedFile {
    file_name: Option<String>,
    size: Option<u64>,
    sha1: Option<String>,
    download_url: Option<String>,
}

#[derive(Default)]
struct ModrinthLinks {
    links: HashMap<String, String>,
    unasked: HashSet<String>,
}

impl ModrinthLinks {
    fn of(&self, file: &ListedFile) -> Option<&String> {
        self.links.get(file.sha1.as_ref()?)
    }

    fn could_have(&self, file: &ListedFile) -> bool {
        file.sha1
            .as_ref()
            .is_some_and(|sha1| self.unasked.contains(sha1))
    }
}

/// A download address for each CurseForge file.
///
/// The address is CurseForge's own link, else Modrinth's copy of the file found by its SHA-1, else the file's built
/// address on CurseForge's CDN when a HEAD answers 200 with the file's size.
///
/// The files are read from the cache like `POST /v1/curseforge/mods/files`, and the CurseForge calls for the ones
/// not kept count against the budget. Modrinth answers and CDN verdicts are kept for an hour, misses for 10
/// minutes. No bytes pass through the gateway: the consumer downloads from the address given. A null `source` with
/// `retry` false means no source has the file; `retry` true means a source could not be asked this time, or what it
/// answered about the file could not be read. At worst
/// a call takes 40 s: 10 s for CurseForge, 10 s for Modrinth and 20 s for the CDN checks.
#[utoipa::path(
    post,
    path = "/v1/resolve",
    tag = "gateway",
    security(("bearer" = [])),
    params(
        ("X-Budget-Pool" = Option<String>, Header, description = "The pool the CurseForge calls draw from. Required when the token has more than one pool"),
        ("Cache-Control" = Option<String>, Header, description = "`no-cache` asks every source again instead of answering from the cache"),
    ),
    request_body(content = ResolveRequest, content_type = "application/json"),
    responses(
        (status = 200, description = "An address per file, in the order asked", body = Resolved),
        (status = 400, description = "`INVALID_BODY`, `POOL_REQUIRED` or `UNKNOWN_POOL`", body = ApiError),
        (status = 401, description = "No valid consumer token", body = ApiError),
        (status = 413, description = "The files need more CurseForge or Modrinth calls than a whole minute allows, `REQUEST_TOO_LARGE`; split them", body = ApiError),
        (status = 500, description = "The gateway failed to finish the request: `INTERNAL`", body = ApiError),
        (status = 502, description = "CurseForge could not be reached or answered something the gateway cannot keep: `UPSTREAM_UNREACHABLE`, `UPSTREAM_TOO_LARGE` or `UPSTREAM_UNREADABLE`", body = ApiError),
        (status = 503, description = "The CurseForge call was refused: `BUDGET_SPENT` this minute or `UPSTREAM_HOLD` after a 429", body = ApiError, headers(("Retry-After" = u64, description = "Seconds until the next call can go out"))),
        (status = 504, description = "CurseForge did not answer in time, `UPSTREAM_TIMEOUT`", body = ApiError),
        (status = "default", description = "Any other status CurseForge answered the file lookup with, with its body as it came, marked `X-Cache`. Only the gateway's own answers lack `X-Cache`"),
    )
)]
pub async fn resolve(
    State(state): State<Arc<AppState>>,
    pool: Pool,
    headers: HeaderMap,
    body: Result<Json<ResolveRequest>, JsonRejection>,
) -> Response {
    let asked = match requested_ids(body) {
        Ok(asked) => asked,
        Err(error) => return error.into_response(),
    };
    let forced = passthrough::wants_fresh(&headers);
    let ids = asked.file_ids;
    let known = match known_files(&state, &pool, &ids, forced).await {
        Ok(known) => known,
        Err(failure) => return reply::failed(failure, &pool, Source::CurseForge),
    };
    let unlinked: Vec<(u64, &ListedFile)> = ids
        .iter()
        .filter_map(|id| Some((*id, known.get(id)?.file()?)))
        .filter(|(_, file)| file.download_url.is_none())
        .collect();
    let modrinth = match modrinth_links(&state, &pool, &unlinked, forced).await {
        Ok(modrinth) => modrinth,
        Err(failure) => return reply::failed(failure, &pool, Source::Modrinth),
    };
    let on_cdn = if asked.cdn {
        let candidates: Vec<Candidate> = unlinked
            .iter()
            .filter_map(|(id, file)| cdn_candidate(*id, file, &modrinth))
            .collect();
        Some(cdn_links(&state, candidates, forced).await)
    } else {
        None
    };
    Json(assemble(&ids, &known, &modrinth, on_cdn.as_ref())).into_response()
}

struct Asked {
    file_ids: Vec<u64>,
    cdn: bool,
}

fn requested_ids(body: Result<Json<ResolveRequest>, JsonRejection>) -> Result<Asked, ApiError> {
    let Json(request) = body.map_err(|rejection| {
        ApiError::invalid_body(match rejection {
            JsonRejection::MissingJsonContentType(_) => {
                "sent with `Content-Type: application/json`"
            }
            rejection if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => "at most 2 MB",
            _ => "a JSON object with `fileIds`, a list of CurseForge file ids",
        })
    })?;
    if request.file_ids.is_empty() {
        return Err(ApiError::invalid_body(
            "`fileIds` must list at least one file id",
        ));
    }
    let file_ids = distinct(request.file_ids, MOST_FILES).ok_or_else(|| {
        ApiError::invalid_body(&format!("`fileIds` may list at most {MOST_FILES} file ids"))
    })?;
    Ok(Asked {
        file_ids,
        cdn: request.cdn,
    })
}

async fn known_files(
    state: &Arc<AppState>,
    pool: &Pool,
    ids: &[u64],
    forced: bool,
) -> Result<HashMap<u64, Listed>, LoadFailure> {
    let rows = load::rows(state, pool, Batch::Files, ids.to_vec(), forced)
        .await?
        .value;
    Ok(rows
        .iter()
        .map(|(id, row)| {
            let listed = match serde_json::from_slice::<FileRow>(row) {
                Ok(row) => Listed::File(ListedFile {
                    sha1: row.sha1(),
                    file_name: row.file_name,
                    size: row.file_length,
                    download_url: row.download_url.filter(|url| !url.is_empty()),
                }),
                Err(error) => {
                    tracing::warn!(file_id = id, %error, "CurseForge's row of a file does not read as a file");
                    Listed::Unreadable
                }
            };
            (*id, listed)
        })
        .collect())
}

async fn modrinth_links(
    state: &Arc<AppState>,
    pool: &Pool,
    unlinked: &[(u64, &ListedFile)],
    forced: bool,
) -> Result<ModrinthLinks, LoadFailure> {
    let mut seen = HashSet::new();
    let hashes: Vec<String> = unlinked
        .iter()
        .filter_map(|(_, file)| file.sha1.clone())
        .filter(|hash| seen.insert(hash.clone()))
        .collect();
    let mut modrinth = ModrinthLinks::default();
    if hashes.is_empty() {
        return Ok(modrinth);
    }
    let mut failed = None;
    let given = load::each_row(state, pool, VersionFiles, hashes, forced).await;
    for (hash, version) in given.value {
        match version {
            Ok(version) => {
                if let Some(url) = version.and_then(|version| modrinth_url(&hash, &version)) {
                    modrinth.links.insert(hash, url);
                }
            }
            Err(failure @ LoadFailure::Refused(Refusal::TooLarge { .. })) => return Err(failure),
            Err(failure) => {
                modrinth.unasked.insert(hash);
                failed.get_or_insert(failure);
            }
        }
    }
    if let Some(failure) = failed {
        tracing::warn!(
            upstream = Source::Modrinth.name(),
            %pool,
            files = modrinth.unasked.len(),
            error = %failure,
            "Modrinth could not be asked for some of the files"
        );
    }
    Ok(modrinth)
}

fn cdn_candidate(file_id: u64, file: &ListedFile, modrinth: &ModrinthLinks) -> Option<Candidate> {
    if file.download_url.is_some() || modrinth.of(file).is_some() {
        return None;
    }
    Some(Candidate {
        file_id,
        file_name: file.file_name.clone()?,
        size: file.size?,
    })
}

fn assemble(
    ids: &[u64],
    known: &HashMap<u64, Listed>,
    modrinth: &ModrinthLinks,
    on_cdn: Option<&HashMap<u64, CdnVerdict>>,
) -> Resolved {
    let files = ids
        .iter()
        .map(|id| {
            let listed = known.get(id);
            let Some(file) = listed.and_then(Listed::file) else {
                return ResolvedFile {
                    file_id: *id,
                    source: None,
                    url: None,
                    sha1: None,
                    file_name: None,
                    size: None,
                    retry: listed.is_some(),
                };
            };
            let (found, retry) = if let Some(url) = &file.download_url {
                (Some((FileSource::Curseforge, url.clone())), false)
            } else if let Some(url) = modrinth.of(file) {
                (Some((FileSource::Modrinth, url.clone())), false)
            } else {
                let verdict = on_cdn
                    .and_then(|on_cdn| on_cdn.get(id))
                    .cloned()
                    .unwrap_or(CdnVerdict::Missing);
                match verdict {
                    CdnVerdict::Found(url) => (Some((FileSource::CurseforgeCdn, url)), false),
                    CdnVerdict::Missing => (None, modrinth.could_have(file)),
                    CdnVerdict::Unknown => (None, true),
                }
            };
            let (source, url) =
                found.map_or((None, None), |(source, url)| (Some(source), Some(url)));
            ResolvedFile {
                file_id: *id,
                source,
                url,
                sha1: file.sha1.clone(),
                file_name: file.file_name.clone(),
                size: file.size,
                retry,
            }
        })
        .collect();
    Resolved { files }
}

fn modrinth_url(hash: &str, version: &[u8]) -> Option<String> {
    let version: Version = serde_json::from_slice(version).ok()?;
    version
        .files
        .into_iter()
        .find(|file| {
            file.hashes
                .sha1
                .as_ref()
                .is_some_and(|sha1| sha1.eq_ignore_ascii_case(hash))
                && is_modrinth_cdn(&file.url)
        })
        .map(|file| file.url)
}

fn is_modrinth_cdn(url: &str) -> bool {
    reqwest::Url::parse(url)
        .is_ok_and(|url| url.scheme() == "https" && url.host_str() == Some(MODRINTH_CDN_HOST))
}

#[cfg(test)]
mod tests;

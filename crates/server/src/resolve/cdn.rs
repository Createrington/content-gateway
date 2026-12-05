use std::{collections::HashMap, sync::Arc, time::Duration};

use axum::{
    body::Bytes,
    http::{HeaderValue, StatusCode, header::CONTENT_LENGTH},
};
use tokio::sync::Semaphore;

use crate::{
    app::AppState,
    cache::Entry,
    clock::{HOUR_MS, MINUTE_MS},
    keys,
    load::{self, LoadFailure, Outcome, Won},
    passthrough,
    upstream::{Answer, UpstreamFailure},
};

pub const CURSEFORGE_CDN: &str = "https://mediafilez.forgecdn.net";
pub const CDN_TIMEOUT: Duration = Duration::from_secs(10);
pub const CDN_WAIT: Duration = Duration::from_secs(20);
pub(super) const CDN_AT_ONCE: usize = 8;
const FOUND_MS: u64 = HOUR_MS;
const NOT_FOUND_MS: u64 = 10 * MINUTE_MS;

/// The client that checks built addresses on CurseForge's CDN with HEAD requests.
pub struct Cdn {
    client: reqwest::Client,
    base: String,
    wait: Duration,
    at_once: Semaphore,
}

impl Cdn {
    pub fn new(
        base: impl Into<String>,
        user_agent: &str,
        timeout: Duration,
        wait: Duration,
    ) -> reqwest::Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(timeout)
                .user_agent(user_agent)
                .no_gzip()
                .build()?,
            base: base.into(),
            wait,
            at_once: Semaphore::new(CDN_AT_ONCE),
        })
    }

    fn url(&self, file_id: u64, file_name: &str) -> String {
        format!(
            "{}/files/{}/{}/{}",
            self.base,
            file_id / 1000,
            file_id % 1000,
            passthrough::encoded(file_name.as_bytes())
        )
    }

    async fn head(&self, url: &str) -> Result<(StatusCode, Option<u64>), reqwest::Error> {
        let response = self.client.head(url).send().await?;
        let length = response
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()?.parse().ok());
        Ok((response.status(), length))
    }
}

/// A file whose built address may be checked: it has a name and a size, and no other source has it.
pub(super) struct Candidate {
    pub(super) file_id: u64,
    pub(super) file_name: String,
    pub(super) size: u64,
}

/// What CurseForge's CDN said about a file's built address: there, not there, or not asked in time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CdnVerdict {
    Found(String),
    Missing,
    Unknown,
}

impl CdnVerdict {
    fn kept(entry: &Entry) -> Self {
        if entry.answer.status != StatusCode::OK {
            return Self::Missing;
        }
        String::from_utf8(entry.answer.body.to_vec()).map_or(Self::Missing, Self::Found)
    }
}

fn entry(found: Option<String>, now_ms: u64) -> Entry {
    let (answer, fresh_ms) = match found {
        Some(url) => (
            Answer {
                status: StatusCode::OK,
                content_type: Some(HeaderValue::from_static("text/plain")),
                body: Bytes::from(url),
            },
            FOUND_MS,
        ),
        None => (Answer::not_found(), NOT_FOUND_MS),
    };
    Entry::new(answer, now_ms, fresh_ms)
}

/// The verdict on each candidate's built address, from the cache while it is fresh, else from a HEAD that requests
/// for the same file share. A candidate the CDN could not be asked about within the wait is `Unknown`, and an old
/// verdict never stands in for one.
pub(super) async fn cdn_links(
    state: &Arc<AppState>,
    candidates: Vec<Candidate>,
    forced: bool,
) -> HashMap<u64, CdnVerdict> {
    let mut verdicts: HashMap<u64, CdnVerdict> = candidates
        .iter()
        .map(|file| (file.file_id, CdnVerdict::Unknown))
        .collect();
    if candidates.is_empty() {
        return verdicts;
    }
    let keys: Vec<String> = candidates
        .iter()
        .map(|file| keys::cdn(file.file_id, file.size))
        .collect();
    let now = state.clock.now_ms();
    let kept = state.cache.lookup_many(&keys, now).await;
    let mut unkept = Vec::new();
    for ((file, key), kept) in candidates.into_iter().zip(keys).zip(kept) {
        match kept.filter(|entry| !forced && entry.is_fresh(now)) {
            Some(entry) => {
                verdicts.insert(file.file_id, CdnVerdict::kept(&entry));
            }
            None => unkept.push((file, key)),
        }
    }
    let file_ids: Vec<u64> = unkept.iter().map(|(file, _)| file.file_id).collect();
    let check = {
        let state = state.clone();
        move |won| check(state, won)
    };
    let joined = load::join_or_load(state, unkept, forced, |_| true, check);
    let collect = async {
        for (file_id, (waiting, _)) in file_ids.into_iter().zip(joined) {
            if let Some(Outcome {
                loaded: Ok(entry), ..
            }) = load::wait(waiting).await
            {
                verdicts.insert(file_id, CdnVerdict::kept(&entry));
            }
        }
    };
    let wait = state.cdn.wait;
    if tokio::time::timeout(wait, collect).await.is_err() {
        tracing::warn!(
            wait_ms = wait.as_millis(),
            "CurseForge's CDN could not be asked about every file in time"
        );
    }
    verdicts
}

async fn check(state: Arc<AppState>, won: Vec<Won<Candidate>>) {
    for load in won {
        let (state, key) = (state.clone(), load.key.clone());
        let checked = async move {
            let _slot = state.cdn.at_once.acquire().await;
            let outcome = match head(&state, &load.id).await {
                Ok(found) => {
                    let entry = Arc::new(entry(found, state.clock.now_ms()));
                    state.cache.insert(&load.key, entry.clone());
                    Outcome::called(Ok(entry))
                }
                Err(failure) => Outcome::called(Err(LoadFailure::Upstream(failure))),
            };
            load.finish(&state.loads, outcome);
        };
        load::spawn_load(checked, key, 1);
    }
}

async fn head(state: &AppState, file: &Candidate) -> Result<Option<String>, UpstreamFailure> {
    let file_id = file.file_id;
    let url = state.cdn.url(file_id, &file.file_name);
    match state.cdn.head(&url).await {
        Ok((StatusCode::OK, Some(bytes))) if bytes == file.size => Ok(Some(url)),
        Ok((StatusCode::OK, None)) => {
            tracing::warn!(file_id, %url, "CurseForge's CDN answered a file without its size");
            Err(UpstreamFailure::Unreadable)
        }
        Ok((StatusCode::OK, Some(bytes))) => {
            tracing::warn!(
                file_id,
                %url,
                bytes,
                expected_bytes = file.size,
                "CurseForge's CDN and API list different sizes for a file"
            );
            Ok(None)
        }
        Ok((StatusCode::FORBIDDEN | StatusCode::NOT_FOUND, _)) => Ok(None),
        Ok((status, _)) => {
            tracing::warn!(file_id, %url, %status, "CurseForge's CDN answered a file with an unexpected status");
            Err(UpstreamFailure::Unreadable)
        }
        Err(error) => {
            tracing::warn!(file_id, %url, %error, "CurseForge's CDN could not be asked about a file");
            Err(if error.is_timeout() {
                UpstreamFailure::Timeout
            } else {
                UpstreamFailure::Unreachable
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::DEFAULT_USER_AGENT, test_support::NOV_3_2026_20H};

    #[test]
    fn builds_the_cdn_address_like_curseforge_does() {
        let cdn = Cdn::new(CURSEFORGE_CDN, DEFAULT_USER_AGENT, CDN_TIMEOUT, CDN_WAIT).unwrap();
        assert_eq!(
            cdn.url(4567890, "Create-1.20.1 (v0.5.1f)!'*.jar"),
            "https://mediafilez.forgecdn.net/files/4567/890/Create-1.20.1%20%28v0.5.1f%29%21%27%2A.jar"
        );
        assert_eq!(
            cdn.url(999, "ü.jar"),
            "https://mediafilez.forgecdn.net/files/0/999/%C3%BC.jar"
        );
    }

    #[test]
    fn a_kept_cdn_verdict_reads_back_as_it_was_given() {
        let url = "https://mediafilez.forgecdn.net/files/1/3/a.jar".to_owned();
        let found = entry(Some(url.clone()), NOV_3_2026_20H);
        assert_eq!(CdnVerdict::kept(&found), CdnVerdict::Found(url));
        let missing = entry(None, NOV_3_2026_20H);
        assert_eq!(CdnVerdict::kept(&missing), CdnVerdict::Missing);
    }
}

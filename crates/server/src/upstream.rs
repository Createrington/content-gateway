use std::time::Duration;

use axum::{
    body::Bytes,
    http::{
        HeaderValue, Method, StatusCode,
        header::{ACCEPT, CONTENT_LENGTH, CONTENT_TYPE, RETRY_AFTER},
    },
};

use crate::config::ApiKey;

const MAX_ANSWER_BYTES: usize = 32 * 1024 * 1024;
const RATELIMIT_RESET: &str = "x-ratelimit-reset";

/// The APIs the gateway fronts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Source {
    CurseForge,
    Modrinth,
}

impl Source {
    /// The name in log lines and error messages.
    pub fn name(self) -> &'static str {
        match self {
            Self::CurseForge => "CurseForge",
            Self::Modrinth => "Modrinth",
        }
    }

    /// The characters a path segment of this source may hold besides letters, digits, `-` and `_`.
    pub fn slug_characters(self) -> &'static str {
        match self {
            Self::CurseForge => "",
            Self::Modrinth => ".+!()~',@$",
        }
    }
}

/// One answer an upstream gave, kept as it came: status, content type and body bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    pub status: StatusCode,
    pub content_type: Option<HeaderValue>,
    pub body: Bytes,
}

impl Answer {
    /// A 404 without a body, as CurseForge and Modrinth answer for something they do not know.
    pub fn not_found() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            content_type: None,
            body: Bytes::new(),
        }
    }

    /// A 200 with a JSON body.
    pub fn json(body: impl Into<Bytes>) -> Self {
        Self {
            status: StatusCode::OK,
            content_type: Some(HeaderValue::from_static("application/json; charset=utf-8")),
            body: body.into(),
        }
    }
}

/// Why an upstream gave no answer, worded to follow the upstream's name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum UpstreamFailure {
    #[error("did not answer in time")]
    Timeout,
    #[error("could not be reached")]
    Unreachable,
    #[error("answered with more than the gateway keeps")]
    TooLarge,
    #[error("answered with something the gateway cannot read")]
    Unreadable,
}

/// What an upstream answered, with its `Retry-After` or `X-Ratelimit-Reset`.
pub struct Sent {
    pub answer: Answer,
    pub retry_after: Option<String>,
}

/// The client that calls one upstream API, with its key when it needs one.
pub struct Upstream {
    client: reqwest::Client,
    base: String,
    key: Option<ApiKey>,
    source: Source,
}

impl Upstream {
    /// `base` includes the API version, such as `https://api.curseforge.com/v1`.
    pub fn new(
        source: Source,
        base: impl Into<String>,
        key: Option<ApiKey>,
        user_agent: &str,
        timeout: Duration,
    ) -> reqwest::Result<Self> {
        let base = base.into();
        Ok(Self {
            client: client(&[&base], user_agent, timeout)?,
            base,
            key,
            source,
        })
    }

    pub async fn send(
        &self,
        method: Method,
        path: &str,
        query: Option<&str>,
        body: Bytes,
    ) -> Result<Sent, UpstreamFailure> {
        let mut url = format!("{}/{path}", self.base);
        if let Some(query) = query.filter(|query| !query.is_empty()) {
            url.push('?');
            url.push_str(query);
        }
        let mut request = self
            .client
            .request(method, url)
            .header(ACCEPT, "application/json");
        if let Some(key) = &self.key {
            request = request.header("x-api-key", key.header());
        }
        if !body.is_empty() {
            request = request.header(CONTENT_TYPE, "application/json").body(body);
        }
        let response = request
            .send()
            .await
            .map_err(|error| failure(error, self.source.name()))?;
        read(response, self.source.name()).await
    }
}

/// A client for the APIs at `bases`. It passes a redirect back instead of following it, since a custom header such as
/// CurseForge's key would go along to whatever host the answer names, and calls only https when every base is https.
pub fn client(
    bases: &[&str],
    user_agent: &str,
    timeout: Duration,
) -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(timeout)
        .user_agent(user_agent)
        .redirect(reqwest::redirect::Policy::none())
        .https_only(bases.iter().all(|base| base.starts_with("https://")))
        .build()
}

/// An answer read up to the size the gateway keeps, with its `Retry-After` or `X-Ratelimit-Reset`.
pub async fn read(
    mut response: reqwest::Response,
    name: &'static str,
) -> Result<Sent, UpstreamFailure> {
    let status = response.status();
    let content_type = response.headers().get(CONTENT_TYPE).cloned();
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    };
    let retry_after = header(RETRY_AFTER.as_str()).or_else(|| header(RATELIMIT_RESET));
    let announced = response
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok()?.parse::<usize>().ok());
    if let Some(bytes) = announced.filter(|length| *length > MAX_ANSWER_BYTES) {
        tracing::warn!(
            upstream = name,
            bytes,
            limit = MAX_ANSWER_BYTES,
            "the upstream announced an answer larger than the gateway reads"
        );
        return Err(UpstreamFailure::TooLarge);
    }
    let mut body = Vec::with_capacity(announced.unwrap_or(0));
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| failure(error, name))?
    {
        if body.len() + chunk.len() > MAX_ANSWER_BYTES {
            tracing::warn!(
                upstream = name,
                limit = MAX_ANSWER_BYTES,
                "the upstream's answer grew past the size the gateway reads while being read"
            );
            return Err(UpstreamFailure::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Sent {
        answer: Answer {
            status,
            content_type,
            body: body.into(),
        },
        retry_after,
    })
}

/// Why `name` gave no answer, from the error reqwest reported.
pub fn failure(error: reqwest::Error, name: &'static str) -> UpstreamFailure {
    if error.is_timeout() {
        tracing::warn!(upstream = name, %error, "the upstream did not answer in time");
        UpstreamFailure::Timeout
    } else {
        tracing::warn!(upstream = name, %error, "the upstream could not be reached");
        UpstreamFailure::Unreachable
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response(length: Option<&str>, body: Vec<u8>) -> reqwest::Response {
        let mut response = axum::http::Response::builder().status(200);
        if let Some(length) = length {
            response = response.header(CONTENT_LENGTH, length);
        }
        reqwest::Response::from(response.body(body).unwrap())
    }

    #[tokio::test]
    async fn an_answer_announced_larger_than_the_gateway_keeps_is_not_read() {
        let announced = (MAX_ANSWER_BYTES + 1).to_string();
        let got = read(response(Some(&announced), Vec::new()), "CurseForge").await;
        assert_eq!(got.err(), Some(UpstreamFailure::TooLarge));
    }

    #[tokio::test]
    async fn an_answer_that_grows_past_what_the_gateway_keeps_is_dropped() {
        let got = read(response(None, vec![b'x'; MAX_ANSWER_BYTES + 1]), "Modrinth").await;
        assert_eq!(got.err(), Some(UpstreamFailure::TooLarge));

        let kept = read(response(None, vec![b'x'; MAX_ANSWER_BYTES]), "Modrinth").await;
        assert_eq!(kept.unwrap().answer.body.len(), MAX_ANSWER_BYTES);
    }

    #[tokio::test]
    async fn plain_http_is_called_only_when_a_base_names_it() {
        let https = client(&["https://127.0.0.1:9"], "test", Duration::from_secs(1)).unwrap();
        let refused = https.get("http://127.0.0.1:9").send().await.unwrap_err();
        assert!(refused.is_builder(), "{refused:?}");

        let http = client(&["http://127.0.0.1:9"], "test", Duration::from_secs(1)).unwrap();
        let tried = http.get("http://127.0.0.1:9").send().await.unwrap_err();
        assert!(!tried.is_builder(), "{tried:?}");
    }
}

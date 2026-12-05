use std::{sync::Arc, time::Duration};

use axum::{
    Router,
    body::Bytes,
    http::Method,
    middleware,
    routing::{get, post},
};

use crate::{
    auth::{self, Pool},
    budget::{self, Budget, Refusal},
    cache::AnswerCache,
    clock::Clock,
    config::{Config, Consumer},
    curseforge::{self, CURSEFORGE_API},
    error::ApiError,
    health,
    load::{LoadFailure, Loads},
    modrinth::{self, MODRINTH_API},
    openapi,
    redis_store::RedisStore,
    resolve::{self, CURSEFORGE_CDN, Cdn},
    upstream::{Answer, Source, Upstream},
    versions::{self, FABRIC_META, FORGE_FILES, MOJANG_META, Meta, NEOFORGE_MAVEN},
};

pub struct AppState {
    pub consumers: Vec<Consumer>,
    /// The budget of calls on the CurseForge key.
    pub curseforge_budget: Budget,
    /// The budget of calls to Modrinth.
    pub modrinth_budget: Budget,
    pub curseforge: Upstream,
    pub modrinth: Upstream,
    pub cdn: Cdn,
    pub meta: Meta,
    pub cache: AnswerCache,
    pub loads: Loads,
    pub clock: Arc<dyn Clock>,
}

impl AppState {
    pub fn upstream_of(&self, source: Source) -> &Upstream {
        match source {
            Source::CurseForge => &self.curseforge,
            Source::Modrinth => &self.modrinth,
        }
    }

    pub fn budget_of(&self, source: Source) -> &Budget {
        match source {
            Source::CurseForge => &self.curseforge_budget,
            Source::Modrinth => &self.modrinth_budget,
        }
    }

    /// Admits one call of `pool` to `source` and sends it, or the budget's refusal when no call went out.
    pub async fn call(
        &self,
        source: Source,
        pool: &Pool,
        method: Method,
        path: &str,
        query: Option<&str>,
        body: Bytes,
    ) -> Result<Result<Answer, LoadFailure>, Refusal> {
        self.budget_of(source).admit(pool, 1).await?;
        Ok(self
            .send_recorded(source, pool, method, path, query, body)
            .await)
    }

    /// Sends one call the budget of `source` already admitted and records it. A 429 comes back as the hold it starts.
    pub async fn send_recorded(
        &self,
        source: Source,
        pool: &Pool,
        method: Method,
        path: &str,
        query: Option<&str>,
        body: Bytes,
    ) -> Result<Answer, LoadFailure> {
        let budget = self.budget_of(source);
        match self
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

    pub fn new(
        config: &Config,
        addresses: &Addresses,
        timeouts: Timeouts,
        clock: Arc<dyn Clock>,
        redis: Option<Arc<RedisStore>>,
    ) -> reqwest::Result<Self> {
        let configured: Vec<(Pool, Option<u32>)> = config
            .consumers
            .iter()
            .flat_map(|consumer| {
                let name: Arc<str> = consumer.name.as_str().into();
                consumer.pools.iter().map(move |pool| {
                    let found = Pool {
                        consumer: name.clone(),
                        name: pool.name.as_str().into(),
                    };
                    (found, pool.share)
                })
            })
            .collect();
        let pools: Vec<Pool> = configured.iter().map(|(pool, _)| pool.clone()).collect();
        let shares = || {
            configured
                .iter()
                .filter_map(|(pool, share)| Some((pool.clone(), (*share)?)))
        };
        Ok(Self {
            curseforge_budget: Budget::new(
                Source::CurseForge,
                config.budget_per_minute,
                pools.clone(),
                clock.clone(),
                redis.clone(),
            )
            .keeping_days(config.budget_history_days)
            .sharing(shares()),
            modrinth_budget: Budget::new(
                Source::Modrinth,
                config.modrinth_per_minute,
                pools,
                clock.clone(),
                redis.clone(),
            )
            .keeping_days(config.budget_history_days)
            .sharing(shares()),
            curseforge: Upstream::new(
                Source::CurseForge,
                &addresses.curseforge_api,
                Some(config.curseforge_api_key.clone()),
                &config.user_agent,
                timeouts.curseforge,
            )?,
            modrinth: Upstream::new(
                Source::Modrinth,
                &addresses.modrinth_api,
                None,
                &config.user_agent,
                timeouts.modrinth,
            )?,
            cdn: Cdn::new(
                &addresses.curseforge_cdn,
                &config.user_agent,
                timeouts.cdn,
                timeouts.cdn_wait,
            )?,
            meta: Meta::new(
                &addresses.mojang_meta,
                &addresses.neoforge_maven,
                &addresses.forge_files,
                &addresses.fabric_meta,
                &config.user_agent,
                timeouts.meta,
                timeouts.meta_wait,
            )?,
            cache: AnswerCache::new(redis),
            loads: Loads::default(),
            clock,
            consumers: config.consumers.clone(),
        })
    }
}

/// Where each upstream client sends its calls.
pub struct Addresses {
    pub curseforge_api: String,
    pub modrinth_api: String,
    pub curseforge_cdn: String,
    pub mojang_meta: String,
    pub neoforge_maven: String,
    pub forge_files: String,
    pub fabric_meta: String,
}

impl Default for Addresses {
    fn default() -> Self {
        Self {
            curseforge_api: CURSEFORGE_API.to_owned(),
            modrinth_api: MODRINTH_API.to_owned(),
            curseforge_cdn: CURSEFORGE_CDN.to_owned(),
            mojang_meta: MOJANG_META.to_owned(),
            neoforge_maven: NEOFORGE_MAVEN.to_owned(),
            forge_files: FORGE_FILES.to_owned(),
            fabric_meta: FABRIC_META.to_owned(),
        }
    }
}

/// How long each upstream client waits for an answer, how long `resolve` waits for all its CDN checks, and how long a
/// version route waits for all its sources.
#[derive(Debug, Clone, Copy)]
pub struct Timeouts {
    pub curseforge: Duration,
    pub modrinth: Duration,
    pub cdn: Duration,
    pub cdn_wait: Duration,
    pub meta: Duration,
    pub meta_wait: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            curseforge: curseforge::TIMEOUT,
            modrinth: modrinth::TIMEOUT,
            cdn: resolve::CDN_TIMEOUT,
            cdn_wait: resolve::CDN_WAIT,
            meta: versions::TIMEOUT,
            meta_wait: versions::WAIT,
        }
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    let authenticated = Router::new()
        .route("/v1/budget", get(budget::readout::readout))
        .route(
            "/v1/curseforge/{*path}",
            get(curseforge::passthrough_get).post(curseforge::passthrough_post),
        )
        .route(
            "/v1/modrinth/{*path}",
            get(modrinth::passthrough_get).post(modrinth::passthrough_post),
        )
        .route("/v1/resolve", post(resolve::resolve))
        .route(
            "/v1/minecraft/versions",
            get(versions::minecraft::minecraft_versions),
        )
        .route(
            "/v1/minecraft/versions/{id}",
            get(versions::minecraft::minecraft_version),
        )
        .route(
            "/v1/minecraft/loaders/{loader}/versions",
            get(versions::loaders::loader_versions),
        )
        .route("/v1/minecraft/java", get(versions::java::java_runtime))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::authenticate,
        ));

    Router::new()
        .route("/v1/healthz", get(health::healthz))
        .route("/v1/openapi.json", get(openapi::document))
        .merge(authenticated)
        .fallback(|| async { ApiError::unknown_route() })
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use serde_json::Value;

    use super::*;
    use crate::clock::TestClock;
    use crate::test_support::{
        self, KEY, Mock, NOV_3_2026_20H, Reply, TOKEN, USER_AGENT, call, consumer, reply,
        test_state,
    };

    fn app() -> Router {
        router(test_state(vec![consumer(
            "app",
            TOKEN,
            &["launcher", "app"],
        )]))
    }

    async fn get(uri: &str, authenticated: bool) -> (StatusCode, Option<String>, Vec<u8>) {
        let got = if authenticated {
            test_support::get(&app(), uri).await
        } else {
            call(&app(), Request::get(uri).body(Body::empty()).unwrap()).await
        };
        let content_type = got.header("content-type").map(str::to_owned);
        (got.status, content_type, got.body.to_vec())
    }

    #[tokio::test]
    async fn healthz_answers_ok_as_json_without_a_token() {
        let (status, content_type, body) = get("/v1/healthz", false).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(content_type.as_deref(), Some("application/json"));

        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["status"], "ok");
        assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
        assert!(body.get("commit").is_some());
        assert!(body.get("builtAt").is_some());
    }

    #[tokio::test]
    async fn the_openapi_document_is_served_without_a_token_as_checked_in() {
        let (status, content_type, body) = get("/v1/openapi.json", false).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(content_type.as_deref(), Some("application/json"));

        let served: Value = serde_json::from_slice(&body).unwrap();
        let checked_in: Value =
            serde_json::from_str(include_str!("../../../openapi.json")).unwrap();
        assert_eq!(served, checked_in);
        assert_eq!(served["info"]["version"], openapi::API_VERSION);
    }

    #[tokio::test]
    async fn the_budget_shows_an_owner_every_consumer_and_the_others_only_themselves() {
        const SANDBOX_TOKEN: &str = "sandbox-token-0123456789abcdef012345";
        let owner = crate::config::Consumer {
            owner: true,
            ..consumer("app", TOKEN, &["launcher"])
        };
        let state = test_state(vec![owner, consumer("sandbox", SANDBOX_TOKEN, &["jobs"])]);
        for (consumer, pool) in [("app", "launcher"), ("sandbox", "jobs")] {
            state.curseforge_budget.record_hit(&Pool {
                consumer: consumer.into(),
                name: pool.into(),
            });
        }
        let router = router(state);
        let consumers_seen = |token: &str| {
            let request = Request::get("/v1/budget")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap();
            let router = router.clone();
            async move {
                let body = call(&router, request).await.json();
                let budget = &body["curseforge"];
                let pools: Vec<Value> = budget["pools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|pool| pool["consumer"].clone())
                    .collect();
                let days: Vec<Value> = budget["days"][0]["pools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|pool| pool["consumer"].clone())
                    .collect();
                (pools, days)
            }
        };
        let everyone = vec![Value::from("app"), Value::from("sandbox")];
        assert_eq!(consumers_seen(TOKEN).await, (everyone.clone(), everyone));
        let itself = vec![Value::from("sandbox")];
        assert_eq!(
            consumers_seen(SANDBOX_TOKEN).await,
            (itself.clone(), itself)
        );
    }

    #[tokio::test]
    async fn the_budget_needs_a_token() {
        let (status, _, _) = get("/v1/budget", false).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn the_budget_lists_every_pool_without_a_pool_header() {
        let (status, _, body) = get("/v1/budget", true).await;
        assert_eq!(status, StatusCode::OK);

        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["source"], "memory");
        assert_eq!(body["historyDays"], 90);
        for upstream in ["curseforge", "modrinth"] {
            let budget = &body[upstream];
            assert_eq!(budget["limitPerMinute"], 300, "{upstream}");
            assert_eq!(budget["used"], 0, "{upstream}");
            assert_eq!(budget["heldUntil"], Value::Null, "{upstream}");
            assert_eq!(budget["pools"][0]["consumer"], "app", "{upstream}");
            assert_eq!(budget["pools"][1]["pool"], "app", "{upstream}");
            assert_eq!(budget.get("source"), None, "{upstream}");
        }
    }

    #[tokio::test]
    async fn the_budget_answers_the_days_asked_for_and_refuses_a_bad_number() {
        let (status, _, body) = get("/v1/budget?days=30", true).await;
        assert_eq!(status, StatusCode::OK);
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["historyDays"], 90);
        assert_eq!(body["curseforge"]["days"], Value::Array(Vec::new()));

        for days in ["4294967296", "99999999999999999999999"] {
            let (status, _, _) = get(&format!("/v1/budget?days={days}"), true).await;
            assert_eq!(status, StatusCode::OK, "{days}");
        }

        for query in ["days=0", "days=-1", "days=many", "days="] {
            let (status, _, body) = get(&format!("/v1/budget?{query}"), true).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["code"], "INVALID_DAYS", "{query}");
        }
    }

    #[tokio::test]
    async fn the_config_gives_each_client_its_address_key_and_user_agent_and_sets_the_budgets() {
        let mock = Mock::start(Duration::ZERO, |_, seen| {
            match (seen.method.as_str(), seen.uri.as_str()) {
                ("POST", "/curseforge/mods/files") => reply(
                    200,
                    r#"{"data":[{"id":1001,"modId":100,"fileName":"jei.jar","fileLength":10,"downloadUrl":null,"hashes":[{"value":"3E1DD9FB5EA2F0DD4FFCC2B1A7D0BB1A1A9D6A8E","algo":1}]}]}"#,
                ),
                ("HEAD", _) => Reply {
                    status: 200,
                    headers: vec![("content-length", "10")],
                    body: String::new(),
                },
                _ => reply(200, "{}"),
            }
        })
        .await;
        let config = Config::from_lookup(|name| {
            let value = match name {
                "CURSEFORGE_API_KEY" => KEY,
                "CONTENT_GATEWAY_TOKEN" => TOKEN,
                "CONTENT_GATEWAY_USER_AGENT" => USER_AGENT,
                "CONTENT_GATEWAY_BUDGET_PER_MINUTE" => "7",
                "CONTENT_GATEWAY_MODRINTH_PER_MINUTE" => "8",
                "CONTENT_GATEWAY_BUDGET_HISTORY_DAYS" => "30",
                _ => return None,
            };
            Some(value.to_owned())
        })
        .unwrap();
        let base = &mock.base;
        let addresses = Addresses {
            curseforge_api: format!("{base}/curseforge"),
            modrinth_api: format!("{base}/modrinth"),
            curseforge_cdn: format!("{base}/cdn"),
            mojang_meta: format!("{base}/mojang"),
            neoforge_maven: format!("{base}/neoforge"),
            forge_files: format!("{base}/forge"),
            fabric_meta: format!("{base}/fabric"),
        };
        let state = AppState::new(
            &config,
            &addresses,
            Timeouts::default(),
            TestClock::at(NOV_3_2026_20H),
            None,
        )
        .unwrap();
        let app = router(Arc::new(state));

        let key = Some(KEY);
        for (uri, expected) in [
            ("/v1/curseforge/mods/1", vec![("curseforge", key)]),
            ("/v1/modrinth/project/jei", vec![("modrinth", None)]),
            ("/v1/minecraft/versions", vec![("mojang", None)]),
            (
                "/v1/minecraft/loaders/neoforge/versions",
                vec![("neoforge", None)],
            ),
            (
                "/v1/minecraft/loaders/forge/versions",
                vec![("forge", None)],
            ),
            (
                "/v1/minecraft/loaders/fabric/versions",
                vec![("fabric", None)],
            ),
            (
                "/v1/resolve",
                vec![("curseforge", key), ("modrinth", None), ("cdn", None)],
            ),
        ] {
            let before = mock.calls();
            if uri == "/v1/resolve" {
                test_support::post_json(&app, uri, r#"{"fileIds":[1001]}"#).await;
            } else {
                test_support::get(&app, uri).await;
            }
            let reached: Vec<(String, Option<String>)> = mock.seen()[before..]
                .iter()
                .map(|seen| {
                    assert_eq!(seen.user_agent.as_deref(), Some(USER_AGENT), "{uri}");
                    let first = seen.uri.split('/').nth(1).unwrap_or_default();
                    (first.to_owned(), seen.key.clone())
                })
                .collect();
            let expected: Vec<(String, Option<String>)> = expected
                .into_iter()
                .map(|(first, key)| (first.to_owned(), key.map(str::to_owned)))
                .collect();
            assert_eq!(reached, expected, "{uri}");
        }

        let budget = test_support::get(&app, "/v1/budget").await.json();
        assert_eq!(budget["historyDays"], 30);
        assert_eq!(budget["curseforge"]["limitPerMinute"], 7);
        assert_eq!(budget["modrinth"]["limitPerMinute"], 8);
        assert_eq!(budget["curseforge"]["pools"][0]["consumer"], "default");
    }

    #[tokio::test]
    async fn unknown_routes_answer_not_found_without_a_token() {
        for uri in ["/v1/nothing-here", "/", "/v2/budget"] {
            let (status, content_type, body) = get(uri, false).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
            assert_eq!(content_type.as_deref(), Some("application/json"), "{uri}");
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["code"], "UNKNOWN_ROUTE", "{uri}");
        }
    }
}

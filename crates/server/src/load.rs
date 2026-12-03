use std::{
    collections::{HashMap, HashSet},
    future::Future,
    hash::Hash,
    sync::Arc,
};

use axum::{
    body::Bytes,
    http::{Method, StatusCode},
};

use tokio::time::Instant;

use crate::{
    app::AppState,
    auth::Pool,
    budget::{Budget, Refusal},
    cache::{
        Answer, AnswerCache, CacheStatus, Entry, Finisher, LoadFailure, Outcome, Waiting, load_key,
    },
    passthrough,
    upstream::{Source, UpstreamFailure},
};

/// What a request was given, and whether it came from the cache (`hit`), from a call (`miss`) or from an old copy
/// that stood in for a failure (`stale`).
pub struct Given<T> {
    pub value: T,
    pub cache: CacheStatus,
    called: bool,
}

impl<T> Given<T> {
    /// Counts the request as a hit of `pool` when it was answered without a call of its own.
    pub fn counted(self, budget: &Budget, pool: &Pool) -> Self {
        if !self.called {
            budget.record_hit(pool);
        }
        self
    }
}

struct Won<I> {
    id: I,
    key: String,
    load_key: String,
    finisher: Finisher,
}

impl<I> Won<I> {
    fn finish(self, cache: &AnswerCache, outcome: Outcome) {
        cache.finish(&self.load_key, self.finisher, outcome);
    }
}

struct Missing<I, V> {
    at: usize,
    id: I,
    key: String,
    kept: Option<(V, Arc<Entry>)>,
}

impl<I, V> Missing<I, V> {
    fn load_key(&self, forced: bool) -> String {
        load_key(self.key.clone(), forced)
    }
}

struct Wait<I, V> {
    missing: Missing<I, V>,
    waiting: Waiting,
    started: bool,
}

struct Calls<'a> {
    budget: &'a Budget,
    pool: &'a Pool,
    per_call: usize,
}

impl Calls<'_> {
    async fn too_large(&self, keys: usize) -> Option<Refusal> {
        let calls = calls_for(keys, self.per_call);
        if self.budget.fits_a_minute(self.pool, calls) {
            return None;
        }
        self.budget.admit(self.pool, calls).await.err()
    }
}

fn calls_for(keys: usize, per_call: usize) -> u32 {
    u32::try_from(keys.div_ceil(per_call)).unwrap_or(u32::MAX)
}

/// How a request wants its answer: whether it skips kept ones, and when it stops waiting for a load.
#[derive(Debug, Clone, Copy, Default)]
pub struct How {
    pub forced: bool,
    pub deadline: Option<Instant>,
}

/// Whether a load failed because the request that started it was refused, which says nothing about others.
pub fn is_another_request_s_refusal(failure: &LoadFailure) -> bool {
    matches!(
        failure,
        LoadFailure::Refused(
            Refusal::Spent { .. } | Refusal::ShareSpent { .. } | Refusal::TooLarge { .. }
        )
    )
}

async fn many<I, V, R, F, Fut>(
    state: &Arc<AppState>,
    ids: Vec<(I, String)>,
    how: How,
    calls: Option<Calls<'_>>,
    read: R,
    fetch: F,
) -> Given<Vec<(I, Result<V, LoadFailure>)>>
where
    I: Clone + Send + 'static,
    V: 'static,
    R: Fn(&Arc<Entry>) -> Option<V> + Clone + Send + 'static,
    F: FnOnce(Vec<Won<I>>) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let (ids, keys): (Vec<I>, Vec<String>) = ids.into_iter().unzip();
    let found = state.cache.lookup_many(&keys, state.clock.now_ms()).await;
    let now = state.clock.now_ms();
    let mut values: Vec<Option<Result<V, LoadFailure>>> = Vec::with_capacity(ids.len());
    let mut missing = Vec::new();
    for (at, ((id, key), found)) in ids.iter().zip(keys).zip(found).enumerate() {
        match found.and_then(|entry| Some((read(&entry)?, entry))) {
            Some((value, entry)) if !how.forced && entry.is_fresh(now) => {
                values.push(Some(Ok(value)));
            }
            kept => {
                values.push(None);
                missing.push(Missing {
                    at,
                    id: id.clone(),
                    key,
                    kept,
                });
            }
        }
    }

    let (mut stale, mut called, mut tried) = (false, false, false);
    while !missing.is_empty() {
        let refused = match &calls {
            Some(calls) => {
                let load_keys = missing.iter().map(|missing| missing.load_key(how.forced));
                calls.too_large(state.cache.not_loading(load_keys)).await
            }
            None => None,
        };
        let mut failed = Vec::new();
        if let Some(refusal) = refused {
            failed.extend(
                missing
                    .into_iter()
                    .map(|missing| (missing, LoadFailure::Refused(refusal), true)),
            );
        } else {
            for wait in start(state, missing, how.forced, read.clone(), fetch.clone()) {
                let Wait {
                    missing,
                    waiting,
                    started,
                } = wait;
                let loaded = match outcome(waiting, how.deadline, &missing.key).await {
                    Ok(outcome) => {
                        called |= started && outcome.called;
                        outcome.loaded
                    }
                    Err(failure) => Err(failure),
                };
                let value = loaded.and_then(|entry| {
                    read(&entry).ok_or(LoadFailure::Upstream(UpstreamFailure::Unreadable))
                });
                match value {
                    Ok(value) => values[missing.at] = Some(Ok(value)),
                    Err(failure) => failed.push((missing, failure, started)),
                }
            }
        }

        missing = Vec::new();
        let now = state.clock.now_ms();
        for (unanswered, failure, started) in failed {
            if !tried && !started && is_another_request_s_refusal(&failure) {
                missing.push(unanswered);
                continue;
            }
            let kept = unanswered
                .kept
                .filter(|(_, entry)| failure.allows_stale() && entry.can_stand_in(now));
            values[unanswered.at] = Some(match kept {
                Some((value, _)) => {
                    stale = true;
                    Ok(value)
                }
                None => Err(failure),
            });
        }
        tried = true;
    }

    let values = ids
        .into_iter()
        .zip(values)
        .map(|(id, value)| (id, value.unwrap_or(Err(LoadFailure::Lost))))
        .collect();
    Given {
        value: values,
        cache: CacheStatus::of(stale, called),
        called,
    }
}

fn start<I, V, R, F, Fut>(
    state: &Arc<AppState>,
    missing: Vec<Missing<I, V>>,
    forced: bool,
    read: R,
    fetch: F,
) -> Vec<Wait<I, V>>
where
    I: Clone + Send + 'static,
    V: 'static,
    R: Fn(&Arc<Entry>) -> Option<V> + Send + 'static,
    F: FnOnce(Vec<Won<I>>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let mut won = Vec::new();
    let waits = missing
        .into_iter()
        .map(|missing| {
            let load_key = missing.load_key(forced);
            let (waiting, finisher) = state.cache.join(&load_key);
            let started = finisher.is_some();
            if let Some(finisher) = finisher {
                won.push(Won {
                    id: missing.id.clone(),
                    key: missing.key.clone(),
                    load_key,
                    finisher,
                });
            }
            Wait {
                missing,
                waiting,
                started,
            }
        })
        .collect();
    if let Some(first) = won.first() {
        let (key, keys) = (first.key.clone(), won.len());
        spawn_load(run(state.clone(), won, forced, read, fetch), key, keys);
    }
    waits
}

async fn outcome(
    waiting: Waiting,
    deadline: Option<Instant>,
    key: &str,
) -> Result<Outcome, LoadFailure> {
    let waited = match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, AnswerCache::wait(waiting)).await,
        None => Ok(AnswerCache::wait(waiting).await),
    };
    match waited {
        Ok(Some(outcome)) => Ok(outcome),
        Ok(None) => {
            tracing::debug!(%key, "a load this request waited on ended without an answer");
            Err(LoadFailure::Lost)
        }
        Err(_) => {
            tracing::warn!(%key, "a load did not end before the request's deadline, the request goes on without it");
            Err(LoadFailure::Upstream(UpstreamFailure::Timeout))
        }
    }
}

async fn run<I, V, F, Fut>(
    state: Arc<AppState>,
    won: Vec<Won<I>>,
    forced: bool,
    read: impl Fn(&Arc<Entry>) -> Option<V>,
    fetch: F,
) where
    F: FnOnce(Vec<Won<I>>) -> Fut,
    Fut: Future<Output = ()>,
{
    let now = state.clock.now_ms();
    let mut missing = Vec::with_capacity(won.len());
    for load in won {
        let kept = state
            .cache
            .get(&load.key)
            .filter(|entry| !forced && entry.is_fresh(now) && read(entry).is_some());
        match kept {
            Some(entry) => load.finish(&state.cache, Outcome::not_called(Ok(entry))),
            None => missing.push(load),
        }
    }
    if !missing.is_empty() {
        fetch(missing).await;
    }
}

/// What `read` makes of the entry of `key`: from the cache while the entry is fresh, else from the load of the key,
/// which `fetch` runs unless another request is loading it or the answer was kept meanwhile. An entry `read` makes
/// nothing of counts as not kept, and an older entry stands in for a load that failed in a way that allows it. A
/// request that joined a load whose own request was refused tries once more.
pub async fn one<V, R, F, Fut>(
    state: &Arc<AppState>,
    key: String,
    how: How,
    read: R,
    fetch: F,
) -> Result<Given<V>, LoadFailure>
where
    V: 'static,
    R: Fn(&Arc<Entry>) -> Option<V> + Clone + Send + 'static,
    F: FnOnce() -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Outcome> + Send + 'static,
{
    let finishing = state.clone();
    let fetch = move |won: Vec<Won<()>>| async move {
        if let Some(load) = won.into_iter().next() {
            let outcome = fetch().await;
            load.finish(&finishing.cache, outcome);
        }
    };
    let given = many(state, vec![((), key.clone())], how, None, read, fetch).await;
    let Given {
        value,
        cache,
        called,
    } = given;
    match value.into_iter().next() {
        Some((_, value)) => Ok(Given {
            value: value?,
            cache,
            called,
        }),
        None => {
            tracing::warn!(%key, "a load ended without an answer for its own key");
            Err(LoadFailure::Lost)
        }
    }
}

/// A route kept per id: the ids not kept are asked for `PER_CALL` at a time, and each gets an entry of its own.
pub trait PerId: Copy + Send + Sync + 'static {
    type Id: Clone + Eq + Hash + Send + Sync + 'static;
    const SOURCE: Source;
    const PER_CALL: usize;
    /// Whether a 404 says the upstream knows none of the ids, as CurseForge answers, or is a failure like any other.
    const KNOWS_NONE_AS_404: bool;

    fn key(self, id: &Self::Id) -> String;
    fn path(self) -> &'static str;
    fn body(self, ids: &[Self::Id]) -> Bytes;
    /// The entry of every id a 200 answer knows, or `None` when the answer does not read.
    fn split(self, answer: &Answer, now_ms: u64) -> Option<Vec<(Self::Id, Entry)>>;
    fn not_found_ms(self) -> u64;
}

fn row(entry: &Arc<Entry>) -> Option<Option<Bytes>> {
    entry.fits_a_batch().then(|| entry.row.clone())
}

/// The row of each id the upstream knows, in the order of `ids`, each kept and loaded by the rules of `one`, counted
/// against the budget of the route's source, or why the first id without an answer has none.
pub async fn rows<R: PerId>(
    state: &Arc<AppState>,
    pool: &Pool,
    route: R,
    ids: Vec<R::Id>,
    forced: bool,
) -> Result<Given<Vec<(R::Id, Bytes)>>, LoadFailure> {
    let Given {
        value,
        cache,
        called,
    } = each_row(state, pool, route, ids, forced).await;
    let mut rows = Vec::with_capacity(value.len());
    for (id, row) in value {
        if let Some(row) = row? {
            rows.push((id, row));
        }
    }
    Ok(Given {
        value: rows,
        cache,
        called,
    })
}

/// Like `rows`, with what became of each id: its row, that the upstream does not know it, or why it has no answer.
pub async fn each_row<R: PerId>(
    state: &Arc<AppState>,
    pool: &Pool,
    route: R,
    ids: Vec<R::Id>,
    forced: bool,
) -> Given<Vec<(R::Id, Result<Option<Bytes>, LoadFailure>)>> {
    let fetch = {
        let (state, pool) = (state.clone(), pool.clone());
        move |won| fetch(state, pool, route, won)
    };
    let budget = state.budget_of(R::SOURCE);
    let calls = Calls {
        budget,
        pool,
        per_call: R::PER_CALL,
    };
    let ids = ids
        .into_iter()
        .map(|id| {
            let key = route.key(&id);
            (id, key)
        })
        .collect();
    let how = How {
        forced,
        deadline: None,
    };
    let given = many(state, ids, how, Some(calls), row, fetch).await;
    if given.value.iter().all(|(_, row)| row.is_ok()) {
        given.counted(budget, pool)
    } else {
        given
    }
}

async fn fetch<R: PerId>(state: Arc<AppState>, pool: Pool, route: R, won: Vec<Won<R::Id>>) {
    let calls = calls_for(won.len(), R::PER_CALL);
    if let Err(refusal) = state.budget_of(R::SOURCE).admit(&pool, calls).await {
        for load in won {
            let outcome = Outcome::not_called(Err(LoadFailure::Refused(refusal)));
            load.finish(&state.cache, outcome);
        }
        return;
    }
    let mut won = won.into_iter().peekable();
    while won.peek().is_some() {
        let chunk: Vec<Won<R::Id>> = won.by_ref().take(R::PER_CALL).collect();
        let Some(key) = chunk.first().map(|load| load.key.clone()) else {
            break;
        };
        let keys = chunk.len();
        spawn_load(
            fetch_chunk(state.clone(), pool.clone(), route, chunk),
            key,
            keys,
        );
    }
}

/// The items in their first order, each once, or `None` when more than `most` different ones are listed.
pub fn distinct<T: Eq + Hash + Clone>(
    items: impl IntoIterator<Item = T>,
    most: usize,
) -> Option<Vec<T>> {
    let mut seen = HashSet::new();
    let mut kept = Vec::new();
    for item in items {
        if seen.insert(item.clone()) {
            if kept.len() == most {
                return None;
            }
            kept.push(item);
        }
    }
    Some(kept)
}

/// Runs `load` detached, so a load others joined finishes whoever stops waiting, and logs it once when it dies.
pub fn spawn_load(load: impl Future<Output = ()> + Send + 'static, key: String, keys: usize) {
    let running = tokio::spawn(load);
    tokio::spawn(async move {
        if let Err(error) = running.await {
            tracing::warn!(%key, keys, %error, "a load ended without an answer");
        }
    });
}

async fn fetch_chunk<R: PerId>(state: Arc<AppState>, pool: Pool, route: R, chunk: Vec<Won<R::Id>>) {
    let ids: Vec<R::Id> = chunk.iter().map(|load| load.id.clone()).collect();
    let sent = passthrough::send_recorded(
        &state,
        R::SOURCE,
        &pool,
        Method::POST,
        route.path(),
        None,
        route.body(&ids),
    )
    .await;
    let now = state.clock.now_ms();
    let mut found: Result<HashMap<R::Id, Entry>, LoadFailure> = match sent {
        Ok(answer) if answer.status == StatusCode::OK => match route.split(&answer, now) {
            Some(entries) => Ok(entries.into_iter().collect()),
            None => {
                tracing::warn!(
                    upstream = R::SOURCE.name(),
                    %pool,
                    path = route.path(),
                    "the upstream's batch answer cannot be split per id"
                );
                Err(LoadFailure::Upstream(UpstreamFailure::Unreadable))
            }
        },
        Ok(answer) if answer.status == StatusCode::NOT_FOUND && R::KNOWS_NONE_AS_404 => {
            Ok(HashMap::new())
        }
        Ok(answer) => Err(LoadFailure::Answered(answer)),
        Err(failure) => Err(failure),
    };

    for load in chunk {
        let loaded = match &mut found {
            Ok(entries) => {
                let entry = entries
                    .remove(&load.id)
                    .unwrap_or_else(|| Entry::new(Answer::not_found(), now, route.not_found_ms()));
                let entry = Arc::new(entry);
                state.cache.insert(&load.key, entry.clone());
                Ok(entry)
            }
            Err(failure) => Err(failure.clone()),
        };
        load.finish(&state.cache, Outcome::called(loaded));
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::{batch::Batch, test_support::*};

    #[test]
    fn distinct_keeps_the_first_order_and_refuses_more_than_the_most() {
        assert_eq!(distinct([3, 1, 3, 2, 1], 3), Some(vec![3, 1, 2]));
        assert_eq!(distinct([3, 1, 3, 2, 1, 2, 3], 3), Some(vec![3, 1, 2]));
        assert_eq!(distinct([3, 1, 3, 2, 4], 3), None);
        assert_eq!(distinct(Vec::<u64>::new(), 3), Some(vec![]));
    }

    fn mod_rows(_: usize, seen: &Seen) -> Reply {
        if seen.method == "GET" {
            return reply(200, r#"{"data":{"id":5}}"#);
        }
        reply(200, r#"{"data":[]}"#)
    }

    fn three_hundred_mods() -> String {
        let ids: Vec<String> = (1..=300).map(|id| id.to_string()).collect();
        format!(r#"{{"modIds":[{}]}}"#, ids.join(","))
    }

    #[tokio::test]
    async fn a_request_that_joined_a_refused_batch_makes_its_own_call() {
        let mock = Mock::start(Duration::ZERO, mod_rows).await;
        let gateway = gateway_with(
            &mock,
            GatewayWith {
                limit: 3,
                ..GatewayWith::default()
            },
        );
        get(&gateway.router, "/v1/curseforge/mods/901").await;
        get(&gateway.router, "/v1/curseforge/mods/902").await;

        let batch = three_hundred_mods();
        let (refused, joined) = tokio::join!(
            post_json(&gateway.router, "/v1/curseforge/mods", &batch),
            get(&gateway.router, "/v1/curseforge/mods/5"),
        );
        assert_eq!(gateway.state.cache.joined(), 1);
        assert_eq!(refused.json()["code"], "BUDGET_SPENT");
        assert_eq!(joined.status, StatusCode::OK);
        assert_eq!(joined.header("x-cache"), Some("miss"));
        assert_eq!(mock.calls(), 3);
        assert_eq!(mock.seen()[2].uri, "/v1/mods/5");
    }

    #[tokio::test]
    async fn a_batch_too_large_for_a_minute_holds_no_id_another_request_wants() {
        let mock = Mock::start(Duration::ZERO, mod_rows).await;
        let gateway = gateway_with(
            &mock,
            GatewayWith {
                limit: 2,
                ..GatewayWith::default()
            },
        );
        let batch = three_hundred_mods();
        let (refused, single) = tokio::join!(
            post_json(&gateway.router, "/v1/curseforge/mods", &batch),
            get(&gateway.router, "/v1/curseforge/mods/5"),
        );
        assert_eq!(gateway.state.cache.joined(), 0);
        assert_eq!(refused.json()["code"], "REQUEST_TOO_LARGE");
        assert_eq!(single.status, StatusCode::OK);
        assert_eq!(mock.calls(), 1);
        let snapshot = gateway.state.curseforge_budget.snapshot().await;
        assert_eq!(snapshot.days[0].pools[0].counts.withheld, 3);
    }

    #[tokio::test]
    async fn an_id_kept_meanwhile_is_neither_asked_for_nor_counted() {
        let mock = Mock::start(Duration::ZERO, |_, _| reply(200, r#"{"data":{"id":1}}"#)).await;
        let gateway = gateway(&mock);
        get(&gateway.router, "/v1/curseforge/mods/1").await;

        let (waiting, finisher) = gateway.state.cache.join("mod:1");
        let pool = Pool {
            consumer: "app".into(),
            name: "launcher".into(),
        };
        let won = vec![Won {
            id: 1,
            key: "mod:1".to_owned(),
            load_key: "mod:1".to_owned(),
            finisher: finisher.unwrap(),
        }];
        let fetch = {
            let state = gateway.state.clone();
            move |missing| fetch(state, pool, Batch::Mods, missing)
        };
        run(gateway.state.clone(), won, false, row, fetch).await;

        let outcome = AnswerCache::wait(waiting).await.unwrap();
        assert!(!outcome.called);
        assert_eq!(
            outcome.loaded.unwrap().row.clone().unwrap(),
            Bytes::from(r#"{"id":1}"#)
        );
        assert_eq!(mock.calls(), 1);
        assert_eq!(gateway.state.curseforge_budget.snapshot().await.used, 1);
    }

    #[tokio::test]
    async fn a_load_that_dies_is_lost_rather_than_blamed_on_the_upstream() {
        let mock = Mock::start(Duration::ZERO, |_, _| reply(200, "{}")).await;
        let gateway = gateway(&mock);
        let whole = |entry: &Arc<Entry>| Some(entry.clone());
        let how = How::default();
        let died = one(&gateway.state, "mod:1".to_owned(), how, whole, || async {
            panic!("the load dies")
        })
        .await;
        assert!(matches!(died, Err(LoadFailure::Lost)));

        let entry = Arc::new(Entry::new(
            Answer::json(Bytes::from_static(b"{}")),
            gateway.state.clock.now_ms(),
            1_000,
        ));
        let next = one(&gateway.state, "mod:1".to_owned(), how, whole, {
            let entry = entry.clone();
            move || async move { Outcome::called(Ok(entry)) }
        })
        .await;
        assert!(Arc::ptr_eq(&next.ok().unwrap().value, &entry));
    }
}

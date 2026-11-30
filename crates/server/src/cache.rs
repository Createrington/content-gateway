use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use axum::{
    body::Bytes,
    http::{HeaderValue, StatusCode},
};
use moka::{
    Expiry,
    ops::compute::{CompResult, Op},
    sync::Cache,
};
use tokio::sync::{mpsc, watch};

use crate::{clock::DAY_MS, redis_store::RedisStore};

const STALE_FOR_MS: u64 = DAY_MS;
const MAX_BYTES: u64 = 256 * 1024 * 1024;
const ENTRY_OVERHEAD: usize = 512;
const MOST_WRITES_QUEUED: usize = 4096;
const MOST_WRITES_AT_ONCE: usize = 128;
const MOST_BYTES_AT_ONCE: usize = 1024 * 1024;
const FORMAT: u8 = 1;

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

/// Where an answer came from, sent as `X-Cache`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheStatus {
    Hit,
    Miss,
    Stale,
}

impl CacheStatus {
    /// `stale` when a kept answer stood in for a failure, else `miss` when the upstream was called, else `hit`.
    pub fn of(stale: bool, called: bool) -> Self {
        if stale {
            Self::Stale
        } else if called {
            Self::Miss
        } else {
            Self::Hit
        }
    }

    pub fn header(self) -> HeaderValue {
        HeaderValue::from_static(match self {
            Self::Hit => "hit",
            Self::Miss => "miss",
            Self::Stale => "stale",
        })
    }
}

/// A cached answer with its fresh and stale times in milliseconds since the Unix epoch; a fingerprint entry is
/// not JSON on its own and is only ever joined into a rebuilt answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub answer: Answer,
    pub row: Option<Bytes>,
    pub owner: Option<u64>,
    pub stored_at_ms: u64,
    pub fresh_until_ms: u64,
    pub stale_until_ms: u64,
}

impl Entry {
    /// Kept past its fresh time to stand in for a failure, unless it is a 404: its stale time is its fresh time.
    pub fn new(answer: Answer, now_ms: u64, fresh_ms: u64) -> Self {
        let fresh_until_ms = now_ms + fresh_ms;
        let stale_ms = if answer.status == StatusCode::NOT_FOUND {
            0
        } else {
            STALE_FOR_MS
        };
        Self {
            answer,
            row: None,
            owner: None,
            stored_at_ms: now_ms,
            fresh_until_ms,
            stale_until_ms: fresh_until_ms + stale_ms,
        }
    }

    pub fn is_fresh(&self, now_ms: u64) -> bool {
        self.fresh_until_ms > now_ms
    }

    /// Whether the entry may still be given in place of an answer the upstream could not give.
    pub fn can_stand_in(&self, now_ms: u64) -> bool {
        self.stale_until_ms > now_ms
    }

    fn lifetime_ms(&self) -> u64 {
        self.stale_until_ms.saturating_sub(self.stored_at_ms)
    }

    /// Whether a per-id entry can go into a joined answer: it has its row, or it is a kept 404.
    pub fn fits_a_batch(&self) -> bool {
        self.answer.status == StatusCode::NOT_FOUND || self.row.is_some()
    }
}

/// The upstream answers, in memory and in Redis when configured, with the loads in flight.
pub struct AnswerCache {
    entries: Cache<String, Kept>,
    loading: Mutex<HashMap<String, Waiting>>,
    redis: Option<Shared>,
    #[cfg(test)]
    joined: std::sync::atomic::AtomicUsize,
}

type Loaded = Result<Arc<Entry>, LoadFailure>;

/// A load's outcome, and whether it called the upstream or found the answer kept meanwhile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub loaded: Loaded,
    pub called: bool,
}

impl Outcome {
    pub fn called(loaded: Loaded) -> Self {
        Self {
            loaded,
            called: true,
        }
    }

    pub fn not_called(loaded: Loaded) -> Self {
        Self {
            loaded,
            called: false,
        }
    }
}

pub type Waiting = watch::Receiver<Option<Outcome>>;
pub type Finisher = watch::Sender<Option<Outcome>>;

/// Why a load gave no answer to keep. `Answered` is an answer that is not kept, such as a 5xx, passed on as it came.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LoadFailure {
    #[error("answered {}", .0.status)]
    Answered(Answer),
    #[error("refused: {0}")]
    Refused(crate::budget::Refusal),
    #[error(transparent)]
    Upstream(crate::upstream::UpstreamFailure),
    #[error("the load ended without an answer")]
    Lost,
}

impl LoadFailure {
    /// Whether a kept answer may stand in: the call was refused or failed, the load ended without an answer, or the
    /// upstream answered a 5xx.
    pub fn allows_stale(&self) -> bool {
        match self {
            Self::Answered(answer) => answer.status.is_server_error(),
            Self::Refused(_) | Self::Upstream(_) | Self::Lost => true,
        }
    }
}

/// The key a load runs under: a `no-cache` load runs apart, so it never joins one that may answer from the cache.
pub fn load_key(key: String, forced: bool) -> String {
    if forced {
        format!("{key} no-cache")
    } else {
        key
    }
}

#[derive(Clone)]
struct Kept {
    entry: Arc<Entry>,
    keep_for: Duration,
}

impl Kept {
    fn until_stale(entry: Arc<Entry>, now_ms: u64) -> Self {
        let keep_for = Duration::from_millis(entry.stale_until_ms.saturating_sub(now_ms) + 1);
        Self { entry, keep_for }
    }
}

struct Shared {
    store: Arc<RedisStore>,
    writer: Writer,
}

struct Write {
    key: String,
    entry: Arc<Entry>,
}

struct Writer {
    queue: mpsc::Sender<Write>,
    full: Arc<AtomicBool>,
}

impl Writer {
    fn start(store: Arc<RedisStore>) -> Self {
        let (queue, writes) = mpsc::channel(MOST_WRITES_QUEUED);
        let full = Arc::new(AtomicBool::new(false));
        tokio::spawn(write_behind(store, writes, full.clone()));
        Self { queue, full }
    }

    fn write(&self, key: String, entry: Arc<Entry>) {
        if self.queue.try_send(Write { key, entry }).is_err()
            && !self.full.swap(true, Ordering::Relaxed)
        {
            tracing::warn!(
                limit = MOST_WRITES_QUEUED,
                "too many cache entries wait to be written to Redis, new ones stay in memory only until it catches up"
            );
        }
    }
}

async fn write_behind(
    store: Arc<RedisStore>,
    mut writes: mpsc::Receiver<Write>,
    full: Arc<AtomicBool>,
) {
    let mut next = Vec::with_capacity(MOST_WRITES_AT_ONCE);
    while writes.recv_many(&mut next, MOST_WRITES_AT_ONCE).await > 0 {
        let (mut pipeline, mut bytes) = (redis::pipe(), 0);
        for write in next.drain(..) {
            let stored = encode(&write.entry);
            bytes += stored.len();
            pipeline
                .cmd("SET")
                .arg(write.key)
                .arg(stored)
                .arg("PX")
                .arg(write.entry.lifetime_ms())
                .ignore();
            if bytes >= MOST_BYTES_AT_ONCE {
                send(&store, std::mem::take(&mut pipeline)).await;
                bytes = 0;
            }
        }
        if bytes > 0 {
            send(&store, pipeline).await;
        }
        if writes.is_empty() {
            full.store(false, Ordering::Relaxed);
        }
    }
}

async fn send(store: &RedisStore, pipeline: redis::Pipeline) {
    store
        .run(|mut connection| async move { pipeline.query_async::<()>(&mut connection).await })
        .await;
}

fn weight(key: &str, kept: &Kept) -> u32 {
    let bytes = ENTRY_OVERHEAD + key.len() + kept.entry.answer.body.len();
    u32::try_from(bytes).unwrap_or(u32::MAX)
}

struct KeepUntilStale;

impl Expiry<String, Kept> for KeepUntilStale {
    fn expire_after_create(
        &self,
        _key: &String,
        kept: &Kept,
        _created_at: Instant,
    ) -> Option<Duration> {
        Some(kept.keep_for)
    }

    fn expire_after_update(
        &self,
        _key: &String,
        kept: &Kept,
        _updated_at: Instant,
        _duration_until_expiry: Option<Duration>,
    ) -> Option<Duration> {
        Some(kept.keep_for)
    }
}

#[cfg(test)]
impl Default for AnswerCache {
    fn default() -> Self {
        Self::new(None)
    }
}

impl AnswerCache {
    /// With `redis` it needs a Tokio runtime, for the task that writes the entries to Redis.
    pub fn new(redis: Option<Arc<RedisStore>>) -> Self {
        Self {
            entries: Cache::builder()
                .max_capacity(MAX_BYTES)
                .weigher(|key: &String, kept: &Kept| weight(key, kept))
                .expire_after(KeepUntilStale)
                .build(),
            loading: Mutex::default(),
            redis: redis.map(|store| Shared {
                writer: Writer::start(store.clone()),
                store,
            }),
            #[cfg(test)]
            joined: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// The entry kept in memory, without asking Redis.
    pub fn get(&self, key: &str) -> Option<Arc<Entry>> {
        self.entries.get(key).map(|kept| kept.entry)
    }

    /// The entry kept in memory, or else the one kept in Redis.
    pub async fn lookup(&self, key: &str, now_ms: u64) -> Option<Arc<Entry>> {
        self.lookup_many(&[key.to_owned()], now_ms)
            .await
            .pop()
            .flatten()
    }

    /// The entries of `keys` in their order, asking Redis once for the keys memory has no entry for.
    pub async fn lookup_many(&self, keys: &[String], now_ms: u64) -> Vec<Option<Arc<Entry>>> {
        let mut entries: Vec<Option<Arc<Entry>>> = keys.iter().map(|key| self.get(key)).collect();
        let Some(Shared { store, .. }) = &self.redis else {
            return entries;
        };
        let missing: Vec<usize> = (0..keys.len())
            .filter(|index| entries[*index].is_none())
            .collect();
        if missing.is_empty() {
            return entries;
        }
        let stored_keys: Vec<String> = missing
            .iter()
            .map(|index| store.key(&stored_key(&keys[*index])))
            .collect();
        let Some(stored) = store
            .run(|mut connection| async move {
                redis::cmd("MGET")
                    .arg(&stored_keys)
                    .query_async::<Vec<Option<Vec<u8>>>>(&mut connection)
                    .await
            })
            .await
        else {
            return entries;
        };
        for (index, bytes) in missing.into_iter().zip(stored) {
            let Some(bytes) = bytes else {
                continue;
            };
            let Some(entry) = decode(bytes) else {
                tracing::warn!(
                    key = %keys[index],
                    "Redis holds a cache entry the gateway cannot read, it counts as missing"
                );
                continue;
            };
            if entry.can_stand_in(now_ms) {
                entries[index] = Some(self.restore(&keys[index], Arc::new(entry), now_ms));
            }
        }
        entries
    }

    fn restore(&self, key: &str, entry: Arc<Entry>, now_ms: u64) -> Arc<Entry> {
        let restored = Kept::until_stale(entry, now_ms);
        let kept = self
            .entries
            .entry_by_ref(key)
            .and_compute_with(|kept| match kept {
                Some(_) => Op::Nop,
                None => Op::Put(restored.clone()),
            });
        match kept {
            CompResult::Unchanged(kept) => kept.into_value().entry,
            _ => restored.entry,
        }
    }

    /// Keeps `entry` in memory, and writes it to Redis in the background until its stale time. It takes the key's
    /// entry lock, which `Cache::insert` does not, so a `restore` of the key never overwrites it.
    pub fn insert(&self, key: &str, entry: Arc<Entry>) {
        self.entries
            .entry_by_ref(key)
            .and_upsert_with(|_| Kept::until_stale(entry.clone(), entry.stored_at_ms));
        if let Some(Shared { store, writer }) = &self.redis
            && entry.lifetime_ms() > 0
        {
            writer.write(store.key(&stored_key(key)), entry);
        }
    }

    /// Joins the running load of `key`, or registers a new one whose holder must call `finish`.
    pub fn join(&self, key: &str) -> (Waiting, Option<Finisher>) {
        let mut loading = self.loading();
        if let Some(waiting) = loading
            .get(key)
            .filter(|waiting| waiting.has_changed().is_ok())
        {
            #[cfg(test)]
            self.joined
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return (waiting.clone(), None);
        }
        let (finisher, waiting) = watch::channel(None);
        loading.insert(key.to_owned(), waiting.clone());
        (waiting, Some(finisher))
    }

    /// The running load of `key`, if any.
    pub fn running(&self, key: &str) -> Option<Waiting> {
        let waiting = self
            .loading()
            .get(key)
            .filter(|waiting| waiting.has_changed().is_ok())
            .cloned();
        #[cfg(test)]
        if waiting.is_some() {
            self.joined.fetch_add(1, Ordering::SeqCst);
        }
        waiting
    }

    /// How many of `keys` no load is running for.
    pub fn not_loading(&self, keys: impl Iterator<Item = String>) -> usize {
        let loading = self.loading();
        keys.filter(|key| {
            loading
                .get(key)
                .is_none_or(|waiting| waiting.has_changed().is_err())
        })
        .count()
    }

    /// Ends the load of `key` with `outcome`: later requests start a new load, and every waiting one gets `outcome`.
    pub fn finish(&self, key: &str, finisher: Finisher, outcome: Outcome) {
        let mut loading = self.loading();
        if loading
            .get(key)
            .is_some_and(|waiting| waiting.same_channel(&finisher.subscribe()))
        {
            loading.remove(key);
        }
        drop(loading);
        finisher.send_replace(Some(outcome));
    }

    /// The outcome of a load, or `None` when it ended without one.
    pub async fn wait(mut waiting: Waiting) -> Option<Outcome> {
        waiting
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|outcome| outcome.clone())
    }

    #[cfg(test)]
    pub(crate) fn loads_running(&self) -> usize {
        self.loading().len()
    }

    #[cfg(test)]
    pub(crate) fn joined(&self) -> usize {
        self.joined.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn loading(&self) -> std::sync::MutexGuard<'_, HashMap<String, Waiting>> {
        self.loading.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn stored_key(key: &str) -> String {
    format!("cache:{key}")
}

fn encode(entry: &Entry) -> Vec<u8> {
    let body = &entry.answer.body;
    let content_type = entry
        .answer
        .content_type
        .as_ref()
        .map_or(&[][..], HeaderValue::as_bytes);
    let row = entry.row.as_ref().and_then(|row| {
        let start = (row.as_ptr() as usize).checked_sub(body.as_ptr() as usize)?;
        let end = start.checked_add(row.len())?;
        (end <= body.len()).then_some((u32::try_from(start).ok()?, u32::try_from(end).ok()?))
    });

    let mut bytes = Vec::with_capacity(48 + content_type.len() + body.len());
    bytes.push(FORMAT);
    bytes.extend_from_slice(&entry.answer.status.as_u16().to_be_bytes());
    for ms in [
        entry.stored_at_ms,
        entry.fresh_until_ms,
        entry.stale_until_ms,
    ] {
        bytes.extend_from_slice(&ms.to_be_bytes());
    }
    match entry.owner {
        Some(owner) => {
            bytes.push(1);
            bytes.extend_from_slice(&owner.to_be_bytes());
        }
        None => bytes.push(0),
    }
    match row {
        Some((start, end)) => {
            bytes.push(1);
            bytes.extend_from_slice(&start.to_be_bytes());
            bytes.extend_from_slice(&end.to_be_bytes());
        }
        None => bytes.push(0),
    }
    let content_type_length = u16::try_from(content_type.len()).unwrap_or(0);
    bytes.extend_from_slice(&content_type_length.to_be_bytes());
    bytes.extend_from_slice(&content_type[..usize::from(content_type_length)]);
    bytes.extend_from_slice(body);
    bytes
}

fn decode(bytes: Vec<u8>) -> Option<Entry> {
    let bytes = Bytes::from(bytes);
    let mut at = 0;
    let mut take = |length: usize| {
        let part = bytes.get(at..at + length)?;
        at += length;
        Some(part)
    };
    if take(1)? != [FORMAT] {
        return None;
    }
    let status = StatusCode::from_u16(u16::from_be_bytes(take(2)?.try_into().ok()?)).ok()?;
    let mut ms = || Some(u64::from_be_bytes(take(8)?.try_into().ok()?));
    let (stored_at_ms, fresh_until_ms, stale_until_ms) = (ms()?, ms()?, ms()?);
    let owner = match take(1)? {
        [0] => None,
        [1] => Some(u64::from_be_bytes(take(8)?.try_into().ok()?)),
        _ => return None,
    };
    let row = match take(1)? {
        [0] => None,
        [1] => {
            let start = u32::from_be_bytes(take(4)?.try_into().ok()?);
            let end = u32::from_be_bytes(take(4)?.try_into().ok()?);
            Some((usize::try_from(start).ok()?, usize::try_from(end).ok()?))
        }
        _ => return None,
    };
    let content_type_length = usize::from(u16::from_be_bytes(take(2)?.try_into().ok()?));
    let content_type = match take(content_type_length)? {
        [] => None,
        value => Some(HeaderValue::from_bytes(value).ok()?),
    };
    let body = bytes.slice(at..);
    let row = match row {
        Some((start, end)) if start <= end && end <= body.len() => Some(body.slice(start..end)),
        Some(_) => return None,
        None => None,
    };
    Some(Entry {
        answer: Answer {
            status,
            content_type,
            body,
        },
        row,
        owner,
        stored_at_ms,
        fresh_until_ms,
        stale_until_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        clock::SystemClock,
        test_support::{TestRedis, until},
    };

    fn entry(body: &'static str) -> Arc<Entry> {
        Arc::new(Entry::new(
            Answer {
                status: StatusCode::OK,
                content_type: None,
                body: Bytes::from_static(body.as_bytes()),
            },
            0,
            1_000,
        ))
    }

    fn outcome(body: &'static str) -> Outcome {
        Outcome::called(Ok(entry(body)))
    }

    #[tokio::test]
    async fn requests_for_a_running_load_wait_for_it() {
        let cache = AnswerCache::default();
        let (first, finisher) = cache.join("mods/1");
        let (second, none) = cache.join("mods/1");
        assert!(none.is_none());
        assert_eq!(cache.loads_running(), 1);

        cache.finish("mods/1", finisher.unwrap(), outcome("one"));
        assert_eq!(cache.loads_running(), 0);
        for waiting in [first, second] {
            let got = AnswerCache::wait(waiting).await.unwrap();
            assert_eq!(got.loaded.unwrap().answer.body, "one");
        }
    }

    #[tokio::test]
    async fn a_finished_load_lets_the_next_request_start_one() {
        let cache = AnswerCache::default();
        let (_, finisher) = cache.join("mods/1");
        cache.finish("mods/1", finisher.unwrap(), outcome("one"));
        let (_, finisher) = cache.join("mods/1");
        assert!(finisher.is_some());
    }

    #[tokio::test]
    async fn a_load_that_ended_without_an_outcome_is_replaced() {
        let cache = AnswerCache::default();
        let (waiting, finisher) = cache.join("mods/1");
        drop(finisher);
        assert_eq!(AnswerCache::wait(waiting).await, None);
        let (_, finisher) = cache.join("mods/1");
        assert!(finisher.is_some());
    }

    #[test]
    fn an_entry_comes_back_from_its_stored_form_as_it_was() {
        let body = Bytes::from_static(br#"{"data":{"id":50,"modId":5}}"#);
        let row = body.slice(8..body.len() - 1);
        let kept = Entry {
            row: Some(row),
            owner: Some(5),
            ..Entry::new(
                Answer {
                    status: StatusCode::OK,
                    content_type: Some(HeaderValue::from_static("application/json; charset=utf-8")),
                    body,
                },
                1_000,
                60_000,
            )
        };
        let back = decode(encode(&kept)).unwrap();
        assert_eq!(back, kept);
        assert_eq!(back.row.unwrap(), r#"{"id":50,"modId":5}"#);

        let not_found = Entry::new(
            Answer {
                status: StatusCode::NOT_FOUND,
                content_type: None,
                body: Bytes::new(),
            },
            1_000,
            60_000,
        );
        assert_eq!(decode(encode(&not_found)).unwrap(), not_found);
    }

    #[test]
    fn a_failure_says_what_went_wrong_without_the_upstream_s_body() {
        let answered = LoadFailure::Answered(Answer {
            status: StatusCode::SERVICE_UNAVAILABLE,
            content_type: None,
            body: Bytes::from_static(b"a whole page of upstream html"),
        });
        assert_eq!(answered.to_string(), "answered 503 Service Unavailable");
        assert_eq!(
            LoadFailure::Refused(crate::budget::Refusal::TooLarge {
                calls: 4,
                limit_per_minute: 3
            })
            .to_string(),
            "refused: 4 calls are more than the 3 a minute allows"
        );
        assert_eq!(
            LoadFailure::Upstream(crate::upstream::UpstreamFailure::Timeout).to_string(),
            "did not answer in time"
        );
    }

    #[test]
    fn a_stored_form_that_does_not_read_is_no_entry() {
        assert_eq!(decode(Vec::new()), None);
        assert_eq!(decode(vec![FORMAT + 1, 0, 200]), None);
        let mut cut = encode(&entry("one"));
        cut.truncate(10);
        assert_eq!(decode(cut), None);
    }

    #[test]
    fn a_stored_row_outside_its_body_is_no_entry() {
        let body = Bytes::from_static(b"{\"data\":[1]}");
        let kept = Entry {
            row: Some(body.slice(9..10)),
            ..Entry::new(
                Answer {
                    status: StatusCode::OK,
                    content_type: None,
                    body: body.clone(),
                },
                1_000,
                60_000,
            )
        };
        let stored = encode(&kept);
        assert_eq!(decode(stored.clone()).unwrap(), kept);
        let row_at = 1 + 2 + 3 * 8 + 1 + 1;
        let with_row = |start: u32, end: u32| {
            let mut stored = stored.clone();
            stored[row_at..row_at + 4].copy_from_slice(&start.to_be_bytes());
            stored[row_at + 4..row_at + 8].copy_from_slice(&end.to_be_bytes());
            decode(stored)
        };
        let length = u32::try_from(body.len()).unwrap();
        assert!(with_row(0, length).is_some());
        assert_eq!(with_row(0, length + 1), None);
        assert_eq!(with_row(5, 4), None);
    }

    async fn until_written(store: &Arc<RedisStore>, key: &str) {
        let key = store.key(&stored_key(key));
        for _ in 0..500 {
            let key = key.clone();
            let written = store
                .run(|mut connection| async move {
                    redis::cmd("EXISTS")
                        .arg(key)
                        .query_async::<bool>(&mut connection)
                        .await
                })
                .await;
            if written == Some(true) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("waited 5 s for {key} in Redis");
    }

    #[test]
    fn an_entry_from_redis_fills_an_empty_slot_only() {
        let cache = AnswerCache::default();
        let restored = cache.restore("mod:1", entry("old"), 0);
        assert_eq!(restored.answer.body, "old");
        assert_eq!(cache.get("mod:1").unwrap().answer.body, "old");

        cache.insert("mod:1", entry("new"));
        let restored = cache.restore("mod:1", entry("old"), 0);
        assert_eq!(restored.answer.body, "new");
        assert_eq!(cache.get("mod:1").unwrap().answer.body, "new");
    }

    #[tokio::test]
    async fn entries_past_a_full_queue_stay_in_memory() {
        let store = RedisStore::open("redis://127.0.0.1:1", "test", Arc::new(SystemClock)).unwrap();
        let cache = AnswerCache::new(Some(Arc::new(store)));
        let full = cache.redis.as_ref().unwrap().writer.full.clone();
        let keys: Vec<String> = (0..=MOST_WRITES_QUEUED)
            .map(|id| format!("mod:{id}"))
            .collect();
        for key in &keys {
            assert!(!full.load(Ordering::Relaxed));
            cache.insert(key, entry("one"));
        }
        assert!(full.load(Ordering::Relaxed));
        assert!(keys.iter().all(|key| cache.get(key).is_some()));
        until("the queue to empty", || !full.load(Ordering::Relaxed)).await;
    }

    #[tokio::test]
    #[ignore = "needs CONTENT_GATEWAY_TEST_REDIS_URL"]
    async fn the_last_of_many_writes_of_a_key_is_the_one_in_redis() {
        let redis = TestRedis::required();
        let cache = AnswerCache::new(Some(redis.open()));
        let keys: Vec<String> = (0..1_000).map(|id| format!("mod:{id}")).collect();
        for key in &keys {
            cache.insert(key, entry("first"));
            cache.insert(key, entry("second"));
            cache.insert(key, entry("last"));
        }
        cache.insert("written", entry("all"));

        let store = redis.open();
        until_written(&store, "written").await;
        let found = AnswerCache::new(Some(store)).lookup_many(&keys, 0).await;
        assert!(
            found
                .iter()
                .all(|entry| entry.as_ref().unwrap().answer.body == "last")
        );
        redis.forget().await;
    }

    #[tokio::test]
    #[ignore = "needs CONTENT_GATEWAY_TEST_REDIS_URL"]
    async fn an_entry_larger_than_one_pipeline_takes_is_written() {
        let redis = TestRedis::required();
        let cache = AnswerCache::new(Some(redis.open()));
        let answer = Answer::json(vec![b'x'; MOST_BYTES_AT_ONCE + 1]);
        let large = Arc::new(Entry::new(answer, 0, 1_000));
        cache.insert("large", large.clone());
        cache.insert("last", entry("last"));

        let store = redis.open();
        until_written(&store, "last").await;
        let found = AnswerCache::new(Some(store)).lookup("large", 0).await;
        assert_eq!(found, Some(large));
        redis.forget().await;
    }

    #[tokio::test]
    #[ignore = "needs CONTENT_GATEWAY_TEST_REDIS_URL"]
    async fn entries_survive_in_redis_for_a_new_cache() {
        let redis = TestRedis::required();
        let kept = AnswerCache::new(Some(redis.open()));
        kept.insert("mod:1", entry("one"));
        kept.insert("mod:2", entry("two"));

        let store = redis.open();
        until_written(&store, "mod:2").await;

        let after_restart = AnswerCache::new(Some(store.clone()));
        let found = after_restart
            .lookup_many(
                &["mod:2".to_owned(), "mod:3".to_owned(), "mod:1".to_owned()],
                0,
            )
            .await;
        let past_stale = 1_000 + STALE_FOR_MS;
        assert_eq!(
            AnswerCache::new(Some(store.clone()))
                .lookup("mod:1", past_stale)
                .await,
            None
        );
        let bodies: Vec<Option<Bytes>> = found
            .iter()
            .map(|entry| entry.as_ref().map(|entry| entry.answer.body.clone()))
            .collect();
        assert_eq!(
            bodies,
            [Some(Bytes::from("two")), None, Some(Bytes::from("one"))]
        );
        assert!(after_restart.get("mod:1").is_some());
        redis.forget().await;
    }

    #[test]
    fn an_entry_weighs_its_overhead_its_key_and_its_body() {
        let weighed = |entry: Arc<Entry>| weight("mod:1", &Kept::until_stale(entry, 0));
        let overhead = u32::try_from(ENTRY_OVERHEAD).unwrap();
        let not_found = Arc::new(Entry::new(Answer::not_found(), 0, 1_000));
        assert_eq!(weighed(not_found), overhead + 5);
        assert_eq!(weighed(entry("one")), overhead + 5 + 3);
    }

    #[test]
    fn a_404_stands_in_for_nothing_once_it_is_no_longer_fresh() {
        let not_found = Entry::new(Answer::not_found(), 0, 1_000);
        assert!(not_found.can_stand_in(999));
        assert!(!not_found.can_stand_in(1_000));
        let found = entry("one");
        assert!(found.can_stand_in(1_000 + STALE_FOR_MS - 1));
        assert!(!found.can_stand_in(1_000 + STALE_FOR_MS));
    }

    #[tokio::test]
    async fn keeps_what_is_inserted() {
        let cache = AnswerCache::default();
        assert!(cache.get("mods/1").is_none());
        cache.insert("mods/1", entry("one"));
        assert_eq!(cache.get("mods/1").unwrap().answer.body, "one");
    }
}

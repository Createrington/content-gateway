use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use tokio::sync::watch;

use crate::{
    budget::Refusal,
    cache::Entry,
    upstream::{Answer, UpstreamFailure},
};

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

pub(super) type Waiting = watch::Receiver<Option<Outcome>>;
pub(super) type Finisher = watch::Sender<Option<Outcome>>;

/// Why a load gave no answer to keep. `Answered` is an answer that is not kept, such as a 5xx, passed on as it came.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LoadFailure {
    #[error("answered {}", .0.status)]
    Answered(Answer),
    #[error("refused: {0}")]
    Refused(Refusal),
    #[error(transparent)]
    Upstream(UpstreamFailure),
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

/// The loads in flight, by load key, so that requests for the same key wait for one load.
#[derive(Default)]
pub struct Loads {
    running: Mutex<HashMap<String, Waiting>>,
    #[cfg(test)]
    joined: std::sync::atomic::AtomicUsize,
}

impl Loads {
    /// Joins the running load of `key`, or registers a new one whose holder must call `finish`.
    pub fn join(&self, key: &str) -> (Waiting, Option<Finisher>) {
        let mut running = self.in_flight();
        if let Some(waiting) = running
            .get(key)
            .filter(|waiting| waiting.has_changed().is_ok())
        {
            #[cfg(test)]
            self.count_joined();
            return (waiting.clone(), None);
        }
        let (finisher, waiting) = watch::channel(None);
        running.insert(key.to_owned(), waiting.clone());
        (waiting, Some(finisher))
    }

    /// The running load of `key`, if any.
    pub fn running(&self, key: &str) -> Option<Waiting> {
        let waiting = self
            .in_flight()
            .get(key)
            .filter(|waiting| waiting.has_changed().is_ok())
            .cloned();
        #[cfg(test)]
        if waiting.is_some() {
            self.count_joined();
        }
        waiting
    }

    /// How many of `keys` no load is running for.
    pub fn not_loading(&self, keys: impl Iterator<Item = String>) -> usize {
        let running = self.in_flight();
        keys.filter(|key| {
            running
                .get(key)
                .is_none_or(|waiting| waiting.has_changed().is_err())
        })
        .count()
    }

    /// Ends the load of `key` with `outcome`: later requests start a new load, and every waiting one gets `outcome`.
    pub fn finish(&self, key: &str, finisher: Finisher, outcome: Outcome) {
        let mut running = self.in_flight();
        if running
            .get(key)
            .is_some_and(|waiting| waiting.same_channel(&finisher.subscribe()))
        {
            running.remove(key);
        }
        drop(running);
        finisher.send_replace(Some(outcome));
    }

    #[cfg(test)]
    pub(crate) fn count(&self) -> usize {
        self.in_flight().len()
    }

    #[cfg(test)]
    pub(crate) fn joined(&self) -> usize {
        self.joined.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[cfg(test)]
    fn count_joined(&self) {
        self.joined
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    fn in_flight(&self) -> MutexGuard<'_, HashMap<String, Waiting>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }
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
mod tests {
    use axum::{body::Bytes, http::StatusCode};

    use super::*;

    fn outcome(body: &'static str) -> Outcome {
        let answer = Answer::json(Bytes::from_static(body.as_bytes()));
        Outcome::called(Ok(Arc::new(Entry::new(answer, 0, 1_000))))
    }

    #[tokio::test]
    async fn requests_for_a_running_load_wait_for_it() {
        let loads = Loads::default();
        let (first, finisher) = loads.join("mods/1");
        let (second, none) = loads.join("mods/1");
        assert!(none.is_none());
        assert_eq!(loads.count(), 1);

        loads.finish("mods/1", finisher.unwrap(), outcome("one"));
        assert_eq!(loads.count(), 0);
        for waiting in [first, second] {
            let got = wait(waiting).await.unwrap();
            assert_eq!(got.loaded.unwrap().answer.body, "one");
        }
    }

    #[tokio::test]
    async fn a_finished_load_lets_the_next_request_start_one() {
        let loads = Loads::default();
        let (_, finisher) = loads.join("mods/1");
        loads.finish("mods/1", finisher.unwrap(), outcome("one"));
        let (_, finisher) = loads.join("mods/1");
        assert!(finisher.is_some());
    }

    #[tokio::test]
    async fn a_load_that_ended_without_an_outcome_is_replaced() {
        let loads = Loads::default();
        let (waiting, finisher) = loads.join("mods/1");
        drop(finisher);
        assert_eq!(wait(waiting).await, None);
        let (_, finisher) = loads.join("mods/1");
        assert!(finisher.is_some());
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
            LoadFailure::Refused(Refusal::TooLarge {
                calls: 4,
                limit_per_minute: 3
            })
            .to_string(),
            "refused: 4 calls are more than the 3 a minute allows"
        );
        assert_eq!(
            LoadFailure::Upstream(UpstreamFailure::Timeout).to_string(),
            "did not answer in time"
        );
    }
}

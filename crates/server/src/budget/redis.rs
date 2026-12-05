use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, PoisonError},
};

use redis::{ParsingError, RedisResult, Script, Value, aio::ConnectionManager};

use super::{Budget, Counts, DayCounts, Limits, MAX_HISTORY_DAYS, Verdict, utc_date};
use crate::{
    auth::Pool,
    clock::{Clock, DAY_MS, MINUTE_MS},
    keys,
    redis_store::RedisStore,
    upstream::Source,
};

const MINUTE_KEY_TTL_MS: u64 = 2 * MINUTE_MS;

const KEEP_LATER_HOLD: &str = r"
local function keep_later_hold(key, until_arg, now)
  local stored = tonumber(redis.call('GET', key) or '0') or 0
  local later = tonumber(until_arg)
  if later > stored and later > now then
    redis.call('SET', key, until_arg, 'PX', later - now)
    return later
  end
  return stored
end
";

pub(super) fn admit_script() -> String {
    format!(
        r"{KEEP_LATER_HOLD}
local calls = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local held = keep_later_hold(KEYS[2], ARGV[4], now)
local cap = tonumber(ARGV[7])
for i = 8, #ARGV, 2 do
  local stored = tonumber(redis.call('HGET', KEYS[1], ARGV[i]) or '0') or 0
  if tonumber(ARGV[i + 1]) > stored then
    redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
  end
end
local used = tonumber(redis.call('HGET', KEYS[1], 'used') or '0') or 0
local pool_used = tonumber(redis.call('HGET', KEYS[1], 'used:' .. ARGV[5]) or '0') or 0
local verdict = {code_admitted}
if calls > cap then
  verdict = {code_too_large}
elseif held > now then
  verdict = {code_held}
elseif used + calls > limit then
  verdict = {code_spent}
elseif pool_used + calls > cap then
  verdict = {code_share_spent}
end
local count = 'used'
if verdict ~= {code_admitted} then count = 'withheld' end
redis.call('HINCRBY', KEYS[1], count, calls)
redis.call('HINCRBY', KEYS[1], count .. ':' .. ARGV[5], calls)
redis.call('PEXPIRE', KEYS[1], ARGV[6])
return {{verdict, held}}
",
        code_admitted = Verdict::Admitted.code(),
        code_too_large = Verdict::TooLarge.code(),
        code_held = Verdict::Held.code(),
        code_spent = Verdict::Spent.code(),
        code_share_spent = Verdict::ShareSpent.code(),
    )
}

const FLUSH_SCRIPT: &str = r"
local sent = tonumber(ARGV[2])
local flushed = tonumber(redis.call('HGET', KEYS[1], ARGV[1]) or '0') or 0
if sent <= flushed then
  return 0
end
for i = 3, #ARGV, 3 do
  redis.call('HINCRBY', KEYS[tonumber(ARGV[i])], ARGV[i + 1], ARGV[i + 2])
end
redis.call('HSET', KEYS[1], ARGV[1], sent)
return 1
";

fn hold_script() -> String {
    format!("{KEEP_LATER_HOLD}\nreturn keep_later_hold(KEYS[1], ARGV[1], tonumber(ARGV[2]))\n")
}

pub(super) struct Shared {
    store: Arc<RedisStore>,
    upstream: Source,
    admit: Script,
    hold: Script,
    flush: Script,
    pub(super) flushes: tokio::sync::Mutex<Flushes>,
}

#[derive(Default)]
pub(super) struct Flushes {
    writer: Option<u64>,
    numbered: u64,
    pub(super) pending: Option<Batch>,
    trimmed_on_day: Option<u64>,
}

pub(super) struct Batch {
    pub(super) number: u64,
    pub(super) counts: Vec<(u64, Pool, DayCounts)>,
}

pub(super) struct Stored {
    pub(super) minute: HashMap<String, u64>,
    pub(super) held_until_ms: u64,
    pub(super) flushed: u64,
    pub(super) days: Vec<HashMap<String, u64>>,
}

impl Budget {
    pub(super) async fn admit_in_redis(
        &self,
        redis: &Shared,
        pool: &Pool,
        calls: u32,
        limits: Limits,
        now: u64,
    ) -> Option<(Verdict, u64)> {
        let (held_until_ms, counted) = {
            let state = self.lock(now);
            (state.held_until_ms, state.minute_fields())
        };
        let mut invocation = redis.admit.key(redis.minute_key(now));
        invocation
            .key(redis.hold_key())
            .arg(calls)
            .arg(limits.all)
            .arg(now)
            .arg(held_until_ms)
            .arg(pool.to_string())
            .arg(MINUTE_KEY_TTL_MS)
            .arg(limits.pool);
        for (field, count) in counted {
            invocation.arg(field).arg(count);
        }
        let (code, held_until_ms) = redis
            .store
            .run(|mut connection| async move {
                invocation.invoke_async::<(i64, u64)>(&mut connection).await
            })
            .await?;
        let Some(verdict) = Verdict::of_code(code) else {
            tracing::warn!(
                upstream = self.upstream.name(),
                code,
                "the budget script answered an unknown verdict, memory decides instead"
            );
            return None;
        };
        Some((verdict, held_until_ms))
    }

    /// Keeps the later of `held_until_ms` and the hold Redis has, and answers that one.
    pub(super) async fn hold_in_redis(
        &self,
        redis: &Shared,
        held_until_ms: u64,
        now: u64,
    ) -> Option<u64> {
        let mut invocation = redis.hold.key(redis.hold_key());
        invocation.arg(held_until_ms).arg(now);
        redis
            .store
            .run(|mut connection| async move {
                invocation.invoke_async::<u64>(&mut connection).await
            })
            .await
    }

    pub(super) async fn read_redis(
        &self,
        redis: &Shared,
        now: u64,
        dates: &[String],
        writer: Option<u64>,
    ) -> Option<Stored> {
        let mut pipeline = redis::pipe();
        pipeline
            .hgetall(redis.minute_key(now))
            .get(redis.hold_key())
            .hget(redis.flushed_key(), writer.unwrap_or(0));
        for date in dates {
            pipeline.hgetall(redis.day_key(date));
        }
        let replies = redis
            .store
            .run(|mut connection| async move {
                pipeline.query_async::<Vec<Value>>(&mut connection).await
            })
            .await?;
        match Stored::read(replies) {
            Ok(stored) => Some(stored),
            Err(error) => {
                tracing::warn!(
                    upstream = self.upstream.name(),
                    %error,
                    "Redis answered the budget readout with replies the gateway cannot read, the readout uses memory"
                );
                None
            }
        }
    }
}

impl Stored {
    fn read(replies: Vec<Value>) -> Result<Self, ParsingError> {
        let mut replies = replies.into_iter();
        let mut next = || {
            replies
                .next()
                .ok_or_else(|| ParsingError::from("a reply is missing"))
        };
        let minute = redis::from_redis_value(next()?)?;
        let held_until_ms = redis::from_redis_value::<Option<u64>>(next()?)?.unwrap_or(0);
        let flushed = redis::from_redis_value::<Option<u64>>(next()?)?.unwrap_or(0);
        let days = replies
            .map(redis::from_redis_value)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            minute,
            held_until_ms,
            flushed,
            days,
        })
    }
}

impl Shared {
    pub(super) fn new(store: Arc<RedisStore>, upstream: Source) -> Self {
        Self {
            store,
            upstream,
            admit: Script::new(&admit_script()),
            hold: Script::new(&hold_script()),
            flush: Script::new(FLUSH_SCRIPT),
            flushes: tokio::sync::Mutex::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn store(&self) -> &Arc<RedisStore> {
        &self.store
    }

    fn minute_key(&self, now: u64) -> String {
        self.store
            .key(&keys::budget_minute(self.upstream, now / MINUTE_MS))
    }

    fn hold_key(&self) -> String {
        self.store.key(&keys::budget_hold(self.upstream))
    }

    fn day_key(&self, date: &str) -> String {
        self.store.key(&keys::budget_day(self.upstream, date))
    }

    fn writers_key(&self) -> String {
        self.store.key(&keys::budget_writers(self.upstream))
    }

    fn flushed_key(&self) -> String {
        self.store.key(&keys::budget_flushed(self.upstream))
    }

    async fn run<T, F, Fut>(&self, even_if_paused: bool, operation: F) -> Option<T>
    where
        F: FnOnce(ConnectionManager) -> Fut,
        Fut: Future<Output = RedisResult<T>>,
    {
        if even_if_paused {
            self.store.run_even_if_paused(operation).await
        } else {
            self.store.run(operation).await
        }
    }

    pub(super) async fn write_days(
        &self,
        memory: &Mutex<Counts>,
        clock: &dyn Clock,
        history_days: u32,
        even_if_paused: bool,
    ) -> u64 {
        let mut flushes = self.flushes.lock().await;
        while let Some((batch, sent_before)) = flushes.next_batch(memory) {
            if self
                .send(&mut flushes, &batch, even_if_paused)
                .await
                .is_none()
            {
                flushes.pending = Some(batch);
                return unwritten_count(memory);
            }
            forget_written(memory, batch.counts);
            if !sent_before {
                break;
            }
        }
        self.trim_old_days(&mut flushes, clock.now_ms(), history_days, even_if_paused)
            .await;
        0
    }

    async fn send(&self, flushes: &mut Flushes, batch: &Batch, even_if_paused: bool) -> Option<()> {
        let writer = match flushes.writer {
            Some(writer) => writer,
            None => {
                let key = self.writers_key();
                let writer = self
                    .run(even_if_paused, |mut connection| async move {
                        redis::cmd("INCR")
                            .arg(key)
                            .query_async::<u64>(&mut connection)
                            .await
                    })
                    .await?;
                *flushes.writer.insert(writer)
            }
        };
        let mut invocation = self.flush.key(self.flushed_key());
        invocation.arg(writer).arg(batch.number);
        let mut day_keys: HashMap<u64, usize> = HashMap::new();
        for (day, pool, counts) in &batch.counts {
            let next = day_keys.len() + 2;
            let index = *day_keys.entry(*day).or_insert_with(|| {
                invocation.key(self.day_key(&utc_date(day * DAY_MS)));
                next
            });
            for (name, count) in counts.named() {
                if count > 0 {
                    invocation.arg(index).arg(day_field(pool, name)).arg(count);
                }
            }
        }
        self.run(even_if_paused, |mut connection| async move {
            invocation.invoke_async::<u8>(&mut connection).await
        })
        .await
        .map(drop)
    }

    async fn trim_old_days(
        &self,
        flushes: &mut Flushes,
        now: u64,
        history_days: u32,
        even_if_paused: bool,
    ) {
        let today = now / DAY_MS;
        let reach = match flushes.trimmed_on_day {
            Some(day) if day >= today => return,
            Some(day) => (today - day).min(u64::from(MAX_HISTORY_DAYS)),
            None => u64::from(MAX_HISTORY_DAYS),
        };
        let kept = u64::from(history_days);
        let gone: Vec<String> = (kept..kept + reach)
            .map(|days_ago| self.day_key(&utc_date(now.saturating_sub(days_ago * DAY_MS))))
            .collect();
        let deleted = self
            .run(even_if_paused, |mut connection| async move {
                redis::cmd("DEL")
                    .arg(gone)
                    .query_async::<()>(&mut connection)
                    .await
            })
            .await;
        if deleted.is_some() {
            flushes.trimmed_on_day = Some(today);
        }
    }
}

impl Flushes {
    pub(super) fn writer(&self) -> Option<u64> {
        self.writer
    }

    pub(super) fn settle(&mut self, flushed: u64, memory: &Mutex<Counts>) {
        if let Some(batch) = self.pending.take_if(|batch| batch.number <= flushed) {
            forget_written(memory, batch.counts);
        }
    }

    fn next_batch(&mut self, memory: &Mutex<Counts>) -> Option<(Batch, bool)> {
        if let Some(batch) = self.pending.take() {
            return Some((batch, true));
        }
        let counts = unwritten(memory);
        if counts.is_empty() {
            return None;
        }
        self.numbered += 1;
        let batch = Batch {
            number: self.numbered,
            counts,
        };
        Some((batch, false))
    }
}

fn unwritten(memory: &Mutex<Counts>) -> Vec<(u64, Pool, DayCounts)> {
    let state = memory.lock().unwrap_or_else(PoisonError::into_inner);
    state
        .days
        .iter()
        .flat_map(|(day, pools)| {
            pools
                .iter()
                .map(|(pool, counts)| (*day, pool.clone(), *counts))
        })
        .collect()
}

fn unwritten_count(memory: &Mutex<Counts>) -> u64 {
    unwritten(memory)
        .iter()
        .flat_map(|(_, _, counts)| counts.named())
        .map(|(_, count)| count)
        .sum()
}

fn forget_written(memory: &Mutex<Counts>, written: Vec<(u64, Pool, DayCounts)>) {
    let mut state = memory.lock().unwrap_or_else(PoisonError::into_inner);
    for (day, pool, counts) in written {
        let Some(pools) = state.days.get_mut(&day) else {
            continue;
        };
        if let Some(left) = pools.get_mut(&pool) {
            left.subtract(counts);
            if left.is_empty() {
                pools.remove(&pool);
            }
        }
        if pools.is_empty() {
            state.days.remove(&day);
        }
    }
}

fn day_field(pool: &Pool, name: &str) -> String {
    format!("{pool}/{name}")
}

pub(super) fn parse_day_field(field: &str) -> Option<(Pool, &str)> {
    let (pool, name) = field.rsplit_once('/')?;
    let (consumer, pool) = pool.split_once('/')?;
    Some((
        Pool {
            consumer: consumer.into(),
            name: pool.into(),
        },
        name,
    ))
}

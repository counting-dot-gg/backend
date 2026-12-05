use crate::app::App;
use crate::model::{CounterRef, ThreadMeta};
use chrono::TimeZone;
use indexmap::IndexMap;
use post_codec::milestone::{Hits, Shape};
use serde_json::{Map, Value, json};
use sqlx::Row;
use std::collections::HashMap;

pub struct Entry {
    pub counter: Option<CounterRef>,
    pub counts: i64,
    pub gets: i64,
    pub assists: i64,
    pub palindromes: i64,
    pub repdigits: i64,
    pub mistakes: i64,
    pub hour_at: i64,
    pub hour: i64,
    pub best_hour: i64,
}

pub const HOUR_MS: i64 = 3_600_000;

impl Entry {
    fn new(counter: Option<CounterRef>) -> Entry {
        Entry {
            counter,
            counts: 0,
            gets: 0,
            assists: 0,
            palindromes: 0,
            repdigits: 0,
            mistakes: 0,
            hour_at: 0,
            hour: 0,
            best_hour: 0,
        }
    }

    fn add_hour(&mut self, hour_at: i64, n: i64) {
        if hour_at != self.hour_at {
            self.best_hour = self.best_hour.max(self.hour);
            self.hour_at = hour_at;
            self.hour = 0;
        }
        self.hour += n;
    }

    fn add(&mut self, hits: Hits, at_ms: i64) {
        self.counts += 1;
        self.add_hour(at_ms - at_ms.rem_euclid(HOUR_MS), 1);
        self.gets += i64::from(hits.get);
        self.assists += i64::from(hits.assist);
        self.palindromes += i64::from(hits.palindrome);
        self.repdigits += i64::from(hits.repdigit);
    }
}

pub fn shape_of(t: &ThreadMeta) -> Shape {
    let n = |k: &str| t.row.get(k).and_then(Value::as_i64).unwrap_or(0);
    Shape {
        get_size: n("countsPerSplit").max(0) * n("splitsPerGet").max(0),
        offset: n("splitOffset"),
        reset: t.reset_on_mistakes,
    }
}

#[derive(Default)]
pub struct Daily {
    pub threads: IndexMap<String, IndexMap<String, Entry>>,
    pub all: IndexMap<String, Entry>,
    pub total_counts: Option<i64>,
    pub total_posts: Option<i64>,
    pub last_post_id: Option<i64>,
    pub last_updated: Option<String>,
    pub bank: Option<i64>,
}

fn entries_json(m: &IndexMap<String, Entry>) -> Value {
    let mut o = Map::new();
    for (uuid, e) in m {
        let mut v = Map::new();
        if let Some(c) = &e.counter {
            v.insert("counter".into(), json!(&c.json));
        }
        v.insert("counts".into(), json!(e.counts));
        for (k, n) in [
            ("gets", e.gets),
            ("assists", e.assists),
            ("palindromes", e.palindromes),
            ("repdigits", e.repdigits),
            ("mistakes", e.mistakes),
        ] {
            if n > 0 {
                v.insert(k.into(), json!(n));
            }
        }
        if e.hour > 0 {
            v.insert("hourAt".into(), json!(e.hour_at));
            v.insert("hour".into(), json!(e.hour));
            v.insert("bestHour".into(), json!(e.best_hour));
        }
        o.insert(uuid.clone(), Value::Object(v));
    }
    Value::Object(o)
}

impl Daily {
    pub fn hoc(&self, thread_uuid: &str) -> Value {
        self.threads.get(thread_uuid).map_or_else(|| json!({}), entries_json)
    }

    pub fn leaderboard(&self) -> Value {
        let mut o = Map::new();
        for (t, m) in &self.threads {
            o.insert(t.clone(), entries_json(m));
        }
        o.insert("all".into(), entries_json(&self.all));
        o.insert("total_counts".into(), json!(self.total_counts));
        o.insert("total_posts".into(), json!(self.total_posts));
        if let Some(l) = &self.last_updated {
            o.insert("last_updated".into(), json!(l));
        }
        Value::Object(o)
    }

    pub fn add_count(&mut self, thread_uuid: &str, counter: &CounterRef, hits: Hits, at_ms: i64) -> i64 {
        let t = self.threads.entry(thread_uuid.to_owned()).or_default();
        t.entry(counter.uuid.clone())
            .or_insert_with(|| Entry::new(Some(counter.clone())))
            .add(hits, at_ms);
        let a = self
            .all
            .entry(counter.uuid.clone())
            .or_insert_with(|| Entry::new(Some(counter.clone())));
        a.add(hits, at_ms);
        a.counts
    }

    pub fn add_mistake(&mut self, thread_uuid: &str, counter: &CounterRef) {
        self.threads
            .entry(thread_uuid.to_owned())
            .or_default()
            .entry(counter.uuid.clone())
            .or_insert_with(|| Entry::new(Some(counter.clone())))
            .mistakes += 1;
        self.all
            .entry(counter.uuid.clone())
            .or_insert_with(|| Entry::new(Some(counter.clone())))
            .mistakes += 1;
    }
}

pub fn eastern_day_bounds(ms: i64) -> (i64, i64) {
    let ny = chrono_tz::America::New_York;
    let d = ny.timestamp_millis_opt(ms).unwrap().date_naive();
    let start = ny
        .from_local_datetime(&d.and_hms_opt(0, 0, 0).unwrap())
        .earliest()
        .unwrap();
    let next = d.succ_opt().unwrap();
    let end = ny
        .from_local_datetime(&next.and_hms_opt(0, 0, 0).unwrap())
        .earliest()
        .unwrap();
    (start.timestamp_millis(), end.timestamp_millis())
}

pub fn eastern_day_key(ms: i64) -> String {
    chrono_tz::America::New_York
        .timestamp_millis_opt(ms)
        .unwrap()
        .format("%Y-%m-%d")
        .to_string()
}

pub fn uuid_ms(uuid: &str) -> i64 {
    uuid_ns(uuid) / 1_000_000
}

pub fn uuid_ns(uuid: &str) -> i64 {
    let mut ns = String::new();
    for (i, ch) in uuid.chars().enumerate() {
        if ns.len() == 19 {
            break;
        }
        if matches!(i, 8 | 13 | 14 | 18 | 19 | 23) {
            continue;
        }
        ns.push(ch);
    }
    ns.parse::<i64>().unwrap_or(0)
}

pub fn totals_key(database: &str) -> String {
    format!("cgg:socket:totals:{database}")
}

pub async fn seed_totals(
    pool: &sqlx::MySqlPool,
    redis: &mut redis::aio::ConnectionManager,
    database: &str,
) -> anyhow::Result<()> {
    let t0 = std::time::Instant::now();
    let max_id: i64 = sqlx::query_scalar("SELECT CAST(COALESCE(MAX(id), 0) AS SIGNED) FROM post")
        .fetch_one(pool)
        .await?;
    tracing::info!("counting valid posts up to id {max_id}...");
    let counts: i64 =
        sqlx::query_scalar("SELECT CAST(COUNT(*) AS SIGNED) FROM post WHERE isValidCount = 1 AND id <= ?")
            .bind(max_id)
            .fetch_one(pool)
            .await?;
    let v = serde_json::json!({ "counts": counts, "maxId": max_id, "at": crate::app::now_ms() }).to_string();
    redis::cmd("SET")
        .arg(totals_key(database))
        .arg(&v)
        .query_async::<_, ()>(redis)
        .await?;
    tracing::info!("totals snapshot {v} stored in {:.1}s", t0.elapsed().as_secs_f64());
    Ok(())
}

pub async fn load(app: &App, upto_id: u64) -> anyhow::Result<Daily> {
    let pool = &app.pool;
    let now = crate::app::now_ms();
    let (start, end) = eastern_day_bounds(now);
    let mut d = Daily::default();

    let rows = sqlx::query(
        "SELECT thread, authorUUID, CAST(SUM(isValidCount = 1) AS SIGNED) AS valid, \
         CAST(SUM(isCount = 1 AND IFNULL(isValidCount, 0) = 0 AND isDeleted = 0) AS SIGNED) AS mistakes, MIN(id) AS first \
         FROM post WHERE timestamp > ? AND timestamp < ? AND id <= ? \
         GROUP BY thread, authorUUID ORDER BY first",
    )
    .bind(start.to_string())
    .bind(end.to_string())
    .bind(upto_id as i64)
    .fetch_all(pool)
    .await?;
    let authors: Vec<String> = rows.iter().map(|r| r.get::<String, _>("authorUUID")).collect();
    let counters: HashMap<String, CounterRef> = app
        .counters_of(&authors)
        .await
        .into_iter()
        .map(|c| (c.uuid.clone(), c))
        .collect();
    for t in app.threads_by_uuid.iter() {
        d.threads.insert(t.key().clone(), IndexMap::new());
    }
    for r in &rows {
        let (thread, author): (String, String) = (r.get("thread"), r.get("authorUUID"));
        let (valid, mistakes): (i64, i64) = (r.get("valid"), r.get("mistakes"));
        let c = counters.get(&author).cloned();
        let mut e = Entry::new(c.clone());
        e.counts = valid;
        e.mistakes = mistakes;
        d.threads.entry(thread).or_default().insert(author.clone(), e);
        let a = d.all.entry(author).or_insert_with(|| Entry::new(c));
        a.counts += valid;
        a.mistakes += mistakes;
    }

    let hours = sqlx::query(
        "SELECT thread, authorUUID, CAST(FLOOR(timestamp / 3600000) AS SIGNED) AS h, CAST(COUNT(*) AS SIGNED) AS n          FROM post WHERE timestamp > ? AND timestamp < ? AND id <= ? AND isValidCount = 1          GROUP BY thread, authorUUID, h ORDER BY h",
    )
    .bind(start.to_string())
    .bind(end.to_string())
    .bind(upto_id as i64)
    .fetch_all(pool)
    .await?;
    for r in &hours {
        let (thread, author): (String, String) = (r.get("thread"), r.get("authorUUID"));
        let (h, n): (i64, i64) = (r.get("h"), r.get("n"));
        for e in [
            d.threads.get_mut(&thread).and_then(|m| m.get_mut(&author)),
            d.all.get_mut(&author),
        ]
        .into_iter()
        .flatten()
        {
            e.add_hour(h * HOUR_MS, n);
        }
    }

    let shapes: HashMap<String, Shape> = app
        .threads_by_uuid
        .iter()
        .map(|t| (t.key().clone(), shape_of(&t.meta.read())))
        .collect();
    let valid = sqlx::query(
        "SELECT thread, authorUUID, rawCount, validCountNumber FROM post          WHERE timestamp > ? AND timestamp < ? AND id <= ? AND isValidCount = 1",
    )
    .bind(start.to_string())
    .bind(end.to_string())
    .bind(upto_id as i64)
    .fetch_all(pool)
    .await?;
    for r in &valid {
        let (thread, author): (String, String) = (r.get("thread"), r.get("authorUUID"));
        let Some(shape) = shapes.get(&thread) else { continue };
        let typed: Option<String> = r.get("rawCount");
        let hits = post_codec::milestone::hits(shape, typed.as_deref().unwrap_or(""), r.get("validCountNumber"));
        for e in [
            d.threads.get_mut(&thread).and_then(|m| m.get_mut(&author)),
            d.all.get_mut(&author),
        ]
        .into_iter()
        .flatten()
        {
            e.gets += i64::from(hits.get);
            e.assists += i64::from(hits.assist);
            e.palindromes += i64::from(hits.palindrome);
            e.repdigits += i64::from(hits.repdigit);
        }
    }

    let max_id: i64 = sqlx::query_scalar("SELECT CAST(COALESCE(MAX(id), 0) AS SIGNED) FROM post WHERE id <= ?")
        .bind(upto_id as i64)
        .fetch_one(pool)
        .await?;
    let mut redis = app.redis.clone();
    let snap: Option<String> = redis::cmd("GET")
        .arg(totals_key(&app.cfg.mysql.database))
        .query_async(&mut redis)
        .await
        .ok()
        .flatten();
    let snap: Option<(i64, i64)> = snap
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| Some((v["counts"].as_i64()?, v["maxId"].as_i64()?)));
    let total_counts = match snap {
        Some((counts, snap_max)) if snap_max > max_id => {
            tracing::warn!("totals snapshot is ahead of MySQL ({snap_max} > {max_id}); using it as is");
            counts
        }
        Some((counts, snap_max)) => {
            let since: i64 = sqlx::query_scalar(
                "SELECT CAST(COUNT(*) AS SIGNED) FROM post WHERE id > ? AND id <= ? AND isValidCount = 1",
            )
            .bind(snap_max)
            .bind(max_id)
            .fetch_one(pool)
            .await?;
            counts + since
        }
        _ => {
            tracing::info!("counting valid counts sitewide (no totals snapshot)...");
            sqlx::query_scalar("SELECT CAST(COUNT(*) AS SIGNED) FROM post WHERE isValidCount = 1 AND id <= ?")
                .bind(max_id)
                .fetch_one(pool)
                .await?
        }
    };
    d.total_counts = Some(total_counts);
    d.total_posts = Some(max_id);
    d.last_post_id = Some(max_id);

    if let Some(main) = app.thread("main") {
        let main_id = main.meta.read().id;
        let rob_post: Option<String> = sqlx::query_scalar("SELECT postUUID FROM rob ORDER BY id DESC LIMIT 1")
            .fetch_optional(pool)
            .await?;
        let after_id: Option<i64> = match rob_post {
            Some(u) => {
                sqlx::query_scalar("SELECT CAST(id AS SIGNED) FROM post WHERE uuid = ? LIMIT 1")
                    .bind(u)
                    .fetch_optional(pool)
                    .await?
            }
            None => None,
        };
        let bank: i64 = match after_id {
            Some(a) => {
                sqlx::query_scalar(
                    "SELECT CAST(COUNT(*) AS SIGNED) FROM post FORCE INDEX (n_thread_valid_id) \
                     WHERE threadId = ? AND isValidCount = 1 AND id > ?",
                )
                .bind(main_id)
                .bind(a)
                .fetch_one(pool)
                .await?
            }
            None => 0,
        };
        d.bank = Some(bank);
    }
    Ok(d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hours_roll_into_the_best_hour() {
        let mut e = Entry::new(None);
        for at in [10, 20, HOUR_MS + 5, 3 * HOUR_MS] {
            e.add(Hits::default(), at);
        }
        assert_eq!((e.hour_at, e.hour, e.best_hour, e.counts), (3 * HOUR_MS, 1, 2, 4));
    }

    #[test]
    fn days_and_uuid_time() {
        let ms = chrono::Utc
            .with_ymd_and_hms(2026, 3, 8, 12, 0, 0)
            .unwrap()
            .timestamp_millis();
        let (s, e) = eastern_day_bounds(ms);
        assert_eq!(e - s, 23 * 3600 * 1000);
        assert_eq!(eastern_day_key(ms), "2026-03-08");
        assert_eq!(uuid_ms("17913212-2616-4321-9917-258305321917"), 1791321226163);
    }

    #[test]
    fn fall_back_day_is_25_hours() {
        let first_1am = chrono::Utc
            .with_ymd_and_hms(2026, 11, 1, 5, 30, 0)
            .unwrap()
            .timestamp_millis();
        let second_1am = chrono::Utc
            .with_ymd_and_hms(2026, 11, 1, 6, 30, 0)
            .unwrap()
            .timestamp_millis();
        let (s, e) = eastern_day_bounds(first_1am);
        assert_eq!(e - s, 25 * 3600 * 1000);
        assert_eq!(eastern_day_bounds(second_1am), (s, e), "both 01:30s are the same day");
        assert_eq!(eastern_day_key(first_1am), "2026-11-01");
        assert_eq!(eastern_day_key(second_1am), "2026-11-01");
        assert_eq!(
            s,
            chrono::Utc
                .with_ymd_and_hms(2026, 11, 1, 4, 0, 0)
                .unwrap()
                .timestamp_millis()
        );
        assert_eq!(
            e,
            chrono::Utc
                .with_ymd_and_hms(2026, 11, 2, 5, 0, 0)
                .unwrap()
                .timestamp_millis()
        );
        assert_eq!(eastern_day_key(e - 1), "2026-11-01");
        assert_eq!(eastern_day_key(e), "2026-11-02");
    }
}

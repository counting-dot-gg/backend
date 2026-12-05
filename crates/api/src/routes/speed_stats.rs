use crate::db;
use crate::error::{ApiError, ApiResult};
use crate::http::{JsonBody, Reply, js_number, reply};
use crate::routes::stats_query::banned;
use crate::routes::thread::{SplitShape, VisibleThread, viewer, visible_threads};
use crate::routes::user::truthy;
use crate::search::{number_array, run};
use crate::session::MaybeUser;
use crate::state::AppState;
use crate::statsread::store::{self, ThreadStatsOpts};
use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use chrono::{Datelike, TimeZone};
use chrono_tz::America::New_York;
use dashmap::DashMap;
use futures_util::{StreamExt, stream};
use post_codec::Flag;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

const TTL: Duration = Duration::from_secs(120);
const MAX_CACHED: usize = 500;
const NEIGHBOURS: usize = 2;
const PARTNERS: usize = 8;
const STALLED_FACTOR: f64 = 20.0;
const THREADS_AT_ONCE: usize = 4;
const ROLLING_RUNS: usize = 50;
const ROLLING_MIN: usize = 10;
const SPLIT_CAP_US_PER_COUNT: i64 = 600_000_000;

static CACHE: LazyLock<DashMap<String, (Instant, Arc<Value>)>> = LazyLock::new(DashMap::new);

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/stats/personal/speed", post(personal_speed))
        .route("/stats/personal/speed/threads", post(speed_across_threads))
}

#[derive(Debug, Clone, PartialEq)]
pub struct Run {
    pub start: i64,
    pub time: f64,
    pub with: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Step {
    pub number: i64,
    pub time: f64,
    pub size: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Placed {
    pub rank: usize,
    pub uuid: String,
    pub time: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Partner {
    pub uuid: String,
    pub runs: usize,
    pub best: f64,
    pub median: f64,
}

fn qualified(r: &Value) -> Vec<&str> {
    r["qualifiedCounters"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect()
}

pub fn eligible(r: &Value, solo: bool) -> bool {
    js_number(&r["time"]).is_finite() && !truthy(&r["isFake"]) && (!solo || qualified(r).len() == 1)
}

fn same_time(a: f64, b: f64) -> bool {
    (a * 1000.0).round() == (b * 1000.0).round()
}

pub fn hall(records: &[&Value], excluded: &[String]) -> Vec<Placed> {
    let mut best: HashMap<&str, f64> = HashMap::new();
    for r in records {
        let t = js_number(&r["time"]);
        for u in qualified(r) {
            if excluded.iter().any(|x| x == u) {
                continue;
            }
            let slot = best.entry(u).or_insert(f64::INFINITY);
            if t < *slot {
                *slot = t;
            }
        }
    }
    let mut rows: Vec<(&str, f64)> = best.into_iter().collect();
    rows.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(b.0)));
    let mut out: Vec<Placed> = Vec::with_capacity(rows.len());
    for (i, (uuid, time)) in rows.into_iter().enumerate() {
        let rank = match out.last() {
            Some(prev) if same_time(prev.time, time) => prev.rank,
            _ => i + 1,
        };
        out.push(Placed {
            rank,
            uuid: uuid.to_owned(),
            time,
        });
    }
    out
}

pub fn around(board: &[Placed], me: &str) -> Vec<Placed> {
    let Some(i) = board.iter().position(|p| p.uuid == me) else {
        return Vec::new();
    };
    let from = i.saturating_sub(NEIGHBOURS);
    let to = (i + NEIGHBOURS + 1).min(board.len());
    board[from..to].to_vec()
}

pub fn without_stalls(mut runs: Vec<Run>) -> Vec<Run> {
    let best = runs.iter().map(|r| r.time).fold(f64::INFINITY, f64::min);
    runs.retain(|r| r.time <= best * STALLED_FACTOR);
    runs
}

fn month_of(ms: i64) -> Option<(i32, u32)> {
    let local = New_York.timestamp_millis_opt(ms).single()?;
    Some((local.year(), local.month()))
}

fn month_ms((year, month): (i32, u32)) -> Option<i64> {
    New_York
        .with_ymd_and_hms(year, month, 1, 0, 0, 0)
        .earliest()
        .map(|t| t.timestamp_millis())
}

fn next_month((year, month): (i32, u32)) -> (i32, u32) {
    if month == 12 { (year + 1, 1) } else { (year, month + 1) }
}

fn median_of(window: &VecDeque<f64>) -> f64 {
    let mut sorted: Vec<f64> = window.iter().copied().collect();
    sorted.sort_by(f64::total_cmp);
    sorted[sorted.len() / 2]
}

pub fn rolling_rates(runs: &[(i64, f64)], now_ms: i64) -> Vec<(i64, f64)> {
    let mut in_order = runs.to_vec();
    in_order.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)));
    let dated: Vec<((i32, u32), f64)> = in_order
        .iter()
        .filter(|(_, rate)| rate.is_finite() && *rate > 0.0)
        .filter_map(|(at, rate)| Some((month_of(*at)?, *rate)))
        .collect();
    let (Some(first), Some(last)) = (dated.first().map(|d| d.0), month_of(now_ms)) else {
        return Vec::new();
    };
    let needed = ROLLING_MIN.min(dated.len());
    let mut window: VecDeque<f64> = VecDeque::new();
    let mut next = dated.iter().peekable();
    let mut out = Vec::new();
    let mut month = first;
    while month <= last {
        while let Some((_, rate)) = next.next_if(|d| d.0 <= month) {
            window.push_back(*rate);
            if window.len() > ROLLING_RUNS {
                window.pop_front();
            }
        }
        if window.len() >= needed
            && let Some(ms) = month_ms(month)
        {
            out.push((ms, median_of(&window)));
        }
        month = next_month(month);
    }
    out
}

fn rate_of(r: &Value) -> f64 {
    let size = js_number(&r["endCountNumber"]) - js_number(&r["startCountNumber"]);
    size / js_number(&r["time"]) * 1000.0
}

pub fn pb_steps(records: &[&Value]) -> Vec<Step> {
    let mut runs: Vec<Step> = records
        .iter()
        .map(|r| {
            let start = js_number(&r["startCountNumber"]);
            Step {
                number: start as i64,
                time: js_number(&r["time"]),
                size: js_number(&r["endCountNumber"]) - start,
            }
        })
        .filter(|s| s.size > 0.0 && s.time > 0.0)
        .collect();
    runs.sort_by_key(|s| s.number);
    let mut best = f64::INFINITY;
    runs.retain(|s| {
        let faster = s.time < best;
        if faster {
            best = s.time;
        }
        faster
    });
    runs
}

fn median(sorted: &[f64]) -> f64 {
    sorted.get(sorted.len() / 2).copied().unwrap_or(f64::NAN)
}

pub fn partners(runs: &[Run], excluded: &[String]) -> Vec<Partner> {
    let mut by: HashMap<&str, Vec<f64>> = HashMap::new();
    for r in runs {
        for u in &r.with {
            if !excluded.contains(u) {
                by.entry(u).or_default().push(r.time);
            }
        }
    }
    let mut out: Vec<Partner> = by
        .into_iter()
        .map(|(uuid, mut times)| {
            times.sort_by(f64::total_cmp);
            Partner {
                uuid: uuid.to_owned(),
                runs: times.len(),
                best: times[0],
                median: median(&times),
            }
        })
        .collect();
    out.sort_by(|a, b| b.runs.cmp(&a.runs).then_with(|| a.best.total_cmp(&b.best)));
    out.truncate(PARTNERS);
    out
}

fn quantiles(runs: &[Run]) -> Value {
    let mut t: Vec<f64> = runs.iter().map(|r| r.time).collect();
    if t.is_empty() {
        return Value::Null;
    }
    t.sort_by(f64::total_cmp);
    let at = |q: f64| t[((t.len() - 1) as f64 * q).round() as usize];
    json!({ "min": t[0], "q1": at(0.25), "median": at(0.5), "q3": at(0.75) })
}

async fn started_at(state: &AppState, thread: i64, numbers: &[i64]) -> anyhow::Result<HashMap<i64, i64>> {
    let Some(cfg) = state.cfg.stats_query.as_ref() else {
        return Ok(HashMap::new());
    };
    if numbers.is_empty() {
        return Ok(HashMap::new());
    }
    let valid = Flag::IsCount.bit() | Flag::Valid.bit();
    let sql = format!(
        "SELECT validCountNumber, intDiv(any(tsUs), 1000) FROM post WHERE threadId = {{t:UInt16}} \
         AND validCountNumber IN {{n:Array(Int64)}} AND pos IN {{n:Array(Int64)}} AND bitAnd(flags, {deleted}) = 0 AND bitAnd(flags, {valid}) = {valid} \
         GROUP BY validCountNumber FORMAT TSV",
        deleted = Flag::Deleted.bit(),
    );
    let params = vec![("param_t", thread.to_string()), ("param_n", number_array(numbers))];
    let body = run(&state.http, cfg, sql, &params).await?;
    Ok(body
        .lines()
        .filter_map(|l| {
            let mut it = l.split('\t');
            Some((it.next()?.parse().ok()?, it.next()?.parse().ok()?))
        })
        .collect())
}

fn split_runs_sql() -> &'static str {
    "SELECT split, e - pe, intDiv(pe, 1000), arrayMap(x -> x.1, arrayFilter(x -> x.2 * 4 >= top, who)) FROM (        SELECT split, e, top, who,          lagInFrame(e) OVER (ORDER BY split ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS pe,          lagInFrame(split) OVER (ORDER BY split ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS ps        FROM (          SELECT split, max(lastUs) AS e, max(counts) AS top, groupArray((toString(authorUUID), counts)) AS who          FROM split_author FINAL          WHERE threadId = {t:UInt16} AND size = {size:UInt32} AND splitOffset = {off:Int64}            AND (split IN mine OR split + 1 IN mine)          GROUP BY split))      WHERE ps + 1 = split AND pe > 0 AND e > pe AND e - pe < {cap:Int64}        AND has(arrayMap(x -> x.1, arrayFilter(x -> x.2 * 4 >= top, who)), {me:String})      FORMAT JSONCompactEachRow"
}

fn split_runs_mine() -> &'static str {
    "WITH mine AS (SELECT split FROM split_author FINAL WHERE threadId = {t:UInt16} AND size = {size:UInt32}        AND splitOffset = {off:Int64} AND authorUUID = {me:String}) "
}

pub fn split_record(row: &Value, shape: SplitShape, fakes: &HashSet<i64>) -> Option<Value> {
    let split = row[0].as_i64()?;
    let us = row[1].as_i64()?;
    let start = split * shape.size + shape.offset;
    Some(json!({
        "startCountNumber": start,
        "endCountNumber": start + shape.size,
        "time": us as f64 / 1000.0,
        "startMs": row[2].as_i64()?,
        "qualifiedCounters": row[3].clone(),
        "isFake": fakes.contains(&start),
    }))
}

async fn split_runs(
    state: &AppState,
    thread: &VisibleThread,
    me: &str,
    engine: &[Value],
) -> anyhow::Result<Option<Vec<Value>>> {
    let (Some(cfg), Some(shape)) = (state.cfg.stats_query.as_ref(), thread.split) else {
        return Ok(None);
    };
    let fakes: HashSet<i64> = engine
        .iter()
        .filter(|r| truthy(&r["isFake"]))
        .map(|r| js_number(&r["startCountNumber"]) as i64)
        .collect();
    let params = vec![
        ("param_t", thread.id.to_string()),
        ("param_size", shape.size.to_string()),
        ("param_off", shape.offset.to_string()),
        ("param_me", me.to_owned()),
        ("param_cap", (shape.size * SPLIT_CAP_US_PER_COUNT).to_string()),
    ];
    let body = run(
        &state.http,
        cfg,
        format!("{}{}", split_runs_mine(), split_runs_sql()),
        &params,
    )
    .await?;
    let rows: Vec<Value> = body
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter_map(|row| split_record(&row, shape, &fakes))
        .collect();
    Ok((!rows.is_empty()).then_some(rows))
}

async fn my_records(
    state: &AppState,
    thread: &VisibleThread,
    me: &str,
    kind: &str,
    engine: &[Value],
) -> anyhow::Result<Vec<Value>> {
    if kind == "splitSpeed" {
        match split_runs(state, thread, me, engine).await {
            Ok(Some(rows)) => return Ok(rows),
            Ok(None) => {}
            Err(e) => tracing::warn!("split runs for {}: {e:#}", thread.name),
        }
    }
    Ok(engine.iter().filter(|r| qualified(r).contains(&me)).cloned().collect())
}

async fn start_times(state: &AppState, thread: i64, records: &[&Value]) -> anyhow::Result<HashMap<i64, i64>> {
    let number = |r: &Value| js_number(&r["startCountNumber"]) as i64;
    let mut known: HashMap<i64, i64> = records
        .iter()
        .filter_map(|r| Some((number(r), r["startMs"].as_i64()?)))
        .collect();
    let missing: Vec<i64> = records
        .iter()
        .map(|r| number(r))
        .filter(|n| !known.contains_key(n))
        .collect();
    known.extend(started_at(state, thread, &missing).await?);
    Ok(known)
}

async fn personal_speed(State(state): State<AppState>, MaybeUser(user): MaybeUser, body: JsonBody) -> ApiResult<Reply> {
    let me = body
        .str("counter")
        .filter(|u| crate::search::is_uuid(u))
        .ok_or_else(|| ApiError::bad_request("counter is required."))?
        .to_owned();
    let kind = body
        .str("type")
        .filter(|k| matches!(*k, "speed" | "splitSpeed"))
        .ok_or_else(|| ApiError::bad_request("type is required."))?
        .to_owned();
    let name = body.str("thread").unwrap_or_default().to_owned();
    let viewer = viewer(&state, user.as_ref()).await?;
    let thread = visible_threads(&state, viewer.as_ref())
        .await?
        .into_iter()
        .find(|t| t.name == name)
        .ok_or_else(|| ApiError::bare(StatusCode::NOT_FOUND))?;
    let solo = body.get("solo").as_bool() == Some(true);
    let key = format!("{me}|{name}|{kind}|{solo}");
    if let Some(hit) = CACHE.get(&key).filter(|h| h.0.elapsed() < TTL) {
        return Ok(reply((*hit.1).clone()));
    }
    let excluded: Vec<String> = banned(&state).await?.iter().filter(|u| **u != me).cloned().collect();
    let stats = store::load_thread_stats(
        &state,
        &name,
        ThreadStatsOpts {
            full: true,
            include_rollup: true,
            ..Default::default()
        },
    )
    .await;
    let records: Vec<Value> = stats
        .get("all")
        .and_then(|a| a[&kind].as_array())
        .cloned()
        .unwrap_or_default();
    let pool: Vec<&Value> = records.iter().filter(|r| eligible(r, solo)).collect();
    let board = hall(&pool, &excluded);
    let unavailable = |e: anyhow::Error| {
        tracing::warn!("personal speed: {e:#}");
        ApiError::bare(StatusCode::SERVICE_UNAVAILABLE)
    };
    let own = my_records(&state, &thread, &me, &kind, &records)
        .await
        .map_err(unavailable)?;
    let mine: Vec<&Value> = own.iter().filter(|r| eligible(r, solo)).collect();
    let when = start_times(&state, thread.id, &mine).await.map_err(unavailable)?;
    let mut runs: Vec<Run> = mine
        .iter()
        .filter_map(|r| {
            Some(Run {
                start: *when.get(&(js_number(&r["startCountNumber"]) as i64))?,
                time: js_number(&r["time"]),
                with: qualified(r)
                    .into_iter()
                    .filter(|u| *u != me)
                    .map(str::to_owned)
                    .collect(),
            })
        })
        .collect();
    runs.sort_by_key(|r| r.start);
    let runs = without_stalls(runs);
    let near = around(&board, &me);
    let pairs = if solo { Vec::new() } else { partners(&runs, &excluded) };
    let mut wanted: Vec<String> = near.iter().map(|p| p.uuid.clone()).collect();
    wanted.extend(pairs.iter().map(|p| p.uuid.clone()));
    wanted.push(me.clone());
    wanted.sort_unstable();
    wanted.dedup();
    let payload = Arc::new(json!({
        "solo": solo,
        "double": thread.double,
        "total": board.len(),
        "quantiles": quantiles(&runs),
        "runs": runs.iter().map(|r| json!([r.start, (r.time * 1000.0).round() / 1000.0])).collect::<Vec<_>>(),
        "board": near.iter().map(|p| json!({ "rank": p.rank, "uuid": p.uuid, "time": p.time })).collect::<Vec<_>>(),
        "partners": pairs
            .iter()
            .map(|p| json!({ "uuid": p.uuid, "runs": p.runs, "best": p.best, "median": p.median }))
            .collect::<Vec<_>>(),
        "counters": db::find_counters(&state, &wanted).await?,
    }));
    if CACHE.len() >= MAX_CACHED {
        CACHE.retain(|_, (at, _)| at.elapsed() < TTL);
    }
    CACHE.insert(key, (Instant::now(), payload.clone()));
    Ok(reply((*payload).clone()))
}

const SPEED_GET: u8 = 1;
const SPEED_SPLIT: u8 = 2;

fn my_speed_records_sql() -> &'static str {
    "SELECT threadId, toFloat64(timeUs) / 1000 AS time, toFloat64(startNumber) AS startNumber, \
     toFloat64(endNumber) AS endNumber, qualified, toFloat64(endMs - intDiv(timeUs, 1000)) AS startMs, \
     transform(concat(toString(threadId), ':', toString(startNumber), ':', toString(endNumber)), \
     {mkeys:Array(String)}, {mvals:Array(UInt8)}, fake) AS isFake \
     FROM speed_record FINAL \
     WHERE threadId IN {threads:Array(UInt16)} AND kind = {kind:UInt8} AND has(qualified, {me:String}) \
     FORMAT JSONEachRow"
}

fn speed_row_record(row: &Value) -> Option<(i64, Value)> {
    let thread = row["threadId"].as_i64()?;
    Some((
        thread,
        json!({
            "time": js_number(&row["time"]),
            "startCountNumber": js_number(&row["startNumber"]),
            "endCountNumber": js_number(&row["endNumber"]),
            "qualifiedCounters": row["qualified"],
            "startMs": js_number(&row["startMs"]) as i64,
            "isFake": row["isFake"].as_u64() == Some(1),
        }),
    ))
}

async fn split_fake_marks(state: &AppState, threads: &[VisibleThread]) -> (Vec<String>, Vec<i64>) {
    let mut keys = Vec::new();
    let mut vals = Vec::new();
    for t in threads {
        for (k, v) in store::hgetall(state, &format!("stats:split_fake:{}", t.name)).await {
            keys.push(format!("{}:{k}", t.id));
            vals.push(i64::from(v == "1"));
        }
    }
    (keys, vals)
}

async fn my_speed_records(
    state: &AppState,
    threads: &[VisibleThread],
    me: &str,
    kind: &str,
) -> anyhow::Result<HashMap<i64, Vec<Value>>> {
    let cfg = state
        .cfg
        .stats_query
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("stats query is not configured"))?;
    let split = kind == "splitSpeed";
    let (keys, vals) = if split {
        split_fake_marks(state, threads).await
    } else {
        (Vec::new(), Vec::new())
    };
    let ids: Vec<i64> = threads.iter().map(|t| t.id).collect();
    let params = vec![
        ("param_threads", number_array(&ids)),
        ("param_kind", (if split { SPEED_SPLIT } else { SPEED_GET }).to_string()),
        ("param_me", me.to_owned()),
        ("param_mkeys", crate::search::string_array(&keys)),
        ("param_mvals", number_array(&vals)),
    ];
    let body = run(&state.http, cfg, my_speed_records_sql().to_owned(), &params).await?;
    let mut out: HashMap<i64, Vec<Value>> = HashMap::new();
    for (thread, record) in body
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter_map(|row| speed_row_record(&row))
    {
        out.entry(thread).or_default().push(record);
    }
    Ok(out)
}

const OUTLIER_FACTOR: f64 = 10.0;

pub fn without_outliers(runs: &[(i64, f64)]) -> Vec<(i64, f64)> {
    let best = runs.iter().map(|r| r.1).fold(0.0, f64::max);
    runs.iter().copied().filter(|r| r.1 * OUTLIER_FACTOR >= best).collect()
}

async fn thread_progress(
    state: &AppState,
    thread: &VisibleThread,
    own: &[Value],
    solo: bool,
) -> anyhow::Result<Option<Value>> {
    let mine: Vec<&Value> = own.iter().filter(|r| eligible(r, solo)).collect();
    let steps = pb_steps(&mine);
    if steps.is_empty() {
        return Ok(None);
    }
    let when = start_times(state, thread.id, &mine).await?;
    let dated: Vec<(i64, f64)> = mine
        .iter()
        .filter_map(|r| Some((*when.get(&(js_number(&r["startCountNumber"]) as i64))?, rate_of(r))))
        .collect();
    let typical: Vec<Value> = rolling_rates(&without_outliers(&dated), cgg_web::now_ms())
        .into_iter()
        .map(|(m, r)| json!([m, (r * 1000.0).round() / 1000.0]))
        .collect();
    let points: Vec<Value> = steps
        .iter()
        .filter_map(|s| Some(json!([when.get(&s.number)?, s.time, s.size])))
        .collect();
    if points.is_empty() {
        return Ok(None);
    }
    Ok(Some(json!({
        "uuid": thread.uuid,
        "name": thread.name,
        "title": thread.title,
        "color": thread.color,
        "double": thread.double,
        "runs": mine.len(),
        "steps": points,
        "typical": typical,
    })))
}

async fn speed_across_threads(
    State(state): State<AppState>,
    MaybeUser(user): MaybeUser,
    body: JsonBody,
) -> ApiResult<Reply> {
    let me = body
        .str("counter")
        .filter(|u| crate::search::is_uuid(u))
        .ok_or_else(|| ApiError::bad_request("counter is required."))?
        .to_owned();
    let kind = body
        .str("type")
        .filter(|k| matches!(*k, "speed" | "splitSpeed"))
        .ok_or_else(|| ApiError::bad_request("type is required."))?
        .to_owned();
    let double = body.get("double").as_bool() == Some(true);
    let solo = double;
    let viewer = viewer(&state, user.as_ref()).await?;
    let threads: Vec<_> = visible_threads(&state, viewer.as_ref())
        .await?
        .into_iter()
        .filter(|t| t.counting && t.double == double)
        .collect();
    let mut names: Vec<&str> = threads.iter().map(|t| t.name.as_str()).collect();
    names.sort_unstable();
    let key = format!("threads|{me}|{kind}|{double}|{}", names.join(","));
    if let Some(hit) = CACHE.get(&key).filter(|h| h.0.elapsed() < TTL) {
        return Ok(reply((*hit.1).clone()));
    }
    let mut records = my_speed_records(&state, &threads, &me, &kind).await.map_err(|e| {
        tracing::warn!("speed records for {me}: {e:#}");
        ApiError::bare(StatusCode::SERVICE_UNAVAILABLE)
    })?;
    let found: Vec<Value> = stream::iter(threads)
        .map(|t| {
            let own = records.remove(&t.id).unwrap_or_default();
            let state = state.clone();
            async move { thread_progress(&state, &t, &own, solo).await }
        })
        .buffer_unordered(THREADS_AT_ONCE)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<anyhow::Result<Vec<_>>>()
        .map_err(|e| {
            tracing::warn!("speed across threads: {e:#}");
            ApiError::bare(StatusCode::SERVICE_UNAVAILABLE)
        })?
        .into_iter()
        .flatten()
        .collect();
    let payload = Arc::new(json!({ "double": double, "threads": found }));
    if CACHE.len() >= MAX_CACHED {
        CACHE.retain(|_, (at, _)| at.elapsed() < TTL);
    }
    CACHE.insert(key, (Instant::now(), payload.clone()));
    Ok(reply((*payload).clone()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(time: f64, who: &[&str]) -> Value {
        json!({ "time": time, "qualifiedCounters": who })
    }

    #[test]
    fn solo_keeps_only_single_qualifier_runs() {
        assert!(eligible(&record(10.0, &["a"]), true));
        assert!(!eligible(&record(10.0, &["a", "b"]), true));
        assert!(eligible(&record(10.0, &["a", "b"]), false));
        assert!(!eligible(
            &json!({ "time": 10.0, "qualifiedCounters": ["a"], "isFake": true }),
            false
        ));
    }

    #[test]
    fn banned_counters_drop_out_of_the_hall_and_ranks_close_up() {
        let rs = [record(5.0, &["banned"]), record(7.0, &["a", "b"]), record(9.0, &["c"])];
        let refs: Vec<&Value> = rs.iter().collect();
        let board = hall(&refs, &["banned".to_owned()]);
        let ranks: Vec<(usize, &str)> = board.iter().map(|p| (p.rank, p.uuid.as_str())).collect();
        assert_eq!(ranks, vec![(1, "a"), (1, "b"), (3, "c")]);
    }

    #[test]
    fn stalled_runs_far_slower_than_the_best_are_dropped() {
        let run = |time: f64| Run {
            start: 0,
            time,
            with: Vec::new(),
        };
        let kept: Vec<f64> = without_stalls(vec![run(10.0), run(150.0), run(3_000.0)])
            .iter()
            .map(|r| r.time)
            .collect();
        assert_eq!(kept, vec![10.0, 150.0]);
    }

    #[test]
    fn rolling_rates_fill_every_month_with_the_last_runs_median() {
        let jan = 1_767_312_000_000;
        let apr = 1_775_200_000_000;
        let mut runs: Vec<(i64, f64)> = (1..=12).map(|i| (jan + i, i as f64)).collect();
        runs.push((apr, 100.0));
        runs.push((apr, f64::NAN));
        let months = rolling_rates(&runs, apr + 1);
        assert_eq!(months.len(), 4);
        assert_eq!(months[0].1, 7.0);
        assert_eq!(months[1].1, 7.0);
        assert_eq!(months[2].1, 7.0);
        assert_eq!(months[3].1, 7.0);
        assert!(months.windows(2).all(|w| w[0].0 < w[1].0));
        let many: Vec<(i64, f64)> = (0..60).map(|i| (jan + i, if i < 10 { 1.0 } else { 9.0 })).collect();
        assert_eq!(rolling_rates(&many, jan)[0].1, 9.0);
        assert_eq!(
            rolling_rates(&[(jan, 2.0)], jan),
            vec![(rolling_rates(&[(jan, 2.0)], jan)[0].0, 2.0)]
        );
        assert!(rolling_rates(&[], jan).is_empty());
    }

    #[test]
    fn rolling_rates_keep_the_latest_runs_whatever_order_they_arrive_in() {
        let jan = 1_767_312_000_000;
        let runs: Vec<(i64, f64)> = (0..60).map(|i| (jan + i, if i < 10 { 1.0 } else { 9.0 })).collect();
        let mut reversed = runs.clone();
        reversed.reverse();
        assert_eq!(rolling_rates(&reversed, jan), rolling_rates(&runs, jan));
        assert_eq!(rolling_rates(&reversed, jan)[0].1, 9.0);
    }

    #[test]
    fn runs_over_ten_times_slower_than_the_best_are_outliers() {
        let runs = [(1, 5.0), (2, 0.5), (3, 0.49), (4, 2.0)];
        assert_eq!(without_outliers(&runs), vec![(1, 5.0), (2, 0.5), (4, 2.0)]);
        assert!(without_outliers(&[]).is_empty());
    }

    #[test]
    fn pb_steps_keep_only_improvements_in_count_order() {
        let rs = [
            json!({ "startCountNumber": 3000, "endCountNumber": 4000, "time": 90.0 }),
            json!({ "startCountNumber": 1000, "endCountNumber": 2000, "time": 100.0 }),
            json!({ "startCountNumber": 2000, "endCountNumber": 3000, "time": 120.0 }),
            json!({ "startCountNumber": 4000, "endCountNumber": 5000, "time": 95.0 }),
        ];
        let refs: Vec<&Value> = rs.iter().collect();
        let steps: Vec<(i64, f64, f64)> = pb_steps(&refs).iter().map(|s| (s.number, s.time, s.size)).collect();
        assert_eq!(steps, vec![(1000, 100.0, 1000.0), (3000, 90.0, 1000.0)]);
    }

    #[test]
    fn split_rows_become_engine_shaped_records() {
        let shape = SplitShape { size: 100, offset: 5 };
        let row = json!([12, 9_459_749, 1_700_000_000_000_i64, ["a", "b"]]);
        let fakes: HashSet<i64> = [1205].into_iter().collect();
        let r = split_record(&row, shape, &fakes).unwrap();
        assert_eq!(r["startCountNumber"], json!(1205));
        assert_eq!(r["endCountNumber"], json!(1305));
        assert_eq!(r["time"], json!(9459.749));
        assert_eq!(r["startMs"], json!(1_700_000_000_000_i64));
        assert_eq!(qualified(&r), vec!["a", "b"]);
        assert!(!eligible(&r, false));
        assert!(split_record(&json!([1]), shape, &fakes).is_none());
    }

    #[test]
    fn neighbours_are_two_either_side() {
        let board: Vec<Placed> = (1..=7)
            .map(|i| Placed {
                rank: i,
                uuid: format!("u{i}"),
                time: i as f64,
            })
            .collect();
        let near: Vec<usize> = around(&board, "u2").iter().map(|p| p.rank).collect();
        assert_eq!(near, vec![1, 2, 3, 4]);
        assert!(around(&board, "nobody").is_empty());
    }

    #[test]
    fn partners_skip_banned_and_rank_by_runs() {
        let run = |time: f64, with: &[&str]| Run {
            start: 0,
            time,
            with: with.iter().map(|s| s.to_string()).collect(),
        };
        let runs = [
            run(9.0, &["x"]),
            run(7.0, &["x"]),
            run(8.0, &["y"]),
            run(1.0, &["banned"]),
        ];
        let p = partners(&runs, &["banned".to_owned()]);
        assert_eq!(
            p[0],
            Partner {
                uuid: "x".into(),
                runs: 2,
                best: 7.0,
                median: 9.0
            }
        );
        assert_eq!(p.len(), 2);
    }
}

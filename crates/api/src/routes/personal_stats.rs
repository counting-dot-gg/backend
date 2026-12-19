pub(crate) mod boards;

use crate::config::PostSearch;
use crate::db;
use crate::error::{ApiError, ApiResult};
use crate::http::{JsonBody, Reply, reply};
use crate::query::{LIVE_HOURS, MY_HOURS};
use crate::routes::stats_query::{banned, ids_for, uuids_by_id};
use crate::routes::thread::{VisibleThread, searchable_thread_ids, strings, viewer, visible_threads};
use crate::search::{Params, number_array, run, string_array};
use crate::session::MaybeUser;
use crate::state::AppState;
use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use chrono::{Datelike, Duration as Days, NaiveDate, TimeZone, Utc};
use chrono_tz::America::New_York;
use dashmap::DashMap;
use post_codec::Flag;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

const TTL: Duration = Duration::from_secs(60);
const MAX_CACHED: usize = 2000;
const LEADERBOARD_MAX: u32 = 200_000;

static CACHE: LazyLock<DashMap<String, (Instant, Arc<Value>)>> = LazyLock::new(DashMap::new);

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/stats/personal", post(personal))
        .route("/stats/personal/detail", post(detail))
        .route("/stats/site", post(site))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Standing {
    pub rank: usize,
    pub count: u64,
    pub above: Option<(String, u64)>,
    pub below: Option<(String, u64)>,
    pub total: usize,
}

pub fn standing(board: &[(String, u64)], me: &str) -> Option<Standing> {
    let i = board.iter().position(|(u, _)| u == me)?;
    Some(Standing {
        rank: 1 + board.iter().filter(|(_, c)| *c > board[i].1).count(),
        count: board[i].1,
        above: i.checked_sub(1).map(|j| board[j].clone()),
        below: board.get(i + 1).cloned(),
        total: board.len(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Best {
    pub key: NaiveDate,
    pub value: u64,
}

fn best_by(days: &[(NaiveDate, u64)], bucket: impl Fn(NaiveDate) -> NaiveDate) -> Option<Best> {
    let mut sums: Vec<(NaiveDate, u64)> = Vec::new();
    for (d, v) in days {
        let k = bucket(*d);
        match sums.iter_mut().find(|(key, _)| *key == k) {
            Some(slot) => slot.1 += v,
            None => sums.push((k, *v)),
        }
    }
    sums.into_iter()
        .max_by(|a, b| a.1.cmp(&b.1).then(b.0.cmp(&a.0)))
        .map(|(key, value)| Best { key, value })
}

pub fn week_start(d: NaiveDate) -> NaiveDate {
    d - Days::days(i64::from(d.weekday().num_days_from_sunday()))
}

pub fn first_of_month(d: NaiveDate) -> NaiveDate {
    d.with_day(1).unwrap_or(d)
}

pub fn first_of_year(d: NaiveDate) -> NaiveDate {
    d.with_ordinal(1).unwrap_or(d)
}

pub fn bests(days: &[(NaiveDate, u64)]) -> [Option<Best>; 4] {
    [
        best_by(days, |d| d),
        best_by(days, week_start),
        best_by(days, first_of_month),
        best_by(days, first_of_year),
    ]
}

fn zone_start_us(day: NaiveDate) -> u64 {
    let local = day.and_hms_opt(0, 0, 0).unwrap_or_default();
    New_York
        .from_local_datetime(&local)
        .earliest()
        .map_or(0, |t| t.timestamp_micros().max(0) as u64)
}

fn eastern_minute(minute: u64) -> String {
    i64::try_from(minute * 60)
        .ok()
        .and_then(|s| Utc.timestamp_opt(s, 0).single())
        .map(|t| t.with_timezone(&New_York).format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_default()
}

fn today() -> NaiveDate {
    Utc::now().with_timezone(&New_York).date_naive()
}

struct Base {
    sql: String,
    params: Params,
    snap: Option<String>,
}

fn base(threads: &[i64], excluded: &[String]) -> Base {
    let valid = Flag::IsCount.bit() | Flag::Valid.bit();
    Base {
        sql: format!(
            "threadId IN {{threads:Array(UInt16)}} AND bitAnd(flags, {deleted}) = 0 AND bitAnd(flags, {valid}) = {valid} \
             AND authorUUID NOT IN {{excluded:Array(String)}}",
            deleted = Flag::Deleted.bit(),
        ),
        params: vec![
            ("param_threads", number_array(threads)),
            ("param_excluded", string_array(excluded)),
        ],
        snap: None,
    }
}

fn tsv(body: &str) -> Vec<Vec<&str>> {
    body.lines()
        .filter(|l| !l.is_empty())
        .map(|l| l.split('\t').collect())
        .collect()
}

const ROLLUP_WHERE: &str = "threadId IN {threads:Array(UInt16)} AND authorUUID NOT IN {excluded:Array(String)}";

async fn leaderboard(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    grain: Grain,
) -> anyhow::Result<Vec<(String, u64)>> {
    if let Some(key) = &b.snap {
        return boards::board(http, cfg, b, key, grain, boards::current(grain)).await;
    }
    let from_us = (grain != Grain::All).then(|| zone_start_us(grain.current(today())));
    let mut params = b.params.clone();
    let since = match from_us {
        Some(us) => {
            params.push(("param_from", us.to_string()));
            " AND hour >= toStartOfHour(toDateTime(intDiv({from:UInt64}, 1000000), 'America/New_York'))"
        }
        None => "",
    };
    let sql = format!(
        "SELECT authorUUID, sum(counts) AS c FROM {LIVE_HOURS} WHERE {ROLLUP_WHERE}{since}          GROUP BY authorUUID HAVING c > 0 ORDER BY c DESC, authorUUID LIMIT {LEADERBOARD_MAX} FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.to_string(), r.get(1)?.parse().ok()?)))
        .collect())
}

async fn days(http: &reqwest::Client, cfg: &PostSearch, b: &Base, me: &str) -> anyhow::Result<Vec<(NaiveDate, u64)>> {
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    let sql = format!(
        "SELECT toDate(hour) AS d, sum(counts) AS c FROM {MY_HOURS}          WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}} GROUP BY d HAVING c > 0 FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.parse().ok()?, r.get(1)?.parse().ok()?)))
        .collect())
}

pub const RANKED_GRAINS: [Grain; 4] = [Grain::Day, Grain::Week, Grain::Month, Grain::Year];

async fn best_ranks(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    me: &str,
) -> anyhow::Result<Vec<(Grain, NaiveDate, u64)>> {
    if let Some(key) = &b.snap {
        return boards::best_ranks(http, cfg, b, key, me).await;
    }
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    let per_grain = RANKED_GRAINS
        .iter()
        .map(|g| {
            format!(
                "SELECT '{}' AS g, {} AS p, a, sum(c) AS c FROM per_day GROUP BY p, a",
                g.name(),
                g.bucket().replace("hour", "d")
            )
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let sql = format!(
        "WITH per_day AS (SELECT toDate(hour) AS d, authorUUID AS a, sum(counts) AS c FROM {LIVE_HOURS}          WHERE {ROLLUP_WHERE} GROUP BY d, a HAVING c > 0)          SELECT g, p, r FROM (SELECT g, p, a, rank() OVER (PARTITION BY g, p ORDER BY c DESC) AS r FROM ({per_grain}))          WHERE a = {{me:String}} ORDER BY g, r ASC, p ASC LIMIT 1 BY g FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| {
            Some((
                Grain::parse(r.first().copied())?,
                r.get(1)?.parse().ok()?,
                r.get(2)?.parse().ok()?,
            ))
        })
        .collect())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Moment {
    pub start: u64,
    pub count: u64,
}

fn moment(body: &str) -> Option<Moment> {
    tsv(body).first().and_then(|r| {
        Some(Moment {
            start: r.first()?.parse().ok()?,
            count: r.get(1)?.parse().ok()?,
        })
    })
}

async fn top_minute(http: &reqwest::Client, cfg: &PostSearch, b: &Base, me: &str) -> anyhow::Result<Option<Moment>> {
    if let Some(key) = &b.snap {
        let found = boards::my_windows(http, cfg, b, key, me, &[1]).await?;
        return Ok(found.first().map(|w| Moment {
            start: w.start * 60,
            count: w.best,
        }));
    }
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    let sql = format!(
        "SELECT toUInt64(minute) * 60 AS t, sum(counts) AS c FROM count_minute FINAL \
         WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}} GROUP BY minute HAVING c > 0 \
         ORDER BY c DESC, t DESC LIMIT 1 FORMAT TSV"
    );
    Ok(moment(&run(http, cfg, sql, &params).await?))
}

async fn top_second(http: &reqwest::Client, cfg: &PostSearch, b: &Base, me: &str) -> anyhow::Result<Option<Moment>> {
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    let sql = format!(
        "SELECT bestSecondAt AS t, bestSecond AS c FROM milestone_hour_author FINAL \
         WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}} AND bestSecond > 0 \
         ORDER BY c DESC, t DESC LIMIT 1 FORMAT TSV"
    );
    Ok(moment(&run(http, cfg, sql, &params).await?))
}

async fn top_hour(http: &reqwest::Client, cfg: &PostSearch, b: &Base, me: &str) -> anyhow::Result<Option<Moment>> {
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    let sql = format!(
        "SELECT toUnixTimestamp(hour) AS t, sum(counts) AS c FROM {MY_HOURS}          WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}} GROUP BY t HAVING c > 0 ORDER BY c DESC, t DESC LIMIT 1 FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?).first().and_then(|r| {
        Some(Moment {
            start: r.first()?.parse().ok()?,
            count: r.get(1)?.parse().ok()?,
        })
    }))
}

async fn best_moments(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    me: &str,
) -> anyhow::Result<[Option<Moment>; 3]> {
    let (hour, minute, second) = tokio::try_join!(
        top_hour(http, cfg, b, me),
        top_minute(http, cfg, b, me),
        top_second(http, cfg, b, me)
    )?;
    Ok([hour, minute, second])
}

async fn edge_counts(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    me: &str,
    visible: &[VisibleThread],
) -> anyhow::Result<[Value; 2]> {
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    let hours_sql = format!(
        "SELECT toUInt64(toUnixTimestamp(h)), groupUniqArray(t) FROM (SELECT hour AS h, threadId AS t, \
         min(hour) OVER () AS lo, max(hour) OVER () AS hi FROM {MY_HOURS} WHERE {ROLLUP_WHERE} \
         AND authorUUID = {{me:String}} AND counts > 0) WHERE h = lo OR h = hi GROUP BY h ORDER BY h FORMAT TSV"
    );
    let hours: Vec<(u64, String)> = tsv(&run(http, cfg, hours_sql, &params).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.parse().ok()?, r.get(1)?.to_string())))
        .collect();
    let (Some(first), Some(last)) = (hours.first(), hours.last()) else {
        return Ok([Value::Null, Value::Null]);
    };
    params.push(("param_first_hour", first.0.to_string()));
    params.push(("param_first_threads", first.1.clone()));
    params.push(("param_last_hour", last.0.to_string()));
    params.push(("param_last_threads", last.1.clone()));
    let pick = |order: &str, edge: &str, first: u8| {
        format!(
            "(SELECT tsUs, uuidRest, bitAnd(flags, {raw}) != 0, uuidRaw, thread, {first} FROM post \
             WHERE {base} AND threadId IN {{{edge}_threads:Array(UInt16)}} AND authorUUID = {{me:String}} \
             AND tsUs >= {{{edge}_hour:UInt64}} * 1000000 AND tsUs < ({{{edge}_hour:UInt64}} + 3600) * 1000000 \
             ORDER BY tsUs {order} LIMIT 1)",
            raw = Flag::UuidRaw.bit(),
            base = b.sql,
        )
    };
    let sql = format!(
        "{} UNION ALL {} FORMAT TSV",
        pick("ASC", "first", 1),
        pick("DESC", "last", 0)
    );
    let body = run(http, cfg, sql, &params).await?;
    let mut out = [Value::Null, Value::Null];
    for r in tsv(&body) {
        let (Some(ts), Some(rest), Some(raw), Some(raw_uuid), Some(thread), Some(first)) =
            (r.first(), r.get(1), r.get(2), r.get(3), r.get(4), r.get(5))
        else {
            continue;
        };
        let Some(name) = visible.iter().find(|t| t.uuid == *thread).map(|t| t.name.clone()) else {
            continue;
        };
        let ts_us: u64 = ts.parse().unwrap_or_default();
        let uuid = if *raw == "1" {
            (*raw_uuid).to_owned()
        } else {
            post_codec::derive::uuid_from_rest(ts_us, rest.parse().unwrap_or_default())
        };
        let slot = usize::from(*first != "1");
        out[slot] = json!({ "at": ts_us / 1000, "thread": name, "uuid": uuid });
    }
    Ok(out)
}

#[derive(Debug, Default)]
struct Activity {
    posts: u64,
    counts: u64,
    mistakes: u64,
    days: u64,
    first: Option<String>,
    last: Option<String>,
}

async fn activity(http: &reqwest::Client, cfg: &PostSearch, b: &Base, me: &str) -> anyhow::Result<Activity> {
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    let sql = format!(
        "SELECT sum(posts), sum(counts), sum(mistakes), uniqExactIf(toDate(hour), counts > 0),          toString(minIf(toDate(hour), counts > 0)), toString(maxIf(toDate(hour), counts > 0)) FROM {MY_HOURS}          WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}} FORMAT TSV"
    );
    let body = run(http, cfg, sql, &params).await?;
    let Some(r) = tsv(&body).into_iter().next() else {
        return Ok(Activity::default());
    };
    let n = |i: usize| r.get(i).and_then(|v| v.parse().ok()).unwrap_or(0);
    let date = |i: usize| r.get(i).filter(|v| !v.starts_with("1970")).map(|v| v.to_string());
    Ok(Activity {
        posts: n(0),
        counts: n(1),
        mistakes: n(2),
        days: n(3),
        first: date(4).filter(|_| n(3) > 0),
        last: date(5).filter(|_| n(3) > 0),
    })
}

async fn hours_of_day(http: &reqwest::Client, cfg: &PostSearch, b: &Base, me: &str) -> anyhow::Result<Vec<u64>> {
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    let sql = format!(
        "SELECT toHour(hour) AS h, sum(counts) FROM {MY_HOURS}          WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}} GROUP BY h FORMAT TSV"
    );
    let mut out = vec![0u64; 24];
    for r in tsv(&run(http, cfg, sql, &params).await?) {
        if let (Some(h), Some(c)) = (
            r.first().and_then(|v| v.parse::<usize>().ok()),
            r.get(1).and_then(|v| v.parse().ok()),
        ) && let Some(slot) = out.get_mut(h)
        {
            *slot = c;
        }
    }
    Ok(out)
}

fn moment_json(m: Option<Moment>) -> Value {
    m.map_or(Value::Null, |m| {
        let at = New_York
            .timestamp_opt(i64::try_from(m.start).unwrap_or_default(), 0)
            .single()
            .map(|t| t.format("%Y-%m-%dT%H:%M:%S").to_string());
        json!({ "key": at, "value": m.count })
    })
}

type MineSummary = (Vec<(NaiveDate, u64)>, u64, Vec<i64>);

fn mine_summary(mine: &[(i64, NaiveDate, u64)], doubles: &[i64]) -> MineSummary {
    let mut days: HashMap<NaiveDate, u64> = HashMap::new();
    let mut doubled = 0;
    let mut counted: Vec<i64> = Vec::new();
    for (thread, day, c) in mine {
        *days.entry(*day).or_default() += c;
        if doubles.contains(thread) {
            doubled += c;
        }
        if *c > 0 && !counted.contains(thread) {
            counted.push(*thread);
        }
    }
    let mut days: Vec<(NaiveDate, u64)> = days.into_iter().filter(|(_, c)| *c > 0).collect();
    days.sort_unstable();
    (days, doubled, counted)
}

async fn counts_in(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    me: &str,
    threads: &[i64],
) -> anyhow::Result<u64> {
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    params.push(("param_only", number_array(threads)));
    let sql = format!(
        "SELECT sum(counts) FROM {MY_HOURS} WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}}          AND threadId IN {{only:Array(UInt16)}} FORMAT TSV"
    );
    Ok(run(http, cfg, sql, &params).await?.trim().parse().unwrap_or(0))
}

async fn counted_threads(http: &reqwest::Client, cfg: &PostSearch, b: &Base, me: &str) -> anyhow::Result<Vec<i64>> {
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    let sql = format!(
        "SELECT DISTINCT threadId FROM {MY_HOURS} WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}} AND counts > 0 FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| r.first()?.parse().ok())
        .collect())
}

pub fn missing_threads<'a>(visible: &'a [VisibleThread], threads: &[i64], counted: &[i64]) -> Vec<&'a VisibleThread> {
    visible
        .iter()
        .filter(|t| t.counting && threads.contains(&t.id) && !counted.contains(&t.id))
        .collect()
}

const TOP_PARTNERS: u32 = 12;

async fn partners(
    http: &reqwest::Client,
    cfg: &PostSearch,
    threads: &[i64],
    me: i64,
    excluded: &[i64],
) -> anyhow::Result<Vec<(i64, u64)>> {
    let params: Params = vec![
        ("param_threads", number_array(threads)),
        ("param_me", me.to_string()),
        ("param_xids", number_array(excluded)),
    ];
    let sql = format!(
        "SELECT p, sum(n) AS c FROM (SELECT partnerId AS p, n, threadId FROM partner_day FINAL WHERE authorId = {{me:UInt32}}          UNION ALL SELECT authorId AS p, n, threadId FROM partner_day FINAL WHERE partnerId = {{me:UInt32}})          WHERE p != {{me:UInt32}} AND p NOT IN {{xids:Array(UInt32)}} AND threadId IN {{threads:Array(UInt16)}}          GROUP BY p ORDER BY c DESC LIMIT {TOP_PARTNERS} FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.parse().ok()?, r.get(1)?.parse().ok()?)))
        .collect())
}

pub const USUAL_DAYS: i64 = 90;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pace {
    pub usual: Vec<u64>,
    pub best: Option<(NaiveDate, Vec<u64>)>,
}

fn running(hours: &[u64; 24]) -> Vec<u64> {
    hours
        .iter()
        .scan(0, |sum, h| {
            *sum += h;
            Some(*sum)
        })
        .collect()
}

pub fn pace(hours: &[(NaiveDate, u32, u64)], today: NaiveDate) -> Pace {
    let mut days: HashMap<NaiveDate, [u64; 24]> = HashMap::new();
    for (d, h, c) in hours.iter().filter(|(d, h, _)| *d < today && *h < 24) {
        days.entry(*d).or_insert([0; 24])[*h as usize] += c;
    }
    let mut curves: Vec<(NaiveDate, Vec<u64>)> = days.iter().map(|(d, h)| (*d, running(h))).collect();
    curves.sort_by_key(|c| c.0);
    let total = |c: &(NaiveDate, Vec<u64>)| c.1.last().copied().unwrap_or(0);
    let best = curves.iter().max_by_key(|c| (total(c), c.0)).cloned();
    let since = today - Days::days(USUAL_DAYS);
    let recent: Vec<&(NaiveDate, Vec<u64>)> = curves.iter().filter(|c| c.0 >= since).collect();
    let pool: Vec<&(NaiveDate, Vec<u64>)> = if recent.is_empty() {
        curves.iter().collect()
    } else {
        recent
    };
    let usual = if pool.is_empty() {
        Vec::new()
    } else {
        (0..24)
            .map(|h| {
                let mut at: Vec<u64> = pool.iter().map(|c| c.1[h]).collect();
                at.sort_unstable();
                at[at.len() / 2]
            })
            .collect()
    };
    Pace { usual, best }
}

fn author_clause(params: &mut Params, me: Option<&str>) -> &'static str {
    match me {
        Some(me) => {
            params.push(("param_me", me.to_owned()));
            " AND authorUUID = {me:String}"
        }
        None => "",
    }
}

async fn day_hours(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    me: Option<&str>,
) -> anyhow::Result<Vec<(NaiveDate, u32, u64)>> {
    let mut params = b.params.clone();
    let mine = author_clause(&mut params, me);
    let hours = if me.is_some() { MY_HOURS } else { LIVE_HOURS };
    let sql = format!(
        "SELECT toDate(hour) AS d, toHour(hour) AS h, sum(counts) AS c FROM {hours} \
         WHERE {ROLLUP_WHERE}{mine} GROUP BY d, h HAVING c > 0 FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| {
            Some((
                r.first()?.parse().ok()?,
                r.get(1)?.parse().ok()?,
                r.get(2)?.parse().ok()?,
            ))
        })
        .collect())
}

async fn today_minutes(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    me: Option<&str>,
    from_us: u64,
    to_us: u64,
) -> anyhow::Result<Vec<(u32, u64)>> {
    let mut params = b.params.clone();
    let mine = author_clause(&mut params, me);
    params.push(("param_from", from_us.to_string()));
    params.push(("param_to", to_us.to_string()));
    let sql = format!(
        "SELECT intDiv(tsUs - {{from:UInt64}}, 60000000) AS m, count() FROM post WHERE {}{mine} \
         AND tsUs >= {{from:UInt64}} AND tsUs < {{to:UInt64}} GROUP BY m ORDER BY m FORMAT TSV",
        b.sql
    );
    let mut sum = 0;
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.parse().ok()?, r.get(1)?.parse::<u64>().ok()?)))
        .map(|(m, c)| {
            sum += c;
            (m, sum)
        })
        .collect())
}

async fn pace_json(http: &reqwest::Client, cfg: &PostSearch, b: &Base, me: Option<&str>) -> anyhow::Result<Value> {
    let day = today();
    let start = zone_start_us(day);
    let length = zone_start_us(day + Days::days(1)).saturating_sub(start) / 60_000_000;
    let now = ((Utc::now().timestamp_micros().max(0) as u64).saturating_sub(start) / 60_000_000).min(length);
    let (hours, minutes) = tokio::try_join!(
        day_hours(http, cfg, b, me),
        today_minutes(http, cfg, b, me, start, start + now * 60_000_000)
    )?;
    let p = pace(&hours, day);
    Ok(json!({
        "today": minutes.iter().map(|(m, c)| json!([m, c])).collect::<Vec<_>>(),
        "now": now,
        "minutes": length,
        "usual": p.usual,
        "best": p.best.map(|(d, h)| json!({ "day": d.to_string(), "hours": h })),
    }))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Span {
    Month,
    Year,
    All,
}

impl Span {
    fn parse(s: Option<&str>) -> Option<Self> {
        match s? {
            "month" => Some(Self::Month),
            "year" => Some(Self::Year),
            "all" => Some(Self::All),
            _ => None,
        }
    }

    fn bucket(self) -> &'static str {
        match self {
            Self::Month => "toDate(hour)",
            Self::Year => "greatest(toStartOfWeek(toDate(hour)), {since:Date})",
            Self::All => "toStartOfMonth(toDate(hour))",
        }
    }

    fn since(self, day: NaiveDate) -> Option<NaiveDate> {
        match self {
            Self::Month => Some(first_of_month(day)),
            Self::Year => Some(first_of_year(day)),
            Self::All => None,
        }
    }
}

async fn site_days(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    span: Span,
) -> anyhow::Result<Vec<(String, u64)>> {
    let mut params = b.params.clone();
    let since = match span.since(today()) {
        Some(d) => {
            params.push(("param_since", d.to_string()));
            " AND hour >= toDateTime({since:Date}, 'America/New_York')"
        }
        None => "",
    };
    let sql = format!(
        "SELECT toString({bucket}) AS k, sum(counts) AS c FROM {LIVE_HOURS} \
         WHERE {ROLLUP_WHERE}{since} GROUP BY k HAVING c > 0 ORDER BY k FORMAT TSV",
        bucket = span.bucket()
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.to_string(), r.get(1)?.parse().ok()?)))
        .collect())
}

async fn site(State(state): State<AppState>, MaybeUser(user): MaybeUser, body: JsonBody) -> ApiResult<Reply> {
    let Some(cfg) = state.cfg.stats_query.clone() else {
        return Err(ApiError::bare(StatusCode::SERVICE_UNAVAILABLE));
    };
    let viewer = viewer(&state, user.as_ref()).await?;
    let visible = visible_threads(&state, viewer.as_ref()).await?;
    let threads = searchable_thread_ids(&visible, &[]);
    let excluded: Vec<String> = banned(&state).await?.to_vec();
    let span = Span::parse(body.str("span"));
    let cache_key = format!("site|{threads:?}|{span:?}|{}", today());
    if let Some(hit) = cached(&cache_key) {
        return Ok(reply((*hit).clone()));
    }
    let b = base(&threads, &excluded);
    let failed = |e: anyhow::Error| {
        tracing::warn!("site stats: {e:#}");
        ApiError::bare(StatusCode::SERVICE_UNAVAILABLE)
    };
    let payload = match span {
        None => pace_json(&state.http, &cfg, &b, None).await.map_err(failed)?,
        Some(span) => {
            let rows = site_days(&state.http, &cfg, &b, span).await.map_err(failed)?;
            json!({ "rows": rows.iter().map(|(k, c)| json!([k, c])).collect::<Vec<_>>() })
        }
    };
    let payload = Arc::new(payload);
    remember(cache_key, payload.clone());
    Ok(reply((*payload).clone()))
}

pub const ENDING_TIERS: [u32; 5] = [2, 3, 4, 5, 6];

pub const TIER_CELLS: usize = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tier {
    pub digits: u32,
    pub cells: Vec<u64>,
}

pub fn ending_threads(visible: &[VisibleThread], threads: &[i64], double: bool) -> Vec<i64> {
    visible
        .iter()
        .filter(|t| t.double == double && threads.contains(&t.id))
        .map(|t| t.id)
        .collect()
}

fn add_cells(tiers: &mut [Tier], body: &str, replace: bool) {
    for row in tsv(body) {
        let num = |i: usize| row.get(i).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
        if let Some(t) = tiers.iter_mut().find(|t| u64::from(t.digits) == num(0))
            && let Some(cell) = t.cells.get_mut(num(1) as usize)
        {
            *cell = if replace { num(2) } else { *cell + num(2) };
        }
    }
}

fn ending_key(endings_in: &[i64]) -> String {
    let mut ids = endings_in.to_vec();
    ids.sort_unstable();
    ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",")
}

async fn collections(
    http: &reqwest::Client,
    cfg: &PostSearch,
    me: &str,
    endings_in: &[i64],
) -> anyhow::Result<Vec<Tier>> {
    let mut params: Params = vec![
        ("param_me", me.to_owned()),
        ("param_ending_threads", number_array(endings_in)),
        ("param_key", ending_key(endings_in)),
    ];
    let mut tiers: Vec<Tier> = ENDING_TIERS
        .iter()
        .map(|d| Tier {
            digits: *d,
            cells: vec![0; TIER_CELLS],
        })
        .collect();
    let snapshot = run(
        http,
        cfg,
        "SELECT digits, cell, n, toString(upto) FROM ending_grid FINAL \
         WHERE authorUUID = {me:String} AND threads = {key:String} FORMAT TSV"
            .to_owned(),
        &params,
    )
    .await?;
    let upto = tsv(&snapshot).first().and_then(|r| r.get(3).map(|u| (*u).to_owned()));
    let Some(upto) = upto else {
        let full = "SELECT digits, toUInt8(intDiv(v, toUInt32(pow(10, digits - 2)))) AS cell, toUInt32(uniqExact(v)) \
                    FROM ending_seen WHERE authorUUID = {me:String} AND threadId IN {ending_threads:Array(UInt16)} \
                    GROUP BY digits, cell FORMAT TSV";
        add_cells(&mut tiers, &run(http, cfg, full.to_owned(), &params).await?, true);
        return Ok(tiers);
    };
    add_cells(&mut tiers, &snapshot, true);
    params.push(("param_upto", upto));
    let valid = Flag::IsCount.bit() | Flag::Valid.bit();
    let digits = ENDING_TIERS.map(|d| d.to_string()).join(", ");
    let since = format!(
        "SELECT DISTINCT d, toUInt32(validCountNumber % toInt64(pow(10, d))) AS v FROM post ARRAY JOIN [{digits}] AS d \
         WHERE threadId IN {{ending_threads:Array(UInt16)}} AND authorUUID = {{me:String}} \
         AND bitAnd(flags, {valid}) = {valid} AND bitAnd(flags, {deleted}) = 0 AND validCountNumber >= 0 \
         AND tsUs >= toUInt64(toUnixTimestamp(toDateTime({{upto:Date}}, 'America/New_York'))) * 1000000",
        deleted = Flag::Deleted.bit(),
    );
    let fresh = format!(
        "SELECT d, intDiv(v, toUInt32(pow(10, d - 2))), 1 FROM ({since}) WHERE (d, v) NOT IN \
         (SELECT digits, v FROM ending_seen WHERE authorUUID = {{me:String}} AND threadId IN {{ending_threads:Array(UInt16)}} \
         AND firstDay < {{upto:Date}} AND (digits, v) IN ({since})) FORMAT TSV"
    );
    add_cells(&mut tiers, &run(http, cfg, fresh, &params).await?, false);
    Ok(tiers)
}

pub fn tiers_json(tiers: &[Tier]) -> Vec<Value> {
    tiers
        .iter()
        .map(|t| {
            json!({
                "digits": t.digits,
                "have": t.cells.iter().sum::<u64>(),
                "total": 10u64.pow(t.digits),
                "cells": t.cells,
            })
        })
        .collect()
}

fn standing_json(s: Option<Standing>) -> Value {
    match s {
        None => Value::Null,
        Some(s) => json!({
            "rank": s.rank,
            "count": s.count,
            "total": s.total,
            "above": s.above.map(|(u, c)| json!({ "uuid": u, "count": c })),
            "below": s.below.map(|(u, c)| json!({ "uuid": u, "count": c })),
        }),
    }
}

fn best_json(b: Option<Best>) -> Value {
    b.map_or(Value::Null, |b| json!({ "key": b.key.to_string(), "value": b.value }))
}

fn neighbours(standings: &[&Option<Standing>]) -> Vec<String> {
    let mut out: Vec<String> = standings
        .iter()
        .filter_map(|s| s.as_ref())
        .flat_map(|s| [s.above.clone(), s.below.clone()])
        .flatten()
        .map(|(u, _)| u)
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

fn cached(key: &str) -> Option<Arc<Value>> {
    let hit = CACHE.get(key)?;
    (hit.0.elapsed() < TTL).then(|| hit.1.clone())
}

fn remember(key: String, v: Arc<Value>) {
    if CACHE.len() >= MAX_CACHED {
        CACHE.retain(|_, (at, _)| at.elapsed() < TTL);
        if CACHE.len() >= MAX_CACHED {
            CACHE.clear();
        }
    }
    CACHE.insert(key, (Instant::now(), v));
}

async fn personal(State(state): State<AppState>, MaybeUser(user): MaybeUser, body: JsonBody) -> ApiResult<Reply> {
    let Some(cfg) = state.cfg.stats_query.clone() else {
        return Err(ApiError::bare(StatusCode::SERVICE_UNAVAILABLE));
    };
    let me = body
        .str("counter")
        .filter(|u| crate::search::is_uuid(u))
        .ok_or_else(|| ApiError::bad_request("counter is required."))?
        .to_owned();
    let viewer = viewer(&state, user.as_ref()).await?;
    let visible = visible_threads(&state, viewer.as_ref()).await?;
    let threads = searchable_thread_ids(&visible, &strings(body.get("threads")));
    let all_banned = banned(&state).await?;
    let excluded: Vec<String> = all_banned.iter().filter(|u| **u != me).cloned().collect();
    let key = format!("{me}|{threads:?}|{}", today());
    if let Some(hit) = cached(&key) {
        return Ok(reply((*hit).clone()));
    }
    let http = &state.http;
    let b = Base {
        snap: boards::usable(http, &cfg, &threads, &all_banned, Some(&me)).await,
        ..base(&threads, &excluded)
    };
    let failed = |e: anyhow::Error| {
        tracing::warn!("personal stats: {e:#}");
        ApiError::bare(StatusCode::SERVICE_UNAVAILABLE)
    };
    let me_id = ids_for(&state, std::slice::from_ref(&me)).await?.first().copied();
    let excluded_ids = ids_for(&state, &excluded).await?;
    let top_partners = async {
        match me_id {
            Some(id) => partners(http, &cfg, &threads, id, &excluded_ids).await,
            None => Ok(Vec::new()),
        }
    };
    let double_threads = ending_threads(&visible, &threads, true);
    let (all, week, month, per_day, ranks, top, double_counts, counted) = match &b.snap {
        Some(key) => {
            let (o, top) =
                tokio::try_join!(boards::overview(http, &cfg, &b, key, &me), top_partners).map_err(failed)?;
            let (per_day, double_counts, counted) = mine_summary(&o.mine, &double_threads);
            (o.all, o.week, o.month, per_day, o.ranks, top, double_counts, counted)
        }
        None => {
            let (all, week, month) = tokio::try_join!(
                leaderboard(http, &cfg, &b, Grain::All),
                leaderboard(http, &cfg, &b, Grain::Week),
                leaderboard(http, &cfg, &b, Grain::Month),
            )
            .map_err(failed)?;
            let (per_day, ranks) =
                tokio::try_join!(days(http, &cfg, &b, &me), best_ranks(http, &cfg, &b, &me)).map_err(failed)?;
            let (top, double_counts, counted) = tokio::try_join!(
                top_partners,
                counts_in(http, &cfg, &b, &me, &double_threads),
                counted_threads(http, &cfg, &b, &me)
            )
            .map_err(failed)?;
            (all, week, month, per_day, ranks, top, double_counts, counted)
        }
    };
    let threads_total = visible.iter().filter(|t| t.counting && threads.contains(&t.id)).count();
    let missing: Vec<Value> = missing_threads(&visible, &threads, &counted)
        .into_iter()
        .map(|t| json!({ "uuid": t.uuid, "name": t.name, "title": t.title }))
        .collect();
    let partner_uuids = uuids_by_id(&state, &top.iter().map(|(id, _)| *id).collect::<Vec<_>>()).await?;
    let top: Vec<(String, u64)> = top
        .into_iter()
        .filter_map(|(id, c)| Some((partner_uuids.get(&id)?.clone(), c)))
        .collect();
    let standings = [standing(&all, &me), standing(&week, &me), standing(&month, &me)];
    let [best_day, best_week, best_month, best_year] = bests(&per_day);
    let rank_json = |g: Grain| {
        ranks
            .iter()
            .find(|(rg, _, _)| *rg == g)
            .map(|(_, k, r)| json!({ "key": g.key_text(*k), "value": r }))
    };
    let mut wanted = neighbours(&standings.iter().collect::<Vec<_>>());
    wanted.extend(top.iter().map(|(u, _)| u.clone()));
    wanted.push(me.clone());
    wanted.sort_unstable();
    wanted.dedup();
    let counters = db::find_counters(&state, &wanted).await?;
    let [all_s, week_s, month_s] = standings;
    let payload = Arc::new(json!({
        "standing": { "all": standing_json(all_s), "week": standing_json(week_s), "month": standing_json(month_s) },
        "bests": {
            "day": best_json(best_day),
            "week": best_json(best_week),
            "month": best_json(best_month),
            "year": best_year.map(|b| json!({ "key": Grain::Year.key_text(b.key), "value": b.value })),
            "dayRank": rank_json(Grain::Day),
            "weekRank": rank_json(Grain::Week),
            "monthRank": rank_json(Grain::Month),
            "yearRank": rank_json(Grain::Year),
        },
        "collections": {
            "threads": threads_total - missing.len(),
            "threadsTotal": threads_total,
            "missing": missing,
        },
        "doubleCounts": double_counts,
        "partners": top.iter().map(|(u, c)| json!({ "uuid": u, "count": c })).collect::<Vec<_>>(),
        "counters": counters,
    }));
    remember(key, payload.clone());
    Ok(reply((*payload).clone()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Grain {
    All,
    Day,
    Week,
    Month,
    Year,
}

impl Grain {
    fn name(self) -> &'static str {
        match self {
            Grain::All => "all",
            Grain::Day => "day",
            Grain::Week => "week",
            Grain::Month => "month",
            Grain::Year => "year",
        }
    }

    fn key_text(self, d: NaiveDate) -> String {
        match self {
            Grain::Year => d.year().to_string(),
            _ => d.to_string(),
        }
    }

    pub fn parse_key(k: &str) -> Option<NaiveDate> {
        k.parse::<NaiveDate>()
            .ok()
            .or_else(|| k.parse::<i32>().ok().and_then(|y| NaiveDate::from_ymd_opt(y, 1, 1)))
    }

    pub fn parse(s: Option<&str>) -> Option<Grain> {
        Some(match s? {
            "all" => Grain::All,
            "day" => Grain::Day,
            "week" => Grain::Week,
            "month" => Grain::Month,
            "year" => Grain::Year,
            _ => return None,
        })
    }

    fn bucket(self) -> &'static str {
        match self {
            Grain::All => "toDate('1970-01-01')",
            Grain::Day => "toDate(hour)",
            Grain::Week => "toStartOfWeek(hour, 0)",
            Grain::Month => "toStartOfMonth(hour)",
            Grain::Year => "toStartOfYear(hour)",
        }
    }

    fn current(self, day: NaiveDate) -> NaiveDate {
        match self {
            Grain::All | Grain::Day => day,
            Grain::Week => week_start(day),
            Grain::Month => first_of_month(day),
            Grain::Year => first_of_year(day),
        }
    }
}

pub const BOARD_TOP: usize = 10;
pub const BOARD_AROUND: usize = 2;

pub fn board_view(board: &[(String, u64)], me: &str) -> Vec<(usize, String, u64)> {
    let mine = board.iter().position(|(u, _)| u == me);
    board
        .iter()
        .enumerate()
        .filter(|(i, _)| *i < BOARD_TOP || mine.is_some_and(|m| i.abs_diff(m) <= BOARD_AROUND))
        .map(|(i, (u, c))| (i + 1, u.clone(), *c))
        .collect()
}

async fn period_board(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    grain: Grain,
    key: NaiveDate,
) -> anyhow::Result<Vec<(String, u64)>> {
    if let Some(snap) = &b.snap {
        let period = if grain == Grain::All {
            boards::current(grain)
        } else {
            key
        };
        return boards::board(http, cfg, b, snap, grain, period).await;
    }
    let mut params = b.params.clone();
    params.push(("param_key", key.to_string()));
    let only = if grain == Grain::All {
        String::new()
    } else {
        format!(" AND {} = {{key:Date}}", grain.bucket())
    };
    let sql = format!(
        "SELECT authorUUID, sum(counts) AS c FROM {LIVE_HOURS} WHERE {ROLLUP_WHERE}{only} \
         GROUP BY authorUUID HAVING c > 0 ORDER BY c DESC, authorUUID LIMIT {LEADERBOARD_MAX} FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.to_string(), r.get(1)?.parse().ok()?)))
        .collect())
}

pub fn best_bucket(span: &str) -> Option<&'static str> {
    Some(match span {
        "hour" => "hour",
        "day" => "toDate(hour)",
        "week" => "toStartOfWeek(hour, 0)",
        "month" => "toStartOfMonth(hour)",
        "year" => "toYear(hour)",
        _ => return None,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rolling {
    pub name: &'static str,
    pub minutes: u32,
}

pub const ROLLING: [Rolling; 4] = [
    Rolling {
        name: "r24h",
        minutes: 24 * 60,
    },
    Rolling {
        name: "r7d",
        minutes: 7 * 24 * 60,
    },
    Rolling {
        name: "r30d",
        minutes: 30 * 24 * 60,
    },
    Rolling {
        name: "r365d",
        minutes: 365 * 24 * 60,
    },
];

impl Rolling {
    pub fn parse(s: &str) -> Option<Rolling> {
        ROLLING.into_iter().find(|r| r.name == s)
    }

    pub fn best_sql(self, only_me: bool) -> String {
        let me = if only_me { " AND authorUUID = {me:String}" } else { "" };
        let back = self.minutes - 1;
        format!(
            "SELECT a, max(r) AS best, toString(toDateTime((argMin(t, (-toInt64(r), t)) - {back}) * 60, 'America/New_York')) AS k              FROM (SELECT authorUUID AS a, minute AS t, sum(counts) OVER (PARTITION BY authorUUID ORDER BY minute              RANGE BETWEEN {back} PRECEDING AND CURRENT ROW) AS r FROM count_minute FINAL              WHERE {ROLLUP_WHERE}{me} AND counts > 0) GROUP BY a"
        )
    }
}

async fn rolling_board(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    span: Rolling,
) -> anyhow::Result<Vec<(String, u64, String)>> {
    if let Some(key) = &b.snap {
        return boards::window_board(http, cfg, b, key, span.minutes).await;
    }
    let sql = format!(
        "{} ORDER BY best DESC, a LIMIT {LEADERBOARD_MAX} FORMAT TSV",
        span.best_sql(false)
    );
    Ok(tsv(&run(http, cfg, sql, &b.params).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.to_string(), r.get(1)?.parse().ok()?, r.get(2)?.to_string())))
        .collect())
}

async fn my_rolling(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    me: &str,
) -> anyhow::Result<Vec<(&'static str, u64, String)>> {
    if let Some(key) = &b.snap {
        let spans: Vec<u32> = ROLLING.iter().map(|r| r.minutes).collect();
        let found = boards::my_windows(http, cfg, b, key, me, &spans).await?;
        return Ok(ROLLING
            .iter()
            .filter_map(|r| {
                let w = found.iter().find(|w| w.span == r.minutes)?;
                Some((r.name, w.best, eastern_minute(w.start)))
            })
            .collect());
    }
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    let sql = format!(
        "{} FORMAT TSV",
        ROLLING
            .iter()
            .map(|r| format!("SELECT '{}' AS span, best, k FROM ({})", r.name, r.best_sql(true)))
            .collect::<Vec<_>>()
            .join(" UNION ALL ")
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| {
            let span = Rolling::parse(r.first()?)?;
            Some((span.name, r.get(1)?.parse().ok()?, r.get(2)?.to_string()))
        })
        .collect())
}

async fn ratio_trend(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    me: &str,
    which: &str,
    doubles: &[i64],
) -> anyhow::Result<Vec<(String, u64, u64)>> {
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    params.push(("param_doubles", number_array(doubles)));
    let (source, part, total) = match which {
        "double" => (
            MY_HOURS,
            "sumIf(counts, threadId IN {doubles:Array(UInt16)})",
            "sum(counts)",
        ),
        "odd" => (
            "(SELECT * FROM milestone_hour_author FINAL)",
            "sum(odds)",
            "sum(odds) + sum(evens)",
        ),
        _ => (MY_HOURS, "sum(counts)", "sum(counts) + sum(mistakes)"),
    };
    let sql = format!(
        "SELECT toString(toStartOfMonth(hour)) AS m, {part} AS p, {total} AS t FROM {source}          WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}} GROUP BY m HAVING t > 0 ORDER BY m FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.to_string(), r.get(1)?.parse().ok()?, r.get(2)?.parse().ok()?)))
        .collect())
}

async fn moment_board(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    seconds: bool,
) -> anyhow::Result<Vec<(String, u64, String)>> {
    let sql = crate::routes::stats_query::all_time_moment_sql(seconds);
    Ok(tsv(&run(http, cfg, sql, &b.params).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.to_string(), r.get(1)?.parse().ok()?, r.get(2)?.to_string())))
        .collect())
}

async fn best_of_board(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    bucket: &str,
    grain: Option<Grain>,
) -> anyhow::Result<Vec<(String, u64, String)>> {
    if let (Some(key), Some(g)) = (&b.snap, grain.filter(|g| *g != Grain::All)) {
        return boards::best_of(http, cfg, b, key, g).await;
    }
    let sql = format!(
        "SELECT a, max(c) AS best, toString(argMax(p, (c, p))) FROM (SELECT {bucket} AS p, authorUUID AS a, sum(counts) AS c          FROM {LIVE_HOURS} WHERE {ROLLUP_WHERE} GROUP BY p, a HAVING c > 0)          GROUP BY a ORDER BY best DESC, a LIMIT {LEADERBOARD_MAX} FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &b.params).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.to_string(), r.get(1)?.parse().ok()?, r.get(2)?.to_string())))
        .collect())
}

async fn rank_history(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    grain: Grain,
    me: &str,
) -> anyhow::Result<Vec<(String, u64, u64)>> {
    if let Some(key) = &b.snap {
        let rows = boards::rank_history(http, cfg, b, key, grain, me).await?;
        return Ok(rows
            .into_iter()
            .map(|(k, r, c)| {
                let text = if grain == Grain::All {
                    k.to_string()
                } else {
                    grain.key_text(k)
                };
                (text, r, c)
            })
            .collect());
    }
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    let per_author = match grain {
        Grain::All => format!(
            "SELECT ms.p AS p, x.a AS a, sum(x.c) AS c FROM \
             (SELECT DISTINCT toStartOfMonth(hour) AS p FROM {LIVE_HOURS} WHERE {ROLLUP_WHERE}) AS ms \
             CROSS JOIN (SELECT toStartOfMonth(hour) AS m, authorUUID AS a, sum(counts) AS c FROM {LIVE_HOURS} \
             WHERE {ROLLUP_WHERE} GROUP BY m, a) AS x WHERE x.m <= ms.p GROUP BY p, a HAVING c > 0"
        ),
        _ => format!(
            "SELECT {} AS p, authorUUID AS a, sum(counts) AS c FROM {LIVE_HOURS} WHERE {ROLLUP_WHERE} \
             GROUP BY p, a HAVING c > 0",
            grain.bucket()
        ),
    };
    let sql = format!(
        "SELECT p, r, c FROM (SELECT p, a, c, rank() OVER (PARTITION BY p ORDER BY c DESC) AS r FROM ({per_author})) \
         WHERE a = {{me:String}} ORDER BY p FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| {
            let key = Grain::parse_key(r.first()?)?;
            let text = if grain == Grain::All {
                key.to_string()
            } else {
                grain.key_text(key)
            };
            Some((text, r.get(1)?.parse().ok()?, r.get(2)?.parse().ok()?))
        })
        .collect())
}

const PARTNER_TABLE_ROWS: u32 = 25;

pub struct PartnerRow {
    pub id: i64,
    pub count: u64,
    pub days: u64,
    pub last: String,
}

async fn partner_table(
    http: &reqwest::Client,
    cfg: &PostSearch,
    threads: &[i64],
    me: i64,
    excluded: &[i64],
) -> anyhow::Result<Vec<PartnerRow>> {
    let params: Params = vec![
        ("param_threads", number_array(threads)),
        ("param_me", me.to_string()),
        ("param_xids", number_array(excluded)),
    ];
    let sql = format!(
        "SELECT p, sum(n) AS c, uniqExact(day), max(day) FROM (SELECT partnerId AS p, n, day, threadId FROM partner_day FINAL          WHERE authorId = {{me:UInt32}} UNION ALL SELECT authorId AS p, n, day, threadId FROM partner_day FINAL          WHERE partnerId = {{me:UInt32}}) WHERE p != {{me:UInt32}} AND p NOT IN {{xids:Array(UInt32)}}          AND threadId IN {{threads:Array(UInt16)}} GROUP BY p ORDER BY c DESC LIMIT {PARTNER_TABLE_ROWS} FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| {
            Some(PartnerRow {
                id: r.first()?.parse().ok()?,
                count: r.get(1)?.parse().ok()?,
                days: r.get(2)?.parse().ok()?,
                last: r.get(3)?.to_string(),
            })
        })
        .collect())
}

async fn speed_together(
    http: &reqwest::Client,
    cfg: &PostSearch,
    threads: &[i64],
    me: &str,
    partners: &[String],
    marks: (Vec<String>, Vec<i64>),
) -> anyhow::Result<HashMap<(u8, String), f64>> {
    use crate::routes::speed_board::{EFFECTIVE_FAKE, GET, SPLIT};
    let params: Params = vec![
        ("param_threads", number_array(threads)),
        ("param_me", me.to_owned()),
        ("param_partners", string_array(partners)),
        ("param_mkeys", string_array(&marks.0)),
        ("param_mvals", number_array(&marks.1)),
    ];
    let sql = format!(
        "SELECT kind, q, min(timeUs) / 1000 FROM speed_record FINAL ARRAY JOIN qualified AS q          WHERE threadId IN {{threads:Array(UInt16)}} AND kind IN ({GET}, {SPLIT}) AND has(qualified, {{me:String}})          AND q IN {{partners:Array(String)}} AND (kind = {GET} OR {EFFECTIVE_FAKE} = 0) GROUP BY kind, q FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| {
            Some((
                (r.first()?.parse().ok()?, r.get(1)?.to_string()),
                r.get(2)?.parse().ok()?,
            ))
        })
        .collect())
}

const MILESTONE_COLUMNS: [&str; 4] = ["gets", "assists", "palindromes", "repdigits"];

async fn daily_history(http: &reqwest::Client, cfg: &PostSearch, b: &Base, me: &str) -> anyhow::Result<Vec<Value>> {
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    let sql = format!(
        "SELECT toString(toDate(hour)) AS d, sum(counts), sum(mistakes) FROM {MY_HOURS}          WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}} GROUP BY d HAVING sum(posts) > 0 ORDER BY d FORMAT TSV"
    );
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| {
            Some(json!([
                r.first()?,
                r.get(1)?.parse::<u64>().ok()?,
                r.get(2)?.parse::<u64>().ok()?
            ]))
        })
        .collect())
}

async fn milestone_history(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    me: &str,
    milestones: &[crate::query::Milestone],
) -> anyhow::Result<(Vec<Value>, Vec<u64>, Vec<u64>)> {
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    params.push(("param_today", today().to_string()));
    let table = crate::query::snapped_milestone_table(&MILESTONE_COLUMNS, milestones);
    let sums = MILESTONE_COLUMNS.map(|c| format!("sum({c})")).join(", ");
    let monthly = format!(
        "SELECT toString(toStartOfMonth(hour)) AS m, {sums} FROM {table}          WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}} GROUP BY m ORDER BY m FORMAT TSV"
    );
    let totals = MILESTONE_COLUMNS.map(|c| format!("sum({c}) AS {c}")).join(", ");
    let ranks = MILESTONE_COLUMNS
        .map(|c| format!("1 + countIf({c} > m_{c})"))
        .join(", ");
    let mine = MILESTONE_COLUMNS
        .map(|c| format!("{c}, maxIf({c}, u = {{me:String}}) OVER () AS m_{c}"))
        .join(", ");
    let ranked = format!(
        "SELECT {ranks} FROM (SELECT {mine} FROM \
         (SELECT authorUUID AS u, {totals} FROM {table} WHERE {ROLLUP_WHERE} GROUP BY u)) FORMAT TSV"
    );
    let todays = format!(
        "SELECT {sums} FROM {table} WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}} \n         AND toDate(hour) = {{today:Date}} FORMAT TSV"
    );
    let (monthly, ranked, todays) = tokio::try_join!(
        run(http, cfg, monthly, &params),
        run(http, cfg, ranked, &params),
        run(http, cfg, todays, &params)
    )?;
    let months = tsv(&monthly)
        .into_iter()
        .filter_map(|r| {
            let n = |i: usize| r.get(i).and_then(|v| v.parse::<u64>().ok());
            Some(json!([r.first()?, n(1)?, n(2)?, n(3)?, n(4)?]))
        })
        .collect();
    let ranks = tsv(&ranked)
        .first()
        .map(|r| r.iter().filter_map(|v| v.parse().ok()).collect())
        .unwrap_or_default();
    let today_hits = tsv(&todays)
        .first()
        .map(|r| r.iter().filter_map(|v| v.parse().ok()).collect())
        .unwrap_or_default();
    Ok((months, ranks, today_hits))
}

async fn pb_history(
    http: &reqwest::Client,
    cfg: &PostSearch,
    threads: &[i64],
    me: &str,
    marks: (Vec<String>, Vec<i64>),
) -> anyhow::Result<Vec<(u8, i64, f64, String, String)>> {
    use crate::routes::speed_board::{EFFECTIVE_FAKE, GET, SPLIT};
    let params: Params = vec![
        ("param_threads", number_array(threads)),
        ("param_me", me.to_owned()),
        ("param_mkeys", string_array(&marks.0)),
        ("param_mvals", number_array(&marks.1)),
    ];
    let sql = format!(
        "SELECT kind, endMs, timeUs / 1000, threadId, endId FROM (SELECT kind, endMs, timeUs, threadId, endId, \
         row_number() OVER w AS rn, min(timeUs) OVER (w ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS before \
         FROM speed_by_counter FINAL WHERE counter = {{me:String}} AND threadId IN {{threads:Array(UInt16)}} \
         AND kind IN ({GET}, {SPLIT}) AND (kind = {GET} OR {EFFECTIVE_FAKE} = 0) \
         WINDOW w AS (PARTITION BY kind ORDER BY endMs, endId)) WHERE rn = 1 OR timeUs < before \
         ORDER BY kind, endMs FORMAT TSV"
    );
    let pbs: Vec<(u8, i64, f64, u64, u64)> = tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| {
            Some((
                r.first()?.parse().ok()?,
                r.get(1)?.parse().ok()?,
                r.get(2)?.parse().ok()?,
                r.get(3)?.parse().ok()?,
                r.get(4)?.parse().ok()?,
            ))
        })
        .collect();
    if pbs.is_empty() {
        return Ok(Vec::new());
    }
    let keys = pbs
        .iter()
        .map(|(kind, _, _, thread, end)| format!("({thread}, {kind}, {end})"))
        .collect::<Vec<_>>()
        .join(", ");
    let uuids_sql = format!(
        "SELECT threadId, kind, endId, startUuid, endUuid FROM speed_record FINAL \
         WHERE threadId IN {{threads:Array(UInt16)}} AND (threadId, kind, endId) IN ({keys}) FORMAT TSV"
    );
    let uuids: HashMap<(u64, u8, u64), (String, String)> = tsv(&run(http, cfg, uuids_sql, &params).await?)
        .into_iter()
        .filter_map(|r| {
            Some((
                (
                    r.first()?.parse().ok()?,
                    r.get(1)?.parse().ok()?,
                    r.get(2)?.parse().ok()?,
                ),
                (r.get(3)?.to_string(), r.get(4)?.to_string()),
            ))
        })
        .collect();
    Ok(pbs
        .into_iter()
        .filter_map(|(kind, end_ms, time, thread, end)| {
            let (start_uuid, end_uuid) = uuids.get(&(thread, kind, end))?.clone();
            Some((kind, end_ms, time, start_uuid, end_uuid))
        })
        .collect())
}

async fn partner_history(
    http: &reqwest::Client,
    cfg: &PostSearch,
    threads: &[i64],
    me: i64,
    partner: i64,
) -> anyhow::Result<Vec<(String, u64)>> {
    let params: Params = vec![
        ("param_threads", number_array(threads)),
        ("param_me", me.to_string()),
        ("param_p", partner.to_string()),
    ];
    let sql = "SELECT toStartOfMonth(day) AS m, sum(n) FROM partner_day FINAL WHERE threadId IN {threads:Array(UInt16)} \
               AND ((authorId = {me:UInt32} AND partnerId = {p:UInt32}) OR (authorId = {p:UInt32} AND partnerId = {me:UInt32})) \
               GROUP BY m ORDER BY m FORMAT TSV"
        .to_owned();
    Ok(tsv(&run(http, cfg, sql, &params).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.to_string(), r.get(1)?.parse().ok()?)))
        .collect())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Zoom {
    pub digits: u32,
    pub known: u32,
    pub prefix: u64,
}

impl Zoom {
    pub fn parse(digits: f64, known: f64, prefix: f64) -> Option<Zoom> {
        let (digits, known) = (digits as u32, known as u32);
        let ok = ENDING_TIERS.contains(&digits)
            && known >= 1
            && known < digits
            && prefix >= 0.0
            && prefix.fract() == 0.0
            && (prefix as u64) < 10u64.pow(known);
        ok.then_some(Zoom {
            digits,
            known,
            prefix: prefix as u64,
        })
    }

    pub fn step(self) -> u32 {
        (self.digits - self.known).min(2)
    }

    pub fn cell_size(self) -> u64 {
        10u64.pow(self.digits - self.known - self.step())
    }
}

async fn zoomed_endings(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    me: &str,
    z: Zoom,
    endings_in: &[i64],
) -> anyhow::Result<Vec<u64>> {
    let mut params = b.params.clone();
    params.push(("param_me", me.to_owned()));
    params.push(("param_ending_threads", number_array(endings_in)));
    params.push(("param_digits", z.digits.to_string()));
    params.push(("param_rest", 10u64.pow(z.digits - z.known).to_string()));
    params.push(("param_size", z.cell_size().to_string()));
    params.push(("param_cells", 10u64.pow(z.step()).to_string()));
    params.push(("param_prefix", z.prefix.to_string()));
    let sql = "SELECT intDiv(m, {size:UInt64}) % {cells:UInt64} AS cell, uniqExact(m) FROM \
         (SELECT DISTINCT toUInt64(v) AS m FROM ending_seen \
          WHERE authorUUID = {me:String} AND threadId IN {ending_threads:Array(UInt16)} AND digits = {digits:UInt8}) \
         WHERE intDiv(m, {rest:UInt64}) = {prefix:UInt64} GROUP BY cell FORMAT TSV"
        .to_owned();
    let mut cells = vec![0; 10usize.pow(z.step())];
    for row in tsv(&run(http, cfg, sql, &params).await?) {
        let num = |i: usize| row.get(i).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
        if let Some(c) = cells.get_mut(num(0) as usize) {
            *c = num(1);
        }
    }
    Ok(cells)
}

async fn detail(State(state): State<AppState>, MaybeUser(user): MaybeUser, body: JsonBody) -> ApiResult<Reply> {
    let Some(cfg) = state.cfg.stats_query.clone() else {
        return Err(ApiError::bare(StatusCode::SERVICE_UNAVAILABLE));
    };
    let me = body
        .str("counter")
        .filter(|u| crate::search::is_uuid(u))
        .ok_or_else(|| ApiError::bad_request("counter is required."))?
        .to_owned();
    let viewer = viewer(&state, user.as_ref()).await?;
    let visible = visible_threads(&state, viewer.as_ref()).await?;
    let threads = searchable_thread_ids(&visible, &strings(body.get("threads")));
    let all_banned = banned(&state).await?;
    let excluded: Vec<String> = all_banned.iter().filter(|u| **u != me).cloned().collect();
    let kind = body.str("kind").unwrap_or_default().to_owned();
    let grain = Grain::parse(body.str("grain"));
    let key = body.str("key").and_then(Grain::parse_key);
    let partner = body
        .str("partner")
        .filter(|u| crate::search::is_uuid(u))
        .map(str::to_owned);
    let zoom = Zoom::parse(
        crate::http::js_number(body.get("digits")),
        crate::http::js_number(body.get("known")),
        crate::http::js_number(body.get("prefix")),
    );
    let double = body.get("double").as_bool() == Some(true);
    let endings_in = ending_threads(&visible, &threads, double);
    let cache_key = format!(
        "detail|{me}|{threads:?}|{kind}|{grain:?}|{key:?}|{partner:?}|{zoom:?}|{double}|{:?}|{:?}|{}",
        body.str("span"),
        body.str("ratio"),
        today()
    );
    if let Some(hit) = cached(&cache_key) {
        return Ok(reply((*hit).clone()));
    }
    let http = &state.http;
    let snap = match kind.as_str() {
        "board" | "bests" | "ranks" | "rolling" | "moments" => {
            boards::usable(http, &cfg, &threads, &all_banned, Some(&me)).await
        }
        _ => None,
    };
    let b = Base {
        snap,
        ..base(&threads, &excluded)
    };
    let failed = |e: anyhow::Error| {
        tracing::warn!("personal detail: {e:#}");
        ApiError::bare(StatusCode::SERVICE_UNAVAILABLE)
    };
    let payload = match kind.as_str() {
        "board" => {
            let grain = grain.ok_or_else(|| ApiError::bad_request("grain is required."))?;
            let key = key.unwrap_or_else(|| grain.current(today()));
            let board = period_board(http, &cfg, &b, grain, key).await.map_err(failed)?;
            let rows = board_view(&board, &me);
            let uuids: Vec<String> = rows.iter().map(|(_, u, _)| u.clone()).collect();
            json!({
                "key": grain.key_text(key),
                "total": board.len(),
                "rows": rows.iter().map(|(r, u, c)| json!({ "rank": r, "uuid": u, "count": c })).collect::<Vec<_>>(),
                "counters": db::find_counters(&state, &uuids).await?,
            })
        }
        "bests" => {
            let span = body.str("span").unwrap_or_default();
            let board = match (best_bucket(span), Rolling::parse(span)) {
                _ if span == "minute" || span == "second" => {
                    moment_board(http, &cfg, &b, span == "second").await.map_err(failed)?
                }
                (Some(bucket), _) => best_of_board(http, &cfg, &b, bucket, Grain::parse(Some(span)))
                    .await
                    .map_err(failed)?,
                (None, Some(rolling)) => rolling_board(http, &cfg, &b, rolling).await.map_err(failed)?,
                (None, None) => return Err(ApiError::bad_request("unknown span.")),
            };
            let counts: Vec<(String, u64)> = board.iter().map(|(u, c, _)| (u.clone(), *c)).collect();
            let rows = board_view(&counts, &me);
            let when: HashMap<&str, &str> = board.iter().map(|(u, _, k)| (u.as_str(), k.as_str())).collect();
            let uuids: Vec<String> = rows.iter().map(|(_, u, _)| u.clone()).collect();
            json!({
                "total": board.len(),
                "rows": rows
                    .iter()
                    .map(|(r, u, c)| json!({ "rank": r, "uuid": u, "count": c, "key": when.get(u.as_str()) }))
                    .collect::<Vec<_>>(),
                "counters": db::find_counters(&state, &uuids).await?,
            })
        }
        "ranks" => {
            let grain = grain.ok_or_else(|| ApiError::bad_request("grain is required."))?;
            let rows = rank_history(http, &cfg, &b, grain, &me).await.map_err(failed)?;
            json!({ "rows": rows.iter().map(|(k, r, c)| json!([k, r, c])).collect::<Vec<_>>() })
        }
        "history" => {
            let milestones: Vec<crate::query::Milestone> = visible
                .iter()
                .filter(|t| threads.contains(&t.id))
                .filter_map(|t| t.milestone)
                .collect();
            let marks = match visible
                .iter()
                .filter(|t| threads.contains(&t.id))
                .collect::<Vec<_>>()
                .as_slice()
            {
                [only] => crate::routes::speed_board::marks(&state, &only.name).await,
                _ => (Vec::new(), Vec::new()),
            };
            let (days, (months, ranks, today_hits), pbs) = tokio::try_join!(
                daily_history(http, &cfg, &b, &me),
                milestone_history(http, &cfg, &b, &me, &milestones),
                pb_history(http, &cfg, &threads, &me, marks),
            )
            .map_err(failed)?;
            let pb = |kind: u8| {
                pbs.iter()
                    .filter(|p| p.0 == kind)
                    .map(|(_, at, ms, start, end)| json!([at, ms, start, end]))
                    .collect::<Vec<_>>()
            };
            json!({
                "days": days,
                "milestones": { "months": months, "ranks": ranks, "today": today_hits },
                "splitPbs": pb(crate::routes::speed_board::SPLIT),
                "getPbs": pb(crate::routes::speed_board::GET),
            })
        }
        "partners" => {
            let ids = ids_for(&state, std::slice::from_ref(&me)).await?;
            let Some(me_id) = ids.first().copied() else {
                return Ok(reply(json!({ "rows": [], "counters": [] })));
            };
            let excluded_ids = ids_for(&state, &excluded).await?;
            let rows = partner_table(http, &cfg, &threads, me_id, &excluded_ids)
                .await
                .map_err(failed)?;
            let uuid_of = uuids_by_id(&state, &rows.iter().map(|r| r.id).collect::<Vec<_>>()).await?;
            let uuids: Vec<String> = rows.iter().filter_map(|r| uuid_of.get(&r.id).cloned()).collect();
            let marks = match visible
                .iter()
                .filter(|t| threads.contains(&t.id))
                .collect::<Vec<_>>()
                .as_slice()
            {
                [only] => crate::routes::speed_board::marks(&state, &only.name).await,
                _ => (Vec::new(), Vec::new()),
            };
            let speed = speed_together(http, &cfg, &threads, &me, &uuids, marks)
                .await
                .map_err(failed)?;
            let time = |kind: u8, u: &str| speed.get(&(kind, u.to_owned())).copied();
            json!({
                "rows": rows
                    .iter()
                    .filter_map(|r| {
                        let u = uuid_of.get(&r.id)?;
                        Some(json!({
                            "uuid": u, "count": r.count, "days": r.days, "last": r.last,
                            "splitMs": time(crate::routes::speed_board::SPLIT, u),
                            "getMs": time(crate::routes::speed_board::GET, u),
                        }))
                    })
                    .collect::<Vec<_>>(),
                "counters": db::find_counters(&state, &uuids).await?,
            })
        }
        "partner" => {
            let partner = partner.ok_or_else(|| ApiError::bad_request("partner is required."))?;
            let ids = ids_for(&state, &[me.clone(), partner.clone()]).await?;
            let (Some(a), Some(p)) = (ids.first().copied(), ids.get(1).copied()) else {
                return Ok(reply(json!({ "rows": [] })));
            };
            let rows = partner_history(http, &cfg, &threads, a, p).await.map_err(failed)?;
            json!({ "rows": rows.iter().map(|(k, n)| json!([k, n])).collect::<Vec<_>>() })
        }
        "rolling" => {
            let rows = my_rolling(http, &cfg, &b, &me).await.map_err(failed)?;
            Value::Object(
                rows.into_iter()
                    .map(|(name, value, key)| (name.to_owned(), json!({ "key": key, "value": value })))
                    .collect(),
            )
        }
        "activity" => {
            let (totals, hours) =
                tokio::try_join!(activity(http, &cfg, &b, &me), hours_of_day(http, &cfg, &b, &me)).map_err(failed)?;
            json!({
                "posts": totals.posts,
                "counts": totals.counts,
                "mistakes": totals.mistakes,
                "days": totals.days,
                "first": totals.first,
                "last": totals.last,
                "hours": hours,
            })
        }
        "pace" => pace_json(http, &cfg, &b, Some(&me)).await.map_err(failed)?,
        "ratio" => {
            let doubles = ending_threads(&visible, &threads, true);
            let which = body.str("ratio").unwrap_or_default();
            let rows = ratio_trend(http, &cfg, &b, &me, which, &doubles)
                .await
                .map_err(failed)?;
            json!({ "rows": rows.iter().map(|(m, p, t)| json!([m, p, t])).collect::<Vec<_>>() })
        }
        "edges" => {
            let [first, last] = edge_counts(http, &cfg, &b, &me, &visible).await.map_err(failed)?;
            json!({ "first": first, "last": last })
        }
        "moments" => {
            let [hour, minute, second] = best_moments(http, &cfg, &b, &me).await.map_err(failed)?;
            json!({ "hour": moment_json(hour), "minute": moment_json(minute), "second": moment_json(second) })
        }
        "tiers" => {
            let tiers = collections(http, &cfg, &me, &endings_in).await.map_err(failed)?;
            json!({ "endings": tiers_json(&tiers) })
        }
        "endings" => {
            let z = zoom.ok_or_else(|| ApiError::bad_request("digits, known and prefix are required."))?;
            let cells = zoomed_endings(http, &cfg, &b, &me, z, &endings_in)
                .await
                .map_err(failed)?;
            json!({ "cells": cells, "cellSize": z.cell_size(), "step": z.step() })
        }
        _ => return Err(ApiError::bad_request("unknown kind.")),
    };
    let payload = Arc::new(payload);
    remember(cache_key, payload.clone());
    Ok(reply((*payload).clone()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }

    #[test]
    fn pace_uses_the_median_recent_day_and_the_best_day_before_today() {
        let today = d("2026-11-22");
        let hours = [
            (d("2026-11-20"), 9, 10),
            (d("2026-11-20"), 20, 5),
            (d("2026-11-21"), 9, 30),
            (d("2026-11-19"), 0, 1),
            (d("2025-01-01"), 12, 500),
            (today, 1, 999),
        ];
        let p = pace(&hours, today);
        assert_eq!(p.usual.len(), 24);
        assert_eq!(p.usual[8], 0);
        assert_eq!(p.usual[9], 10);
        assert_eq!(p.usual[23], 15);
        let (day, best) = p.best.unwrap();
        assert_eq!(day, d("2025-01-01"));
        assert_eq!((best[11], best[12], best[23]), (0, 500, 500));
        assert_eq!(
            pace(&[], today),
            Pace {
                usual: vec![],
                best: None
            }
        );
    }

    #[test]
    fn board_view_keeps_the_top_and_my_neighbours() {
        let board: Vec<(String, u64)> = (0..30).map(|i| (format!("c{i}"), 100 - i)).collect();
        let ranks: Vec<usize> = board_view(&board, "c20").iter().map(|r| r.0).collect();
        assert_eq!(ranks, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 19, 20, 21, 22, 23]);
        assert_eq!(board_view(&board, "c3").len(), BOARD_TOP);
        assert_eq!(board_view(&board, "nobody").len(), BOARD_TOP);
    }

    #[test]
    fn zoom_steps_two_digits_at_a_time() {
        let z = Zoom::parse(6.0, 2.0, 42.0).unwrap();
        assert_eq!((z.step(), z.cell_size()), (2, 100));
        let z = Zoom::parse(5.0, 4.0, 1234.0).unwrap();
        assert_eq!((z.step(), z.cell_size()), (1, 1));
        assert_eq!(Zoom::parse(3.0, 3.0, 1.0), None);
        assert_eq!(Zoom::parse(4.0, 2.0, 100.0), None);
        assert_eq!(Zoom::parse(7.0, 2.0, 1.0), None);
        assert_eq!(Zoom::parse(4.0, 2.0, 1.5), None);
    }

    #[test]
    fn standing_finds_neighbours() {
        let board = vec![("a".to_owned(), 30), ("b".to_owned(), 20), ("c".to_owned(), 10)];
        let s = standing(&board, "b").unwrap();
        assert_eq!((s.rank, s.count, s.total), (2, 20, 3));
        assert_eq!(s.above, Some(("a".to_owned(), 30)));
        assert_eq!(s.below, Some(("c".to_owned(), 10)));
        assert_eq!(standing(&board, "a").unwrap().above, None);
        assert_eq!(standing(&board, "z"), None);
    }

    #[test]
    fn tied_counters_share_a_rank() {
        let board = vec![
            ("a".to_owned(), 30),
            ("b".to_owned(), 20),
            ("c".to_owned(), 20),
            ("d".to_owned(), 10),
        ];
        assert_eq!(standing(&board, "b").unwrap().rank, 2);
        assert_eq!(standing(&board, "c").unwrap().rank, 2);
        assert_eq!(standing(&board, "d").unwrap().rank, 4);
    }

    #[test]
    fn bests_sum_days_into_weeks_months_and_years() {
        let days = vec![
            (d("2026-11-16"), 5),
            (d("2026-11-17"), 7),
            (d("2026-11-30"), 9),
            (d("2026-12-01"), 1),
            (d("2025-06-01"), 8),
        ];
        let [day, week, month, year] = bests(&days);
        assert_eq!(
            day,
            Some(Best {
                key: d("2026-11-30"),
                value: 9
            })
        );
        assert_eq!(
            week,
            Some(Best {
                key: d("2026-11-15"),
                value: 12
            })
        );
        assert_eq!(
            month,
            Some(Best {
                key: d("2026-11-01"),
                value: 21
            })
        );
        assert_eq!(
            year,
            Some(Best {
                key: d("2026-01-01"),
                value: 22
            })
        );
        assert_eq!(bests(&[]), [None, None, None, None]);
    }

    #[test]
    fn missing_threads_are_counting_threads_without_counts() {
        let t = |id: i64| VisibleThread {
            id,
            uuid: format!("u{id}"),
            double: false,
            validation: String::new(),
            reset: false,
            counting: id != 4,
            name: format!("t{id}"),
            title: format!("T{id}"),
            color: String::new(),
            split: None,
            milestone: None,
        };
        let visible = vec![t(1), t(2), t(3), t(4)];
        let ids: Vec<i64> = missing_threads(&visible, &[1, 2, 3, 4], &[2])
            .iter()
            .map(|v| v.id)
            .collect();
        assert_eq!(ids, vec![1, 3]);
    }

    #[test]
    fn year_keys_read_and_print_as_the_year() {
        assert_eq!(Grain::parse_key("2025"), Some(d("2025-01-01")));
        assert_eq!(Grain::parse_key("2025-03-04"), Some(d("2025-03-04")));
        assert_eq!(Grain::Year.key_text(d("2025-01-01")), "2025");
        assert_eq!(Grain::Week.key_text(d("2025-03-03")), "2025-03-03");
    }

    #[test]
    fn tiers_sum_their_cells() {
        let mut cells = vec![0; TIER_CELLS];
        cells[0] = 7;
        cells[99] = 3;
        let json = tiers_json(&[Tier { digits: 3, cells }]);
        assert_eq!(json[0]["have"], 10);
        assert_eq!(json[0]["total"], 1000);
        assert_eq!(json[0]["cells"].as_array().unwrap().len(), TIER_CELLS);
    }

    #[test]
    fn weeks_start_on_sunday_in_new_york() {
        assert_eq!(week_start(d("2026-11-21")), d("2026-11-15"));
        assert_eq!(week_start(d("2026-11-22")), d("2026-11-22"));
        let start = zone_start_us(d("2026-11-16"));
        assert_eq!(start, 1_794_805_200_000_000);
    }
}

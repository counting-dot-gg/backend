use crate::db;
use crate::error::{ApiError, ApiResult};
use crate::http::{JsonBody, Reply, reply};
use crate::query::{self, Dim, Measure, Pattern, Query, Sort};
use crate::routes::thread::{VisibleThread, js_i64, ms_to_us, searchable_thread_ids, strings, viewer, visible_threads};
use crate::search;
use crate::session::MaybeUser;
use crate::state::AppState;
use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use dashmap::DashMap;
use post_codec::Flag;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

const RESULT_TTL: Duration = Duration::from_secs(60);
const BANNED_TTL: Duration = Duration::from_secs(60);
const MAX_CACHED_RESULTS: usize = 2000;

static RESULTS: LazyLock<DashMap<String, (Instant, Arc<Value>)>> = LazyLock::new(DashMap::new);
static BANNED: Mutex<Option<(Instant, Arc<Vec<String>>)>> = Mutex::new(None);

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/stats/query", post(stats_query))
        .route("/stats/accuracy", post(accuracy))
        .route("/stats/days", post(best_days))
        .route("/stats/ratios", post(ratios))
}

fn has_traits(t: &VisibleThread, traits: &Value) -> bool {
    let wants = |key: &str, has: bool| traits.get(key).and_then(Value::as_bool).is_none_or(|want| want == has);
    wants("double", t.double) && wants("reset", t.reset)
}

fn chosen_threads(visible: &[VisibleThread], body: &JsonBody) -> Vec<i64> {
    let skipped = strings(body.get("excludeThreads"));
    let traits = body.get("threadTraits");
    searchable_thread_ids(visible, &strings(body.get("threads")))
        .into_iter()
        .filter(|id| {
            visible
                .iter()
                .find(|t| t.id == *id)
                .is_some_and(|t| !skipped.contains(&t.uuid) && has_traits(t, traits))
        })
        .collect()
}

fn include_banned(body: &JsonBody) -> bool {
    body.get("includeBanned").as_bool() == Some(true)
}

fn anonymous(uuid: &str) -> Value {
    json!({
        "uuid": uuid,
        "name": format!("Banned user {uuid}"),
        "username": "",
        "color": "",
        "discordId": "",
        "avatar": "",
        "roles": ["banned"],
    })
}

async fn named_counters(state: &AppState, uuids: &[String]) -> ApiResult<Vec<Value>> {
    let banned = banned(state).await?;
    let mut counters = db::find_counters(state, uuids).await?;
    for c in &mut counters {
        let uuid = c.get("uuid").and_then(Value::as_str).unwrap_or_default().to_owned();
        if banned.contains(&uuid) {
            *c = anonymous(&uuid);
        }
    }
    Ok(counters)
}

fn bad_request() -> ApiError {
    ApiError::bare(StatusCode::BAD_REQUEST)
}

fn unavailable(e: anyhow::Error) -> ApiError {
    let text = format!("{e:#}");
    tracing::warn!("stats query: {text}");
    if text.contains("MEMORY_LIMIT_EXCEEDED") || text.contains("TIMEOUT_EXCEEDED") {
        ApiError::bare(StatusCode::PAYLOAD_TOO_LARGE)
    } else {
        ApiError::bare(StatusCode::SERVICE_UNAVAILABLE)
    }
}

fn dims(body: &JsonBody) -> Option<Vec<Dim>> {
    strings(body.get("groupBy")).iter().map(|d| Dim::parse(d)).collect()
}

fn bounded(v: &Value, default: u32) -> u32 {
    v.as_u64().map_or(default, |n| n.min(u64::from(u32::MAX)) as u32)
}

fn parse_query(body: &JsonBody, threads: Vec<i64>, authors: Vec<String>, excluded: Vec<String>) -> Option<Query> {
    let dims = dims(body)?;
    Some(Query {
        measure: Measure::parse(body.str("measure")),
        sort: Sort::parse(body.str("sort"), &dims),
        dims,
        threads,
        authors,
        excluded,
        from_us: ms_to_us(body.get("from")),
        to_us: ms_to_us(body.get("to")),
        min: js_i64(body.get("min")),
        max: js_i64(body.get("max")),
        pattern: Pattern::parse(body.str("pattern"), body.str("patternArg")),
        limit: bounded(body.get("limit"), query::DEFAULT_LIMIT),
        series: bounded(body.get("series"), query::DEFAULT_SERIES),
        range: js_i64(body.get("range"))
            .filter(|r| query::RANGE_SIZES.contains(r))
            .unwrap_or(query::DEFAULT_RANGE),
        author_ids: Vec::new(),
        excluded_ids: Vec::new(),
        roll: js_i64(body.get("roll"))
            .filter(|r| query::ROLL_SIZES.contains(r))
            .unwrap_or(query::DEFAULT_ROLL),
        milestones: Vec::new(),
        places: Vec::new(),
    })
}

pub(crate) async fn ids_for(state: &AppState, uuids: &[String]) -> ApiResult<Vec<i64>> {
    if uuids.is_empty() {
        return Ok(Vec::new());
    }
    let marks = vec!["?"; uuids.len()].join(", ");
    let sql = format!("SELECT id FROM counters WHERE uuid IN ({marks})");
    let mut q = sqlx::query_scalar::<_, i64>(&sql);
    for u in uuids {
        q = q.bind(u);
    }
    Ok(q.fetch_all(&state.pool).await?)
}

pub(crate) async fn uuids_by_id(state: &AppState, ids: &[i64]) -> ApiResult<HashMap<i64, String>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let marks = vec!["?"; ids.len()].join(", ");
    let sql = format!("SELECT id, uuid FROM counters WHERE id IN ({marks})");
    let mut q = sqlx::query_as::<_, (i64, String)>(&sql);
    for id in ids {
        q = q.bind(id);
    }
    Ok(q.fetch_all(&state.pool).await?.into_iter().collect())
}

fn person_ids(dim: Dim, key: &str) -> Vec<i64> {
    match dim {
        Dim::Counter | Dim::Partner => key.parse().into_iter().collect(),
        Dim::Pair => key.split('|').filter_map(|k| k.parse().ok()).collect(),
        _ => Vec::new(),
    }
}

fn rename_key(dim: Dim, key: &str, uuids: &HashMap<i64, String>) -> String {
    let named = |k: &str| {
        k.parse()
            .ok()
            .and_then(|id| uuids.get(&id).cloned())
            .unwrap_or_else(|| k.to_owned())
    };
    match dim {
        Dim::Counter | Dim::Partner => named(key),
        Dim::Pair => key.split('|').map(named).collect::<Vec<_>>().join("|"),
        _ => key.to_owned(),
    }
}

async fn name_partner_rows(state: &AppState, q: &Query, rows: &mut [query::Row]) -> ApiResult<()> {
    let mut ids: Vec<i64> = rows
        .iter()
        .flat_map(|r| q.dims.iter().zip(&r.keys).flat_map(|(d, k)| person_ids(*d, k)))
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let uuids = uuids_by_id(state, &ids).await?;
    for r in rows.iter_mut() {
        for (d, k) in q.dims.iter().zip(r.keys.iter_mut()) {
            *k = rename_key(*d, k, &uuids);
        }
    }
    Ok(())
}

pub(crate) async fn banned(state: &AppState) -> ApiResult<Arc<Vec<String>>> {
    if let Some((at, list)) = BANNED.lock().unwrap().as_ref()
        && at.elapsed() < BANNED_TTL
    {
        return Ok(list.clone());
    }
    let rows: Vec<(String,)> = sqlx::query_as("SELECT uuid FROM counters WHERE roles LIKE '%banned%'")
        .fetch_all(&state.pool)
        .await?;
    let list = Arc::new(rows.into_iter().map(|(u,)| u).collect::<Vec<_>>());
    *BANNED.lock().unwrap() = Some((Instant::now(), list.clone()));
    Ok(list)
}

fn cached(key: &str) -> Option<Arc<Value>> {
    let hit = RESULTS.get(key)?;
    (hit.0.elapsed() < RESULT_TTL).then(|| hit.1.clone())
}

fn remember(key: String, value: Arc<Value>) {
    if RESULTS.len() >= MAX_CACHED_RESULTS {
        RESULTS.retain(|_, (at, _)| at.elapsed() < RESULT_TTL);
        if RESULTS.len() >= MAX_CACHED_RESULTS {
            RESULTS.clear();
        }
    }
    RESULTS.insert(key, (Instant::now(), value));
}

fn empty_result(q: &Query) -> Value {
    json!({
        "measure": q.measure.name(),
        "groupBy": q.dims.iter().map(|d| d.name()).collect::<Vec<_>>(),
        "rows": [],
        "counters": [],
        "truncated": false,
    })
}

async fn counters_for(state: &AppState, q: &Query, rows: &[query::Row]) -> ApiResult<Vec<Value>> {
    let mut uuids: Vec<String> = Vec::new();
    for r in rows {
        for (d, k) in q.dims.iter().zip(&r.keys) {
            let found: Vec<&str> = match d {
                Dim::Counter | Dim::Partner => vec![k.as_str()],
                Dim::Pair => k.split('|').collect(),
                _ => Vec::new(),
            };
            for u in found {
                if !uuids.iter().any(|x| x == u) {
                    uuids.push(u.to_owned());
                }
            }
        }
    }
    named_counters(state, &uuids).await
}

async fn stats_query(State(state): State<AppState>, MaybeUser(user): MaybeUser, body: JsonBody) -> ApiResult<Reply> {
    let Some(ch) = state.cfg.stats_query.clone() else {
        return Err(ApiError::bare(StatusCode::SERVICE_UNAVAILABLE));
    };
    let viewer = viewer(&state, user.as_ref()).await?;
    let visible = visible_threads(&state, viewer.as_ref()).await?;
    let threads = chosen_threads(&visible, &body);
    let authors = search::valid_authors(strings(body.get("authors")));
    let excluded = search::valid_authors(strings(body.get("excludeAuthors"))).unwrap_or_default();
    let mut q = parse_query(&body, threads, authors.clone().unwrap_or_default(), excluded).ok_or_else(bad_request)?;
    if q.dims.iter().any(|d| d.lists_people()) && !include_banned(&body) {
        q.excluded.extend(banned(&state).await?.iter().cloned());
        q.excluded.sort_unstable();
        q.excluded.dedup();
    }
    if q.dims.iter().any(|d| d.is_place()) {
        q.places = visible
            .iter()
            .filter(|t| q.threads.contains(&t.id))
            .filter_map(|t| {
                let split = t.split.as_ref()?;
                Some(query::Place {
                    thread: t.id,
                    split: split.size,
                    get: t.milestone.map_or(0, |m| m.get_size),
                    offset: split.offset,
                })
            })
            .collect();
    }
    if matches!(q.pattern, Some(Pattern::Get | Pattern::Assist)) {
        q.milestones = visible
            .iter()
            .filter(|t| q.threads.contains(&t.id))
            .filter_map(|t| t.milestone)
            .collect();
    }
    if q.measure == Measure::Together {
        q.author_ids = ids_for(&state, &q.authors).await?;
        q.excluded_ids = ids_for(&state, &q.excluded).await?;
        if !q.authors.is_empty() && q.author_ids.is_empty() {
            return Ok(reply(empty_result(&q)));
        }
    }
    query::validate(&q).map_err(|_| bad_request())?;
    if q.threads.is_empty() || authors.is_none() {
        return Ok(reply(empty_result(&q)));
    }
    let key = format!("{q:?}");
    if let Some(hit) = cached(&key) {
        return Ok(reply((*hit).clone()));
    }
    let started = Instant::now();
    let main = async {
        if query::axis_index(&q).is_some() {
            tokio::try_join!(
                query::execute(&state.http, &ch, &q),
                query::totals(&state.http, &ch, &q)
            )
        } else {
            let outcome = query::execute(&state.http, &ch, &q).await?;
            let totals = if outcome.truncated {
                query::totals(&state.http, &ch, &q).await?
            } else {
                query::Totals::default()
            };
            Ok((outcome, totals))
        }
    };
    let (main, endings) = tokio::join!(main, query::place_endings(&state.http, &ch, &q));
    let (mut outcome, totals) = main.map_err(unavailable)?;
    let endings: serde_json::Map<String, Value> = endings
        .unwrap_or_else(|e| {
            tracing::warn!("place endings: {e:#}");
            Vec::new()
        })
        .into_iter()
        .map(|(k, v)| (k, json!(v)))
        .collect();
    if q.measure == Measure::Together {
        name_partner_rows(&state, &q, &mut outcome.rows).await?;
    }
    let counters = counters_for(&state, &q, &outcome.rows).await?;
    let mut payload = empty_result(&q);
    payload["rows"] = json!(
        outcome
            .rows
            .iter()
            .map(|r| {
                let mut cells: Vec<Value> = r.keys.iter().map(|k| json!(k)).collect();
                cells.push(json!(r.value));
                Value::Array(cells)
            })
            .collect::<Vec<_>>()
    );
    payload["counters"] = json!(counters);
    payload["truncated"] = json!(outcome.truncated);
    payload["total"] = json!(totals.all);
    payload["axisTotals"] = json!(
        totals
            .by_axis
            .iter()
            .map(|r| json!([r.keys.first(), r.value]))
            .collect::<Vec<_>>()
    );
    if !endings.is_empty() {
        payload["placeEndings"] = Value::Object(endings);
    }
    payload["ms"] = json!(started.elapsed().as_millis() as u64);
    let payload = Arc::new(payload);
    remember(key, payload.clone());
    Ok(reply((*payload).clone()))
}

const ACCURACY_SQL: &str = "SELECT authorUUID, sum(counts), sum(mistakes) FROM {LIVE_HOURS} \
     WHERE threadId IN {threads:Array(UInt16)}{range} \
     GROUP BY authorUUID HAVING sum(counts) > 0 FORMAT TSV";

#[derive(Clone, Copy)]
enum Unit {
    Hour,
    Minute,
    Micros,
}

fn bound(unit: Unit, param: &str) -> String {
    match unit {
        Unit::Hour => format!("toStartOfHour(toDateTime(intDiv({{{param}:UInt64}}, 1000000), 'America/New_York'))"),
        Unit::Minute => format!("intDiv({{{param}:UInt64}}, 60000000)"),
        Unit::Micros => format!("{{{param}:UInt64}}"),
    }
}

struct Span {
    from: Option<u64>,
    to: Option<u64>,
}

impl Span {
    fn read(body: &JsonBody, params: &mut search::Params) -> Self {
        let (from, to) = (ms_to_us(body.get("from")), ms_to_us(body.get("to")));
        if let Some(f) = from {
            params.push(("param_from", f.to_string()));
        }
        if let Some(t) = to {
            params.push(("param_to", t.to_string()));
        }
        Self { from, to }
    }

    fn on(&self, column: &str, unit: Unit) -> String {
        let mut out = String::new();
        if self.from.is_some() {
            out.push_str(&format!(" AND {column} >= {}", bound(unit, "from")));
        }
        if self.to.is_some() {
            out.push_str(&format!(" AND {column} < {}", bound(unit, "to")));
        }
        out
    }
}

async fn accuracy(State(state): State<AppState>, MaybeUser(user): MaybeUser, body: JsonBody) -> ApiResult<Reply> {
    let Some(ch) = state.cfg.stats_query.clone() else {
        return Err(ApiError::bare(StatusCode::SERVICE_UNAVAILABLE));
    };
    let viewer = viewer(&state, user.as_ref()).await?;
    let visible = visible_threads(&state, viewer.as_ref()).await?;
    let threads = chosen_threads(&visible, &body);
    if threads.is_empty() {
        return Ok(reply(json!({ "rows": [], "counters": [] })));
    }
    let mut params: search::Params = vec![("param_threads", search::number_array(&threads))];
    let range = Span::read(&body, &mut params).on("hour", Unit::Hour);
    let sql = ACCURACY_SQL
        .replace("{LIVE_HOURS}", query::LIVE_HOURS)
        .replace("{range}", &range);
    let everyone = include_banned(&body);
    let key = format!("accuracy|{params:?}|{everyone}");
    if let Some(hit) = cached(&key) {
        return Ok(reply((*hit).clone()));
    }
    let body = search::run(&state.http, &ch, sql, &params).await.map_err(unavailable)?;
    let board = stats::stats_engine::accuracy_board(body.lines().filter_map(|l| {
        let mut cols = l.split('\t');
        Some((
            cols.next()?.to_owned(),
            cols.next()?.parse().ok()?,
            cols.next()?.parse().ok()?,
        ))
    }));
    let excluded = if everyone {
        Arc::default()
    } else {
        banned(&state).await?
    };
    let board: Vec<_> = board.into_iter().filter(|e| !excluded.contains(&e.counter)).collect();
    let uuids: Vec<String> = board.iter().map(|e| e.counter.clone()).collect();
    let payload = Arc::new(json!({
        "rows": board,
        "counters": named_counters(&state, &uuids).await?,
    }));
    remember(key, payload.clone());
    Ok(reply((*payload).clone()))
}

const PEOPLE: &str = "threadId IN {threads:Array(UInt16)} AND authorUUID NOT IN {excluded:Array(String)}";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Grain {
    Day,
    Hour,
    Minute,
    Second,
}

impl Grain {
    fn parse(raw: Option<&str>) -> Self {
        match raw {
            Some("hour") => Self::Hour,
            Some("minute") => Self::Minute,
            Some("second") => Self::Second,
            _ => Self::Day,
        }
    }

    fn sql(self, span: &Span) -> String {
        match self {
            Self::Day | Self::Hour => {
                let key = if self == Self::Day { "toDate(hour)" } else { "hour" };
                format!(
                    "SELECT authorUUID, max(c), toString(argMax(k, (c, k))), count() FROM (                     SELECT authorUUID, {key} AS k, sum(counts) AS c FROM {} WHERE {PEOPLE}{}                     GROUP BY authorUUID, k HAVING c > 0) GROUP BY authorUUID ORDER BY max(c) DESC, authorUUID FORMAT TSV",
                    query::LIVE_HOURS,
                    span.on("hour", Unit::Hour),
                )
            }
            Self::Minute => best_minute_sql(span),
            Self::Second => moment_sql("bestSecond", "bestSecondAt", 1, span),
        }
    }
}

fn eastern_today() -> String {
    chrono::Utc::now()
        .with_timezone(&chrono_tz::America::New_York)
        .date_naive()
        .to_string()
}

const TODAY_HOURS: &str = "hour >= toDateTime({cut:Date}, 'America/New_York')";

impl Grain {
    fn snapshot_sql(self) -> String {
        let today = format!(
            "SELECT authorUUID AS a, {key} AS k, sum(counts) AS c FROM {} WHERE {PEOPLE} AND {TODAY_HOURS} \
             GROUP BY a, k HAVING c > 0",
            query::LIVE_HOURS,
            key = if self == Self::Hour { "hour" } else { "toDate(hour)" },
        );
        let stored = if self == Self::Hour {
            "SELECT authorUUID AS a, toDateTime(at, 'America/New_York') AS k, best AS c, hours AS n FROM hour_best \
             WHERE threads = {key:String} AND authorUUID NOT IN {excluded:Array(String)}"
        } else {
            "SELECT authorUUID AS a, period AS k, c, 1 AS n FROM period_count WHERE threads = {key:String} AND grain = 1 \
             AND period < {cut:Date} AND authorUUID NOT IN {excluded:Array(String)}"
        };
        format!(
            "SELECT a, max(c), toString(argMax(k, (c, k))), sum(n) FROM ({stored} UNION ALL SELECT a, k, c, 1 AS n FROM ({today})) \
             GROUP BY a ORDER BY max(c) DESC, a FORMAT TSV"
        )
    }
}

pub(crate) fn all_time_moment_sql(seconds: bool) -> String {
    let whole = Span { from: None, to: None };
    if seconds {
        moment_sql("bestSecond", "bestSecondAt", 1, &whole)
    } else {
        best_minute_sql(&whole)
    }
}

const MINUTE_BITS: u64 = 1 << 32;
const AUTHOR_HASH: &str = "toUInt64(cityHash64(authorUUID) % 4294967291)";

fn best_minute_sql(span: &Span) -> String {
    format!(
        "SELECT u.a, b.best, toString(toDateTime(b.at * 60, 'America/New_York')), 0 FROM (         SELECT intDiv(k, {MINUTE_BITS}) AS h, max(c) AS best, argMax(k % {MINUTE_BITS}, (c, k)) AS at FROM (         SELECT bitOr(bitShiftLeft({AUTHOR_HASH}, 32), toUInt64(minute)) AS k, sum(counts) AS c FROM count_minute FINAL          WHERE {PEOPLE} AND counts > 0{minutes} GROUP BY k) GROUP BY h) AS b          INNER JOIN (SELECT DISTINCT {AUTHOR_HASH} AS h, authorUUID AS a FROM count_minute WHERE {PEOPLE}) AS u USING h          ORDER BY b.best DESC, u.a FORMAT TSV",
        minutes = span.on("minute", Unit::Minute),
    )
}

fn moment_sql(best: &str, at: &str, secs: u64, span: &Span) -> String {
    let posts = format!(
        "bitAnd(flags, {deleted}) = 0 AND {valid} AND {PEOPLE}",
        deleted = Flag::Deleted.bit(),
        valid = post_codec::milestone::valid_count(),
    );
    format!(
        "SELECT a, max(c), toString(toDateTime(argMax(t, (c, t)), 'America/New_York')), 0 FROM (         SELECT authorUUID AS a, {best} AS c, {at} AS t FROM milestone_hour FINAL         WHERE hour < {cut} AND {best} > 0 AND {PEOPLE}{hours}         UNION ALL SELECT authorUUID AS a, toUInt32(count()) AS c, toUInt32(intDiv(tsUs, {us}) * {secs}) AS t FROM post         WHERE {posts} AND tsUs >= toUInt64(toUnixTimestamp({cut})) * 1000000{micros} GROUP BY a, t)         GROUP BY a ORDER BY max(c) DESC, a FORMAT TSV",
        us = secs * 1_000_000,
        cut = query::MILESTONE_CUTOFF,
        hours = span.on("hour", Unit::Hour),
        micros = span.on("tsUs", Unit::Micros),
    )
}

struct Board {
    threads: Vec<i64>,
    visible: Vec<VisibleThread>,
    params: search::Params,
    span: Span,
}

async fn board(
    state: &AppState,
    user: Option<&crate::session::SessionUser>,
    body: &JsonBody,
) -> ApiResult<Option<Board>> {
    let viewer = viewer(state, user).await?;
    let visible = visible_threads(state, viewer.as_ref()).await?;
    let threads = chosen_threads(&visible, body);
    if threads.is_empty() {
        return Ok(None);
    }
    let excluded = if include_banned(body) {
        Arc::default()
    } else {
        banned(state).await?
    };
    let mut params: search::Params = vec![
        ("param_threads", search::number_array(&threads)),
        ("param_excluded", search::string_array(&excluded)),
    ];
    let span = Span::read(body, &mut params);
    Ok(Some(Board {
        threads,
        visible,
        params,
        span,
    }))
}

async fn best_days(State(state): State<AppState>, MaybeUser(user): MaybeUser, body: JsonBody) -> ApiResult<Reply> {
    let Some(ch) = state.cfg.stats_query.clone() else {
        return Err(ApiError::bare(StatusCode::SERVICE_UNAVAILABLE));
    };
    let Some(mut b) = board(&state, user.as_ref(), &body).await? else {
        return Ok(reply(json!({ "rows": [], "counters": [] })));
    };
    let grain = Grain::parse(body.str("grain"));
    let whole = b.span.from.is_none() && b.span.to.is_none() && !include_banned(&body);
    let snap = match grain {
        Grain::Day | Grain::Hour if whole => {
            let banned = banned(&state).await?;
            crate::routes::personal_stats::boards::usable(&state.http, &ch, &b.threads, &banned, None).await
        }
        _ => None,
    };
    let sql = match snap {
        Some(key) => {
            b.params.push(("param_key", key));
            b.params.push(("param_cut", eastern_today()));
            grain.snapshot_sql()
        }
        None => grain.sql(&b.span),
    };
    let key = format!("days|{sql}|{:?}", b.params);
    if let Some(hit) = cached(&key) {
        return Ok(reply((*hit).clone()));
    }
    let text = search::run(&state.http, &ch, sql, &b.params)
        .await
        .map_err(unavailable)?;
    let rows: Vec<Value> = text
        .lines()
        .filter_map(|l| {
            let mut cols = l.split('\t');
            let uuid = cols.next()?.to_owned();
            let count: i64 = cols.next()?.parse().ok()?;
            let at = cols.next()?.to_owned();
            let spans: i64 = cols.next()?.parse().ok()?;
            Some(json!({ "uuid": uuid, "count": count, "bestDay": at, "daysCount": spans }))
        })
        .collect();
    let uuids: Vec<String> = rows
        .iter()
        .filter_map(|r| r["uuid"].as_str().map(str::to_owned))
        .collect();
    let payload = Arc::new(json!({ "rows": rows, "counters": named_counters(&state, &uuids).await? }));
    remember(key, payload.clone());
    Ok(reply((*payload).clone()))
}

fn double_ratio_sql(span: &Span) -> String {
    format!(
        "SELECT authorUUID, sumIf(counts, threadId IN {{doubles:Array(UInt16)}}), sum(counts) FROM {}         WHERE {PEOPLE}{} GROUP BY authorUUID HAVING sum(counts) > 0 FORMAT TSV",
        query::LIVE_HOURS,
        span.on("hour", Unit::Hour),
    )
}

fn odd_ratio_sql(span: &Span) -> String {
    let shown = post_codec::milestone::displayed_number();
    let valid = post_codec::milestone::valid_count();
    format!(
        "SELECT a, sum(o), sum(o) + sum(e) FROM (         SELECT authorUUID AS a, odds AS o, evens AS e FROM milestone_hour FINAL WHERE hour < {cut} AND {PEOPLE}{hours}         UNION ALL SELECT authorUUID AS a, toUInt32(countIf({valid} AND {shown} % 2 = 1)) AS o,         toUInt32(countIf({valid} AND {shown} % 2 != 1)) AS e FROM post WHERE bitAnd(flags, {deleted}) = 0 AND {PEOPLE}         AND tsUs >= toUInt64(toUnixTimestamp({cut})) * 1000000{micros} GROUP BY a)         GROUP BY a HAVING sum(o) + sum(e) > 0 FORMAT TSV",
        cut = query::MILESTONE_CUTOFF,
        hours = span.on("hour", Unit::Hour),
        micros = span.on("tsUs", Unit::Micros),
        deleted = Flag::Deleted.bit(),
    )
}

async fn ratios(State(state): State<AppState>, MaybeUser(user): MaybeUser, body: JsonBody) -> ApiResult<Reply> {
    let Some(ch) = state.cfg.stats_query.clone() else {
        return Err(ApiError::bare(StatusCode::SERVICE_UNAVAILABLE));
    };
    let Some(mut b) = board(&state, user.as_ref(), &body).await? else {
        return Ok(reply(json!({ "rows": [], "counters": [] })));
    };
    let sql = if body.str("kind") == Some("odd") {
        odd_ratio_sql(&b.span)
    } else {
        let doubles: Vec<i64> = b
            .visible
            .iter()
            .filter(|t| t.double && b.threads.contains(&t.id))
            .map(|t| t.id)
            .collect();
        b.params.push(("param_doubles", search::number_array(&doubles)));
        double_ratio_sql(&b.span)
    };
    let key = format!("ratios|{sql}|{:?}", b.params);
    if let Some(hit) = cached(&key) {
        return Ok(reply((*hit).clone()));
    }
    let text = search::run(&state.http, &ch, sql, &b.params)
        .await
        .map_err(unavailable)?;
    let rows: Vec<Value> = text
        .lines()
        .filter_map(|l| {
            let mut cols = l.split('\t');
            let uuid = cols.next()?.to_owned();
            let part: i64 = cols.next()?.parse().ok()?;
            let total: i64 = cols.next()?.parse().ok()?;
            Some(json!({ "uuid": uuid, "part": part, "total": total }))
        })
        .collect();
    let uuids: Vec<String> = rows
        .iter()
        .filter_map(|r| r["uuid"].as_str().map(str::to_owned))
        .collect();
    let payload = Arc::new(json!({ "rows": rows, "counters": named_counters(&state, &uuids).await? }));
    remember(key, payload.clone());
    Ok(reply((*payload).clone()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn thread(id: i64, double: bool, reset: bool) -> VisibleThread {
        VisibleThread {
            id,
            uuid: format!("u{id}"),
            double,
            validation: String::new(),
            reset,
            counting: true,
            name: format!("t{id}"),
            title: format!("T{id}"),
            color: String::new(),
            split: None,
            milestone: None,
        }
    }

    #[test]
    fn thread_traits_narrow_the_chosen_threads() {
        let visible = vec![thread(1, true, false), thread(2, false, true), thread(3, false, false)];
        let pick = |body: Value| chosen_threads(&visible, &JsonBody(body));
        assert_eq!(pick(json!({})), vec![1, 2, 3]);
        assert_eq!(pick(json!({ "threadTraits": { "double": true } })), vec![1]);
        assert_eq!(pick(json!({ "threadTraits": { "double": false } })), vec![2, 3]);
        assert_eq!(
            pick(json!({ "threadTraits": { "double": false, "reset": false } })),
            vec![3]
        );
        assert_eq!(
            pick(json!({ "threadTraits": { "reset": true }, "excludeThreads": ["u2"] })),
            Vec::<i64>::new()
        );
    }
}

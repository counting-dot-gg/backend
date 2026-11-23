use crate::db;
use crate::error::{ApiError, ApiResult};
use crate::http::{JsonBody, Reply, reply};
use crate::query::{self, Dim, Measure, Pattern, Query, Sort};
use crate::routes::thread::{js_i64, ms_to_us, searchable_thread_ids, strings, viewer, visible_threads};
use crate::search;
use crate::session::MaybeUser;
use crate::state::AppState;
use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use dashmap::DashMap;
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
    Router::new().route("/stats/query", post(stats_query))
}

fn bad_request() -> ApiError {
    ApiError::bare(StatusCode::BAD_REQUEST)
}

fn unavailable(e: anyhow::Error) -> ApiError {
    tracing::warn!("stats query: {e:#}");
    ApiError::bare(StatusCode::SERVICE_UNAVAILABLE)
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
    db::find_counters(state, &uuids).await
}

async fn stats_query(State(state): State<AppState>, MaybeUser(user): MaybeUser, body: JsonBody) -> ApiResult<Reply> {
    let Some(ch) = state.cfg.stats_query.clone() else {
        return Err(ApiError::bare(StatusCode::SERVICE_UNAVAILABLE));
    };
    let viewer = viewer(&state, user.as_ref()).await?;
    let visible = visible_threads(&state, viewer.as_ref()).await?;
    let threads = searchable_thread_ids(&visible, &strings(body.get("threads")));
    let authors = search::valid_authors(strings(body.get("authors")));
    let mut excluded = search::valid_authors(strings(body.get("excludeAuthors"))).unwrap_or_default();
    excluded.extend(banned(&state).await?.iter().cloned());
    excluded.sort_unstable();
    excluded.dedup();
    let mut q = parse_query(&body, threads, authors.clone().unwrap_or_default(), excluded).ok_or_else(bad_request)?;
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
    let mut outcome = query::execute(&state.http, &ch, &q).await.map_err(unavailable)?;
    if q.measure == Measure::Together {
        name_partner_rows(&state, &q, &mut outcome.rows).await?;
    }
    let totals = if outcome.truncated || query::axis_index(&q).is_some() {
        query::totals(&state.http, &ch, &q).await.map_err(unavailable)?
    } else {
        query::Totals::default()
    };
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
    payload["ms"] = json!(started.elapsed().as_millis() as u64);
    let payload = Arc::new(payload);
    remember(key, payload.clone());
    Ok(reply((*payload).clone()))
}

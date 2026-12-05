use crate::error::{ApiError, ApiResult};
use crate::http::{JsonBody, Reply, reply};
use crate::routes::thread::{ms_to_us, speed_reply, viewer, visible_threads};
use crate::search::{self, Params, string_array};
use crate::session::MaybeUser;
use crate::speed_tail::{self, AFTER, Source, by_time};
use crate::state::AppState;
use crate::statsread::store;
use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use serde_json::{Value, json};
use std::collections::HashMap;

pub(crate) const GET: u8 = 1;
pub(crate) const SPLIT: u8 = 2;
const SPLITS_KEPT_PER_COUNTER: usize = 100;

pub fn routes() -> Router<AppState> {
    Router::new().route("/stats/speed", post(speed))
}

pub(crate) const EFFECTIVE_FAKE: &str = "transform(concat(toString(startNumber), ':', toString(endNumber)), \
     {mkeys:Array(String)}, {mvals:Array(UInt8)}, fake)";

fn records_sql(kind: u8, range: &str) -> String {
    let base = format!("threadId = {{thread:UInt16}} AND kind = {kind}{range}{AFTER}");
    let kept = if kind == SPLIT {
        format!(
            " AND endId IN (SELECT endId FROM (SELECT endId, row_number() OVER (PARTITION BY q, {EFFECTIVE_FAKE} \
             ORDER BY timeUs, endId) AS r FROM speed_record FINAL ARRAY JOIN qualified AS q WHERE {base}) \
             WHERE r <= {SPLITS_KEPT_PER_COUNTER})"
        )
    } else {
        String::new()
    };
    format!(
        "SELECT endId, startUuid, endUuid, toFloat64(timeUs) / 1000 AS time, startCount, endCount, \
         toFloat64(startNumber) AS startNumber, toFloat64(endNumber) AS endNumber, \
         arraySort(qualified) AS qualified, \
         {EFFECTIVE_FAKE} AS isFake FROM speed_record FINAL WHERE {base}{kept} ORDER BY timeUs, endId \
         FORMAT JSONEachRow"
    )
}

fn best_sql(kind: u8, range: &str, fake: Option<bool>, solo: bool, selected: bool) -> Option<String> {
    let fake_cond = match (kind, fake) {
        (GET, Some(true)) => return None,
        (SPLIT, Some(f)) => format!(" AND {EFFECTIVE_FAKE} = {}", u8::from(f)),
        _ => String::new(),
    };
    let solo_cond = if solo { " AND length(qualified) = 1" } else { "" };
    let selected_cond = if selected {
        " AND hasAny(qualified, {selected:Array(String)})"
    } else {
        ""
    };
    Some(format!(
        "SELECT endId, startUuid, endUuid, toFloat64(timeUs) / 1000 AS time, startCount, endCount,          toFloat64(startNumber) AS startNumber, toFloat64(endNumber) AS endNumber,          arraySort(qualified) AS qualified, {EFFECTIVE_FAKE} AS isFake FROM speed_record FINAL          WHERE threadId = {{thread:UInt16}} AND kind = {kind}{range}{AFTER}{fake_cond}{solo_cond}{selected_cond}          AND (length(qualified) = 0 OR arrayExists(q -> NOT has({{banned:Array(String)}}, q), qualified))          ORDER BY timeUs, endId LIMIT 1 FORMAT JSONEachRow"
    ))
}

fn in_time_order(mut rows: Vec<Value>) -> Vec<Value> {
    rows.sort_by(by_time);
    rows
}

fn fastest(rows: Vec<Value>) -> Vec<Value> {
    rows.into_iter().min_by(by_time).into_iter().collect()
}

fn kept_splits(rows: Vec<Value>) -> Vec<Value> {
    let mut seen: HashMap<(String, u64), usize> = HashMap::new();
    in_time_order(rows)
        .into_iter()
        .filter(|r| {
            let fake = r["isFake"].as_u64().unwrap_or(0);
            let mut keep = false;
            for q in r["qualified"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                let n = seen.entry((q.to_owned(), fake)).or_default();
                *n += 1;
                keep |= *n <= SPLITS_KEPT_PER_COUNTER;
            }
            keep
        })
        .collect()
}

fn range_sql(from_us: Option<u64>, to_us: Option<u64>, params: &mut Params) -> String {
    let mut out = String::new();
    if let Some(f) = from_us {
        out.push_str(" AND endMs >= {from:Int64}");
        params.push(("param_from", (f / 1000).to_string()));
    }
    if let Some(t) = to_us {
        out.push_str(" AND endMs < {to:Int64}");
        params.push(("param_to", (t / 1000).to_string()));
    }
    out
}

fn record_json(row: &Value, kind: u8) -> Value {
    let mut o = json!({
        "start": row["startUuid"], "end": row["endUuid"], "time": row["time"],
        "startCount": row["startCount"], "endCount": row["endCount"],
        "startCountNumber": row["startNumber"], "endCountNumber": row["endNumber"],
        "qualifiedCounters": row["qualified"],
    });
    if kind == SPLIT {
        o["isFake"] = json!(row["isFake"].as_u64() == Some(1));
    }
    o
}

fn by_anyone_allowed(record: &Value, banned: &[String]) -> bool {
    let counters = record["qualifiedCounters"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    counters.is_empty()
        || counters
            .iter()
            .any(|u| u.as_str().is_some_and(|u| !banned.iter().any(|b| b == u)))
}

fn wanted_fake(body: &JsonBody) -> Option<bool> {
    if body.get("fakeOnly").as_bool() == Some(true) {
        Some(true)
    } else if body.get("realOnly").as_bool() == Some(true) {
        Some(false)
    } else {
        None
    }
}

pub(crate) async fn marks(state: &AppState, thread: &str) -> (Vec<String>, Vec<i64>) {
    store::hgetall(state, &format!("stats:split_fake:{thread}"))
        .await
        .into_iter()
        .map(|(k, v)| (k, i64::from(v == "1")))
        .unzip()
}

async fn speed(State(state): State<AppState>, MaybeUser(user): MaybeUser, body: JsonBody) -> ApiResult<Reply> {
    let Some(ch) = state.cfg.stats_query.clone() else {
        return Err(ApiError::bare(StatusCode::SERVICE_UNAVAILABLE));
    };
    let kind = match body.str("type") {
        Some("speed") => GET,
        Some("splitSpeed") => SPLIT,
        _ => return Err(ApiError::bare(StatusCode::BAD_REQUEST)),
    };
    let viewer = viewer(&state, user.as_ref()).await?;
    let name = body.str("thread").unwrap_or_default().to_owned();
    let Some(thread) = visible_threads(&state, viewer.as_ref())
        .await?
        .into_iter()
        .find(|t| t.name == name || t.uuid == name)
    else {
        return Err(ApiError::bare(StatusCode::NOT_FOUND));
    };
    let (keys, vals) = marks(&state, &thread.name).await;
    let mut params: Params = vec![
        ("param_thread", thread.id.to_string()),
        ("param_mkeys", string_array(&keys)),
        ("param_mvals", search::number_array(&vals)),
    ];
    let range = range_sql(ms_to_us(body.get("from")), ms_to_us(body.get("to")), &mut params);
    if body.get("best").as_bool() == Some(true) {
        let selected: Vec<String> = body
            .get("selectedUserUUIDs")
            .as_array()
            .map(|a| a.iter().filter_map(|u| u.as_str().map(str::to_owned)).collect())
            .unwrap_or_default();
        let solo = body.get("solo").as_bool() == Some(true);
        let Some(sql) = best_sql(kind, &range, wanted_fake(&body), solo, !selected.is_empty()) else {
            return Ok(reply(json!({ "records": [] })));
        };
        let banned = crate::routes::stats_query::banned(&state).await?;
        params.push((
            "param_banned",
            string_array(&banned.iter().cloned().collect::<Vec<_>>()),
        ));
        params.push(("param_selected", string_array(&selected)));
        let src = Source {
            thread: thread.id,
            kind,
            sql,
            params: &params,
        };
        let rows = speed_tail::rows(&state.http, &ch, src, fastest).await.map_err(|e| {
            tracing::warn!("best speed record: {e:#}");
            ApiError::bare(StatusCode::SERVICE_UNAVAILABLE)
        })?;
        let records: Vec<Value> = rows.iter().map(|r| record_json(r, kind)).collect();
        return Ok(reply(json!({ "records": records })));
    }
    let src = Source {
        thread: thread.id,
        kind,
        sql: records_sql(kind, &range),
        params: &params,
    };
    let keep = |rows| {
        if kind == SPLIT {
            kept_splits(rows)
        } else {
            in_time_order(rows)
        }
    };
    let rows = speed_tail::rows(&state.http, &ch, src, keep).await.map_err(|e| {
        tracing::warn!("speed records: {e:#}");
        ApiError::bare(StatusCode::SERVICE_UNAVAILABLE)
    })?;
    let banned = crate::routes::stats_query::banned(&state).await?;
    let records: Vec<Value> = rows
        .iter()
        .map(|r| record_json(r, kind))
        .filter(|r| wanted_fake(&body).is_none_or(|fake| (r["isFake"] == json!(true)) == fake))
        .filter(|r| by_anyone_allowed(r, &banned))
        .collect();
    let sort = body
        .str("sortOrder")
        .filter(|s| matches!(*s, "slowest" | "newest" | "oldest"))
        .unwrap_or("fastest");
    let kind_name = if kind == GET { "speed" } else { "splitSpeed" };
    speed_reply(&state, &thread.name, kind_name, sort, &body, records).await
}

pub(crate) async fn split_qualified(
    state: &AppState,
    thread: &str,
    start: i64,
    end: i64,
) -> ApiResult<Option<Vec<String>>> {
    let Some(ch) = state.cfg.stats_query.clone() else {
        return Err(ApiError::bare(StatusCode::SERVICE_UNAVAILABLE));
    };
    let Some(id) = visible_threads(state, None)
        .await?
        .into_iter()
        .find(|t| t.name == thread)
        .map(|t| t.id)
    else {
        return Ok(None);
    };
    let params: Params = vec![
        ("param_thread", id.to_string()),
        ("param_start", start.to_string()),
        ("param_end", end.to_string()),
    ];
    let sql = format!(
        "SELECT qualified FROM speed_record FINAL WHERE threadId = {{thread:UInt16}} AND kind = {SPLIT}          AND startNumber = {{start:Int64}} AND endNumber = {{end:Int64}} LIMIT 1 FORMAT JSONEachRow"
    );
    let text = search::run(&state.http, &ch, sql, &params)
        .await
        .map_err(|_| ApiError::bare(StatusCode::SERVICE_UNAVAILABLE))?;
    Ok(text
        .lines()
        .find_map(|l| serde_json::from_str::<Value>(l).ok())
        .map(|row| crate::routes::thread::strings(&row["qualified"])))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fake_filter_reads_fake_only_before_real_only() {
        let body = |v: Value| JsonBody(v);
        assert_eq!(
            wanted_fake(&body(json!({ "fakeOnly": true, "realOnly": true }))),
            Some(true)
        );
        assert_eq!(wanted_fake(&body(json!({ "realOnly": true }))), Some(false));
        assert_eq!(wanted_fake(&body(json!({}))), None);
    }

    #[test]
    fn splits_by_banned_counters_alone_are_dropped() {
        let banned = vec!["b".to_owned()];
        let with = |q: Value| json!({ "qualifiedCounters": q });
        assert!(!by_anyone_allowed(&with(json!(["b"])), &banned));
        assert!(by_anyone_allowed(&with(json!(["b", "a"])), &banned));
        assert!(by_anyone_allowed(&with(json!(["a"])), &banned));
        assert!(by_anyone_allowed(&with(json!([])), &banned));
    }

    #[test]
    fn splits_keep_each_counters_hundred_best_and_gets_keep_all() {
        let splits = records_sql(SPLIT, "");
        assert!(splits.contains("ARRAY JOIN qualified AS q") && splits.contains("WHERE r <= 100"));
        assert!(splits.contains(&format!("PARTITION BY q, {EFFECTIVE_FAKE}")));
        let gets = records_sql(GET, " AND endMs >= {from:Int64}");
        assert!(!gets.contains("ARRAY JOIN") && gets.contains("kind = 1 AND endMs >= {from:Int64}"));
    }
}

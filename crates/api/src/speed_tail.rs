use crate::config::PostSearch;
use crate::search::{self, Params};
use dashmap::DashMap;
use serde_json::Value;
use std::cmp::Ordering;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

const TTL: Duration = Duration::from_secs(600);
const MAX_KEPT: usize = 300;
const MAX_ROWS: usize = 20_000;

struct Snapshot {
    rows: Vec<Value>,
    upto: u64,
    at: Instant,
}

static SNAPSHOTS: LazyLock<DashMap<String, Snapshot>> = LazyLock::new(DashMap::new);

pub(crate) const AFTER: &str = " AND endId > {after:UInt64} AND endId <= {upto:UInt64}";

pub(crate) fn by_time(a: &Value, b: &Value) -> Ordering {
    let time = |r: &Value| r["time"].as_f64().unwrap_or(f64::MAX);
    let end = |r: &Value| {
        r["endId"]
            .as_u64()
            .or_else(|| r["endId"].as_str()?.parse().ok())
            .unwrap_or(u64::MAX)
    };
    time(a).total_cmp(&time(b)).then(end(a).cmp(&end(b)))
}

async fn newest_end(http: &reqwest::Client, ch: &PostSearch, thread: i64, kind: u8, after: u64) -> anyhow::Result<u64> {
    let sql = format!(
        "SELECT max(endId) FROM speed_record WHERE threadId = {{thread:UInt16}} AND kind = {kind} \
         AND endId > {{after:UInt64}} FORMAT TSV"
    );
    let params: Params = vec![("param_thread", thread.to_string()), ("param_after", after.to_string())];
    let body = search::run(http, ch, sql, &params).await?;
    Ok(body.trim().parse::<u64>().unwrap_or(0).max(after))
}

fn remember(key: String, snapshot: Snapshot) {
    if SNAPSHOTS.len() >= MAX_KEPT {
        SNAPSHOTS.retain(|_, s| s.at.elapsed() < TTL);
        if SNAPSHOTS.len() >= MAX_KEPT {
            SNAPSHOTS.clear();
        }
    }
    SNAPSHOTS.insert(key, snapshot);
}

pub(crate) struct Source<'a> {
    pub thread: i64,
    pub kind: u8,
    pub sql: String,
    pub params: &'a Params,
}

pub(crate) async fn rows(
    http: &reqwest::Client,
    ch: &PostSearch,
    src: Source<'_>,
    keep: impl Fn(Vec<Value>) -> Vec<Value>,
) -> anyhow::Result<Vec<Value>> {
    let key = format!("{}|{}|{:?}", src.thread, src.sql, src.params);
    let (known, after) = match SNAPSHOTS.get(&key) {
        Some(s) if s.at.elapsed() < TTL => (Some(s.rows.clone()), s.upto),
        _ => (None, 0),
    };
    let upto = newest_end(http, ch, src.thread, src.kind, after).await?;
    let fresh = if upto > after || known.is_none() {
        let mut params = src.params.clone();
        params.push(("param_after", after.to_string()));
        params.push(("param_upto", upto.to_string()));
        let body = search::run(http, ch, src.sql.clone(), &params).await?;
        body.lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .collect()
    } else {
        Vec::new()
    };
    let merged = match known {
        Some(rows) if fresh.is_empty() => rows,
        Some(mut rows) => {
            rows.extend(fresh);
            keep(rows)
        }
        None => keep(fresh),
    };
    if merged.len() > MAX_ROWS {
        return Ok(merged);
    }
    let at = SNAPSHOTS
        .get(&key)
        .filter(|s| s.at.elapsed() < TTL)
        .map_or_else(Instant::now, |s| s.at);
    remember(
        key,
        Snapshot {
            rows: merged.clone(),
            upto,
            at,
        },
    );
    Ok(merged)
}

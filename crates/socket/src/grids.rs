use crate::clickhouse::{Client, num, text, tsv_rows};
use anyhow::Result;
use sqlx::Row;
use sqlx::mysql::MySqlPool;
use std::time::Duration;

pub const DIGITS: [u8; 5] = [2, 3, 4, 5, 6];

pub const ENDING_GRID_TABLE: &str = "CREATE TABLE IF NOT EXISTS ending_grid (authorUUID LowCardinality(String), \
     threads String, digits UInt8, cell UInt8, n UInt32, upto Date, ver UInt64) \
     ENGINE = ReplacingMergeTree(ver) ORDER BY (authorUUID, threads, digits, cell)";

const BATCH_ROWS: u64 = 3_000_000;
const RECENT_DAYS: u32 = 7;
const NIGHTLY_HOUR: u32 = 4;
const NIGHTLY_MINUTE: u32 = 30;

pub struct ThreadScope {
    pub id: u16,
    pub double: bool,
    pub visible_to: Vec<String>,
}

pub(crate) async fn thread_scopes(pool: &MySqlPool) -> Result<Vec<ThreadScope>> {
    let rows = sqlx::query("SELECT id, allowDoublePosts, CAST(visibleTo AS CHAR) AS visibleTo FROM thread")
        .fetch_all(pool)
        .await?;
    Ok(rows
        .iter()
        .filter_map(|r| {
            let id: i32 = r.try_get("id").ok()?;
            let double: i8 = r.try_get("allowDoublePosts").ok()?;
            let visible: String = r.try_get("visibleTo").ok()?;
            Some(ThreadScope {
                id: u16::try_from(id).ok()?,
                double: double != 0,
                visible_to: serde_json::from_str(&visible).unwrap_or_default(),
            })
        })
        .collect())
}

pub(crate) fn sees(t: &ThreadScope, roles: &[&str]) -> bool {
    roles.is_empty() || t.visible_to.iter().any(|v| roles.contains(&v.as_str()))
}

pub fn scope_lists(threads: &[ThreadScope]) -> Vec<Vec<u16>> {
    let scopes: [&[&str]; 3] = [&["all"], &["all", "counter"], &[]];
    let mut out: Vec<Vec<u16>> = Vec::new();
    for roles in scopes {
        for double in [false, true] {
            let mut ids: Vec<u16> = threads
                .iter()
                .filter(|t| t.double == double && sees(t, roles))
                .map(|t| t.id)
                .collect();
            ids.sort_unstable();
            if !ids.is_empty() && !out.contains(&ids) {
                out.push(ids);
            }
        }
    }
    out
}

pub fn list_key(ids: &[u16]) -> String {
    ids.iter().map(u16::to_string).collect::<Vec<_>>().join(",")
}

pub(crate) fn eastern_today() -> chrono::NaiveDate {
    chrono::Utc::now()
        .with_timezone(&chrono_tz::America::New_York)
        .date_naive()
}

async fn counters_to_build(c: &Client, all: bool, cut: chrono::NaiveDate) -> Result<Vec<(String, u64)>> {
    let since = cut - chrono::Duration::days(i64::from(RECENT_DAYS));
    let filter = if all {
        String::new()
    } else {
        format!(" WHERE authorUUID IN (SELECT DISTINCT authorUUID FROM ending_seen WHERE firstDay >= '{since}')")
    };
    let body = c
        .exec(
            &format!(
                "SELECT authorUUID, count() FROM ending_seen{filter} GROUP BY authorUUID ORDER BY authorUUID FORMAT TSV"
            ),
            &[],
        )
        .await?;
    Ok(tsv_rows(&body)
        .filter_map(|cols| Some((text(&cols, 0)?, num::<u64>(&cols, 1))))
        .collect())
}

fn batches(counters: Vec<(String, u64)>) -> Vec<Vec<String>> {
    let mut out: Vec<Vec<String>> = Vec::new();
    let mut rows = 0;
    for (uuid, n) in counters {
        if out.is_empty() || rows + n > BATCH_ROWS {
            out.push(Vec::new());
            rows = 0;
        }
        rows += n;
        if let Some(last) = out.last_mut() {
            last.push(uuid);
        }
    }
    out
}

fn build_sql() -> String {
    "INSERT INTO ending_grid (authorUUID, threads, digits, cell, n, upto, ver) \
     SELECT authorUUID, {names:Array(String)}[k], digits, toUInt8(intDiv(v, toUInt32(pow(10, digits - 2)))) AS cell, \
     toUInt32(uniqExact(v)), {cut:Date}, {ver:UInt64} FROM ending_seen \
     ARRAY JOIN arrayFilter(i -> has({lists:Array(Array(UInt16))}[i], threadId), arrayEnumerate({lists:Array(Array(UInt16))})) AS k \
     WHERE authorUUID IN {who:Array(String)} AND firstDay < {cut:Date} GROUP BY authorUUID, k, digits, cell \
     UNION ALL SELECT a, name, 0, 0, 0, {cut:Date}, {ver:UInt64} \
     FROM (SELECT arrayJoin({who:Array(String)}) AS a, arrayJoin({names:Array(String)}) AS name) \
     SETTINGS optimize_aggregation_in_order = 1"
        .to_owned()
}

fn array_literal<T: ToString>(items: &[T], quote: bool) -> String {
    let parts: Vec<String> = items
        .iter()
        .map(|i| {
            let s = i.to_string();
            if quote {
                format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
            } else {
                s
            }
        })
        .collect();
    format!("[{}]", parts.join(","))
}

pub async fn build(c: &Client, pool: &MySqlPool, all: bool) -> Result<usize> {
    let lists = scope_lists(&thread_scopes(pool).await?);
    if lists.is_empty() {
        return Ok(0);
    }
    let cut = eastern_today();
    let counters = counters_to_build(c, all, cut).await?;
    let built = counters.len();
    let names = array_literal(&lists.iter().map(|l| list_key(l)).collect::<Vec<_>>(), true);
    let lists_param = format!(
        "[{}]",
        lists
            .iter()
            .map(|l| array_literal(l, false))
            .collect::<Vec<_>>()
            .join(",")
    );
    let cut_text = cut.to_string();
    let ver = chrono::Utc::now().timestamp_millis().max(0).to_string();
    for who in batches(counters) {
        let who_param = array_literal(&who, true);
        c.exec(
            &build_sql(),
            &[
                ("param_names", &names),
                ("param_lists", &lists_param),
                ("param_who", &who_param),
                ("param_cut", &cut_text),
                ("param_ver", &ver),
            ],
        )
        .await?;
    }
    Ok(built)
}

pub(crate) fn until_next(hour: u32, minute: u32) -> Duration {
    let zone = chrono_tz::America::New_York;
    let now = chrono::Utc::now().with_timezone(&zone);
    let today_run = now
        .date_naive()
        .and_hms_opt(hour, minute, 0)
        .and_then(|t| chrono::TimeZone::from_local_datetime(&zone, &t).earliest());
    let next = match today_run {
        Some(t) if t > now => t,
        Some(t) => t + chrono::Duration::days(1),
        None => now + chrono::Duration::days(1),
    };
    (next - now).to_std().unwrap_or(Duration::from_secs(3600))
}

pub async fn nightly(c: Client, mysql: cgg_core::MysqlConfig) {
    loop {
        tokio::time::sleep(until_next(NIGHTLY_HOUR, NIGHTLY_MINUTE)).await;
        let pool = match mysql.pool(1).await {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!("ending grids: mysql: {e:#}");
                continue;
            }
        };
        match build(&c, &pool, false).await {
            Ok(n) => tracing::info!("ending grids rebuilt for {n} counters"),
            Err(e) => tracing::warn!("ending grids: {e:#}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(id: u16, double: bool, visible: &[&str]) -> ThreadScope {
        ThreadScope {
            id,
            double,
            visible_to: visible.iter().map(|v| v.to_string()).collect(),
        }
    }

    #[test]
    fn scopes_follow_visibility_and_split_by_double() {
        let threads = [
            t(3, false, &["all"]),
            t(1, true, &["all"]),
            t(2, false, &["counter"]),
            t(9, false, &["mod"]),
        ];
        let lists = scope_lists(&threads);
        assert_eq!(lists, vec![vec![3], vec![1], vec![2, 3], vec![2, 3, 9]]);
        assert_eq!(list_key(&lists[2]), "2,3");
    }

    #[test]
    fn batches_split_on_row_budget() {
        let b = batches(vec![("a".into(), 2_000_000), ("b".into(), 2_000_000), ("c".into(), 10)]);
        assert_eq!(b, vec![vec!["a".to_string()], vec!["b".to_string(), "c".to_string()]]);
    }
}

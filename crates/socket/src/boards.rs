use crate::clickhouse::Client;
use crate::grids::{ThreadScope, list_key, sees, thread_scopes};
use anyhow::{Result, bail};
use sqlx::mysql::MySqlPool;
use std::time::Duration;

pub const PERIOD_COUNT_TABLE: &str = "CREATE TABLE IF NOT EXISTS period_count (threads String, grain UInt8, \
     period Date, authorUUID LowCardinality(String), c UInt64, r UInt32) \
     ENGINE = MergeTree ORDER BY (threads, grain, authorUUID, period)";

pub const BOARD_META_TABLE: &str = "CREATE TABLE IF NOT EXISTS board_meta (threads String, upto Date, \
     banned String, ver UInt64) ENGINE = ReplacingMergeTree(ver) ORDER BY threads";

pub const ROLLING_BEST_TABLE: &str = "CREATE TABLE IF NOT EXISTS rolling_best (threads String, span UInt32, \
     authorUUID LowCardinality(String), best UInt64, start UInt32, tail UInt64) \
     ENGINE = MergeTree ORDER BY (threads, span, authorUUID)";

pub const HOUR_BEST_TABLE: &str = "CREATE TABLE IF NOT EXISTS hour_best (threads String, \
     authorUUID LowCardinality(String), best UInt64, at UInt32, hours UInt32) \
     ENGINE = MergeTree ORDER BY (threads, authorUUID)";

pub const SPANS: [u32; 5] = [1, 24 * 60, 7 * 24 * 60, 30 * 24 * 60, 365 * 24 * 60];

const NIGHTLY_HOUR: u32 = 0;
const NIGHTLY_MINUTE: u32 = 15;
const RETRY: Duration = Duration::from_secs(300);
const ATTEMPTS: usize = 24;

pub fn board_scopes(threads: &[ThreadScope]) -> Vec<Vec<u16>> {
    let roles: [&[&str]; 3] = [&["all"], &["all", "counter"], &[]];
    let mut out: Vec<Vec<u16>> = Vec::new();
    let mut push = |mut ids: Vec<u16>| {
        ids.sort_unstable();
        if !ids.is_empty() && !out.contains(&ids) {
            out.push(ids);
        }
    };
    for r in roles {
        push(threads.iter().filter(|t| sees(t, r)).map(|t| t.id).collect());
    }
    for t in threads {
        push(vec![t.id]);
    }
    out
}

pub async fn create_tables(c: &Client) {
    for sql in [
        PERIOD_COUNT_TABLE,
        BOARD_META_TABLE,
        ROLLING_BEST_TABLE,
        HOUR_BEST_TABLE,
    ] {
        if let Err(e) = c.exec(sql, &[]).await {
            tracing::warn!("period boards: {e:#}");
        }
    }
}

fn scoped(scope: &str, only: &str) -> String {
    format!(
        "SELECT {scope} AS threads, hour, authorUUID, counts FROM count_hour FINAL WHERE threadId IN ({only}) \
         AND hour < toDateTime({{cut:Date}}, 'America/New_York') AND authorUUID NOT IN {{banned:Array(String)}}"
    )
}

fn hour_best_sql(rows: &str) -> String {
    format!(
        "INSERT INTO hour_best (threads, authorUUID, best, at, hours) \
         SELECT threads, a, max(c), toUInt32(argMax(k, (c, k))), count() FROM \
         (SELECT threads, authorUUID AS a, hour AS k, sum(counts) AS c FROM ({rows}) GROUP BY threads, a, k HAVING c > 0) \
         GROUP BY threads, a"
    )
}

fn period_sql(rows: &str) -> String {
    format!(
        "INSERT INTO period_count (threads, grain, period, authorUUID, c, r) \
         SELECT threads, grain, period, a, c, \
         if(grain BETWEEN 1 AND 4 AND period < [toDate(0), {{cut:Date}}, toStartOfWeek({{cut:Date}}, 0), \
         toStartOfMonth({{cut:Date}}), toStartOfYear({{cut:Date}})][grain + 1], \
         toUInt32(rank() OVER (PARTITION BY threads, grain, period ORDER BY c DESC)), 0) \
         FROM (SELECT threads, grain, period, a, sum(c) AS c FROM \
         (SELECT threads, toDate(hour) AS d, authorUUID AS a, sum(counts) AS c FROM ({rows}) GROUP BY threads, d, a) \
         ARRAY JOIN [0, 1, 2, 3, 4] AS grain, [toDate(0), d, toStartOfWeek(d, 0), toStartOfMonth(d), toStartOfYear(d)] AS period \
         GROUP BY threads, grain, period, a HAVING c > 0)"
    )
}

fn cumulative_sql(rows: &str) -> String {
    format!(
        "INSERT INTO period_count (threads, grain, period, authorUUID, c, r) \
         WITH months AS (SELECT DISTINCT threads, toStartOfMonth(hour) AS p FROM ({rows})) \
         SELECT threads, 5, p, a, c, toUInt32(rank() OVER (PARTITION BY threads, p ORDER BY c DESC)) FROM \
         (SELECT ms.threads AS threads, ms.p AS p, x.a AS a, sum(x.c) AS c FROM months AS ms \
         INNER JOIN (SELECT threads, toStartOfMonth(hour) AS m, authorUUID AS a, sum(counts) AS c FROM ({rows}) \
         GROUP BY threads, m, a) AS x ON ms.threads = x.threads \
         WHERE x.m <= ms.p AND ms.p < toStartOfMonth({{cut:Date}}) GROUP BY threads, p, a HAVING c > 0) \
         UNION ALL SELECT threads, 6, p, '', 0, 0 FROM months"
    )
}

const CUT_MINUTE: &str = "toUInt32(intDiv(toUnixTimestamp(toDateTime({cut:Date}, 'America/New_York')), 60))";

fn minute_rows(scope: &str, only: &str) -> String {
    format!(
        "SELECT {scope} AS threads, authorUUID AS a, minute AS t, sum(counts) AS c FROM count_minute FINAL \
         WHERE threadId IN ({only}) AND minute < {CUT_MINUTE} AND counts > 0 \
         AND authorUUID NOT IN {{banned:Array(String)}} GROUP BY threads, a, t"
    )
}

fn rolling_sql(rows: &str, span: u32) -> String {
    let back = span - 1;
    let pick = if span == 1 {
        "argMax(t, (r, t))"
    } else {
        "argMin(t, (-toInt64(r), t))"
    };
    format!(
        "INSERT INTO rolling_best (threads, span, authorUUID, best, start, tail) \
         SELECT threads, {span}, a, max(r), {pick} - {back}, sumIf(c, t >= {CUT_MINUTE} - {back}) FROM (SELECT threads, a, t, c, \
         sum(c) OVER (PARTITION BY threads, a ORDER BY t RANGE BETWEEN {back} PRECEDING AND CURRENT ROW) AS r \
         FROM ({rows})) GROUP BY threads, a"
    )
}

fn id_list(ids: &[u16]) -> String {
    ids.iter().map(u16::to_string).collect::<Vec<_>>().join(",")
}

fn scope_groups(lists: &[Vec<u16>]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = lists
        .iter()
        .filter(|l| l.len() > 1)
        .map(|l| (format!("'{}'", list_key(l)), id_list(l)))
        .collect();
    let singles: Vec<u16> = lists.iter().filter(|l| l.len() == 1).map(|l| l[0]).collect();
    if !singles.is_empty() {
        out.push(("toString(threadId)".to_owned(), id_list(&singles)));
    }
    out
}

async fn banned(pool: &MySqlPool) -> Result<Vec<String>> {
    let mut rows: Vec<(String,)> = sqlx::query_as("SELECT uuid FROM counters WHERE roles LIKE '%banned%'")
        .fetch_all(pool)
        .await?;
    rows.sort_unstable();
    Ok(rows.into_iter().map(|(u,)| u).collect())
}

fn string_array(items: &[String]) -> String {
    let quoted: Vec<String> = items
        .iter()
        .map(|s| format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'")))
        .collect();
    format!("[{}]", quoted.join(","))
}

async fn mirror_covers(c: &Client, cut: &str) -> Result<bool> {
    for table in ["count_hour", "count_minute"] {
        let body = c
            .exec(
                &format!(
                    "SELECT toStartOfHour(toDateTime(intDiv(max(v), 1000), 'America/New_York')) \
                     >= toDateTime({{cut:Date}}, 'America/New_York') FROM {table} FORMAT TSV"
                ),
                &[("param_cut", cut)],
            )
            .await?;
        if body.trim() != "1" {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn write_meta(c: &Client, lists: &[Vec<u16>], upto: &str, banned: &str) -> Result<()> {
    let ver = chrono::Utc::now().timestamp_micros().max(0).to_string();
    let names: Vec<String> = lists.iter().map(|l| list_key(l)).collect();
    c.exec(
        "INSERT INTO board_meta (threads, upto, banned, ver) \
         SELECT arrayJoin({names:Array(String)}), {upto:Date}, {banned:String}, {ver:UInt64}",
        &[
            ("param_names", &string_array(&names)),
            ("param_upto", upto),
            ("param_banned", banned),
            ("param_ver", &ver),
        ],
    )
    .await
    .map(|_| ())
}

pub async fn build(c: &Client, pool: &MySqlPool) -> Result<usize> {
    let lists = board_scopes(&thread_scopes(pool).await?);
    if lists.is_empty() {
        return Ok(0);
    }
    let cut = crate::grids::eastern_today().to_string();
    if !mirror_covers(c, &cut).await? {
        bail!("mirror has not reached {cut} yet");
    }
    let banned = banned(pool).await?;
    let banned_key = banned.join(",");
    let banned_param = string_array(&banned);
    write_meta(c, &lists, "1970-01-01", &banned_key).await?;
    c.exec("TRUNCATE TABLE period_count", &[]).await?;
    let params = [("param_cut", cut.as_str()), ("param_banned", banned_param.as_str())];
    c.exec("TRUNCATE TABLE rolling_best", &[]).await?;
    c.exec("TRUNCATE TABLE hour_best", &[]).await?;
    for (scope, only) in scope_groups(&lists) {
        let hours = scoped(&scope, &only);
        c.exec(&period_sql(&hours), &params).await?;
        c.exec(&hour_best_sql(&hours), &params).await?;
        c.exec(&cumulative_sql(&hours), &params).await?;
        let minutes = minute_rows(&scope, &only);
        for span in SPANS {
            c.exec(&rolling_sql(&minutes, span), &params).await?;
        }
    }
    write_meta(c, &lists, &cut, &banned_key).await?;
    Ok(lists.len())
}

pub async fn nightly(c: Client, mysql: cgg_core::MysqlConfig) {
    loop {
        tokio::time::sleep(crate::grids::until_next(NIGHTLY_HOUR, NIGHTLY_MINUTE)).await;
        for _ in 0..ATTEMPTS {
            let result = match mysql.pool(1).await {
                Ok(pool) => build(&c, &pool).await,
                Err(e) => Err(e),
            };
            match result {
                Ok(n) => {
                    tracing::info!("period boards rebuilt for {n} scopes");
                    break;
                }
                Err(e) => {
                    tracing::warn!("period boards: {e:#}");
                    tokio::time::sleep(RETRY).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(id: u16, visible: &[&str]) -> ThreadScope {
        ThreadScope {
            id,
            double: false,
            visible_to: visible.iter().map(|v| v.to_string()).collect(),
        }
    }

    #[test]
    fn scopes_cover_each_role_and_each_thread() {
        let threads = [t(3, &["all"]), t(2, &["counter"]), t(9, &["mod"])];
        assert_eq!(
            board_scopes(&threads),
            vec![vec![3], vec![2, 3], vec![2, 3, 9], vec![2], vec![9]]
        );
    }
}

use super::{Base, Grain, LEADERBOARD_MAX, RANKED_GRAINS, ROLLUP_WHERE, today, tsv};
use crate::config::PostSearch;
use crate::query::{LIVE_HOURS, MY_HOURS};
use crate::search::run;
use chrono::NaiveDate;
use dashmap::DashMap;
use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

const META_TTL: Duration = Duration::from_secs(60);
const CUMULATIVE: u8 = 5;
const MONTH_SEEN: u8 = 6;

static META: LazyLock<DashMap<String, (Instant, String, String)>> = LazyLock::new(DashMap::new);

pub(super) fn scope_key(threads: &[i64]) -> String {
    let mut ids = threads.to_vec();
    ids.sort_unstable();
    ids.dedup();
    ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",")
}

async fn meta(http: &reqwest::Client, cfg: &PostSearch, key: &str) -> anyhow::Result<(String, String)> {
    if let Some(hit) = META.get(key)
        && hit.0.elapsed() < META_TTL
    {
        return Ok((hit.1.clone(), hit.2.clone()));
    }
    let body = run(
        http,
        cfg,
        "SELECT toString(upto), banned FROM board_meta FINAL WHERE threads = {key:String} FORMAT TSV".to_owned(),
        &vec![("param_key", key.to_owned())],
    )
    .await?;
    let row = tsv(&body).first().map(|r| {
        (
            r.first().copied().unwrap_or_default().to_owned(),
            r.get(1).copied().unwrap_or_default().to_owned(),
        )
    });
    let (upto, banned) = row.unwrap_or_default();
    META.insert(key.to_owned(), (Instant::now(), upto.clone(), banned.clone()));
    Ok((upto, banned))
}

pub(crate) async fn usable(
    http: &reqwest::Client,
    cfg: &PostSearch,
    threads: &[i64],
    banned: &[String],
    me: Option<&str>,
) -> Option<String> {
    if me.is_some_and(|m| banned.iter().any(|b| b == m)) {
        return None;
    }
    let key = scope_key(threads);
    let (upto, snap_banned) = match meta(http, cfg, &key).await {
        Ok(m) => m,
        Err(e) => {
            tracing::warn!("board meta: {e:#}");
            return None;
        }
    };
    let mut sorted = banned.to_vec();
    sorted.sort_unstable();
    (upto == today().to_string() && snap_banned == sorted.join(",")).then_some(key)
}

fn grain_id(g: Grain) -> u8 {
    match g {
        Grain::All => 0,
        Grain::Day => 1,
        Grain::Week => 2,
        Grain::Month => 3,
        Grain::Year => 4,
    }
}

pub(super) fn current(g: Grain) -> NaiveDate {
    match g {
        Grain::All => NaiveDate::default(),
        _ => g.current(today()),
    }
}

fn params(b: &Base, key: &str) -> crate::search::Params {
    let mut p = b.params.clone();
    p.push(("param_key", key.to_owned()));
    p.push(("param_cut", today().to_string()));
    p
}

fn live_today() -> String {
    format!(
        "SELECT authorUUID AS a, sum(counts) AS c FROM {LIVE_HOURS} WHERE {ROLLUP_WHERE} \
         AND hour >= toDateTime({{cut:Date}}, 'America/New_York') GROUP BY a"
    )
}

fn board_rows(g: Grain, period: NaiveDate, with_live: bool) -> String {
    let live = if with_live {
        format!(" UNION ALL {}", live_today())
    } else {
        String::new()
    };
    format!(
        "SELECT a, sum(c) AS c FROM (SELECT authorUUID AS a, c FROM period_count WHERE threads = {{key:String}} \
         AND grain = {} AND period = '{period}'{live}) WHERE a NOT IN {{excluded:Array(String)}} GROUP BY a HAVING c > 0",
        grain_id(g)
    )
}

fn pairs(body: &str) -> Vec<(String, u64)> {
    tsv(body)
        .into_iter()
        .filter_map(|r| Some((r.first()?.to_string(), r.get(1)?.parse().ok()?)))
        .collect()
}

pub(super) async fn board(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    key: &str,
    g: Grain,
    period: NaiveDate,
) -> anyhow::Result<Vec<(String, u64)>> {
    let now = current(g);
    if period > now {
        return Ok(Vec::new());
    }
    let sql = format!(
        "{} ORDER BY c DESC, a LIMIT {LEADERBOARD_MAX} FORMAT TSV",
        board_rows(g, period, period == now)
    );
    Ok(pairs(&run(http, cfg, sql, &params(b, key)).await?))
}

fn live_ranks_sql(grains: &[Grain]) -> String {
    let ids: Vec<String> = grains.iter().map(|g| grain_id(*g).to_string()).collect();
    let periods: Vec<String> = grains.iter().map(|g| format!("toDate('{}')", current(*g))).collect();
    let (ids, periods) = (ids.join(", "), periods.join(", "));
    let snap: Vec<String> = grains
        .iter()
        .map(|g| format!("(grain = {} AND period = '{}')", grain_id(*g), current(*g)))
        .collect();
    format!(
        "SELECT g, toString(p), r, c FROM (SELECT g, p, a, c, rank() OVER (PARTITION BY g ORDER BY c DESC) AS r FROM \
         (SELECT g, p, a, sum(c) AS c FROM (SELECT grain AS g, period AS p, authorUUID AS a, c FROM period_count \
         WHERE threads = {{key:String}} AND ({}) \
         UNION ALL SELECT g, p, a, c FROM ({}) ARRAY JOIN [{ids}] AS g, [{periods}] AS p) \
         WHERE a NOT IN {{excluded:Array(String)}} GROUP BY g, p, a HAVING c > 0)) WHERE a = {{me:String}} FORMAT TSV",
        snap.join(" OR "),
        live_today()
    )
}

struct Ranked {
    grain: u8,
    period: NaiveDate,
    rank: u64,
    count: u64,
}

fn ranked(body: &str) -> Vec<Ranked> {
    tsv(body)
        .into_iter()
        .filter_map(|r| {
            Some(Ranked {
                grain: r.first()?.parse().ok()?,
                period: r.get(1)?.parse().ok()?,
                rank: r.get(2)?.parse().ok()?,
                count: r.get(3)?.parse().ok()?,
            })
        })
        .collect()
}

async fn live_ranks(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    key: &str,
    me: &str,
    grains: &[Grain],
) -> anyhow::Result<Vec<Ranked>> {
    let mut p = params(b, key);
    p.push(("param_me", me.to_owned()));
    Ok(ranked(&run(http, cfg, live_ranks_sql(grains), &p).await?))
}

pub(super) async fn best_ranks(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    key: &str,
    me: &str,
) -> anyhow::Result<Vec<(Grain, NaiveDate, u64)>> {
    let mut p = params(b, key);
    p.push(("param_me", me.to_owned()));
    let snap_sql = "SELECT grain, toString(period), r, c FROM period_count WHERE authorUUID = {me:String} \
         AND threads = {key:String} AND grain IN (1, 2, 3, 4) AND r > 0 ORDER BY grain, r, period LIMIT 1 BY grain \
         FORMAT TSV"
        .to_owned();
    let (snap, live) = tokio::try_join!(
        run(http, cfg, snap_sql, &p),
        live_ranks(http, cfg, b, key, me, &RANKED_GRAINS)
    )?;
    let snap = ranked(&snap);
    Ok(RANKED_GRAINS
        .iter()
        .filter_map(|g| {
            let id = grain_id(*g);
            let old = snap.iter().find(|r| r.grain == id);
            let new = live.iter().find(|r| r.grain == id);
            let best = match (old, new) {
                (Some(o), Some(n)) if n.rank < o.rank => n,
                (Some(o), _) => o,
                (None, Some(n)) => n,
                (None, None) => return None,
            };
            Some((*g, best.period, best.rank))
        })
        .collect())
}

pub(super) async fn rank_history(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    key: &str,
    g: Grain,
    me: &str,
) -> anyhow::Result<Vec<(NaiveDate, u64, u64)>> {
    let mut p = params(b, key);
    p.push(("param_me", me.to_owned()));
    let (stored, live_grain, period) = match g {
        Grain::All => (CUMULATIVE, Grain::All, current(Grain::Month)),
        _ => (grain_id(g), g, current(g)),
    };
    let snap_sql = format!(
        "SELECT {stored}, toString(period), r, c FROM period_count WHERE authorUUID = {{me:String}} \
         AND threads = {{key:String}} AND grain = {stored} AND r > 0 AND period < '{period}' ORDER BY period FORMAT TSV"
    );
    let grains = [live_grain];
    let (snap, live) = tokio::try_join!(run(http, cfg, snap_sql, &p), live_ranks(http, cfg, b, key, me, &grains))?;
    let mut rows: Vec<(NaiveDate, u64, u64)> = ranked(&snap).into_iter().map(|r| (r.period, r.rank, r.count)).collect();
    let shown = g != Grain::All || month_seen(http, cfg, b, key, period).await?;
    if shown && let Some(n) = live.first() {
        rows.push((period, n.rank, n.count));
    }
    Ok(rows)
}

async fn month_seen(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    key: &str,
    month: NaiveDate,
) -> anyhow::Result<bool> {
    let sql = format!(
        "SELECT (SELECT count() FROM period_count WHERE threads = {{key:String}} AND grain = {MONTH_SEEN} \
         AND period = '{month}') + (SELECT count() FROM ({})) FORMAT TSV",
        live_today()
    );
    Ok(run(http, cfg, sql, &params(b, key))
        .await?
        .trim()
        .parse::<u64>()
        .unwrap_or(0)
        > 0)
}

pub(super) async fn best_of(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    key: &str,
    g: Grain,
) -> anyhow::Result<Vec<(String, u64, String)>> {
    let now = current(g);
    let shown = if g == Grain::Year {
        "toString(toYear(argMax(p, (c, p))))"
    } else {
        "toString(argMax(p, (c, p)))"
    };
    let sql = format!(
        "SELECT a, max(c) AS best, {shown} FROM (SELECT authorUUID AS a, period AS p, c FROM period_count \
         WHERE threads = {{key:String}} AND grain = {} AND period < '{now}' AND authorUUID NOT IN {{excluded:Array(String)}} \
         UNION ALL SELECT a, toDate('{now}') AS p, c FROM ({})) GROUP BY a ORDER BY best DESC, a LIMIT {LEADERBOARD_MAX} FORMAT TSV",
        grain_id(g),
        board_rows(g, now, true),
    );
    Ok(tsv(&run(http, cfg, sql, &params(b, key)).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.to_string(), r.get(1)?.parse().ok()?, r.get(2)?.to_string())))
        .collect())
}

const CUT_MINUTE: &str = "toUInt32(intDiv(toUnixTimestamp(toDateTime({cut:Date}, 'America/New_York')), 60))";

const NOW_MINUTE: &str = "toUInt32(intDiv(toUnixTimestamp(now()), 60))";

pub(super) struct Window {
    pub span: u32,
    pub best: u64,
    pub start: u64,
}

fn live_windows(spans: &[u32], only_me: bool) -> String {
    let me = if only_me { " AND authorUUID = {me:String}" } else { "" };
    let filter = format!("threadId IN {{threads:Array(UInt16)}} AND authorUUID NOT IN {{excluded:Array(String)}}{me}");
    let list = spans.iter().map(u32::to_string).collect::<Vec<_>>().join(", ");
    let ends: Vec<String> = spans
        .iter()
        .map(|n| {
            format!(
                "SELECT toUInt32({n}) AS span, authorUUID AS a, minute + {n} AS t, -toInt64(counts) AS d, 0 AS e \
                 FROM count_minute FINAL WHERE {filter} AND minute >= {CUT_MINUTE} - {n} + 1 \
                 AND minute <= {NOW_MINUTE} - {n} AND counts > 0"
            )
        })
        .collect();
    format!(
        "SELECT span, a, toUInt64(max(r)) AS best, \
         toUInt64(if(span = 1, argMax(t, (r, t)), argMin(t, (-r, t))) - (span - 1)) AS start FROM \
         (SELECT ev.span AS span, ev.a AS a, ev.t AS t, ev.e AS e, toInt64(b.tail) + sum(ev.d) OVER \
         (PARTITION BY ev.span, ev.a ORDER BY ev.t ROWS UNBOUNDED PRECEDING) AS r FROM \
         (SELECT span, a, t, sum(d) AS d, max(e) AS e FROM \
         (SELECT s AS span, a, t, d, 1 AS e FROM (SELECT authorUUID AS a, minute AS t, toInt64(counts) AS d \
         FROM count_minute FINAL WHERE {filter} AND minute >= {CUT_MINUTE} AND counts > 0) \
         ARRAY JOIN [{list}]::Array(UInt32) AS s UNION ALL {}) GROUP BY span, a, t) AS ev \
         LEFT JOIN (SELECT span, authorUUID AS a, tail FROM rolling_best WHERE threads = {{key:String}} \
         AND span IN ({list}){me}) AS b ON ev.span = b.span AND ev.a = b.a) WHERE e = 1 GROUP BY span, a",
        ends.join(" UNION ALL ")
    )
}

fn windows(body: &str) -> Vec<Window> {
    tsv(body)
        .into_iter()
        .filter_map(|r| {
            Some(Window {
                span: r.first()?.parse().ok()?,
                best: r.get(1)?.parse().ok()?,
                start: r.get(2)?.parse().ok()?,
            })
        })
        .collect()
}

pub(super) async fn my_windows(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    key: &str,
    me: &str,
    spans: &[u32],
) -> anyhow::Result<Vec<Window>> {
    let mut p = params(b, key);
    p.push(("param_me", me.to_owned()));
    let list = spans.iter().map(u32::to_string).collect::<Vec<_>>().join(", ");
    let snap_sql = format!(
        "SELECT span, best, start FROM rolling_best WHERE authorUUID = {{me:String}} AND threads = {{key:String}} \
         AND span IN ({list}) FORMAT TSV"
    );
    let live_sql = format!(
        "SELECT span, best, start FROM ({}) FORMAT TSV",
        live_windows(spans, true)
    );
    let (snap, live) = tokio::try_join!(run(http, cfg, snap_sql, &p), run(http, cfg, live_sql, &p))?;
    let (snap, live) = (windows(&snap), windows(&live));
    Ok(spans
        .iter()
        .filter_map(|n| {
            let old = snap.iter().find(|w| w.span == *n);
            let new = live.iter().find(|w| w.span == *n);
            let newer_wins = |o: &Window, l: &Window| l.best > o.best || (*n == 1 && l.best == o.best);
            let pick = match (old, new) {
                (Some(o), Some(l)) if newer_wins(o, l) => l,
                (Some(o), _) => o,
                (None, Some(l)) => l,
                (None, None) => return None,
            };
            Some(Window {
                span: *n,
                best: pick.best,
                start: pick.start,
            })
        })
        .collect())
}

pub(super) async fn window_board(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    key: &str,
    span: u32,
) -> anyhow::Result<Vec<(String, u64, String)>> {
    let sql = format!(
        "SELECT a, max(best) AS top, toString(toDateTime(argMin(start, (-toInt64(best), start)) * 60, 'America/New_York')) \
         FROM (SELECT authorUUID AS a, best, toUInt64(start) AS start FROM rolling_best WHERE threads = {{key:String}} \
         AND span = {span} AND authorUUID NOT IN {{excluded:Array(String)}} UNION ALL SELECT a, best, start FROM ({})) \
         GROUP BY a ORDER BY top DESC, a LIMIT {LEADERBOARD_MAX} FORMAT TSV",
        live_windows(&[span], false)
    );
    Ok(tsv(&run(http, cfg, sql, &params(b, key)).await?)
        .into_iter()
        .filter_map(|r| Some((r.first()?.to_string(), r.get(1)?.parse().ok()?, r.get(2)?.to_string())))
        .collect())
}

const OVERVIEW_GRAINS: [Grain; 5] = [Grain::All, Grain::Day, Grain::Week, Grain::Month, Grain::Year];

pub(super) struct Overview {
    pub all: Vec<(String, u64)>,
    pub week: Vec<(String, u64)>,
    pub month: Vec<(String, u64)>,
    pub ranks: Vec<(Grain, NaiveDate, u64)>,
    pub mine: Vec<(i64, NaiveDate, u64)>,
}

fn overview_sql() -> String {
    let current: Vec<String> = OVERVIEW_GRAINS
        .iter()
        .map(|g| format!("(grain = {} AND period = '{}')", grain_id(*g), current(*g)))
        .collect();
    format!(
        "SELECT 'cur' AS tag, grain AS g, toString(authorUUID) AS a, '' AS p, c, toUInt64(0) AS r FROM period_count \
         WHERE threads = {{key:String}} AND ({}) AND authorUUID NOT IN {{excluded:Array(String)}} \
         UNION ALL SELECT 'today', 0, a, '', toUInt64(c), 0 FROM ({}) \
         UNION ALL SELECT 'best', g, '', p, c, r FROM (SELECT grain AS g, toString(period) AS p, c, toUInt64(r) AS r \
         FROM period_count WHERE authorUUID = {{me:String}} AND threads = {{key:String}} AND grain IN (1, 2, 3, 4) \
         AND r > 0 ORDER BY grain, r, period LIMIT 1 BY grain) \
         UNION ALL SELECT 'mine', 0, toString(threadId), toString(toDate(hour)), sum(counts), 0 FROM {MY_HOURS} \
         WHERE {ROLLUP_WHERE} AND authorUUID = {{me:String}} GROUP BY threadId, toDate(hour) FORMAT TSV",
        current.join(" OR "),
        live_today(),
    )
}

fn totals(cur: &[(u8, String, u64)], today: &HashMap<String, u64>, g: Grain) -> HashMap<String, u64> {
    let id = grain_id(g);
    let mut out: HashMap<String, u64> = today.clone();
    for (_, a, c) in cur.iter().filter(|(gid, _, _)| *gid == id) {
        *out.entry(a.clone()).or_default() += c;
    }
    out.retain(|_, c| *c > 0);
    out
}

fn ranked_board(totals: HashMap<String, u64>) -> Vec<(String, u64)> {
    let mut rows: Vec<(String, u64)> = totals.into_iter().collect();
    rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    rows.truncate(LEADERBOARD_MAX as usize);
    rows
}

pub(super) async fn overview(
    http: &reqwest::Client,
    cfg: &PostSearch,
    b: &Base,
    key: &str,
    me: &str,
) -> anyhow::Result<Overview> {
    let mut p = params(b, key);
    p.push(("param_me", me.to_owned()));
    let body = run(http, cfg, overview_sql(), &p).await?;
    let mut cur: Vec<(u8, String, u64)> = Vec::new();
    let mut today: HashMap<String, u64> = HashMap::new();
    let mut best: Vec<(u8, NaiveDate, u64)> = Vec::new();
    let mut mine: Vec<(i64, NaiveDate, u64)> = Vec::new();
    for r in tsv(&body) {
        let (Some(tag), Some(g), Some(a), Some(period), Some(c), Some(rank)) =
            (r.first(), r.get(1), r.get(2), r.get(3), r.get(4), r.get(5))
        else {
            continue;
        };
        let (g, c, rank) = (
            g.parse().unwrap_or(0),
            c.parse().unwrap_or(0),
            rank.parse().unwrap_or(0),
        );
        match *tag {
            "cur" => cur.push((g, (*a).to_owned(), c)),
            "today" => {
                today.insert((*a).to_owned(), c);
            }
            "best" => best.extend(period.parse().ok().map(|d| (g, d, rank))),
            "mine" => mine.extend(a.parse().ok().zip(period.parse().ok()).map(|(t, d)| (t, d, c))),
            _ => {}
        }
    }
    let board = |g: Grain| ranked_board(totals(&cur, &today, g));
    let ranks = RANKED_GRAINS
        .iter()
        .filter_map(|g| {
            let all = totals(&cur, &today, *g);
            let live = all
                .get(me)
                .map(|mine| (current(*g), 1 + all.values().filter(|c| *c > mine).count() as u64));
            let old = best
                .iter()
                .find(|(id, _, _)| *id == grain_id(*g))
                .map(|(_, d, r)| (*d, *r));
            let (period, rank) = match (old, live) {
                (Some(o), Some(l)) if l.1 < o.1 => l,
                (Some(o), _) => o,
                (None, Some(l)) => l,
                (None, None) => return None,
            };
            Some((*g, period, rank))
        })
        .collect();
    Ok(Overview {
        all: board(Grain::All),
        week: board(Grain::Week),
        month: board(Grain::Month),
        ranks,
        mine,
    })
}

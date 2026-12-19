use crate::db;
use crate::error::{ApiError, ApiResult};
use crate::http::{Query, Reply, reply};
use crate::routes::thread::{VisibleThread, visible_threads};
use crate::search;
use crate::session::Authed;
use crate::state::AppState;
use axum::Router;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::get;
use dashmap::{DashMap, DashSet};
use serde_json::{Value, json};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const CUTOFF_SQL: &str = include_str!("../sql/ghost_cutoff.sql");
const PROFILE_SQL: &str = include_str!("../sql/ghost_profile.sql");
const TYPICAL_SQL: &str = include_str!("../sql/ghost_typical.sql");
const THREADS_SQL: &str = include_str!("../sql/ghost_threads.sql");

const COUNT_CAP: u32 = 50_000;
const LOOKBACK_DAYS: u64 = 730;
const MIN_CYCLES: u64 = 100;
const LOCKED_MIN_CYCLES: u64 = 200;
const PRIOR_CYCLES: f64 = 300.0;
const PRIOR_TRANSITIONS: f64 = 50.0;
const DEFAULT_BUMP_PERCENT: f64 = 18.0;
const PRIOR_MISTAKES: f64 = 200.0;
const PRIOR_NOTICES: f64 = 30.0;
const DEFAULT_NOTICE_MS: f64 = 450.0;
const TYPICAL_MISTAKE: Mistake = Mistake {
    first: 95.0,
    next: 16.0,
    fade: 50.0,
};
const Z90: f64 = 1.2816;
const TTL: Duration = Duration::from_secs(600);
const MAX_CACHED: usize = 500;
const SMALL_COUNTER: u64 = 10_000;
const OWN_THREAD_ENOUGH: u64 = 1_000;
const NO_COUNTING: &str = "no_counting";
const TYPICAL_MIN_CYCLES: u64 = 100;
const TYPICAL_MIN_COUNTERS: u64 = 5;
const TYPICAL_TTL: Duration = Duration::from_secs(7 * 86_400);
const TYPICAL_CHECK_EVERY: Duration = Duration::from_secs(3_600);

static TYPICAL: LazyLock<DashMap<(i64, u8), Stored>> = LazyLock::new(DashMap::new);

static REFRESHING: LazyLock<DashSet<(i64, u8)>> = LazyLock::new(DashSet::new);

static CACHE: LazyLock<DashMap<String, (Instant, Arc<Value>)>> = LazyLock::new(DashMap::new);

pub fn routes() -> Router<AppState> {
    Router::new().route("/ghost/profile/{username}", get(profile))
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Defaults {
    self_ms: f64,
    fastest_ms: f64,
    faster: f64,
    slower: f64,
}

fn fixed_defaults(size: u8) -> Defaults {
    let self_ms = if size == 3 { 600.0 } else { 250.0 };
    Defaults {
        self_ms,
        fastest_ms: self_ms * 0.76,
        faster: 7.0,
        slower: 7.0,
    }
}

fn parse_typical(body: &str, size: u8) -> Defaults {
    let cols: Vec<f64> = body.trim().split('\t').map(|v| v.parse().unwrap_or(f64::NAN)).collect();
    let [counters, p1, p50, faster, slower] = cols[..] else {
        return fixed_defaults(size);
    };
    let usable = counters >= TYPICAL_MIN_COUNTERS as f64 && [p1, p50, faster, slower].iter().all(|v| v.is_finite());
    if !usable || p50 <= 0.0 {
        return fixed_defaults(size);
    }
    Defaults {
        self_ms: p50,
        fastest_ms: p1.min(p50),
        faster,
        slower,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct Stored {
    at: u64,
    self_ms: f64,
    fastest_ms: f64,
    faster: f64,
    slower: f64,
}

impl Stored {
    fn new(at: u64, d: Defaults) -> Stored {
        Stored {
            at,
            self_ms: d.self_ms,
            fastest_ms: d.fastest_ms,
            faster: d.faster,
            slower: d.slower,
        }
    }

    fn defaults(self) -> Defaults {
        Defaults {
            self_ms: self.self_ms,
            fastest_ms: self.fastest_ms,
            faster: self.faster,
            slower: self.slower,
        }
    }
}

fn typical_key(thread: i64, size: u8) -> String {
    format!("ghost:typical:{thread}:{size}")
}

fn now_secs() -> u64 {
    now_us() / 1_000_000
}

fn is_stale(stored: Option<Stored>, now: u64) -> bool {
    stored.is_none_or(|s| now.saturating_sub(s.at) >= TYPICAL_TTL.as_secs())
}

async fn stored_typical(state: &AppState, thread: i64, size: u8) -> Option<Stored> {
    if let Some(hit) = TYPICAL.get(&(thread, size)) {
        return Some(*hit);
    }
    let bytes = crate::statsread::store::get_bytes(state, &typical_key(thread, size)).await?;
    let stored: Stored = serde_json::from_slice(&bytes).ok()?;
    TYPICAL.insert((thread, size), stored);
    Some(stored)
}

async fn measure_typical(
    state: &AppState,
    ch: &crate::config::PostSearch,
    thread: i64,
    size: u8,
) -> anyhow::Result<Defaults> {
    let params: search::Params = vec![
        ("param_thread", thread.to_string()),
        ("param_small", SMALL_COUNTER.to_string()),
        ("param_rotation", size.to_string()),
        ("param_min_cycles", TYPICAL_MIN_CYCLES.to_string()),
    ];
    let body = search::run(&state.http, ch, TYPICAL_SQL.into(), &params).await?;
    Ok(parse_typical(&body, size))
}

async fn refresh_typical(state: &AppState, ch: &crate::config::PostSearch, thread: i64, size: u8) {
    if !REFRESHING.insert((thread, size)) {
        return;
    }
    let started = Instant::now();
    match measure_typical(state, ch, thread, size).await {
        Ok(measured) => {
            let stored = Stored::new(now_secs(), measured);
            TYPICAL.insert((thread, size), stored);
            let saved: redis::RedisResult<()> = redis::cmd("SET")
                .arg(typical_key(thread, size))
                .arg(serde_json::to_vec(&stored).unwrap_or_default())
                .query_async(&mut state.redis.clone())
                .await;
            if let Err(e) = saved {
                tracing::warn!("ghost typical save {thread}:{size}: {e}");
            }
            tracing::info!(
                "ghost typical {thread}:{size} measured in {}ms",
                started.elapsed().as_millis()
            );
        }
        Err(e) => tracing::warn!("ghost typical {thread}:{size}: {e:#}"),
    }
    REFRESHING.remove(&(thread, size));
}

async fn typical(state: &AppState, ch: &crate::config::PostSearch, thread: i64, size: u8) -> Defaults {
    let stored = stored_typical(state, thread, size).await;
    if is_stale(stored, now_secs()) {
        let (s, ch) = (state.clone(), ch.clone());
        tokio::spawn(async move { refresh_typical(&s, &ch, thread, size).await });
    }
    stored.map_or_else(|| fixed_defaults(size), Stored::defaults)
}

fn ghost_size(validation: &str) -> Option<u8> {
    match validation {
        "parity" => Some(2),
        "by3" => Some(3),
        _ => None,
    }
}

async fn refresh_stale_typicals(state: &AppState, ch: &crate::config::PostSearch) -> ApiResult<()> {
    for thread in crate::routes::thread::every_thread(state).await? {
        let Some(size) = ghost_size(&thread.validation).filter(|_| thread.double) else {
            continue;
        };
        if is_stale(stored_typical(state, thread.id, size).await, now_secs()) {
            refresh_typical(state, ch, thread.id, size).await;
        }
    }
    Ok(())
}

pub fn start_typical_refresh(state: &AppState) {
    let Some(ch) = state.cfg.post_search.clone() else {
        return;
    };
    let s = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(TYPICAL_CHECK_EVERY);
        loop {
            tick.tick().await;
            if let Err(e) = refresh_stale_typicals(&s, &ch).await {
                tracing::warn!("ghost typical refresh: {e:?}");
            }
        }
    });
}

#[derive(Clone, Copy, Default)]
struct Tier {
    n: u64,
    p1: f64,
    p10: f64,
    p50: f64,
    p90: f64,
}

impl Tier {
    fn json(self) -> Value {
        json!({ "n": self.n, "p1": self.p1, "p10": self.p10, "p50": self.p50, "p90": self.p90 })
    }
}

struct Tiers {
    all: Tier,
    locked: Tier,
    bump: Tier,
    mistake: Tier,
    notice: Tier,
}

fn parse_tiers(body: &str) -> Tiers {
    let mut all = Tier::default();
    let mut locked = Tier::default();
    let mut bump = Tier::default();
    let mut mistake = Tier::default();
    let mut notice = Tier::default();
    for line in body.lines() {
        let mut cols = line.split('\t');
        let (Some(kind), Some(n), Some(q)) = (cols.next(), cols.next(), cols.next()) else {
            continue;
        };
        let qs: Vec<f64> = q
            .trim_matches(['[', ']'])
            .split(',')
            .filter_map(|v| v.parse().ok())
            .collect();
        let [p1, p10, p50, p90] = qs[..] else { continue };
        let tier = Tier {
            n: n.parse().unwrap_or(0),
            p1,
            p10,
            p50,
            p90,
        };
        match kind {
            "all" => all = tier,
            "locked" => locked = tier,
            "bump" => bump = tier,
            "mistake" => mistake = tier,
            "notice" => notice = tier,
            _ => {}
        }
    }
    Tiers {
        all,
        locked,
        bump,
        mistake,
        notice,
    }
}

fn blend(measured: f64, fallback: f64, n: u64) -> f64 {
    let w = n as f64 / (n as f64 + PRIOR_CYCLES);
    measured * w + fallback * (1.0 - w)
}

fn spread_percent(far: f64, near: f64) -> f64 {
    if far <= 0.0 || near <= 0.0 {
        0.0
    } else {
        100.0 * (far / near).ln().abs() / Z90
    }
}

fn bump_percent(bump: Tier) -> f64 {
    let (normal, transition) = (bump.p1, bump.p10);
    let measured = if normal > 0.0 && transition > 0.0 {
        (transition / normal - 1.0) * 100.0
    } else {
        DEFAULT_BUMP_PERCENT
    };
    let w = bump.n as f64 / (bump.n as f64 + PRIOR_TRANSITIONS);
    (measured * w + DEFAULT_BUMP_PERCENT * (1.0 - w)).clamp(0.0, 150.0)
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Mistake {
    first: f64,
    next: f64,
    fade: f64,
}

fn slower_percent(value: f64, base: f64) -> Option<f64> {
    (value > 0.0 && base > 0.0).then(|| (value / base - 1.0) * 100.0)
}

fn fade_from(next: f64, later: f64) -> f64 {
    if next <= 1.0 {
        return TYPICAL_MISTAKE.fade;
    }
    let ratio = (later / next).clamp(0.0, 1.9);
    let fade = ((1.0 + 8.0 * ratio).sqrt() - 1.0) / 2.0;
    (fade * 100.0).clamp(10.0, 95.0)
}

fn mistake_curve(m: Tier) -> Mistake {
    let measured = match (
        slower_percent(m.p10, m.p1),
        slower_percent(m.p50, m.p1),
        slower_percent(m.p90, m.p1),
    ) {
        (Some(first), Some(next), Some(later)) => Mistake {
            first: first.max(0.0),
            next: next.max(0.0),
            fade: fade_from(next.max(0.0), later.max(0.0)),
        },
        _ => TYPICAL_MISTAKE,
    };
    let w = m.n as f64 / (m.n as f64 + PRIOR_MISTAKES);
    let mix = |a: f64, b: f64| a * w + b * (1.0 - w);
    Mistake {
        first: mix(measured.first, TYPICAL_MISTAKE.first).clamp(0.0, 300.0),
        next: mix(measured.next, TYPICAL_MISTAKE.next).clamp(0.0, 150.0),
        fade: mix(measured.fade, TYPICAL_MISTAKE.fade).clamp(10.0, 95.0),
    }
}

fn notice_ms(notice: Tier) -> f64 {
    let measured = if notice.p1 > 0.0 { notice.p1 } else { DEFAULT_NOTICE_MS };
    let w = notice.n as f64 / (notice.n as f64 + PRIOR_NOTICES);
    (measured * w + DEFAULT_NOTICE_MS * (1.0 - w)).clamp(300.0, 1500.0)
}

fn runner(tier: Tier, bump: Tier, mistake: Tier, notice: Tier, d: Defaults) -> Value {
    let curve = mistake_curve(mistake);
    let self_ms = blend(tier.p50, d.self_ms, tier.n).clamp(150.0, 1200.0);
    let fastest_prior = self_ms * d.fastest_ms / d.self_ms;
    let fastest = blend(tier.p1, fastest_prior, tier.n).clamp(self_ms * 0.5, self_ms * 0.95);
    let faster = blend(spread_percent(tier.p50, tier.p10), d.faster, tier.n).clamp(3.0, 30.0);
    let slower = blend(spread_percent(tier.p90, tier.p50), d.slower, tier.n).clamp(3.0, 40.0);
    json!({
        "selfReplyMs": self_ms.round(),
        "fastestSelfMs": fastest.round(),
        "jitterFasterPercent": faster.round(),
        "jitterSlowerPercent": slower.round(),
        "transitionBumpPercent": bump_percent(bump).round(),
        "recovery": "fade",
        "mistakeFirstPercent": curve.first.round(),
        "mistakeNextPercent": curve.next.round(),
        "mistakeFadePercent": curve.fade.round(),
        "noticeStrikeMs": notice_ms(notice).round(),
    })
}

fn ghosts_allowed(validation: &str, double: bool) -> bool {
    double && matches!(validation, "parity" | "by3")
}

fn candidates(threads: Vec<VisibleThread>, requested: &str, size: u8) -> Vec<VisibleThread> {
    let kind = if requested == NO_COUNTING {
        if size == 3 { "by3" } else { "parity" }.to_owned()
    } else {
        match threads.iter().find(|t| t.name == requested) {
            Some(t) if ghosts_allowed(&t.validation, t.double) => t.validation.clone(),
            _ => return Vec::new(),
        }
    };
    let mut out: Vec<VisibleThread> = threads
        .into_iter()
        .filter(|t| t.double && t.validation == kind)
        .collect();
    out.sort_by_key(|t| t.name != requested);
    out
}

fn pick_thread(options: &[VisibleThread], counts: &[(i64, u64)]) -> usize {
    let count_of = |t: &VisibleThread| counts.iter().find(|(id, _)| *id == t.id).map_or(0, |c| c.1);
    if count_of(&options[0]) >= OWN_THREAD_ENOUGH {
        return 0;
    }
    (0..options.len())
        .max_by_key(|&i| (count_of(&options[i]), std::cmp::Reverse(i)))
        .unwrap_or(0)
}

async fn busiest(
    state: &AppState,
    ch: &crate::config::PostSearch,
    mut options: Vec<VisibleThread>,
    uuid: &str,
    floor: u64,
) -> ApiResult<VisibleThread> {
    if options.len() > 1 {
        let ids: Vec<String> = options.iter().map(|t| t.id.to_string()).collect();
        let params: search::Params = vec![
            ("param_threads", format!("[{}]", ids.join(","))),
            ("param_uuid", uuid.to_owned()),
            ("param_floor", floor.to_string()),
        ];
        let body = search::run(&state.http, ch, THREADS_SQL.into(), &params)
            .await
            .map_err(unavailable)?;
        let counts: Vec<(i64, u64)> = body
            .lines()
            .filter_map(|l| {
                let (id, n) = l.split_once('\t')?;
                Some((id.parse().ok()?, n.parse().ok()?))
            })
            .collect();
        let chosen = pick_thread(&options, &counts);
        return Ok(options.swap_remove(chosen));
    }
    Ok(options.swap_remove(0))
}

fn inverted(color: &str) -> String {
    let hex = color.trim_start_matches('#');
    match u32::from_str_radix(hex, 16) {
        Ok(rgb) if hex.len() == 6 => format!("#{:06x}", 0xff_ffff - rgb),
        _ => "#ef4444".into(),
    }
}

fn now_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64)
}

async fn profile(
    State(state): State<AppState>,
    Authed(user): Authed,
    Path(username): Path<String>,
    q: Query,
) -> ApiResult<Reply> {
    let Some(ch) = state.cfg.post_search.clone() else {
        return Err(ApiError::status(StatusCode::SERVICE_UNAVAILABLE, STATS_DOWN));
    };
    let size: u8 = if q.str("size") == Some("3") { 3 } else { 2 };
    let thread_name = q.str("thread").unwrap_or_default().to_owned();
    let viewer = Some(super::ghost_presets::member(&state, &user).await?);
    let options = candidates(visible_threads(&state, viewer.as_ref()).await?, &thread_name, size);
    if options.is_empty() {
        return Err(ApiError::not_found(format!("Thread not found: {thread_name}")));
    }
    let counter = db::find_counter_by_username(&state, &username)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("Counter not found: {username}")))?;
    let uuid = counter["uuid"].as_str().unwrap_or_default().to_owned();
    let floor = now_us().saturating_sub(LOOKBACK_DAYS * 86_400 * 1_000_000);
    let thread = busiest(&state, &ch, options, &uuid, floor).await?;

    let key = format!("{}:{uuid}:{size}", thread.id);
    if let Some(hit) = CACHE.get(&key).filter(|h| h.0.elapsed() < TTL) {
        return Ok(reply((*hit.1).clone()));
    }

    let base: search::Params = vec![("param_thread", thread.id.to_string()), ("param_uuid", uuid.clone())];
    let mut cutoff_params = base.clone();
    cutoff_params.push(("param_floor", floor.to_string()));
    cutoff_params.push(("param_cap", (COUNT_CAP - 1).to_string()));
    let cutoff = search::run(&state.http, &ch, CUTOFF_SQL.into(), &cutoff_params)
        .await
        .map_err(unavailable)?
        .trim()
        .parse::<u64>()
        .unwrap_or(floor);
    let mut profile_params = base;
    profile_params.push(("param_from", cutoff.max(floor).to_string()));
    profile_params.push(("param_split", thread.split.map_or(0, |s| s.size).to_string()));
    profile_params.push(("param_offset", thread.split.map_or(0, |s| s.offset).to_string()));
    let body = search::run(&state.http, &ch, PROFILE_SQL.into(), &profile_params)
        .await
        .map_err(unavailable)?;
    let prior = typical(&state, &ch, thread.id, size).await;
    let Tiers {
        all,
        locked,
        bump,
        mistake,
        notice,
    } = parse_tiers(&body);

    let name = counter["name"]
        .as_str()
        .or(counter["username"].as_str())
        .unwrap_or(&username);
    let color = counter["color"].as_str().unwrap_or_default();
    let tier = if locked.n >= LOCKED_MIN_CYCLES { locked } else { all };
    let value = json!({
        "name": format!("evil {name}"),
        "thread": thread.name,
        "color": inverted(color),
        "enough": all.n >= MIN_CYCLES,
        "basis": if locked.n >= LOCKED_MIN_CYCLES { "locked" } else { "all" },
        "runner": runner(tier, bump, mistake, notice, prior),
        "typical": { "selfReplyMs": prior.self_ms.round(), "fastestSelfMs": prior.fastest_ms.round(), "jitterFasterPercent": prior.faster.round(), "jitterSlowerPercent": prior.slower.round() },
        "measured": {
            "all": all.json(),
            "locked": locked.json(),
            "transitions": { "n": bump.n, "normalMs": bump.p1, "transitionMs": bump.p10 },
            "notices": { "n": notice.n, "fastestMs": notice.p1, "typicalMs": notice.p10 },
            "mistakes": { "n": mistake.n, "normalMs": mistake.p1, "firstMs": mistake.p10, "nextMs": mistake.p50, "laterMs": mistake.p90 },
        },
    });
    let value = Arc::new(value);
    if CACHE.len() >= MAX_CACHED {
        CACHE.retain(|_, (at, _)| at.elapsed() < TTL);
    }
    CACHE.insert(key, (Instant::now(), value.clone()));
    Ok(reply((*value).clone()))
}

const STATS_DOWN: &str = "Counting stats are unavailable right now.";

fn unavailable(e: anyhow::Error) -> ApiError {
    tracing::warn!("ghost profile: {e:#}");
    ApiError::status(StatusCode::SERVICE_UNAVAILABLE, STATS_DOWN)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tier(n: u64, base: f64, first: f64, next: f64, later: f64) -> Tier {
        Tier {
            n,
            p1: base,
            p10: first,
            p50: next,
            p90: later,
        }
    }

    #[test]
    fn plenty_of_mistakes_use_the_counters_own_curve() {
        let c = mistake_curve(tier(100_000, 200.0, 400.0, 240.0, 215.0));
        assert!((c.first - 100.0).abs() < 1.0);
        assert!((c.next - 20.0).abs() < 1.0);
        assert!((c.fade - 50.0).abs() < 2.0);
    }

    #[test]
    fn notice_time_leans_on_the_default_with_few_corrections() {
        assert_eq!(notice_ms(Tier::default()), DEFAULT_NOTICE_MS);
        assert!((notice_ms(tier(10_000, 600.0, 800.0, 0.0, 0.0)) - 600.0).abs() < 2.0);
        assert_eq!(notice_ms(tier(10_000, 5000.0, 0.0, 0.0, 0.0)), 1500.0);
    }

    fn thread(id: i64, name: &str, validation: &str, double: bool) -> VisibleThread {
        VisibleThread {
            id,
            uuid: String::new(),
            double,
            validation: validation.into(),
            reset: false,
            counting: true,
            name: name.into(),
            title: String::new(),
            color: String::new(),
            split: None,
            milestone: None,
        }
    }

    fn threads() -> Vec<VisibleThread> {
        vec![
            thread(1, "main", "", false),
            thread(10, "odds_double", "parity", true),
            thread(11, "evens_double", "parity", true),
            thread(52, "no_counting", "", false),
            thread(95, "by_3_double", "by3", true),
        ]
    }

    fn names(options: &[VisibleThread]) -> Vec<&str> {
        options.iter().map(|t| t.name.as_str()).collect()
    }

    #[test]
    fn no_counting_measures_in_the_matching_threads() {
        assert_eq!(
            names(&candidates(threads(), "no_counting", 2)),
            ["odds_double", "evens_double"]
        );
        assert_eq!(names(&candidates(threads(), "no_counting", 3)), ["by_3_double"]);
        assert_eq!(
            names(&candidates(threads(), "evens_double", 2)),
            ["evens_double", "odds_double"]
        );
        assert!(candidates(threads(), "main", 2).is_empty());
    }

    #[test]
    fn a_counter_is_measured_where_they_count() {
        let options = candidates(threads(), "no_counting", 2);
        assert_eq!(pick_thread(&options, &[(11, 738_027)]), 1);
        assert_eq!(pick_thread(&options, &[(10, 1_000), (11, 738_027)]), 0);
        assert_eq!(pick_thread(&options, &[(10, 400), (11, 900)]), 1);
        assert_eq!(pick_thread(&options, &[]), 0);
    }

    #[test]
    fn typical_counter_comes_from_the_median_row() {
        let d = parse_typical("47\t290\t513\t20.6\t40.4\n", 2);
        assert_eq!(d.self_ms, 513.0);
        assert_eq!(d.fastest_ms, 290.0);
        assert_eq!(d.faster, 20.6);
        assert_eq!(d.slower, 40.4);
    }

    #[test]
    fn too_few_typical_counters_keep_the_fixed_fallback() {
        assert_eq!(parse_typical("3\t290\t513\t20\t40\n", 2), fixed_defaults(2));
        assert_eq!(parse_typical("0\tnan\tnan\tnan\tnan\n", 3), fixed_defaults(3));
        assert_eq!(parse_typical("", 2), fixed_defaults(2));
    }

    #[test]
    fn a_counter_with_no_cycles_is_the_typical_counter() {
        let typical = parse_typical("47\t290\t513\t20.6\t40.4\n", 2);
        let r = runner(
            Tier::default(),
            Tier::default(),
            Tier::default(),
            Tier::default(),
            typical,
        );
        assert_eq!(r["selfReplyMs"], 513.0);
        assert_eq!(r["fastestSelfMs"], 290.0);
        assert_eq!(r["jitterFasterPercent"], 21.0);
        assert_eq!(r["jitterSlowerPercent"], 40.0);
    }

    #[test]
    fn typical_defaults_are_remeasured_after_a_week() {
        let week = TYPICAL_TTL.as_secs();
        let stored = Stored::new(1_000, fixed_defaults(2));
        assert!(is_stale(None, 1_000));
        assert!(!is_stale(Some(stored), 1_000 + week - 1));
        assert!(is_stale(Some(stored), 1_000 + week));
    }

    #[test]
    fn stored_typical_survives_a_round_trip() {
        let stored = Stored::new(42, fixed_defaults(3));
        let back: Stored = serde_json::from_slice(&serde_json::to_vec(&stored).unwrap()).unwrap();
        assert_eq!(back, stored);
        assert_eq!(back.defaults(), fixed_defaults(3));
    }

    #[test]
    fn only_parity_and_by3_threads_have_ghosts() {
        assert_eq!(ghost_size("parity"), Some(2));
        assert_eq!(ghost_size("by3"), Some(3));
        assert_eq!(ghost_size("none"), None);
    }

    #[test]
    fn ghosts_only_where_double_posting_is_allowed() {
        assert!(ghosts_allowed("parity", true));
        assert!(ghosts_allowed("by3", true));
        assert!(!ghosts_allowed("parity", false));
        assert!(!ghosts_allowed("wait_2", false));
        assert!(!ghosts_allowed("wait_2", true));
    }

    #[test]
    fn few_mistakes_lean_on_typical() {
        assert_eq!(mistake_curve(tier(0, 200.0, 800.0, 400.0, 300.0)), TYPICAL_MISTAKE);
        assert_eq!(mistake_curve(Tier::default()), TYPICAL_MISTAKE);
    }
}

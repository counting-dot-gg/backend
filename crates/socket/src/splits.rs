use crate::app::App;
use crate::config::KPartTarget;
use crate::daily::uuid_ns;
use crate::db::{POST_COLS, post_from_row};
use crate::model::{Post, ThreadMeta};
use counting::js::parse_int;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Clone, Copy)]
pub enum Kind {
    Numeric,
    Letters,
    CountNumber { per_split: i64, per_get: i64 },
}

const NUMERIC: [&str; 13] = [
    "main",
    "slow",
    "bars",
    "parity",
    "yoco",
    "roulette",
    "tslc",
    "randomhour",
    "randomminute",
    "waitx",
    "1inx",
    "wait_2",
    "fast_tslc",
];

pub fn rule(t: &ThreadMeta) -> Option<Kind> {
    let vt = t.validation_type.as_str();
    if NUMERIC.contains(&vt) {
        return Some(Kind::Numeric);
    }
    if vt == "letters" {
        return Some(Kind::Letters);
    }
    let (per_split, per_get) = match vt {
        "alphanumerics" => (36, 36),
        "base62" => (62, 62),
        "base64" => (64, 16),
        "coordinates" | "wave" | "incremental_odds" | "username" | "roman" | "words" => (100, 10),
        "mayan" => (20, 20),
        "permutations" | "factoradic" => (120, 6),
        "dates" => (487, 3),
        "military" | "time" => (60, 15),
        "binary" | "hexadecimal" | "quaternary" | "octonary" => (64, 16),
        "ternary" | "nonary" => (81, 9),
        "quinary" => (125, 5),
        "senary" => (108, 12),
        "septenary" => (49, 21),
        "no_repdigits" => (29, 29),
        _ => (
            t.row.get("countsPerSplit").and_then(|v| v.as_i64()).unwrap_or(0),
            t.row.get("splitsPerGet").and_then(|v| v.as_i64()).unwrap_or(0),
        ),
    };
    (per_split > 0 && per_get > 0).then_some(Kind::CountNumber { per_split, per_get })
}

fn odd_thread(t: &ThreadMeta) -> bool {
    t.name == "odds" || t.name == "odds_double"
}

pub fn is_boundary(t: &ThreadMeta, kind: Kind, post: &Post) -> bool {
    match kind {
        Kind::Numeric => {
            let c = post.raw_count.as_deref().map_or(f64::NAN, |r| parse_int(r, None));
            c % 100.0 == 0.0 || (odd_thread(t) && c % 100.0 == 1.0)
        }
        Kind::Letters => post.raw_count.as_deref().is_some_and(|r| r.ends_with('A')),
        Kind::CountNumber { per_split, .. } => post.valid_count_number.is_some_and(|n| n > 1 && n % per_split == 0),
    }
}

fn counts_per_split(t: &ThreadMeta, kind: Kind) -> i64 {
    match kind {
        Kind::Numeric if odd_thread(t) => 50,
        Kind::Numeric => 100,
        Kind::Letters => 26,
        Kind::CountNumber { per_split, .. } => per_split,
    }
}

pub fn spawn(app: &Arc<App>, thread: ThreadMeta, post: Post, kind: Kind, target: Option<KPartTarget>) {
    let app = app.clone();
    tokio::spawn(async move {
        match run(&app, &thread, &post, kind).await {
            Ok(Some(mut outcome)) => {
                for split in &mut outcome.emits {
                    add_counters(&app, &thread, split).await;
                }
                deliver(&app, &thread, &post, outcome, target).await
            }
            Ok(None) => {}
            Err(e) => tracing::warn!("splits for {} in {}: {e:#}", post.uuid, thread.name),
        }
    });
}

struct Outcome {
    emits: Vec<Value>,
    get: Option<Get>,
}

struct Get {
    splits: Vec<i64>,
    reached: String,
    replay: String,
}

pub fn js_round(x: f64) -> i64 {
    (x + 0.5).floor() as i64
}

fn ts(p: &Post) -> f64 {
    p.timestamp.parse().unwrap_or(f64::NAN)
}

fn thread_start(t: &ThreadMeta) -> f64 {
    (uuid_ns(&t.uuid) / 1000) as f64 / 1000.0
}

pub fn replay_path(thread_name: &str, start: Option<i64>, end: Option<i64>) -> String {
    let from = start.filter(|s| *s > 0).unwrap_or(1);
    let end = end.map_or("null".to_owned(), |e| e.to_string());
    format!(
        "/replay/{}?startValidCountNumber={from}&endValidCountNumber={end}",
        encode_uri_component(thread_name)
    )
}

fn encode_uri_component(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub fn letters_to_decimal(letters: &str) -> i64 {
    let n = parse_int(letters, None);
    if letters.is_empty() || (n.is_finite() && n != 0.0) {
        return 0;
    }
    letters
        .encode_utf16()
        .fold(0i64, |acc, c| acc * 26 + (c as i64 - 65 + 1))
}

pub fn decimal_to_letters(mut n: i64) -> String {
    let mut out = Vec::new();
    while n > 0 {
        out.push(char::from(b'A' + ((n - 1) % 26) as u8));
        n = (n - 1) / 26;
    }
    out.iter().rev().collect()
}

async fn by_raw(app: &App, t: &ThreadMeta, raw: &str) -> anyhow::Result<Option<Post>> {
    let sql = format!(
        "SELECT {POST_COLS} FROM post WHERE threadId = ? AND rawCount = ? AND isValidCount = 1 ORDER BY id DESC LIMIT 1"
    );
    let row = sqlx::query(&sql).bind(t.id).bind(raw).fetch_optional(&app.pool).await?;
    Ok(row.as_ref().map(post_from_row))
}

async fn last_mistake(app: &App, t: &ThreadMeta) -> anyhow::Result<Option<Post>> {
    if !t.reset_on_mistakes {
        return Ok(None);
    }
    let sql = format!(
        "SELECT {POST_COLS} FROM post WHERE threadId = ? AND isCount = 1 AND isValidCount = 0 ORDER BY id DESC LIMIT 1"
    );
    let row = sqlx::query(&sql).bind(t.id).fetch_optional(&app.pool).await?;
    Ok(row.as_ref().map(post_from_row))
}

async fn first_valid_after(app: &App, t: &ThreadMeta, mistake: &Post) -> anyhow::Result<Option<i64>> {
    let n: Option<Option<i64>> = sqlx::query_scalar(
        "SELECT validCountNumber FROM post WHERE threadId = ? AND isValidCount = 1          AND id > (SELECT id FROM post WHERE uuid = ? LIMIT 1) ORDER BY id LIMIT 1",
    )
    .bind(t.id)
    .bind(&mistake.uuid)
    .fetch_optional(&app.pool)
    .await?;
    Ok(n.flatten())
}

async fn by_numbers(app: &App, t: &ThreadMeta, numbers: &[i64]) -> anyhow::Result<HashMap<i64, Post>> {
    let mut out = HashMap::new();
    if numbers.is_empty() {
        return Ok(out);
    }
    let marks = vec!["?"; numbers.len()].join(", ");
    let sql = format!(
        "SELECT {POST_COLS} FROM post WHERE threadId = ? AND isValidCount = 1 AND validCountNumber IN ({marks}) ORDER BY id ASC"
    );
    let mut q = sqlx::query(&sql).bind(t.id);
    for n in numbers {
        q = q.bind(n);
    }
    for row in q.fetch_all(&app.pool).await? {
        let p = post_from_row(&row);
        if let Some(n) = p.valid_count_number {
            out.entry(n).or_insert(p);
        }
    }
    Ok(out)
}

fn split_json(post: &Post, thread: &ThreadMeta, number: String, split: i64, start: Option<i64>) -> Value {
    json!({
        "number": number,
        "split": split,
        "validCountNumber": post.valid_count_number,
        "startValidCountNumber": start,
        "replay": replay_path(&thread.name, start, post.valid_count_number),
        "at": ts(post) as i64,
    })
}

const MOST_COUNTERS: i64 = 12;
const LONGEST_SPAN: i64 = 30_000;

fn counters_range(split: &Value) -> Option<(i64, i64)> {
    let end = split["validCountNumber"].as_i64()?;
    let start = split["startValidCountNumber"].as_i64().unwrap_or(0);
    Some((start.max(end - LONGEST_SPAN), end))
}

fn qualified(counts: Vec<(String, i64)>) -> Vec<String> {
    let top = counts.iter().map(|(_, c)| *c).max().unwrap_or(0);
    counts
        .into_iter()
        .filter(|(_, c)| top > 0 && *c * 4 >= top)
        .take(MOST_COUNTERS as usize)
        .map(|(uuid, _)| uuid)
        .collect()
}

async fn add_counters(app: &App, t: &ThreadMeta, split: &mut Value) {
    let Some((after, end)) = counters_range(split) else {
        return;
    };
    let found: Result<Vec<(String, i64)>, _> = sqlx::query_as(
        "SELECT authorUUID, COUNT(*) AS c FROM post WHERE threadId = ? AND isValidCount = 1 \
         AND validCountNumber > ? AND validCountNumber <= ? \
         GROUP BY authorUUID ORDER BY c DESC, MIN(id) ASC",
    )
    .bind(t.id)
    .bind(after)
    .bind(end)
    .fetch_all(&app.pool)
    .await;
    match found {
        Ok(counts) => split["counters"] = json!(qualified(counts)),
        Err(e) => tracing::warn!("split counters in {}: {e:#}", t.name),
    }
}

struct Span {
    first: f64,
    start: Option<Post>,
    first_valid: Option<i64>,
}

impl Span {
    fn start_vcn(&self) -> Option<i64> {
        self.first_valid
            .or_else(|| self.start.as_ref().and_then(|p| p.valid_count_number))
    }
}

fn get_outcome(thread: &ThreadMeta, post: &Post, span: Span, middle: Vec<Post>, suffix: &str) -> Outcome {
    let mut stamps = vec![span.first];
    let mut splits = Vec::new();
    for p in &middle {
        splits.push(js_round(ts(p) - stamps[stamps.len() - 1]));
        stamps.push(ts(p));
    }
    splits.push(js_round(ts(post) - stamps[stamps.len() - 1]));
    splits.push(js_round(ts(post) - stamps[0]));
    let start_vcn = span.start_vcn();
    let previous = middle.last().or(span.start.as_ref()).and_then(|p| p.valid_count_number);
    let raw = post.raw_count.clone().unwrap_or_default();
    let emits = vec![
        split_json(post, thread, raw.clone(), splits[splits.len() - 2], previous),
        split_json(
            post,
            thread,
            format!("{raw} ({suffix})"),
            splits[splits.len() - 1],
            start_vcn,
        ),
    ];
    Outcome {
        emits,
        get: Some(Get {
            splits,
            reached: raw,
            replay: replay_path(&thread.name, start_vcn, post.valid_count_number),
        }),
    }
}

fn single_outcome(thread: &ThreadMeta, post: &Post, span: Span) -> Outcome {
    let from = span.start.as_ref().map_or(span.first, ts);
    let start_vcn = span.start_vcn();
    let split = js_round(ts(post) - from);
    Outcome {
        emits: vec![split_json(
            post,
            thread,
            post.raw_count.clone().unwrap_or_default(),
            split,
            start_vcn,
        )],
        get: None,
    }
}

async fn opening(app: &App, t: &ThreadMeta) -> anyhow::Result<Span> {
    let start = last_mistake(app, t).await?;
    let first = start.as_ref().map_or_else(|| thread_start(t), ts);
    let first_valid = match &start {
        Some(mistake) => first_valid_after(app, t, mistake).await?,
        None => None,
    };
    Ok(Span {
        first,
        start,
        first_valid,
    })
}

async fn span_at(app: &App, t: &ThreadMeta, raw: &str) -> anyhow::Result<Option<Span>> {
    Ok(by_raw(app, t, raw).await?.map(|p| Span {
        first: ts(&p),
        start: Some(p),
        first_valid: None,
    }))
}

async fn run(app: &App, t: &ThreadMeta, post: &Post, kind: Kind) -> anyhow::Result<Option<Outcome>> {
    let raw = post.raw_count.clone().unwrap_or_default();
    match kind {
        Kind::Numeric => {
            let n = parse_int(&raw, None);
            if !n.is_finite() {
                return Ok(None);
            }
            let n = n as i64;
            let odd = odd_thread(t);
            if n % 1000 == 0 || (odd && n % 1000 == 1) {
                let span = if n - 1000 < 1 {
                    opening(app, t).await?
                } else {
                    let Some(s) = span_at(app, t, &(n - 1000).to_string()).await? else {
                        return Ok(None);
                    };
                    s
                };
                let mut middle = Vec::new();
                for i in 1..10 {
                    let Some(p) = by_raw(app, t, &(n - 1000 + 100 * i).to_string()).await? else {
                        return Ok(None);
                    };
                    middle.push(p);
                }
                Ok(Some(get_outcome(t, post, span, middle, "K")))
            } else {
                let span = if n - 100 < 1 {
                    opening(app, t).await?
                } else {
                    let Some(s) = span_at(app, t, &(n - 100).to_string()).await? else {
                        return Ok(None);
                    };
                    s
                };
                Ok(Some(single_outcome(t, post, span)))
            }
        }
        Kind::Letters => {
            let d = letters_to_decimal(&raw);
            if raw.ends_with("AA") {
                let span = if raw == "AAA" {
                    opening(app, t).await?
                } else {
                    let Some(s) = span_at(app, t, &decimal_to_letters(d - 676)).await? else {
                        return Ok(None);
                    };
                    s
                };
                let mut middle = Vec::new();
                for i in 1..26 {
                    let Some(p) = by_raw(app, t, &decimal_to_letters(d - 676 + 26 * i)).await? else {
                        return Ok(None);
                    };
                    middle.push(p);
                }
                Ok(Some(get_outcome(t, post, span, middle, "K")))
            } else {
                let span = if raw == "AA" {
                    opening(app, t).await?
                } else {
                    let Some(s) = span_at(app, t, &decimal_to_letters(d - 26)).await? else {
                        return Ok(None);
                    };
                    s
                };
                Ok(Some(single_outcome(t, post, span)))
            }
        }
        Kind::CountNumber { per_split, per_get } => {
            if t.reset_on_mistakes {
                return Ok(None);
            }
            let Some(vcn) = post.valid_count_number else {
                return Ok(None);
            };
            let get_number = per_split * per_get;
            if vcn % get_number == 0 {
                let base = vcn - get_number;
                let mut wanted: Vec<i64> = (1..per_get).map(|i| base + per_split * i).collect();
                if base >= 1 {
                    wanted.insert(0, base);
                }
                wanted.retain(|n| *n >= 1);
                let mut found = by_numbers(app, t, &wanted).await?;
                let span = if base < 1 {
                    Span {
                        first: thread_start(t),
                        start: None,
                        first_valid: None,
                    }
                } else {
                    let Some(p) = found.remove(&base) else {
                        return Ok(None);
                    };
                    Span {
                        first: ts(&p),
                        start: Some(p),
                        first_valid: None,
                    }
                };
                let mut middle = Vec::new();
                for i in 1..per_get {
                    let Some(p) = found.remove(&(base + per_split * i)) else {
                        return Ok(None);
                    };
                    middle.push(p);
                }
                Ok(Some(get_outcome(t, post, span, middle, "Get")))
            } else {
                let span = if vcn - per_split < 1 {
                    Span {
                        first: thread_start(t),
                        start: None,
                        first_valid: None,
                    }
                } else {
                    let row = by_numbers(app, t, &[vcn - per_split]).await?.remove(&(vcn - per_split));
                    let Some(p) = row else { return Ok(None) };
                    Span {
                        first: ts(&p),
                        start: Some(p),
                        first_valid: None,
                    }
                };
                Ok(Some(single_outcome(t, post, span)))
            }
        }
    }
}

pub async fn backfill(app: &App, t: &ThreadMeta, keep: usize) -> Vec<Value> {
    let Some(kind) = rule(t) else { return Vec::new() };
    match recent(app, t, kind, keep).await {
        Ok(found) => found,
        Err(e) => {
            tracing::warn!("split backfill in {}: {e:#}", t.name);
            Vec::new()
        }
    }
}

fn prefilter(kind: Kind) -> String {
    match kind {
        Kind::Numeric => "AND (rawCount LIKE '%00' OR rawCount LIKE '%01')".to_owned(),
        Kind::Letters => "AND rawCount LIKE '%A'".to_owned(),
        Kind::CountNumber { per_split, .. } => format!("AND MOD(validCountNumber, {per_split}) = 0"),
    }
}

async fn recent(app: &App, t: &ThreadMeta, kind: Kind, keep: usize) -> anyhow::Result<Vec<Value>> {
    let top: Option<i64> =
        sqlx::query_scalar("SELECT MAX(validCountNumber) FROM post WHERE threadId = ? AND isValidCount = 1")
            .bind(t.id)
            .fetch_one(&app.pool)
            .await?;
    let Some(top) = top else { return Ok(Vec::new()) };
    let floor = top - (keep as i64 + 10) * counts_per_split(t, kind);
    let sql = format!(
        "SELECT {POST_COLS} FROM post WHERE threadId = ? AND isValidCount = 1 AND validCountNumber > ? {} ORDER BY validCountNumber ASC",
        prefilter(kind)
    );
    let rows = sqlx::query(&sql).bind(t.id).bind(floor).fetch_all(&app.pool).await?;
    let mut found = Vec::new();
    for post in rows.iter().map(post_from_row).filter(|p| is_boundary(t, kind, p)) {
        if let Some(outcome) = run(app, t, &post, kind).await? {
            found.extend(outcome.emits);
        }
    }
    found.reverse();
    found.truncate(keep);
    for split in &mut found {
        add_counters(app, t, split).await;
    }
    Ok(found)
}

async fn deliver(app: &Arc<App>, t: &ThreadMeta, post: &Post, outcome: Outcome, target: Option<KPartTarget>) {
    let tj = t.to_json();
    for split in &outcome.emits {
        crate::commands::emit_splits(app, &tj, split).await;
    }
    let Some(get) = outcome.get else { return };
    app.add_xp(&post.author_uuid, if t.allow_double_posts { 150 } else { 500 })
        .await;
    if let Some(target) = target {
        app.bot.emit(
            "kpartAlert",
            json!({
                "channelID": target.channel,
                "kPartRole": target.role,
                "title": format!("{} just reached {}", crate::ggbot::thread_title(t), get.reached),
                "threadName": t.name,
                "replay": get.replay,
                "splits": get.splits,
            }),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn letters_round_trip() {
        assert_eq!(letters_to_decimal("A"), 1);
        assert_eq!(letters_to_decimal("AA"), 27);
        assert_eq!(decimal_to_letters(27), "AA");
        assert_eq!(decimal_to_letters(letters_to_decimal("ZZ") + 1), "AAA");
        assert_eq!(letters_to_decimal("12"), 0);
    }

    #[test]
    fn js_rounding_goes_up_at_half() {
        assert_eq!(js_round(2.5), 3);
        assert_eq!(js_round(-2.5), -2);
    }

    #[test]
    fn counters_cover_the_split_but_never_an_unbounded_range() {
        assert_eq!(
            counters_range(&json!({ "validCountNumber": 1000, "startValidCountNumber": 900 })),
            Some((900, 1000))
        );
        assert_eq!(counters_range(&json!({ "validCountNumber": 100 })), Some((0, 100)));
        assert_eq!(
            counters_range(&json!({ "validCountNumber": 100_000, "startValidCountNumber": null })),
            Some((70_000, 100_000))
        );
        assert_eq!(counters_range(&json!({ "number": "100" })), None);
    }

    #[test]
    fn only_counters_with_a_quarter_of_the_top_share_qualify() {
        let counts = vec![
            ("a".to_owned(), 60),
            ("b".to_owned(), 25),
            ("c".to_owned(), 15),
            ("d".to_owned(), 14),
        ];
        assert_eq!(qualified(counts), vec!["a", "b", "c"]);
        assert!(qualified(vec![]).is_empty());
    }

    #[test]
    fn replay_starts_at_one_without_a_start() {
        assert_eq!(
            replay_path("main thread", None, Some(5000)),
            "/replay/main%20thread?startValidCountNumber=1&endValidCountNumber=5000"
        );
    }
}

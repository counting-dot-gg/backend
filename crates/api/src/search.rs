use crate::config::PostSearch;
use anyhow::{Context, Result, bail};
use post_codec::Flag;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub const MAX_NEEDLE_CHARS: usize = 200;
pub const MAX_RAW_COUNT_CHARS: usize = 100;
pub const MAX_AUTHORS: usize = 20;
pub const PAGE_SIZES: [u32; 3] = [25, 50, 100];
const SHALLOW_OFFSET: u64 = 10_000;
const BUCKET_IDS: u64 = 100_000;
const TIMEOUT: Duration = Duration::from_secs(6);
const POST: &str = "post";
const HOUR_US: u64 = 3_600_000_000;
const COMMENTS: &str = "post_comment";
const COPY_CHECK_EVERY: Duration = Duration::from_secs(60);

static COMMENTS_READY: Mutex<Option<(Instant, bool)>> = Mutex::new(None);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Match {
    Contains,
    Word,
    Exact,
}

impl Match {
    pub fn parse(s: Option<&str>) -> Match {
        match s {
            Some("word") => Match::Word,
            Some("exact") => Match::Exact,
            _ => Match::Contains,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RawMatch {
    Exact,
    Contains,
}

impl RawMatch {
    pub fn parse(s: Option<&str>) -> RawMatch {
        match s {
            Some("contains") => RawMatch::Contains,
            _ => RawMatch::Exact,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    Newest,
    Oldest,
}

impl Order {
    fn sql(self) -> &'static str {
        match self {
            Order::Newest => "DESC",
            Order::Oldest => "ASC",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Comment {
        needle: String,
        matching: Match,
        case_sensitive: bool,
    },
    Number {
        min: Option<i64>,
        max: Option<i64>,
    },
    RawCount {
        value: String,
        matching: RawMatch,
        case_sensitive: bool,
    },
}

#[derive(Debug, Clone)]
pub struct Filters {
    pub target: Target,
    pub threads: Vec<i64>,
    pub authors: Vec<String>,
    pub from_us: Option<u64>,
    pub to_us: Option<u64>,
    pub include_deleted: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct Page {
    pub order: Order,
    pub size: u32,
    pub offset: u64,
}

#[derive(Debug, Default)]
pub struct Found {
    pub ids: Vec<u64>,
    pub total: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct IdWindow {
    lo: u64,
    hi: u64,
    offset: u64,
}

pub(crate) type Params = Vec<(&'static str, String)>;

pub fn clamp_needle(needle: &str) -> String {
    needle.trim().chars().take(MAX_NEEDLE_CHARS).collect()
}

pub fn clamp_raw_count(raw: &str) -> String {
    raw.trim().chars().take(MAX_RAW_COUNT_CHARS).collect()
}

pub fn page_size(requested: Option<u64>) -> u32 {
    requested
        .and_then(|n| PAGE_SIZES.into_iter().find(|s| u64::from(*s) == n))
        .unwrap_or(PAGE_SIZES[0])
}

pub fn valid_authors(requested: Vec<String>) -> Option<Vec<String>> {
    if requested.is_empty() {
        return Some(Vec::new());
    }
    let valid: Vec<String> = requested.into_iter().filter(|a| is_uuid(a)).take(MAX_AUTHORS).collect();
    (!valid.is_empty()).then_some(valid)
}

pub fn is_uuid(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.chars().all(|c| c.is_ascii_hexdigit() || c == '-')
}

fn hidden_flags(target: &Target) -> u32 {
    match target {
        Target::Comment { .. } => Flag::Deleted.bit() | Flag::CommentDeleted.bit(),
        Target::Number { .. } | Target::RawCount { .. } => Flag::Deleted.bit(),
    }
}

fn single_ascii_token(needle: &str) -> bool {
    !needle.is_empty() && needle.chars().all(|c| c.is_ascii_alphanumeric())
}

fn regex_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for c in s.chars() {
        if r"\.+*?()|[]{}^$-#&~".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

fn word_regex(needle: &str, case_sensitive: bool) -> String {
    let flags = if case_sensitive { "" } else { "(?i)" };
    format!(r"{flags}(^|[^\pL\pN])(?:{})($|[^\pL\pN])", regex_escape(needle))
}

pub(crate) fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

pub(crate) fn string_array(items: &[String]) -> String {
    format!("[{}]", items.iter().map(|s| quote(s)).collect::<Vec<_>>().join(","))
}

pub(crate) fn number_array(items: &[i64]) -> String {
    format!("[{}]", items.iter().map(i64::to_string).collect::<Vec<_>>().join(","))
}

fn case_variants(value: &str) -> Vec<String> {
    let mut v = vec![value.to_owned(), value.to_lowercase(), value.to_uppercase()];
    v.sort();
    v.dedup();
    v
}

fn contains_sql(case_sensitive: bool) -> &'static str {
    if case_sensitive {
        "position(comment, {needle:String}) > 0"
    } else {
        "positionCaseInsensitiveUTF8(comment, {needle:String}) > 0"
    }
}

fn comment_conditions(
    needle: &str,
    matching: Match,
    case_sensitive: bool,
    conds: &mut Vec<&'static str>,
    params: &mut Params,
) {
    if needle.is_empty() {
        conds.push("bitAnd(flags, {has_comment:UInt32}) != 0");
        params.push(("param_has_comment", Flag::HasComment.bit().to_string()));
        return;
    }
    params.push(("param_needle", needle.to_owned()));
    match matching {
        Match::Contains => conds.push(contains_sql(case_sensitive)),
        Match::Word if single_ascii_token(needle) => conds.push(if case_sensitive {
            "hasToken(comment, {needle:String})"
        } else {
            "hasTokenCaseInsensitive(comment, {needle:String})"
        }),
        Match::Word => {
            conds.push(contains_sql(case_sensitive));
            conds.push("match(comment, {word:String})");
            params.push(("param_word", word_regex(needle, case_sensitive)));
        }
        Match::Exact => conds.push(if case_sensitive {
            "trimBoth(comment) = {needle:String}"
        } else {
            "lowerUTF8(trimBoth(comment)) = lowerUTF8({needle:String})"
        }),
    }
}

fn valid_count(conds: &mut Vec<&'static str>, params: &mut Params) {
    conds.push("bitAnd(flags, {valid:UInt32}) != 0");
    params.push(("param_valid", Flag::Valid.bit().to_string()));
}

fn raw_count_conditions(
    value: &str,
    matching: RawMatch,
    case_sensitive: bool,
    conds: &mut Vec<&'static str>,
    params: &mut Params,
) {
    params.push(("param_raw_stored", Flag::RawCountRaw.bit().to_string()));
    match matching {
        RawMatch::Exact => {
            conds.push(
                "((bitAnd(flags, {raw_kept:UInt32}) = 0 AND countContent IN {raw:Array(String)}) \
                 OR (bitAnd(flags, {raw_stored:UInt32}) != 0 AND rawCountRaw IN {raw:Array(String)}))",
            );
            params.push((
                "param_raw_kept",
                (Flag::RawCountRaw.bit() | Flag::RawCountNull.bit()).to_string(),
            ));
            let values = if case_sensitive {
                vec![value.to_owned()]
            } else {
                case_variants(value)
            };
            params.push(("param_raw", string_array(&values)));
        }
        RawMatch::Contains => {
            conds.push("bitAnd(flags, {raw_null:UInt32}) = 0");
            conds.push(if case_sensitive {
                "position(if(bitAnd(flags, {raw_stored:UInt32}) != 0, rawCountRaw, countContent), {raw_needle:String}) > 0"
            } else {
                "positionCaseInsensitiveUTF8(if(bitAnd(flags, {raw_stored:UInt32}) != 0, rawCountRaw, countContent), {raw_needle:String}) > 0"
            });
            params.push(("param_raw_null", Flag::RawCountNull.bit().to_string()));
            params.push(("param_raw_needle", value.to_owned()));
        }
    }
}

fn target_conditions(target: &Target, conds: &mut Vec<&'static str>, params: &mut Params) {
    match target {
        Target::Comment {
            needle,
            matching,
            case_sensitive,
        } => comment_conditions(needle, *matching, *case_sensitive, conds, params),
        Target::Number { min, max } => {
            valid_count(conds, params);
            if let Some(min) = min {
                conds.push("validCountNumber >= {min:Int64}");
                conds.push("pos >= {min:Int64}");
                params.push(("param_min", min.to_string()));
            }
            if let Some(max) = max {
                conds.push("validCountNumber <= {max:Int64}");
                conds.push("pos <= {max:Int64}");
                params.push(("param_max", max.to_string()));
            }
        }
        Target::RawCount {
            value,
            matching,
            case_sensitive,
        } => {
            valid_count(conds, params);
            raw_count_conditions(value, *matching, *case_sensitive, conds, params);
        }
    }
}

fn where_clause(f: &Filters, window: Option<IdWindow>) -> (String, Params) {
    let mut conds = vec!["threadId IN {threads:Array(UInt16)}"];
    let mut params = vec![("param_threads", number_array(&f.threads))];
    target_conditions(&f.target, &mut conds, &mut params);
    if !f.include_deleted {
        conds.push("bitAnd(flags, {hidden:UInt32}) = 0");
        params.push(("param_hidden", hidden_flags(&f.target).to_string()));
    }
    if !f.authors.is_empty() {
        conds.push("authorUUID IN {authors:Array(String)}");
        params.push(("param_authors", string_array(&f.authors)));
    }
    if let Some(from) = f.from_us {
        conds.push("tsUs >= {from:UInt64}");
        params.push(("param_from", from.to_string()));
    }
    if let Some(to) = f.to_us {
        conds.push("tsUs < {to:UInt64}");
        params.push(("param_to", to.to_string()));
    }
    if let Some(w) = window {
        conds.push("id >= {window_lo:UInt64} AND id < {window_hi:UInt64}");
        params.push(("param_window_lo", w.lo.to_string()));
        params.push(("param_window_hi", w.hi.to_string()));
    }
    (conds.join(" AND "), params)
}

async fn comments_ready(http: &reqwest::Client, cfg: &PostSearch) -> bool {
    if let Some((at, ready)) = *COMMENTS_READY.lock().unwrap()
        && at.elapsed() < COPY_CHECK_EVERY
    {
        return ready;
    }
    let ready = run(http, cfg, format!("EXISTS TABLE {COMMENTS} FORMAT TSV"), &Vec::new())
        .await
        .is_ok_and(|b| b.trim() == "1");
    *COMMENTS_READY.lock().unwrap() = Some((Instant::now(), ready));
    ready
}

async fn source(http: &reqwest::Client, cfg: &PostSearch, target: &Target) -> &'static str {
    match target {
        Target::Comment { .. } if comments_ready(http, cfg).await => COMMENTS,
        _ => POST,
    }
}

fn ids_sql(table: &str, where_sql: &str, order: Order, size: u32, offset: u64) -> String {
    format!(
        "SELECT id FROM {table} WHERE {where_sql} ORDER BY id {} LIMIT {size} OFFSET {offset} FORMAT TSV",
        order.sql()
    )
}

fn count_sql(table: &str, where_sql: &str) -> String {
    format!("SELECT count() FROM {table} WHERE {where_sql} FORMAT TSV")
}

fn histogram_sql(table: &str, where_sql: &str) -> String {
    format!(
        "SELECT intDiv(id, {BUCKET_IDS}) AS bucket, count() FROM {table} WHERE {where_sql} GROUP BY bucket ORDER BY bucket FORMAT TSV"
    )
}

fn locate(histogram: &[(u64, u64)], order: Order, offset: u64, size: u64) -> Option<IdWindow> {
    let walk: Box<dyn Iterator<Item = &(u64, u64)>> = match order {
        Order::Newest => Box::new(histogram.iter().rev()),
        Order::Oldest => Box::new(histogram.iter()),
    };
    let mut before = 0;
    let mut first = None;
    let mut last = 0;
    for &(bucket, n) in walk {
        match first {
            None if before + n > offset => {
                first = Some((bucket, offset - before));
                last = bucket;
                before = n;
            }
            None => before += n,
            Some((_, inner)) => {
                if before >= inner + size {
                    break;
                }
                last = bucket;
                before += n;
            }
        }
    }
    let (start, inner) = first?;
    let (lo_bucket, hi_bucket) = (start.min(last), start.max(last));
    Some(IdWindow {
        lo: lo_bucket * BUCKET_IDS,
        hi: (hi_bucket + 1) * BUCKET_IDS,
        offset: inner,
    })
}

pub(crate) async fn run(http: &reqwest::Client, cfg: &PostSearch, sql: String, params: &Params) -> Result<String> {
    let _slot = cfg.slots.acquire().await.context("clickhouse slots closed")?;
    let head: String = sql.chars().take(90).collect();
    let res = http
        .post(&cfg.url)
        .query(&[("database", cfg.database.as_str())])
        .query(params)
        .basic_auth(&cfg.user, Some(&cfg.password))
        .body(sql)
        .timeout(TIMEOUT)
        .send()
        .await
        .context("clickhouse unreachable")?;
    let status = res.status();
    if let Some(summary) = res.headers().get("x-clickhouse-summary").and_then(|v| v.to_str().ok()) {
        tracing::debug!(target: "clickhouse_query", "{summary} {head}");
    }
    let body = res.text().await.context("clickhouse body")?;
    if !status.is_success() {
        bail!("clickhouse {status}: {}", body.lines().next().unwrap_or_default());
    }
    Ok(body)
}

fn parse_ids(body: &str) -> Result<Vec<u64>> {
    let mut ids: Vec<u64> = Vec::new();
    for line in body.lines().filter(|l| !l.is_empty()) {
        let id = line.parse().with_context(|| format!("clickhouse returned {line:?}"))?;
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    Ok(ids)
}

fn parse_histogram(body: &str) -> Result<Vec<(u64, u64)>> {
    body.lines()
        .filter(|l| !l.is_empty())
        .map(|l| {
            let (bucket, n) = l.split_once('\t').with_context(|| format!("histogram row {l:?}"))?;
            Ok((bucket.parse()?, n.parse()?))
        })
        .collect()
}

async fn page_ids(
    http: &reqwest::Client,
    cfg: &PostSearch,
    table: &str,
    f: &Filters,
    page: Page,
    window: Option<IdWindow>,
) -> Result<Vec<u64>> {
    let (where_sql, params) = where_clause(f, window);
    let offset = window.map_or(page.offset, |w| w.offset);
    parse_ids(
        &run(
            http,
            cfg,
            ids_sql(table, &where_sql, page.order, page.size, offset),
            &params,
        )
        .await?,
    )
}

async fn count(http: &reqwest::Client, cfg: &PostSearch, table: &str, f: &Filters) -> Result<u64> {
    let (where_sql, params) = where_clause(f, None);
    let body = run(http, cfg, count_sql(table, &where_sql), &params).await?;
    body.trim()
        .parse()
        .with_context(|| format!("clickhouse count {body:?}"))
}

fn rollup_total(f: &Filters) -> Option<(String, Params)> {
    if f.include_deleted || f.target != (Target::Number { min: None, max: None }) {
        return None;
    }
    let whole_hours = |us: Option<u64>| us.is_none_or(|u| u % HOUR_US == 0);
    if !whole_hours(f.from_us) || !whole_hours(f.to_us) {
        return None;
    }
    let mut conds = vec!["threadId IN {threads:Array(UInt16)}"];
    let mut params = vec![("param_threads", number_array(&f.threads))];
    if !f.authors.is_empty() {
        conds.push("authorUUID IN {authors:Array(String)}");
        params.push(("param_authors", string_array(&f.authors)));
    }
    if let Some(from) = f.from_us {
        conds.push("hour >= toDateTime(intDiv({from:UInt64}, 1000000), 'America/New_York')");
        params.push(("param_from", from.to_string()));
    }
    if let Some(to) = f.to_us {
        conds.push("hour < toDateTime(intDiv({to:UInt64}, 1000000), 'America/New_York')");
        params.push(("param_to", to.to_string()));
    }
    let hours = if f.authors.is_empty() {
        crate::query::LIVE_HOURS
    } else {
        crate::query::MY_HOURS
    };
    Some((
        format!(
            "SELECT sum(counts) FROM {hours} WHERE {} FORMAT TSV",
            conds.join(" AND ")
        ),
        params,
    ))
}

async fn total(http: &reqwest::Client, cfg: &PostSearch, table: &str, f: &Filters) -> Result<u64> {
    if let Some((sql, params)) = rollup_total(f) {
        match run(http, cfg, sql, &params).await {
            Ok(body) => {
                if let Ok(n) = body.trim().parse() {
                    return Ok(n);
                }
            }
            Err(e) => tracing::warn!("post finder rollup total: {e:#}"),
        }
    }
    count(http, cfg, table, f).await
}

async fn histogram(http: &reqwest::Client, cfg: &PostSearch, table: &str, f: &Filters) -> Result<Vec<(u64, u64)>> {
    let (where_sql, params) = where_clause(f, None);
    parse_histogram(&run(http, cfg, histogram_sql(table, &where_sql), &params).await?)
}

pub async fn find(
    http: &reqwest::Client,
    cfg: &PostSearch,
    f: &Filters,
    page: Page,
    with_total: bool,
) -> Result<Found> {
    let table = source(http, cfg, &f.target).await;
    if page.offset >= SHALLOW_OFFSET {
        let buckets = histogram(http, cfg, table, f).await?;
        let total = buckets.iter().map(|(_, n)| n).sum();
        let ids = match locate(&buckets, page.order, page.offset, u64::from(page.size)) {
            Some(window) => page_ids(http, cfg, table, f, page, Some(window)).await?,
            None => Vec::new(),
        };
        return Ok(Found {
            ids,
            total: Some(total),
        });
    }
    if !with_total {
        return Ok(Found {
            ids: page_ids(http, cfg, table, f, page, None).await?,
            total: None,
        });
    }
    let ids = page_ids(http, cfg, table, f, page, None).await?;
    let total = total(http, cfg, table, f).await?;
    Ok(Found {
        ids,
        total: Some(total),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_count_totals_come_from_rollups_only_when_exact() {
        let mut f = filters(Target::Number { min: None, max: None });
        assert!(rollup_total(&f).is_some_and(|(sql, _)| sql.contains("count_hour FINAL")));
        f.authors = vec!["a".into()];
        assert!(rollup_total(&f).is_some_and(|(sql, _)| sql.contains("count_hour_author FINAL")));
        f.from_us = Some(HOUR_US * 10);
        assert!(rollup_total(&f).is_some());
        f.from_us = Some(HOUR_US * 10 + 1);
        assert!(rollup_total(&f).is_none());
        f.from_us = None;
        f.include_deleted = true;
        assert!(rollup_total(&f).is_none());
        assert!(
            rollup_total(&filters(Target::Number {
                min: Some(5),
                max: None
            }))
            .is_none()
        );
        assert!(rollup_total(&filters(comment("x", Match::Contains))).is_none());
    }

    fn comment(needle: &str, matching: Match) -> Target {
        Target::Comment {
            needle: needle.into(),
            matching,
            case_sensitive: false,
        }
    }

    fn raw(value: &str, matching: RawMatch, case_sensitive: bool) -> Target {
        Target::RawCount {
            value: value.into(),
            matching,
            case_sensitive,
        }
    }

    fn filters(target: Target) -> Filters {
        Filters {
            target,
            threads: vec![1, 2],
            authors: vec![],
            from_us: None,
            to_us: None,
            include_deleted: false,
        }
    }

    fn clause(target: Target) -> (String, Params) {
        where_clause(&filters(target), None)
    }

    fn param<'a>(params: &'a Params, key: &str) -> Option<&'a str> {
        params.iter().find(|(k, _)| *k == key).map(|(_, v)| v.as_str())
    }

    #[test]
    fn deleted_comments_and_posts_are_hidden_unless_staff() {
        let (sql, params) = clause(comment("x", Match::Contains));
        assert!(sql.contains("{hidden:UInt32}"));
        let hidden: u32 = param(&params, "param_hidden").unwrap().parse().unwrap();
        assert_ne!(hidden & Flag::Deleted.bit(), 0);
        assert_ne!(hidden & Flag::CommentDeleted.bit(), 0);
        let mut staff = filters(comment("x", Match::Contains));
        staff.include_deleted = true;
        assert!(!where_clause(&staff, None).0.contains("hidden"));
    }

    #[test]
    fn a_deleted_comment_does_not_hide_its_count() {
        let (_, params) = clause(Target::Number { min: None, max: None });
        let hidden: u32 = param(&params, "param_hidden").unwrap().parse().unwrap();
        assert_ne!(hidden & Flag::Deleted.bit(), 0);
        assert_eq!(hidden & Flag::CommentDeleted.bit(), 0);
    }

    #[test]
    fn user_text_is_only_ever_a_bound_parameter() {
        let evil = "'); DROP TABLE post; --";
        let targets = [
            comment(evil, Match::Contains),
            comment(evil, Match::Word),
            comment(evil, Match::Exact),
            raw(evil, RawMatch::Exact, false),
            raw(evil, RawMatch::Contains, true),
        ];
        for t in targets {
            let (sql, _) = clause(t.clone());
            let full = format!(
                "{}{}{}",
                ids_sql(POST, &sql, Order::Newest, 25, 0),
                count_sql(POST, &sql),
                histogram_sql(POST, &sql)
            );
            assert!(!full.contains("DROP"), "{t:?}");
        }
    }

    #[test]
    fn quoted_array_values_cannot_break_out() {
        assert_eq!(string_array(&["a'b".into(), r"c\".into()]), r"['a\'b','c\\']");
    }

    #[test]
    fn an_empty_needle_lists_every_comment() {
        let (sql, params) = clause(comment("", Match::Exact));
        assert!(sql.contains("{has_comment:UInt32}"));
        assert!(!sql.contains("needle"));
        assert_eq!(
            param(&params, "param_has_comment"),
            Some(Flag::HasComment.bit().to_string().as_str())
        );
    }

    #[test]
    fn single_words_use_the_token_index_and_phrases_use_a_regex() {
        assert!(
            clause(comment("nice", Match::Word))
                .0
                .contains("hasTokenCaseInsensitive")
        );
        let (sql, params) = clause(comment("hello world", Match::Word));
        assert!(sql.contains("positionCaseInsensitiveUTF8") && sql.contains("match(comment, {word:String})"));
        assert_eq!(
            param(&params, "param_word"),
            Some(r"(?i)(^|[^\pL\pN])(?:hello world)($|[^\pL\pN])")
        );
    }

    #[test]
    fn regex_metacharacters_are_escaped() {
        assert_eq!(regex_escape("a.b*c(d)"), r"a\.b\*c\(d\)");
        assert_eq!(word_regex("1+1", true), r"(^|[^\pL\pN])(?:1\+1)($|[^\pL\pN])");
    }

    #[test]
    fn case_sensitivity_switches_functions() {
        let target = |matching| Target::Comment {
            needle: "Nice".into(),
            matching,
            case_sensitive: true,
        };
        assert!(clause(target(Match::Contains)).0.contains("position(comment"));
        assert!(
            clause(target(Match::Exact))
                .0
                .contains("trimBoth(comment) = {needle:String}")
        );
    }

    #[test]
    fn number_ranges_are_open_ended() {
        let (sql, params) = clause(Target::Number {
            min: Some(1000),
            max: None,
        });
        assert!(sql.contains("{valid:UInt32}") && sql.contains("validCountNumber >= {min:Int64}"));
        assert!(!sql.contains("{max:Int64}"));
        assert_eq!(param(&params, "param_min"), Some("1000"));
        let (all, _) = clause(Target::Number { min: None, max: None });
        assert!(!all.contains("validCountNumber"));
    }

    #[test]
    fn contained_raw_counts_skip_null_raw_counts_and_respect_case() {
        let (sql, params) = clause(raw("e8", RawMatch::Contains, false));
        assert!(sql.contains("{raw_null:UInt32}") && sql.contains("positionCaseInsensitiveUTF8(if("));
        assert_eq!(param(&params, "param_raw_needle"), Some("e8"));
        assert!(clause(raw("e8", RawMatch::Contains, true)).0.contains("position(if("));
    }

    #[test]
    fn exact_raw_counts_match_any_case_through_the_bloom_indexed_columns() {
        let (_, exact_case) = clause(raw("3e8", RawMatch::Exact, true));
        assert_eq!(param(&exact_case, "param_raw"), Some("['3e8']"));
        let (sql, params) = clause(raw("3e8", RawMatch::Exact, false));
        let kept: u32 = param(&params, "param_raw_kept").unwrap().parse().unwrap();
        assert_ne!(kept & Flag::RawCountNull.bit(), 0);
        assert!(
            sql.contains("countContent IN {raw:Array(String)}") && sql.contains("rawCountRaw IN {raw:Array(String)}")
        );
        assert_eq!(param(&params, "param_raw"), Some("['3E8','3e8']"));
    }

    #[test]
    fn optional_filters_appear_only_when_set() {
        let (bare, _) = clause(comment("x", Match::Contains));
        assert!(!bare.contains("authorUUID") && !bare.contains("tsUs") && !bare.contains("window"));
        let mut f = filters(comment("x", Match::Contains));
        f.authors = vec!["abc-123".into()];
        f.from_us = Some(5);
        f.to_us = Some(9);
        let (sql, params) = where_clause(
            &f,
            Some(IdWindow {
                lo: 0,
                hi: 10,
                offset: 0,
            }),
        );
        assert!(sql.contains("authorUUID IN") && sql.contains("tsUs >=") && sql.contains("tsUs <"));
        assert!(sql.contains("{window_lo:UInt64}") && sql.contains("{window_hi:UInt64}"));
        assert_eq!(param(&params, "param_authors"), Some("['abc-123']"));
        assert_eq!(param(&params, "param_threads"), Some("[1,2]"));
    }

    #[test]
    fn deep_pages_land_in_the_right_id_window() {
        let h = [(0, 30), (1, 0), (2, 50), (5, 20)];
        assert_eq!(
            locate(&h, Order::Newest, 0, 25),
            Some(IdWindow {
                lo: 2 * BUCKET_IDS,
                hi: 6 * BUCKET_IDS,
                offset: 0
            })
        );
        assert_eq!(
            locate(&h, Order::Newest, 30, 25),
            Some(IdWindow {
                lo: 2 * BUCKET_IDS,
                hi: 3 * BUCKET_IDS,
                offset: 10
            })
        );
        assert_eq!(
            locate(&h, Order::Newest, 60, 25),
            Some(IdWindow {
                lo: 0,
                hi: 3 * BUCKET_IDS,
                offset: 40
            })
        );
        assert_eq!(
            locate(&h, Order::Oldest, 25, 25),
            Some(IdWindow {
                lo: 0,
                hi: 3 * BUCKET_IDS,
                offset: 25
            })
        );
        assert_eq!(locate(&h, Order::Newest, 100, 25), None);
    }

    #[test]
    fn uuids_and_authors_are_validated() {
        assert!(is_uuid("16770649-7133-4658-8305-030390658305"));
        assert!(!is_uuid("a'b"));
        assert_eq!(valid_authors(vec![]), Some(vec![]));
        assert_eq!(valid_authors(vec!["x' OR 1=1".into()]), None);
        assert_eq!(
            valid_authors(vec!["bad'".into(), "ab-12".into()]),
            Some(vec!["ab-12".into()])
        );
    }

    #[test]
    fn inputs_are_trimmed_and_capped() {
        assert_eq!(clamp_needle("  hi  "), "hi");
        assert_eq!(clamp_needle(&"é".repeat(500)).chars().count(), MAX_NEEDLE_CHARS);
        assert_eq!(clamp_raw_count(" 3E8 "), "3E8");
    }

    #[test]
    fn page_sizes_are_restricted() {
        assert_eq!(page_size(Some(50)), 50);
        assert_eq!(page_size(Some(1000)), 25);
        assert_eq!(page_size(None), 25);
    }

    #[test]
    fn order_and_offset_shape_the_id_query() {
        assert!(ids_sql(POST, "1", Order::Oldest, 50, 100).ends_with("ORDER BY id ASC LIMIT 50 OFFSET 100 FORMAT TSV"));
    }

    #[test]
    fn tsv_bodies_parse() {
        assert_eq!(parse_ids("3\n2\n\n2\n1\n").unwrap(), vec![3, 2, 1]);
        assert!(parse_ids("Code: 241").is_err());
        assert_eq!(parse_histogram("0\t5\n7\t2\n").unwrap(), vec![(0, 5), (7, 2)]);
    }
}

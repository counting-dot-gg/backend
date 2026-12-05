use crate::config::ClickhouseConfig;
use crate::cursor::{Checkpoints, CursorFile, Position};
use crate::metrics::Histogram;
use crate::model::Post;
use crate::stats_audit::{self, Tally};
use crate::wal::{Committed, Reader, WalRecord};
use anyhow::{Result, bail};
use post_codec::{Context, Flag, Plain, derive, tsv};
use sqlx::mysql::MySqlPool;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub const CURSOR: &str = "clickhouse";

const POST_TABLE: &[&str] = &[
    "threadId UInt16",
    "id UInt64 CODEC(Delta, ZSTD(3))",
    "tsUs UInt64 CODEC(Delta, T64, ZSTD(3))",
    "uuidRest UInt32 CODEC(T64, ZSTD(3))",
    "flags UInt32 CODEC(ZSTD(3))",
    "validCountNumber Int64 CODEC(Delta, ZSTD(3))",
    "pos Int64 CODEC(Delta, ZSTD(3))",
    "streak Int32 CODEC(DoubleDelta, ZSTD(3))",
    "countContent String CODEC(ZSTD(9))",
    "comment String CODEC(ZSTD(9))",
    "thread LowCardinality(String)",
    "authorId UInt32 CODEC(ZSTD(3))",
    "authorUUID LowCardinality(String)",
    "macroPresetId UInt32 CODEC(ZSTD(3))",
    "macroPresetVersionId UInt32 CODEC(ZSTD(3))",
    "tsRaw String CODEC(ZSTD(9))",
    "uuidRaw String CODEC(ZSTD(9))",
    "rawTextRaw String CODEC(ZSTD(9))",
    "rawCountRaw String CODEC(ZSTD(9))",
    "encVersion UInt8",
    "INDEX ix_id id TYPE minmax GRANULARITY 1",
    "INDEX ix_ts tsUs TYPE minmax GRANULARITY 1",
    "INDEX ix_pos pos TYPE minmax GRANULARITY 1",
];

const POST_TABLE_TAIL: &str = "ENGINE = MergeTree ORDER BY (threadId, id) SETTINGS enable_block_number_column = 1, \
    enable_block_offset_column = 1, non_replicated_deduplication_window = 1000";

const REPAIRS_TABLE: &str = "CREATE TABLE IF NOT EXISTS post_gap_repairs (id UInt64,     field LowCardinality(String), old Nullable(String), new Nullable(String)) ENGINE = ReplacingMergeTree     ORDER BY (id, field) SETTINGS non_replicated_deduplication_window = 1000";

const PARTNER_DAY_TABLE: &str = "CREATE TABLE IF NOT EXISTS partner_day (day Date, threadId UInt16,     authorId UInt32, partnerId UInt32, n UInt32, v UInt64) ENGINE = ReplacingMergeTree(v)     ORDER BY (authorId, partnerId, threadId, day)";

const COUNT_HOUR_TABLE: &str = "CREATE TABLE IF NOT EXISTS count_hour (hour DateTime('America/New_York'),     threadId UInt16, authorId UInt32, authorUUID LowCardinality(String), posts UInt32, counts UInt32, mistakes UInt32,     comments UInt32, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY (hour, threadId, authorId)";
const COUNT_MINUTE_TABLE: &str = "CREATE TABLE IF NOT EXISTS count_minute (minute UInt32, threadId UInt16,      authorUUID LowCardinality(String), counts UInt32, v UInt64) ENGINE = ReplacingMergeTree(v)      ORDER BY (authorUUID, minute, threadId)";

const ENDING_SEEN_TABLE: &str = "CREATE TABLE IF NOT EXISTS ending_seen (authorUUID LowCardinality(String), \
     threadId UInt16, digits UInt8, v UInt32 CODEC(Delta, ZSTD(3)), firstDay Date CODEC(ZSTD(3)), rev UInt16 CODEC(ZSTD(3))) \
     ENGINE = ReplacingMergeTree(rev) ORDER BY (authorUUID, threadId, digits, v)";

const SNAP_MILESTONE_TABLE: &str = "CREATE TABLE IF NOT EXISTS snap_milestone (threadId UInt16,      authorUUID LowCardinality(String), month Date, gets UInt32, assists UInt32, palindromes UInt32, repdigits UInt32,      upto DateTime('America/New_York')) ENGINE = MergeTree ORDER BY (threadId, authorUUID, month)";

fn snap_milestone_view() -> String {
    let cols = ["gets", "assists", "palindromes", "repdigits"]
        .map(|c| format!("toUInt32(sum({c})) AS {c}"))
        .join(", ");
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS snap_milestone_mv REFRESH EVERY 1 HOUR TO snap_milestone AS          SELECT threadId, authorUUID, toStartOfMonth(hour) AS month, {cols},          toStartOfDay(now('America/New_York')) AS upto FROM milestone_hour FINAL          WHERE hour < toStartOfDay(now('America/New_York')) GROUP BY threadId, authorUUID, month"
    )
}

const MILESTONE_HOUR_TABLE: &str = "CREATE TABLE IF NOT EXISTS milestone_hour (hour DateTime('America/New_York'),      threadId UInt16, authorId UInt32, authorUUID LowCardinality(String), gets UInt32, assists UInt32,      palindromes UInt32, repdigits UInt32, seconds UInt32, odds UInt32, evens UInt32, bestSecond UInt32,      bestSecondAt UInt32, bestMinute UInt32, bestMinuteAt UInt32, v UInt64) ENGINE = ReplacingMergeTree(v)      ORDER BY (hour, threadId, authorId)";
const MILESTONE_HOUR_COLUMNS: [&str; 6] = [
    "ALTER TABLE milestone_hour ADD COLUMN IF NOT EXISTS odds UInt32 AFTER seconds",
    "ALTER TABLE milestone_hour ADD COLUMN IF NOT EXISTS evens UInt32 AFTER odds",
    "ALTER TABLE milestone_hour ADD COLUMN IF NOT EXISTS bestSecond UInt32 AFTER evens",
    "ALTER TABLE milestone_hour ADD COLUMN IF NOT EXISTS bestSecondAt UInt32 AFTER bestSecond",
    "ALTER TABLE milestone_hour ADD COLUMN IF NOT EXISTS bestMinute UInt32 AFTER bestSecondAt",
    "ALTER TABLE milestone_hour ADD COLUMN IF NOT EXISTS bestMinuteAt UInt32 AFTER bestMinute",
];

const SPLIT_AUTHOR_TABLE: &str = "CREATE TABLE IF NOT EXISTS split_author (threadId UInt16, size UInt32,     splitOffset Int64, split UInt32, authorUUID LowCardinality(String), counts UInt32,     lastUs UInt64 CODEC(Delta, ZSTD(3)), v UInt64) ENGINE = ReplacingMergeTree(v)     ORDER BY (threadId, size, splitOffset, split, authorUUID)";

const PARTNER_REFRESH_EVERY: Duration = Duration::from_secs(300);
const PARTNER_LEAD_US: u64 = 7 * 86_400 * 1_000_000;

#[derive(Default)]
pub struct Stats {
    pub state: AtomicU64,
    pub flush: Histogram,
    pub visible: Histogram,
    pub flushes: AtomicU64,
    pub failures: AtomicU64,
    pub posts: AtomicU64,
    pub deletes: AtomicU64,
    pub gap_repairs: AtomicU64,
    pub mismatches: AtomicU64,
    pub last_write_unix_ms: AtomicU64,
    pub backfill_posts: AtomicU64,
    pub backfill_at: AtomicU64,
    pub backfill_upto: AtomicU64,
    pub server_up: AtomicU64,
    pub server_parts: AtomicU64,
    pub server_bytes: AtomicU64,
    pub server_rows: AtomicU64,
    pub server_merges: AtomicU64,
    pub audit_state: AtomicU64,
    pub audit_runs: AtomicU64,
    pub audit_threads_drifted: AtomicU64,
    pub audit_missing: AtomicU64,
    pub audit_extra: AtomicU64,
    pub audit_last_unix_ms: AtomicU64,
}

#[derive(Clone, Copy)]
pub enum State {
    Starting = 1,
    Backfilling = 2,
    Following = 3,
    Detached = 4,
    Stopped = 5,
}

pub fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

pub fn visible_after(timestamp: &str) -> Option<Duration> {
    let made_us = derive::ts_us_of(timestamp)?;
    let now_us = unix_ms() * 1000;
    Some(Duration::from_micros(now_us.saturating_sub(made_us)))
}

impl Stats {
    fn set(&self, s: State) {
        self.state.store(s as u64, Ordering::Relaxed);
    }

    fn add(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }

    fn wrote(&self) {
        self.last_write_unix_ms.store(unix_ms(), Ordering::Relaxed);
    }

    fn written(&self, e: &Encoded) {
        Stats::add(&self.gap_repairs, e.repairs.lines().count() as u64);
        Stats::add(&self.mismatches, e.mismatches.len() as u64);
        for ts in &e.timestamps {
            if let Some(d) = visible_after(ts) {
                self.visible.record(d);
            }
        }
        self.wrote();
    }

    pub fn render(&self, out: &mut String) {
        let state = self.state.load(Ordering::Relaxed);
        if state == 0 {
            return;
        }
        self.flush.write(
            out,
            "cgg_clickhouse_flush_seconds",
            "one WAL batch written to ClickHouse",
        );
        self.visible.write(
            out,
            "cgg_clickhouse_visible_seconds",
            "post made to readable in ClickHouse",
        );
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed) as f64;
        let mut line = |name: &str, kind: &str, v: f64| {
            let _ = writeln!(out, "# TYPE {name} {kind}\n{name} {v}");
        };
        line("cgg_clickhouse_state", "gauge", state as f64);
        line("cgg_clickhouse_flushes_total", "counter", load(&self.flushes));
        line("cgg_clickhouse_failures_total", "counter", load(&self.failures));
        line("cgg_clickhouse_posts_total", "counter", load(&self.posts));
        line("cgg_clickhouse_comment_deletes_total", "counter", load(&self.deletes));
        line("cgg_clickhouse_gap_repairs_total", "counter", load(&self.gap_repairs));
        line("cgg_clickhouse_mismatches_total", "counter", load(&self.mismatches));
        line(
            "cgg_clickhouse_last_write_timestamp_seconds",
            "gauge",
            load(&self.last_write_unix_ms) / 1e3,
        );
        line(
            "cgg_clickhouse_backfill_posts_total",
            "counter",
            load(&self.backfill_posts),
        );
        line("cgg_clickhouse_backfill_at_id", "gauge", load(&self.backfill_at));
        line("cgg_clickhouse_backfill_upto_id", "gauge", load(&self.backfill_upto));
        line("cgg_clickhouse_up", "gauge", load(&self.server_up));
        line("cgg_clickhouse_active_parts", "gauge", load(&self.server_parts));
        line("cgg_clickhouse_disk_bytes", "gauge", load(&self.server_bytes));
        line("cgg_clickhouse_rows", "gauge", load(&self.server_rows));
        line("cgg_clickhouse_merges", "gauge", load(&self.server_merges));
        line("cgg_stats_audit_state", "gauge", load(&self.audit_state));
        line("cgg_stats_audit_runs_total", "counter", load(&self.audit_runs));
        line(
            "cgg_stats_audit_threads_drifted",
            "gauge",
            load(&self.audit_threads_drifted),
        );
        line("cgg_stats_audit_missing_counts", "gauge", load(&self.audit_missing));
        line("cgg_stats_audit_extra_counts", "gauge", load(&self.audit_extra));
        line(
            "cgg_stats_audit_last_run_timestamp_seconds",
            "gauge",
            load(&self.audit_last_unix_ms) / 1e3,
        );
    }
}

async fn poll_server(client: Client, stats: Arc<Stats>) {
    let sql = format!(
        "SELECT (SELECT count() FROM system.parts WHERE database = '{db}' AND active), \
         (SELECT sum(bytes_on_disk) FROM system.parts WHERE database = '{db}' AND active), \
         (SELECT sum(rows) FROM system.parts WHERE database = '{db}' AND table = 'post' AND active), \
         (SELECT count() FROM system.merges WHERE database = '{db}') FORMAT TSV",
        db = client.cfg.database
    );
    loop {
        let next = match client.exec(&sql, &[]).await {
            Ok(body) => {
                let cols: Vec<u64> = body.trim().split('\t').map(|v| v.parse().unwrap_or(0)).collect();
                for (gauge, v) in [
                    &stats.server_parts,
                    &stats.server_bytes,
                    &stats.server_rows,
                    &stats.server_merges,
                ]
                .into_iter()
                .zip(cols)
                {
                    gauge.store(v, Ordering::Relaxed);
                }
                stats.server_up.store(1, Ordering::Relaxed);
                Duration::from_secs(30)
            }
            Err(_) => {
                stats.server_up.store(0, Ordering::Relaxed);
                Duration::from_secs(5)
            }
        };
        tokio::time::sleep(next).await;
    }
}

#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    cfg: ClickhouseConfig,
}

impl Client {
    fn request(&self, params: &[(&str, &str)]) -> reqwest::RequestBuilder {
        let mut req = self.http.post(&self.cfg.url).query(params);
        if !params.iter().any(|(k, _)| *k == "database") {
            req = req.query(&[("database", self.cfg.database.as_str())]);
        }
        if let Some(u) = &self.cfg.user {
            req = req.header("X-ClickHouse-User", u);
        }
        if let Some(p) = &self.cfg.password {
            req = req.header("X-ClickHouse-Key", p);
        }
        req
    }

    async fn send(&self, req: reqwest::RequestBuilder) -> Result<String> {
        let res = req.timeout(self.cfg.request_timeout).send().await?;
        let status = res.status();
        let body = res.text().await?;
        if !status.is_success() {
            bail!("clickhouse {status}: {}", body.chars().take(500).collect::<String>());
        }
        Ok(body)
    }

    pub(crate) fn new(cfg: ClickhouseConfig) -> Client {
        Client {
            http: reqwest::Client::new(),
            cfg,
        }
    }

    pub(crate) async fn exec(&self, sql: &str, params: &[(&str, &str)]) -> Result<String> {
        self.send(self.request(params).body(sql.to_owned())).await
    }

    pub(crate) async fn insert(&self, sql: &str, token: &str, data: String) -> Result<()> {
        let params = [("query", sql), ("insert_deduplication_token", token)];
        self.send(self.request(&params).body(data)).await.map(|_| ())
    }
}

#[derive(Debug, Clone, Default)]
pub struct ThreadState {
    ctx: Context,
    last_id: u64,
}

struct CommentDelete {
    id: Option<u64>,
    uuid: String,
    raw_text: String,
}

#[derive(Default)]
struct Batch {
    posts: Vec<Plain>,
    deletes: Vec<CommentDelete>,
    first_seq: u64,
    last_seq: u64,
    started: Option<Instant>,
}

impl Batch {
    fn note(&mut self, seq: u64) {
        if self.first_seq == 0 {
            self.first_seq = seq;
        }
        self.last_seq = seq;
        self.started.get_or_insert_with(Instant::now);
    }

    fn delete_comment(&mut self, d: CommentDelete) {
        let buffered = self
            .posts
            .iter_mut()
            .find(|p| d.id.map_or(p.uuid == d.uuid, |id| p.id == id));
        match buffered {
            Some(p) => {
                p.has_comment = false;
                p.is_comment_deleted = true;
                p.comment = None;
                p.raw_text = d.raw_text;
            }
            None => self.deletes.push(d),
        }
    }
}

pub fn plain_of(post: &Post) -> Option<Plain> {
    Some(Plain {
        id: post.id,
        uuid: post.uuid.clone(),
        timestamp: post.timestamp.clone(),
        time_since_last_count: Some(post.time_since_last_count.clone()),
        time_since_last_post: Some(post.time_since_last_post.clone()),
        raw_text: post.raw_text.clone(),
        is_count: post.is_count,
        is_valid_count: Some(post.is_valid_count),
        count_content: post.count_content.clone(),
        raw_count: post.raw_count.clone(),
        stricken: post.stricken,
        thread: post.thread.clone(),
        thread_id: u16::try_from(post.thread_id).ok()?,
        has_comment: post.has_comment,
        has_three_char_comment: post.has_three_char_comment,
        comment: post.comment.clone(),
        author_uuid: post.author_uuid.clone(),
        author_id: post.author_id.unwrap_or(0),
        is_deleted: post.is_deleted,
        is_comment_deleted: post.is_comment_deleted,
        valid_count_number: post.valid_count_number,
        macro_preset_id: post.macro_preset_id.and_then(|v| u32::try_from(v).ok()),
        macro_preset_version_id: post.macro_preset_version_id.and_then(|v| u32::try_from(v).ok()),
    })
}

fn timestamp_from(ts_us: u64, ts_raw: Option<String>, flags: u32) -> String {
    match ts_raw {
        Some(raw) if flags & Flag::TsRaw.bit() != 0 => raw,
        _ => derive::timestamp_of(ts_us),
    }
}

pub(crate) fn tsv_rows(body: &str) -> impl Iterator<Item = Vec<Option<String>>> + '_ {
    body.lines()
        .filter(|l| !l.is_empty())
        .map(|l| l.split('\t').map(tsv::unescape).collect())
}

pub(crate) fn num<T: std::str::FromStr + Default>(cols: &[Option<String>], i: usize) -> T {
    cols.get(i)
        .and_then(|c| c.as_deref())
        .and_then(|s| s.parse().ok())
        .unwrap_or_default()
}

pub(crate) fn text(cols: &[Option<String>], i: usize) -> Option<String> {
    cols.get(i).cloned().flatten()
}

async fn load_threads(c: &Client) -> Result<HashMap<u16, ThreadState>> {
    let latest = c
        .exec(
            "SELECT threadId, max(id), argMax(tsUs, id), argMax(tsRaw, id), argMax(flags, id), argMax(pos, id), \
             argMax(streak, id) FROM post GROUP BY threadId FORMAT TSV",
            &[],
        )
        .await?;
    let mut threads = HashMap::new();
    for cols in tsv_rows(&latest) {
        let flags = num(&cols, 4);
        threads.insert(
            num::<u16>(&cols, 0),
            ThreadState {
                last_id: num(&cols, 1),
                ctx: Context {
                    last_post_ts: Some(timestamp_from(num(&cols, 2), text(&cols, 3), flags)),
                    last_valid_ts: None,
                    pos: num(&cols, 5),
                    streak: num(&cols, 6),
                },
            },
        );
    }
    let valid = c
        .exec(
            &format!(
                "SELECT threadId, argMax(tsUs, id), argMax(tsRaw, id), argMax(flags, id) FROM post \
                 WHERE bitAnd(flags, {}) != 0 GROUP BY threadId FORMAT TSV",
                Flag::Valid.bit()
            ),
            &[],
        )
        .await?;
    for cols in tsv_rows(&valid) {
        if let Some(t) = threads.get_mut(&num::<u16>(&cols, 0)) {
            t.ctx.last_valid_ts = Some(timestamp_from(num(&cols, 1), text(&cols, 2), num(&cols, 3)));
        }
    }
    Ok(threads)
}

async fn prepare(c: &Client) -> Result<HashMap<u16, ThreadState>> {
    c.exec(
        &format!("CREATE DATABASE IF NOT EXISTS {}", c.cfg.database),
        &[("database", "default")],
    )
    .await?;
    c.exec(
        &format!(
            "CREATE TABLE IF NOT EXISTS post ({}) {POST_TABLE_TAIL}",
            POST_TABLE.join(", ")
        ),
        &[],
    )
    .await?;
    c.exec(REPAIRS_TABLE, &[]).await?;
    let threads = load_threads(c).await?;
    prepare_comment_copy(c, threads.is_empty()).await;
    Ok(threads)
}

const COMMENT_COPY: &str = "post_comment";

async fn prepare_comment_copy(c: &Client, post_empty: bool) {
    if let Err(e) = comment_copy(c, post_empty).await {
        tracing::warn!("clickhouse: {COMMENT_COPY}: {e:#}");
        let _ = c.exec(&format!("DROP TABLE IF EXISTS {COMMENT_COPY}_build"), &[]).await;
    }
}

async fn comment_copy(c: &Client, post_empty: bool) -> Result<()> {
    let has = Flag::HasComment.bit();
    if !table_exists(c, COMMENT_COPY).await? {
        let build = format!("{COMMENT_COPY}_build");
        c.exec(&format!("DROP TABLE IF EXISTS {build}"), &[]).await?;
        c.exec(&format!("CREATE TABLE {build} AS post"), &[]).await?;
        c.exec(
            &format!(
                "INSERT INTO {build} SELECT * FROM post PREWHERE bitAnd(flags, {has}) != 0 \
                 SETTINGS min_insert_block_size_rows = 65536, min_insert_block_size_bytes = 33554432, max_block_size = 8192"
            ),
            &[],
        )
        .await?;
        c.exec(&format!("RENAME TABLE {build} TO {COMMENT_COPY}"), &[]).await?;
    } else if post_empty {
        c.exec(&format!("TRUNCATE TABLE {COMMENT_COPY}"), &[]).await?;
    }
    c.exec(
        &format!(
            "CREATE MATERIALIZED VIEW IF NOT EXISTS {COMMENT_COPY}_mv TO {COMMENT_COPY} AS \
             SELECT * FROM post WHERE bitAnd(flags, {has}) != 0"
        ),
        &[],
    )
    .await
    .map(|_| ())
}

async fn resolve_id(c: &Client, uuid: &str) -> Result<Option<u64>> {
    let Some((ns, _)) = derive::uuid_parts(uuid) else {
        return Ok(None);
    };
    let ts_us = ns / 1000;
    let Some(rest) = derive::uuid_rest(uuid, ts_us) else {
        return Ok(None);
    };
    let body = c
        .exec(
            &format!(
                "SELECT id FROM post WHERE tsUs = {ts_us} AND uuidRest = {rest} AND bitAnd(flags, {}) = 0 \
                 LIMIT 1 FORMAT TSV",
                Flag::UuidRaw.bit()
            ),
            &[],
        )
        .await?;
    Ok(body.trim().parse().ok())
}

async fn apply_delete(c: &Client, d: &CommentDelete) -> Result<()> {
    let id = match d.id {
        Some(id) => Some(id),
        None => resolve_id(c, &d.uuid).await?,
    };
    let Some(id) = id else {
        tracing::warn!("clickhouse: comment delete for unknown post {}", d.uuid);
        return Ok(());
    };
    let derived = format!(
        "if(bitAnd(flags, {}) != 0, countContent, '')",
        Flag::CountContentPresent.bit()
    );
    let cleared = Flag::HasComment.bit() | Flag::CommentPresent.bit() | Flag::RawTextRaw.bit();
    let update = |table: &str| {
        format!(
            "UPDATE {table} SET comment = '', rawTextRaw = if({derived} = {{text:String}}, '', {{text:String}}), \
         flags = bitOr(bitAnd(flags, bitNot(toUInt32({cleared}))), toUInt32({} + if({derived} = {{text:String}}, 0, {}))) \
         WHERE id = {id}",
            Flag::CommentDeleted.bit(),
            Flag::RawTextRaw.bit()
        )
    };
    let params = [("param_text", d.raw_text.as_str())];
    c.exec(&update("post"), &params).await?;
    if table_exists(c, COMMENT_COPY).await? {
        c.exec(&update(COMMENT_COPY), &params).await?;
    }
    Ok(())
}

#[derive(Default)]
struct Encoded {
    threads: HashMap<u16, ThreadState>,
    rows: String,
    repairs: String,
    mismatches: Vec<(u64, Vec<&'static str>)>,
    first_id: u64,
    last_id: u64,
    timestamps: Vec<String>,
}

fn push_nullable(v: Option<&str>, out: &mut String) {
    match v {
        Some(s) => tsv::escape(s, out),
        None => out.push_str("\\N"),
    }
}

fn encode_batch(threads: &HashMap<u16, ThreadState>, posts: &[Plain]) -> Encoded {
    let mut out = Encoded {
        threads: threads.clone(),
        ..Encoded::default()
    };
    for p in posts {
        let t = out.threads.entry(p.thread_id).or_default();
        if p.id <= t.last_id {
            continue;
        }
        let checked = post_codec::encode_checked(&t.ctx, p);
        tsv::write_row(&checked.row, &mut out.rows);
        out.rows.push('\n');
        for r in checked.repairs.iter().filter(|r| !r.is_float_noise()) {
            out.repairs.push_str(&format!("{}\t{}\t", r.id, r.field));
            push_nullable(r.old.as_deref(), &mut out.repairs);
            out.repairs.push('\t');
            push_nullable(r.new.as_deref(), &mut out.repairs);
            out.repairs.push('\n');
        }
        if !checked.mismatches.is_empty() {
            out.mismatches.push((p.id, checked.mismatches));
        }
        if out.first_id == 0 {
            out.first_id = p.id;
        }
        out.last_id = p.id;
        out.timestamps.push(p.timestamp.clone());
        t.ctx.advance(p);
        t.last_id = p.id;
    }
    out
}

async fn write_encoded(c: &Client, e: &Encoded, token: &str) -> Result<()> {
    if !e.repairs.is_empty() {
        c.insert(
            "INSERT INTO post_gap_repairs (id, field, old, new) FORMAT TSV",
            token,
            e.repairs.clone(),
        )
        .await?;
    }
    if e.rows.is_empty() {
        return Ok(());
    }
    c.insert(
        &format!("INSERT INTO post ({}) FORMAT TSV", tsv::ROW_COLUMNS),
        token,
        e.rows.clone(),
    )
    .await
}

async fn flush(
    c: &Client,
    stats: &Stats,
    threads: &HashMap<u16, ThreadState>,
    batch: &Batch,
) -> Result<HashMap<u16, ThreadState>> {
    let started = Instant::now();
    let encoded = encode_batch(threads, &batch.posts);
    for (id, fields) in &encoded.mismatches {
        tracing::error!("clickhouse: post {id} does not round-trip: {fields:?}");
    }
    write_encoded(c, &encoded, &format!("{}-{}", batch.first_seq, batch.last_seq)).await?;
    for d in &batch.deletes {
        apply_delete(c, d).await?;
    }
    stats.flush.record(started.elapsed());
    Stats::add(&stats.flushes, 1);
    Stats::add(&stats.posts, encoded.timestamps.len() as u64);
    Stats::add(&stats.deletes, batch.deletes.len() as u64);
    stats.written(&encoded);
    Ok(encoded.threads)
}

fn read_record(reader: &mut Reader, upto: u64) -> Result<Option<(u64, Option<WalRecord>)>> {
    let Some((seq, payload)) = reader.next(upto)? else {
        return Ok(None);
    };
    let rec = serde_json::from_slice::<WalRecord>(&payload)
        .inspect_err(|e| tracing::error!("clickhouse: WAL record {seq} unreadable: {e}"))
        .ok();
    Ok(Some((seq, rec)))
}

fn take(batch: &mut Batch, seq: u64, rec: Option<WalRecord>) {
    batch.note(seq);
    let Some(rec) = rec else { return };
    match rec {
        WalRecord::Post { post, .. } => {
            if let Some(p) = plain_of(&post) {
                batch.posts.push(p);
            }
        }
        WalRecord::PostUpdate {
            uuid,
            id,
            deleted_comment: Some(d),
            ..
        } => batch.delete_comment(CommentDelete {
            id,
            uuid,
            raw_text: d.raw_text,
        }),
        _ => {}
    }
}

async fn mysql_chunk(pool: &MySqlPool, after: u64, upto: u64, limit: usize) -> Result<Vec<Plain>> {
    let rows = sqlx::query(&format!(
        "SELECT {} FROM post WHERE id > ? AND id <= ? ORDER BY id LIMIT ?",
        tsv::PLAIN_COLUMNS
    ))
    .bind(after)
    .bind(upto)
    .bind(limit as u64)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(post_codec::mysql::plain).collect::<Result<_, _>>()?)
}

fn fields(line: &str) -> Vec<Option<String>> {
    line.split('\t').map(tsv::unescape).collect()
}

fn first_difference(sent: &str, stored: &str) -> Option<String> {
    let mut stored_lines = stored.lines().filter(|l| !l.is_empty());
    for line in sent.lines().filter(|l| !l.is_empty()) {
        let want = fields(line);
        match stored_lines.next().map(fields) {
            Some(got) if got == want => {}
            Some(got) => return Some(format!("sent {want:?}, stored {got:?}")),
            None => return Some(format!("sent {want:?}, stored nothing")),
        }
    }
    stored_lines.next().map(|l| format!("unexpected stored row {l}"))
}

async fn stored_rows(c: &Client, first: u64, last: u64) -> Result<String> {
    c.exec(
        &format!(
            "SELECT {} FROM post WHERE id BETWEEN {first} AND {last} ORDER BY id FORMAT TSV",
            tsv::ROW_COLUMNS
        ),
        &[],
    )
    .await
}

pub enum Halt {
    Detach(String),
    Fatal(String),
}

pub struct Backfilled {
    pub threads: HashMap<u16, ThreadState>,
    pub posts: u64,
    pub repairs: u64,
}

fn last_copied(threads: &HashMap<u16, ThreadState>) -> u64 {
    threads.values().map(|t| t.last_id).max().unwrap_or(0)
}

pub struct Backfill<'a> {
    pub client: &'a Client,
    pub pool: &'a MySqlPool,
    pub chunk: usize,
    pub rate: u64,
    pub halt: &'a (dyn Fn() -> Option<Halt> + Sync),
    pub stats: &'a Stats,
}

impl Backfill<'_> {
    async fn retry<T, Fut: Future<Output = Result<T>>, F: Fn() -> Fut>(&self, what: &str, f: F) -> Result<T, Halt> {
        let mut backoff = Duration::from_millis(200);
        loop {
            match f().await {
                Ok(v) => return Ok(v),
                Err(e) => {
                    Stats::add(&self.stats.failures, 1);
                    tracing::error!("clickhouse: backfill {what} failed: {e:#}; retrying in {backoff:?}");
                    if let Some(h) = (self.halt)() {
                        return Err(h);
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
            }
        }
    }

    async fn verify(&self, encoded: &Encoded) -> Result<(), Halt> {
        if encoded.first_id == 0 {
            return Ok(());
        }
        let stored = self
            .retry("verify", || stored_rows(self.client, encoded.first_id, encoded.last_id))
            .await?;
        match first_difference(&encoded.rows, &stored) {
            None => Ok(()),
            Some(diff) => Err(Halt::Fatal(format!(
                "posts {}..={} read back differently: {diff}",
                encoded.first_id, encoded.last_id
            ))),
        }
    }

    pub async fn run(&self, mut threads: HashMap<u16, ThreadState>, upto: u64) -> Result<Backfilled, Halt> {
        let started = Instant::now();
        let mut after = last_copied(&threads);
        let mut posts_done = 0u64;
        let mut repairs_done = 0u64;
        let mut logged = 0;
        self.stats.backfill_upto.store(upto, Ordering::Relaxed);
        self.stats.backfill_at.store(after, Ordering::Relaxed);
        if after < upto {
            self.stats.set(State::Backfilling);
            tracing::info!("clickhouse: backfilling posts {}..={upto} from MySQL", after + 1);
        }
        while after < upto {
            if let Some(h) = (self.halt)() {
                return Err(h);
            }
            let posts = self
                .retry("read", || mysql_chunk(self.pool, after, upto, self.chunk))
                .await?;
            let Some(last) = posts.last().map(|p| p.id) else {
                break;
            };
            let prior = threads.clone();
            let encoded = tokio::task::spawn_blocking(move || encode_batch(&prior, &posts))
                .await
                .map_err(|e| Halt::Fatal(format!("encode panicked: {e}")))?;
            if let Some((id, fields)) = encoded.mismatches.first() {
                Stats::add(&self.stats.mismatches, encoded.mismatches.len() as u64);
                return Err(Halt::Fatal(format!(
                    "post {id} does not round-trip ({fields:?}); {} in this chunk",
                    encoded.mismatches.len()
                )));
            }
            let token = format!("backfill-{}-{last}", after + 1);
            self.retry("insert", || write_encoded(self.client, &encoded, &token))
                .await?;
            self.verify(&encoded).await?;
            let copied = encoded.timestamps.len() as u64;
            posts_done += copied;
            Stats::add(&self.stats.backfill_posts, copied);
            Stats::add(&self.stats.gap_repairs, encoded.repairs.lines().count() as u64);
            self.stats.backfill_at.store(last, Ordering::Relaxed);
            self.stats.wrote();
            repairs_done += encoded.repairs.lines().count() as u64;
            threads = encoded.threads;
            after = last;
            if posts_done - logged >= 1_000_000 {
                logged = posts_done;
                tracing::info!(
                    "clickhouse: backfilled {posts_done} posts up to {after} ({:.0}/s, {repairs_done} gap repairs)",
                    posts_done as f64 / started.elapsed().as_secs_f64().max(0.001)
                );
            }
            if self.rate > 0 {
                let due = Duration::from_secs_f64(posts_done as f64 / self.rate as f64);
                if let Some(wait) = due.checked_sub(started.elapsed()) {
                    tokio::time::sleep(wait).await;
                }
            }
        }
        if posts_done > 0 {
            tracing::info!(
                "clickhouse: backfill done, {posts_done} posts in {:.0?} ({repairs_done} gap repairs)",
                started.elapsed()
            );
        }
        Ok(Backfilled {
            threads,
            posts: posts_done,
            repairs: repairs_done,
        })
    }
}

pub struct Sink {
    pub cfg: ClickhouseConfig,
    pub dir: PathBuf,
    pub committed: Arc<Committed>,
    pub persisted: Arc<Committed>,
    pub mysql: cgg_core::MysqlConfig,
    pub checkpoints: Arc<Checkpoints>,
    pub checkpoint: Arc<AtomicU64>,
    pub start: Position,
    pub stats: Arc<Stats>,
    pub redis_url: String,
}

impl Sink {
    fn lag_halt(&self, seq: u64) -> Option<Halt> {
        let lag = self.committed.get().saturating_sub(seq);
        (lag > self.cfg.max_lag_records)
            .then(|| Halt::Detach(format!("{lag} WAL records behind (limit {})", self.cfg.max_lag_records)))
    }

    async fn retry<T, Fut: Future<Output = Result<T>>, F: Fn() -> Fut>(
        &self,
        what: &str,
        seq: u64,
        f: F,
    ) -> Result<T, Halt> {
        let mut backoff = Duration::from_millis(200);
        loop {
            match f().await {
                Ok(v) => return Ok(v),
                Err(e) => {
                    Stats::add(&self.stats.failures, 1);
                    tracing::error!("clickhouse: {what} failed: {e:#}; retrying in {backoff:?}");
                    if let Some(h) = self.lag_halt(seq) {
                        return Err(h);
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
            }
        }
    }

    async fn catch_up(
        &self,
        client: &Client,
        pool: &MySqlPool,
        start: Position,
    ) -> Result<HashMap<u16, ThreadState>, Halt> {
        let threads = self.retry("start", start.seq, || prepare(client)).await?;
        let halt = || self.lag_halt(start.seq);
        let backfill = Backfill {
            client,
            pool,
            chunk: self.cfg.backfill_chunk,
            rate: self.cfg.backfill_rate,
            halt: &halt,
            stats: &self.stats,
        };
        Ok(backfill.run(threads, start.post_id).await?.threads)
    }

    async fn follow(&self, client: &Client, pool: &MySqlPool, start: Position, checkpoint: &AtomicU64) -> Halt {
        let mut threads = match self.catch_up(client, pool, start).await {
            Ok(t) => t,
            Err(h) => return h,
        };
        self.stats.set(State::Following);
        tracing::info!(
            "clickhouse: following WAL from {} ({} threads)",
            start.seq,
            threads.len()
        );
        let mut reader = match Reader::open(&self.dir, start.seq) {
            Ok(r) => r,
            Err(e) => return Halt::Detach(format!("cannot reopen WAL at {}: {e:#}", start.seq)),
        };
        let file = CursorFile::new(&self.dir, CURSOR);
        let mut pos = start;
        let mut batch = Batch::default();
        loop {
            if let Some(h) = self.lag_halt(pos.seq) {
                return h;
            }
            let notified = self.committed.notify.notified();
            let upto = self.committed.get();
            let mut read_any = false;
            while batch.posts.len() < self.cfg.batch {
                match read_record(&mut reader, upto) {
                    Ok(Some((seq, rec))) => {
                        read_any = true;
                        take(&mut batch, seq, rec);
                    }
                    Ok(None) => break,
                    Err(e) => {
                        tracing::error!("clickhouse: WAL read failed: {e:#}");
                        break;
                    }
                }
            }
            let due = batch
                .started
                .is_some_and(|t| t.elapsed() >= self.cfg.flush_every || batch.posts.len() >= self.cfg.batch);
            if due {
                let what = format!("flush {}..={}", batch.first_seq, batch.last_seq);
                threads = match self
                    .retry(&what, batch.first_seq, || flush(client, &self.stats, &threads, &batch))
                    .await
                {
                    Ok(t) => t,
                    Err(h) => return h,
                };
                pos.seq = batch.last_seq;
                pos.post_id = pos.post_id.max(batch.posts.iter().map(|p| p.id).max().unwrap_or(0));
                if let Err(e) = file.store(pos) {
                    tracing::error!("clickhouse: cursor save failed: {e:#}");
                }
                checkpoint.store(pos.seq, Ordering::Relaxed);
                batch = Batch::default();
                continue;
            }
            if read_any {
                continue;
            }
            let wait = batch.started.map_or(Duration::from_millis(250), |t| {
                self.cfg.flush_every.saturating_sub(t.elapsed())
            });
            let _ = tokio::time::timeout(wait, notified).await;
        }
    }

    async fn reattach(&self, client: &Client, pool: &MySqlPool) -> (Position, Arc<AtomicU64>) {
        let mut backoff = Duration::from_secs(1);
        loop {
            let ready = async {
                prepare(client).await?;
                let seq = self.persisted.get();
                let checkpoint = self.checkpoints.register(CURSOR, seq);
                match crate::db::max_post_id(pool).await {
                    Ok(post_id) => Ok((Position { seq, post_id }, checkpoint)),
                    Err(e) => {
                        self.checkpoints.unregister(CURSOR);
                        Err(e)
                    }
                }
            };
            match ready.await {
                Ok(v) => return v,
                Err(e) => {
                    tracing::error!("clickhouse: reattach failed: {e:#}; retrying in {backoff:?}");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(60));
                }
            }
        }
    }

    pub fn spawn(self) -> std::io::Result<std::thread::JoinHandle<()>> {
        std::thread::Builder::new().name("clickhouse".into()).spawn(move || {
            match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(rt) => rt.block_on(self.run()),
                Err(e) => tracing::error!("clickhouse: runtime failed to start: {e}"),
            }
        })
    }

    async fn connect(&self) -> MySqlPool {
        let mut backoff = Duration::from_secs(1);
        loop {
            match self.mysql.pool(2).await {
                Ok(pool) => return pool,
                Err(e) => {
                    tracing::error!("clickhouse: MySQL connect failed: {e:#}; retrying in {backoff:?}");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(60));
                }
            }
        }
    }

    async fn run(self) {
        let client = Client {
            http: reqwest::Client::new(),
            cfg: self.cfg.clone(),
        };
        self.stats.set(State::Starting);
        tokio::spawn(poll_server(client.clone(), self.stats.clone()));
        tokio::spawn(audit_loop(
            client.clone(),
            self.redis_url.clone(),
            self.mysql.clone(),
            self.stats.clone(),
        ));
        tokio::spawn(rollups_loop(client.clone(), self.mysql.clone()));
        tokio::spawn(crate::grids::nightly(client.clone(), self.mysql.clone()));
        tokio::spawn(crate::boards::nightly(client.clone(), self.mysql.clone()));
        let pool = self.connect().await;
        let mut start = self.start;
        let mut checkpoint = self.checkpoint.clone();
        loop {
            match self.follow(&client, &pool, start, &checkpoint).await {
                Halt::Fatal(why) => {
                    self.stats.set(State::Stopped);
                    self.checkpoints.unregister(CURSOR);
                    tracing::error!("clickhouse: stopped: {why}");
                    return;
                }
                Halt::Detach(why) => {
                    self.stats.set(State::Detached);
                    self.checkpoints.unregister(CURSOR);
                    tracing::error!("clickhouse: {why}; detached from the WAL, will refill from MySQL");
                    (start, checkpoint) = self.reattach(&client, &pool).await;
                    self.stats.set(State::Starting);
                    tracing::info!("clickhouse: reattached at WAL {} / post {}", start.seq, start.post_id);
                }
            }
        }
    }
}

fn partner_condition() -> String {
    let valid = Flag::IsCount.bit() | Flag::Valid.bit();
    format!(
        "bitAnd(flags, {valid}) = {valid} AND bitAnd(flags, {}) = 0",
        Flag::Deleted.bit()
    )
}

pub fn partner_refresh_sql(whole_thread: bool) -> String {
    let only = if whole_thread { " AND threadId = {t:UInt16}" } else { "" };
    format!(
        "INSERT INTO partner_day (day, threadId, authorId, partnerId, n, v)          SELECT toDate(toDateTime(intDiv(tsUs, 1000000), 'America/New_York')) AS d, threadId, authorId, pa, count(),            toUnixTimestamp64Milli(now64()) FROM (            SELECT threadId, tsUs, authorId,              lagInFrame(authorId) OVER (PARTITION BY threadId ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS pa,              row_number() OVER (PARTITION BY threadId ORDER BY id) AS rn            FROM post WHERE {} AND tsUs >= {{lead:UInt64}}{only})          WHERE rn > 1 AND tsUs >= {{from:UInt64}} GROUP BY d, threadId, authorId, pa",
        partner_condition()
    )
}

async fn refresh_partners(c: &Client, from_us: u64, thread: Option<u16>) -> Result<()> {
    let lead = from_us.saturating_sub(PARTNER_LEAD_US).to_string();
    let from = from_us.to_string();
    let t = thread.unwrap_or_default().to_string();
    c.exec(
        &partner_refresh_sql(thread.is_some()),
        &[("param_lead", &lead), ("param_from", &from), ("param_t", &t)],
    )
    .await
    .map(|_| ())
}

pub fn count_refresh_sql(whole_thread: bool) -> String {
    let only = if whole_thread { " AND threadId = {t:UInt16}" } else { "" };
    let valid = Flag::IsCount.bit() | Flag::Valid.bit();
    format!(
        "INSERT INTO count_hour (hour, threadId, authorId, authorUUID, posts, counts, mistakes, comments, v)          SELECT toStartOfHour(toDateTime(intDiv(tsUs, 1000000), 'America/New_York')) AS h, threadId, authorId, any(authorUUID),            count(), countIf(bitAnd(flags, {valid}) = {valid}), countIf(bitAnd(flags, {valid}) = {is_count}),            countIf(bitAnd(flags, {comment}) != 0), toUnixTimestamp64Milli(now64())          FROM post WHERE bitAnd(flags, {deleted}) = 0 AND tsUs >= {{from:UInt64}}{only} GROUP BY h, threadId, authorId",
        is_count = Flag::IsCount.bit(),
        comment = Flag::HasComment.bit(),
        deleted = Flag::Deleted.bit(),
    )
}

pub fn minute_refresh_sql(whole_thread: bool) -> String {
    let only = if whole_thread { " AND threadId = {t:UInt16}" } else { "" };
    let valid = Flag::IsCount.bit() | Flag::Valid.bit();
    format!(
        "INSERT INTO count_minute (minute, threadId, authorUUID, counts, v)          SELECT toUInt32(intDiv(tsUs, 60000000)) AS m, threadId, authorUUID, countIf(bitAnd(flags, {valid}) = {valid}),          toUnixTimestamp64Milli(now64()) FROM post WHERE bitAnd(flags, {deleted}) = 0 AND tsUs >= {{from:UInt64}}{only}          GROUP BY m, threadId, authorUUID",
        deleted = Flag::Deleted.bit(),
    )
}

async fn refresh_counts(c: &Client, from_us: u64, thread: Option<u16>) -> Result<()> {
    let from = from_us.to_string();
    let t = thread.unwrap_or_default().to_string();
    let params = [("param_from", from.as_str()), ("param_t", t.as_str())];
    c.exec(&count_refresh_sql(thread.is_some()), &params).await?;
    c.exec(&minute_refresh_sql(thread.is_some()), &params).await.map(|_| ())
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SplitShape {
    pub thread: u16,
    pub size: u32,
    pub offset: i64,
}

pub fn split_shapes(threads: &[stats::models::Thread]) -> Vec<SplitShape> {
    threads
        .iter()
        .filter(|t| !t.reset_on_mistakes && t.counts_per_split > 0)
        .filter_map(|t| {
            Some(SplitShape {
                thread: u16::try_from(t.id).ok()?,
                size: u32::try_from(t.counts_per_split).ok()?,
                offset: i64::from(t.split_offset),
            })
        })
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MilestoneShape {
    pub thread: u16,
    pub get_size: i64,
    pub offset: i64,
    pub reset: bool,
}

pub fn milestone_shapes(threads: &[stats::models::Thread]) -> Vec<MilestoneShape> {
    threads
        .iter()
        .filter_map(|t| {
            Some(MilestoneShape {
                thread: u16::try_from(t.id).ok()?,
                get_size: i64::from(t.counts_per_split.max(0)) * i64::from(t.splits_per_get.max(0)),
                offset: i64::from(t.split_offset),
                reset: t.reset_on_mistakes,
            })
        })
        .collect()
}

pub fn milestone_refresh_sql(shape: &MilestoneShape) -> String {
    use post_codec::milestone::{displayed_number, lands_on_get, milestone_number, palindrome, repdigit, valid_count};
    let n = milestone_number(shape.reset);
    let shown = displayed_number();
    let valid = valid_count();
    let (palindrome, repdigit) = (palindrome(), repdigit());
    format!(
        "INSERT INTO milestone_hour (hour, threadId, authorId, authorUUID, gets, assists, palindromes, repdigits, seconds,          odds, evens, bestSecond, bestSecondAt, bestMinute, bestMinuteAt, v)          SELECT toStartOfHour(toDateTime(mi * 60, 'America/New_York')) AS h, threadId, authorId, any(uuid), sum(g), sum(a),          sum(p), sum(r), sum(secs), sum(o), sum(e), max(bs), toUInt32(argMax(bsAt, (bs, bsAt))), max(mc),          toUInt32(argMax(mi * 60, (mc, mi))), toUnixTimestamp64Milli(now64())          FROM (SELECT intDiv(sec, 60) AS mi, threadId, authorId, any(uuid) AS uuid, sum(g) AS g, sum(a) AS a, sum(p) AS p,          sum(r) AS r, toUInt32(count()) AS secs, sum(o) AS o, sum(e) AS e, max(c) AS bs, argMax(sec, (c, sec)) AS bsAt,          sum(c) AS mc FROM (SELECT intDiv(tsUs, 1000000) AS sec, threadId, authorId, any(authorUUID) AS uuid,            toUInt32(countIf({valid} AND {})) AS g, toUInt32(countIf({valid} AND {})) AS a,            toUInt32(countIf({valid} AND {palindrome})) AS p, toUInt32(countIf({valid} AND {repdigit})) AS r,            toUInt32(countIf({valid} AND {shown} % 2 = 1)) AS o, toUInt32(countIf({valid} AND {shown} % 2 != 1)) AS e,            toUInt32(countIf({valid})) AS c            FROM post WHERE threadId = {} AND bitAnd(flags, {}) = 0 AND tsUs >= {{from:UInt64}} GROUP BY sec, threadId, authorId)          GROUP BY mi, threadId, authorId) GROUP BY h, threadId, authorId",
        lands_on_get(&n, 0, shape.get_size, shape.offset),
        lands_on_get(&n, 1, shape.get_size, shape.offset),
        shape.thread,
        Flag::Deleted.bit(),
    )
}

async fn refresh_milestones(c: &Client, shapes: &[MilestoneShape], from_us: u64) -> Result<()> {
    let from = from_us.to_string();
    for shape in shapes {
        c.exec(&milestone_refresh_sql(shape), &[("param_from", &from)]).await?;
    }
    Ok(())
}

pub fn split_refresh_sql() -> String {
    format!(
        "INSERT INTO split_author (threadId, size, splitOffset, split, authorUUID, counts, lastUs, v)          SELECT {{t:UInt16}}, {{size:UInt32}}, {{off:Int64}}, s, a, c, last, toUnixTimestamp64Milli(now64()) FROM (            SELECT s, a, c, last, sum(c) OVER (PARTITION BY s) AS total, max(last) OVER (PARTITION BY s) AS ended FROM (              SELECT toUInt32(intDiv(validCountNumber - {{off:Int64}} - 1, {{size:UInt32}})) AS s, authorUUID AS a,                count() AS c, max(tsUs) AS last              FROM post WHERE threadId = {{t:UInt16}} AND {} AND validCountNumber > {{off:Int64}} AND tsUs >= {{lead:UInt64}}              GROUP BY s, a))          WHERE total = {{size:UInt32}} AND ended >= {{from:UInt64}}",
        partner_condition()
    )
}

async fn refresh_splits(c: &Client, shapes: &[SplitShape], from_us: u64) -> Result<()> {
    let lead = from_us.saturating_sub(PARTNER_LEAD_US).to_string();
    let from = from_us.to_string();
    for shape in shapes {
        let (t, size, off) = (
            shape.thread.to_string(),
            shape.size.to_string(),
            shape.offset.to_string(),
        );
        c.exec(
            &split_refresh_sql(),
            &[
                ("param_t", &t),
                ("param_size", &size),
                ("param_off", &off),
                ("param_lead", &lead),
                ("param_from", &from),
            ],
        )
        .await?;
    }
    Ok(())
}

async fn refresh_rollups(c: &Client, from_us: u64, thread: Option<u16>) -> Result<()> {
    refresh_partners(c, from_us, thread).await?;
    refresh_counts(c, from_us, thread).await
}

const BY_AUTHOR: [(&str, &str); 2] = [
    ("count_hour_author", "count_hour"),
    ("milestone_hour_author", "milestone_hour"),
];

async fn table_exists(c: &Client, table: &str) -> Result<bool> {
    Ok(c.exec(&format!("EXISTS TABLE {table} FORMAT TSV"), &[]).await?.trim() == "1")
}

async fn copy_by_author(c: &Client, table: &str, source: &str) -> Result<()> {
    c.exec(&format!("INSERT INTO {table} SELECT * FROM {source} FINAL"), &[])
        .await
        .map(|_| ())
}

async fn create_by_author(c: &Client) {
    for (table, source) in BY_AUTHOR {
        if let Err(e) = create_copy(c, table, source).await {
            tracing::warn!("clickhouse: {table}: {e:#}");
            let _ = c.exec(&format!("DROP VIEW IF EXISTS {table}_mv"), &[]).await;
            let _ = c.exec(&format!("DROP TABLE IF EXISTS {table}"), &[]).await;
        }
    }
}

async fn create_copy(c: &Client, table: &str, source: &str) -> Result<()> {
    let fresh = !table_exists(c, table).await?;
    c.exec(
        &format!(
            "CREATE TABLE IF NOT EXISTS {table} AS {source} \
             ENGINE = ReplacingMergeTree(v) ORDER BY (authorUUID, threadId, hour, authorId)"
        ),
        &[],
    )
    .await?;
    c.exec(
        &format!("CREATE MATERIALIZED VIEW IF NOT EXISTS {table}_mv TO {table} AS SELECT * FROM {source}"),
        &[],
    )
    .await?;
    if fresh {
        copy_by_author(c, table, source).await?;
    }
    Ok(())
}

async fn rebuild_by_author(c: &Client) -> Result<()> {
    for (table, source) in BY_AUTHOR {
        c.exec(&format!("TRUNCATE TABLE {table}"), &[]).await?;
        copy_by_author(c, table, source).await?;
        println!("{table} rebuilt");
    }
    Ok(())
}

async fn create_rollups(c: &Client) -> Result<()> {
    c.exec(PARTNER_DAY_TABLE, &[]).await?;
    c.exec(COUNT_HOUR_TABLE, &[]).await?;
    c.exec(COUNT_MINUTE_TABLE, &[]).await?;
    c.exec(MILESTONE_HOUR_TABLE, &[]).await?;
    for column in MILESTONE_HOUR_COLUMNS {
        c.exec(column, &[]).await?;
    }
    c.exec(crate::speed_records::SPEED_RECORD_TABLE, &[]).await?;
    c.exec(crate::speed_records::SPEED_BY_COUNTER_TABLE, &[]).await?;
    c.exec(&crate::speed_records::speed_by_counter_view(), &[]).await?;
    c.exec(SNAP_MILESTONE_TABLE, &[]).await?;
    c.exec(&snap_milestone_view(), &[]).await?;
    c.exec(crate::replies::POST_REPLY_TABLE, &[]).await?;
    c.exec(ENDING_SEEN_TABLE, &[]).await?;
    c.exec(crate::grids::ENDING_GRID_TABLE, &[]).await?;
    c.exec(SPLIT_AUTHOR_TABLE, &[]).await?;
    create_by_author(c).await;
    crate::boards::create_tables(c).await;
    Ok(())
}

pub fn ending_insert_sql(whole_thread: bool) -> String {
    let only = if whole_thread { " AND threadId = {t:UInt16}" } else { "" };
    let valid = Flag::IsCount.bit() | Flag::Valid.bit();
    let digits = crate::grids::DIGITS.map(|d| d.to_string()).join(", ");
    format!(
        "INSERT INTO ending_seen (authorUUID, threadId, digits, v, firstDay, rev) \
         SELECT authorUUID, threadId, d, toUInt32(validCountNumber % toInt64(pow(10, d))), day, 65535 - toUInt16(day) \
         FROM (SELECT authorUUID, threadId, validCountNumber, \
         toDate(toDateTime(intDiv(tsUs, 1000000), 'America/New_York')) AS day FROM post \
         WHERE bitAnd(flags, {valid}) = {valid} AND bitAnd(flags, {deleted}) = 0 AND validCountNumber >= 0 \
         AND id > {{lo:UInt64}} AND id <= {{hi:UInt64}}{only}) ARRAY JOIN [{digits}] AS d",
        deleted = Flag::Deleted.bit(),
    )
}

async fn single_id(c: &Client, sql: &str, params: &[(&str, &str)]) -> Result<Option<u64>> {
    let body = c.exec(sql, params).await?;
    Ok(tsv_rows(&body)
        .next()
        .map(|cols| num::<u64>(&cols, 0))
        .filter(|id| *id > 0))
}

async fn refresh_endings(c: &Client, cursor: &mut Option<u64>, from_us: u64) -> Result<()> {
    let lo = match *cursor {
        Some(id) => id,
        None => {
            let from = from_us.to_string();
            let first = single_id(
                c,
                "SELECT min(id) FROM post WHERE tsUs >= {from:UInt64} FORMAT TSV",
                &[("param_from", &from)],
            )
            .await?;
            let Some(first) = first else { return Ok(()) };
            first - 1
        }
    };
    let lo_text = lo.to_string();
    let hi = single_id(
        c,
        "SELECT max(id) FROM post WHERE id > {lo:UInt64} FORMAT TSV",
        &[("param_lo", &lo_text)],
    )
    .await?;
    let Some(hi) = hi else {
        *cursor = Some(lo);
        return Ok(());
    };
    let hi_text = hi.to_string();
    c.exec(
        &ending_insert_sql(false),
        &[("param_lo", &lo_text), ("param_hi", &hi_text)],
    )
    .await?;
    *cursor = Some(hi);
    Ok(())
}

async fn backfill_endings(c: &Client) -> Result<()> {
    let threads = c
        .exec("SELECT DISTINCT threadId FROM post ORDER BY threadId FORMAT TSV", &[])
        .await?;
    let hi = u64::MAX.to_string();
    for cols in tsv_rows(&threads).collect::<Vec<_>>() {
        let thread: u16 = num(&cols, 0);
        let t = thread.to_string();
        c.exec(
            &ending_insert_sql(true),
            &[("param_t", &t), ("param_lo", "0"), ("param_hi", &hi)],
        )
        .await?;
        println!("thread {thread}: endings rebuilt");
    }
    Ok(())
}

async fn current_threads(
    pool: &mut Option<MySqlPool>,
    mysql: &cgg_core::MysqlConfig,
) -> Result<Vec<stats::models::Thread>> {
    if pool.is_none() {
        *pool = Some(mysql.pool(1).await?);
    }
    let Some(p) = pool.as_ref() else {
        return Ok(Vec::new());
    };
    stats::db::load_all_threads(p).await
}

fn yesterday_start_us() -> u64 {
    let zone = chrono_tz::America::New_York;
    let today = chrono::Utc::now().with_timezone(&zone).date_naive();
    let yesterday = today.pred_opt().unwrap_or(today);
    chrono::TimeZone::from_local_datetime(&zone, &yesterday.and_hms_opt(0, 0, 0).unwrap_or_default())
        .earliest()
        .map_or(0, |t| t.timestamp_micros().max(0) as u64)
}

async fn rollups_loop(c: Client, mysql: cgg_core::MysqlConfig) {
    if let Err(e) = create_rollups(&c).await {
        tracing::warn!("clickhouse: rollup tables: {e:#}");
        return;
    }
    let mut tick = tokio::time::interval(PARTNER_REFRESH_EVERY);
    let mut pool: Option<MySqlPool> = None;
    let mut speed_cursors = crate::speed_records::Cursors::default();
    let mut reply_edges = crate::replies::Edges::default();
    let mut ending_cursor: Option<u64> = None;
    loop {
        tick.tick().await;
        let from = yesterday_start_us();
        if let Err(e) = refresh_rollups(&c, from, None).await {
            tracing::warn!("clickhouse: rollup refresh: {e:#}");
        }
        let threads = match current_threads(&mut pool, &mysql).await {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!("clickhouse: thread shapes: {e:#}");
                continue;
            }
        };
        if let Err(e) = refresh_splits(&c, &split_shapes(&threads), from).await {
            tracing::warn!("clickhouse: split refresh: {e:#}");
        }
        if let Err(e) = refresh_milestones(&c, &milestone_shapes(&threads), from).await {
            tracing::warn!("clickhouse: milestone refresh: {e:#}");
        }
        if let Err(e) = crate::speed_records::refresh(&c, &threads, &mut speed_cursors).await {
            tracing::warn!("clickhouse: speed refresh: {e:#}");
        }
        if let Err(e) = refresh_endings(&c, &mut ending_cursor, from).await {
            tracing::warn!("clickhouse: ending refresh: {e:#}");
        }
        if let Err(e) = crate::replies::refresh(&c, &mut reply_edges).await {
            tracing::warn!("clickhouse: reply refresh: {e:#}");
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RollupStage {
    Counts,
    Splits,
    Milestones,
    Speed,
    Replies,
    Endings,
    Snapshots,
    Grids,
    Authors,
    Boards,
}

impl RollupStage {
    const ALL: [RollupStage; 10] = [
        RollupStage::Counts,
        RollupStage::Splits,
        RollupStage::Milestones,
        RollupStage::Speed,
        RollupStage::Replies,
        RollupStage::Endings,
        RollupStage::Snapshots,
        RollupStage::Grids,
        RollupStage::Authors,
        RollupStage::Boards,
    ];

    fn parse(name: &str) -> Result<RollupStage> {
        Ok(match name {
            "counts" => RollupStage::Counts,
            "splits" => RollupStage::Splits,
            "milestones" => RollupStage::Milestones,
            "speed" => RollupStage::Speed,
            "replies" => RollupStage::Replies,
            "endings" => RollupStage::Endings,
            "snapshots" => RollupStage::Snapshots,
            "grids" => RollupStage::Grids,
            "authors" => RollupStage::Authors,
            "boards" => RollupStage::Boards,
            _ => bail!(
                "unknown rollup stage {name}: counts, splits, milestones, speed, replies, endings, snapshots, grids, authors, boards"
            ),
        })
    }
}

pub fn rollup_stages(names: impl Iterator<Item = String>) -> Result<Vec<RollupStage>> {
    let picked = names.map(|n| RollupStage::parse(&n)).collect::<Result<Vec<_>>>()?;
    Ok(RollupStage::ALL
        .into_iter()
        .filter(|s| picked.is_empty() || picked.contains(s))
        .collect())
}

pub async fn rollup_backfill_command(cfg: ClickhouseConfig, pool: MySqlPool, stages: &[RollupStage]) -> Result<()> {
    let c = Client {
        http: reqwest::Client::new(),
        cfg,
    };
    create_rollups(&c).await?;
    let threads = stats::db::load_all_threads(&pool).await?;
    for stage in stages {
        match stage {
            RollupStage::Counts => backfill_counts(&c).await?,
            RollupStage::Splits => {
                for shape in split_shapes(&threads) {
                    refresh_splits(&c, &[shape], 0).await?;
                    println!("thread {}: splits of {} rebuilt", shape.thread, shape.size);
                }
            }
            RollupStage::Milestones => {
                for shape in milestone_shapes(&threads) {
                    refresh_milestones(&c, &[shape], 0).await?;
                    println!("thread {}: milestones rebuilt", shape.thread);
                }
            }
            RollupStage::Speed => crate::speed_records::rebuild(&c, &threads).await?,
            RollupStage::Replies => crate::replies::rebuild(&c).await?,
            RollupStage::Endings => backfill_endings(&c).await?,
            RollupStage::Snapshots => {
                crate::speed_records::fill_by_counter(&c).await?;
                c.exec("SYSTEM REFRESH VIEW snap_milestone_mv", &[]).await?;
                println!("snapshots rebuilt");
            }
            RollupStage::Grids => {
                let n = crate::grids::build(&c, &pool, true).await?;
                println!("ending grids rebuilt for {n} counters");
            }
            RollupStage::Authors => rebuild_by_author(&c).await?,
            RollupStage::Boards => {
                let n = crate::boards::build(&c, &pool).await?;
                println!("period boards rebuilt for {n} scopes");
            }
        }
    }
    println!("rollup backfill done");
    Ok(())
}

async fn backfill_counts(c: &Client) -> Result<()> {
    let threads = c
        .exec("SELECT DISTINCT threadId FROM post ORDER BY threadId FORMAT TSV", &[])
        .await?;
    for cols in tsv_rows(&threads).collect::<Vec<_>>() {
        let thread: u16 = num(&cols, 0);
        refresh_rollups(c, 0, Some(thread)).await?;
        println!("thread {thread}: rollups rebuilt");
    }
    Ok(())
}

#[cfg(test)]
mod rollup_stage_tests {
    use super::*;

    fn names(list: &[&str]) -> impl Iterator<Item = String> {
        list.iter().map(|s| s.to_string()).collect::<Vec<_>>().into_iter()
    }

    #[test]
    fn no_names_runs_every_stage_in_order() {
        assert_eq!(rollup_stages(names(&[])).unwrap(), RollupStage::ALL.to_vec());
    }

    #[test]
    fn named_stages_keep_the_backfill_order() {
        assert_eq!(
            rollup_stages(names(&["replies", "milestones"])).unwrap(),
            vec![RollupStage::Milestones, RollupStage::Replies]
        );
    }

    #[test]
    fn unknown_stage_is_refused() {
        assert!(rollup_stages(names(&["partners"])).is_err());
    }
}

const AUDIT_FIRST_AFTER: Duration = Duration::from_secs(120);
const AUDIT_LOG_ROWS: usize = 10;

#[derive(Clone, Copy)]
enum AuditState {
    Clean = 1,
    Drift = 2,
    MirrorBehind = 3,
    Failed = 4,
}

async fn stats_tally(
    redis: &mut redis::aio::ConnectionManager,
    threads: &[(u16, String)],
) -> Result<(Tally, Vec<(u16, u64)>)> {
    let mut tally = Tally::new();
    let mut bounds = Vec::new();
    for (id, name) in threads {
        if let Some(ts) = stats::redis_client::get_thread_stats(redis, name, None).await? {
            bounds.push((*id, ts.last_updated));
            tally.insert(name.clone(), ts.leaderboard.into_iter().collect());
        }
    }
    Ok((tally, bounds))
}

async fn mirror_tally(c: &Client, bounds: &[(u16, u64)], names: &HashMap<u16, String>) -> Result<Option<Tally>> {
    let highest = bounds.iter().map(|(_, upto)| *upto).max().unwrap_or(0).to_string();
    let newest: u64 = tsv_rows(
        &c.exec(
            "SELECT max(id) FROM post WHERE id >= {highest:UInt64} FORMAT TSV",
            &[("param_highest", &highest)],
        )
        .await?,
    )
    .next()
    .map_or(0, |cols| num(&cols, 0));
    if bounds.iter().any(|(_, upto)| *upto > newest) {
        return Ok(None);
    }
    let sql = format!(
        "SELECT threadId, any(authorUUID), countIf(bitAnd(flags, {}) != 0) AS c FROM post \
         WHERE id <= {{b:Map(UInt16, UInt64)}}[threadId] GROUP BY threadId, authorId HAVING c > 0 FORMAT TSV",
        Flag::Valid.bit()
    );
    let body = c.exec(&sql, &[("param_b", &stats_audit::bounds_param(bounds))]).await?;
    let mut tally = Tally::new();
    for cols in tsv_rows(&body) {
        let Some(name) = names.get(&num::<u16>(&cols, 0)) else {
            continue;
        };
        *tally
            .entry(name.clone())
            .or_default()
            .entry(text(&cols, 1).unwrap_or_default())
            .or_insert(0) += num::<i64>(&cols, 2);
    }
    Ok(Some(tally))
}

async fn audit_once(
    c: &Client,
    redis: &mut redis::aio::ConnectionManager,
    pool: &MySqlPool,
) -> Result<Option<stats_audit::Report>> {
    let rows: Vec<(i32, String)> = sqlx::query_as("SELECT id, name FROM thread").fetch_all(pool).await?;
    let threads: Vec<(u16, String)> = rows
        .into_iter()
        .filter_map(|(id, name)| Some((u16::try_from(id).ok()?, name)))
        .collect();
    let names: HashMap<u16, String> = threads.iter().cloned().collect();
    let (stats_side, bounds) = stats_tally(redis, &threads).await?;
    let Some(mirror_side) = mirror_tally(c, &bounds, &names).await? else {
        return Ok(None);
    };
    Ok(Some(stats_audit::compare(&mirror_side, &stats_side)))
}

fn record_audit(stats: &Stats, state: AuditState, report: Option<&stats_audit::Report>) {
    stats.audit_state.store(state as u64, Ordering::Relaxed);
    stats.audit_runs.fetch_add(1, Ordering::Relaxed);
    stats.audit_last_unix_ms.store(unix_ms(), Ordering::Relaxed);
    if let Some(r) = report {
        stats
            .audit_threads_drifted
            .store(r.threads_drifted as u64, Ordering::Relaxed);
        stats.audit_missing.store(r.missing.max(0) as u64, Ordering::Relaxed);
        stats.audit_extra.store(r.extra.max(0) as u64, Ordering::Relaxed);
    }
}

fn log_drift(r: &stats_audit::Report) {
    tracing::warn!(
        threads = r.threads_drifted,
        missing = r.missing,
        extra = r.extra,
        "stats audit: stats disagree with the post mirror"
    );
    for d in r.drifts.iter().take(AUDIT_LOG_ROWS) {
        tracing::warn!(
            thread = %d.thread,
            counter = %d.counter,
            mirror = d.mirror,
            stats = d.stats,
            repair = %format!("stats --init --thread {}", d.thread),
            "stats audit drift"
        );
    }
}

async fn audit_loop(c: Client, redis_url: String, mysql: cgg_core::MysqlConfig, stats: Arc<Stats>) {
    tokio::time::sleep(AUDIT_FIRST_AFTER).await;
    let mut tick = tokio::time::interval(c.cfg.audit_every);
    let mut redis: Option<redis::aio::ConnectionManager> = None;
    let mut pool: Option<MySqlPool> = None;
    loop {
        tick.tick().await;
        if redis.is_none() {
            redis = match redis::Client::open(redis_url.as_str()) {
                Ok(client) => redis::aio::ConnectionManager::new(client).await.ok(),
                Err(_) => None,
            };
        }
        if pool.is_none() {
            pool = mysql.pool(2).await.ok();
        }
        let (Some(r), Some(p)) = (redis.as_mut(), pool.as_ref()) else {
            record_audit(&stats, AuditState::Failed, None);
            continue;
        };
        match audit_once(&c, r, p).await {
            Ok(None) => record_audit(&stats, AuditState::MirrorBehind, None),
            Ok(Some(report)) if report.drifts.is_empty() => record_audit(&stats, AuditState::Clean, Some(&report)),
            Ok(Some(report)) => {
                log_drift(&report);
                record_audit(&stats, AuditState::Drift, Some(&report));
            }
            Err(e) => {
                tracing::warn!("stats audit failed: {e:#}");
                record_audit(&stats, AuditState::Failed, None);
            }
        }
    }
}

pub async fn audit_command(cfg: ClickhouseConfig, redis_url: &str, pool: MySqlPool) -> Result<()> {
    let c = Client {
        http: reqwest::Client::new(),
        cfg,
    };
    let mut redis = redis::aio::ConnectionManager::new(redis::Client::open(redis_url)?).await?;
    let Some(report) = audit_once(&c, &mut redis, &pool).await? else {
        bail!("the post mirror is behind the stats checkpoint; try again shortly");
    };
    println!(
        "{} threads checked, {} drifted, {} counts missing from stats, {} extra",
        report.threads_checked, report.threads_drifted, report.missing, report.extra
    );
    for d in &report.drifts {
        println!("{}	{}	mirror {}	stats {}", d.thread, d.counter, d.mirror, d.stats);
    }
    let mut threads: Vec<&str> = report.drifts.iter().map(|d| d.thread.as_str()).collect();
    threads.sort_unstable();
    threads.dedup();
    for t in threads {
        println!("repair: stats --init --thread {t}");
    }
    Ok(())
}

pub async fn backfill_command(cfg: ClickhouseConfig, pool: MySqlPool) -> Result<()> {
    let client = Client {
        http: reqwest::Client::new(),
        cfg: cfg.clone(),
    };
    let threads = prepare(&client).await?;
    let upto = crate::db::max_post_id(&pool).await?;
    let never = || None;
    let stats = Stats::default();
    let backfill = Backfill {
        client: &client,
        pool: &pool,
        chunk: cfg.backfill_chunk,
        rate: cfg.backfill_rate,
        halt: &never,
        stats: &stats,
    };
    match backfill.run(threads, upto).await {
        Ok(done) => {
            println!(
                "backfilled {} posts up to {upto}, {} gap repairs",
                done.posts, done.repairs
            );
            Ok(())
        }
        Err(Halt::Fatal(why) | Halt::Detach(why)) => bail!("backfill stopped: {why}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "needs MILESTONE_CHECK_URL pointing at a ClickHouse database with posts"]
    async fn milestone_rules_match_clickhouse() {
        use post_codec::milestone::{
            Shape, hits, lands_on_get, milestone_number, palindrome, repdigit, typed_text, valid_count,
        };
        let url = std::env::var("MILESTONE_CHECK_URL").unwrap();
        let shapes = [
            Shape {
                get_size: 1000,
                offset: 0,
                reset: false,
            },
            Shape {
                get_size: 100,
                offset: 50,
                reset: false,
            },
            Shape {
                get_size: 1000,
                offset: 0,
                reset: true,
            },
            Shape {
                get_size: 0,
                offset: 0,
                reset: false,
            },
        ];
        let mut cols = vec![format!("base64Encode({})", typed_text()), "validCountNumber".to_owned()];
        for s in &shapes {
            let n = milestone_number(s.reset);
            cols.push(format!(
                "toUInt8(ifNull({}, 0))",
                lands_on_get(&n, 0, s.get_size, s.offset)
            ));
            cols.push(format!(
                "toUInt8(ifNull({}, 0))",
                lands_on_get(&n, 1, s.get_size, s.offset)
            ));
        }
        cols.push(format!("toUInt8({})", palindrome()));
        cols.push(format!("toUInt8({})", repdigit()));
        let sql = format!(
            "SELECT {} FROM post WHERE {} AND (cityHash64(id) % 100 = 0 OR id IN (SELECT any(id) FROM post GROUP BY {})) FORMAT TSV",
            cols.join(", "),
            valid_count(),
            typed_text()
        );
        let body = reqwest::Client::new()
            .post(&url)
            .body(sql)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let mut rows = 0;
        for line in body.lines() {
            let f: Vec<&str> = line.split('\t').collect();
            assert!(f.len() == 12, "unexpected row {line}");
            let typed =
                String::from_utf8(base64::Engine::decode(&base64::engine::general_purpose::STANDARD, f[0]).unwrap())
                    .unwrap();
            let vcn = f[1].parse::<i64>().ok();
            let flag = |i: usize| f[i] == "1";
            for (k, s) in shapes.iter().enumerate() {
                let h = hits(s, &typed, vcn);
                assert_eq!(
                    (h.get, h.assist),
                    (flag(2 + 2 * k), flag(3 + 2 * k)),
                    "{typed:?} #{vcn:?} under {s:?}"
                );
            }
            let h = hits(&shapes[0], &typed, vcn);
            assert_eq!((h.palindrome, h.repdigit), (flag(10), flag(11)), "{typed:?}");
            rows += 1;
        }
        assert!(rows > 0, "no posts: {body}");
        println!("{rows} posts agree");
    }

    fn plain(id: u64, uuid: &str) -> Plain {
        Plain {
            id,
            uuid: uuid.into(),
            comment: Some("hi".into()),
            has_comment: true,
            raw_text: "5hi".into(),
            ..Plain::default()
        }
    }

    #[test]
    fn comment_delete_applies_to_a_buffered_post() {
        let mut b = Batch::default();
        b.posts.push(plain(7, "u7"));
        b.delete_comment(CommentDelete {
            id: None,
            uuid: "u7".into(),
            raw_text: "5".into(),
        });
        assert!(b.deletes.is_empty());
        assert_eq!(b.posts[0].comment, None);
        assert!(b.posts[0].is_comment_deleted);
        assert_eq!(b.posts[0].raw_text, "5");
    }

    fn post(thread_id: u16, id: u64, valid: bool) -> Plain {
        Plain {
            id,
            thread_id,
            uuid: format!("u{id}"),
            timestamp: format!("{}", 1_700_000_000_000 + id),
            time_since_last_post: Some("1".into()),
            time_since_last_count: Some("1".into()),
            is_count: true,
            is_valid_count: Some(valid),
            valid_count_number: valid.then_some(id as i64),
            ..Plain::default()
        }
    }

    #[test]
    fn replayed_posts_are_written_once() {
        let posts = [post(1, 1, true), post(1, 2, true), post(2, 3, true)];
        let first = encode_batch(&HashMap::new(), &posts);
        let replay = [post(1, 2, true), post(2, 3, true), post(1, 4, false)];
        let second = encode_batch(&first.threads, &replay);
        assert_eq!(first.rows.lines().count(), 3);
        assert_eq!(second.rows.lines().count(), 1);
        assert_eq!(second.threads[&1].last_id, 4);
        assert_eq!(second.threads[&1].ctx.streak, -1);
        assert_eq!(second.threads[&1].ctx.pos, 2);
    }

    #[test]
    fn a_failed_flush_leaves_thread_state_untouched() {
        let start = HashMap::new();
        let encoded = encode_batch(&start, &[post(1, 1, true)]);
        assert!(start.is_empty());
        assert_eq!(encoded.threads[&1].last_id, 1);
    }

    #[test]
    fn metrics_are_silent_while_the_writer_is_off() {
        let stats = Stats::default();
        let mut out = String::new();
        stats.render(&mut out);
        assert!(out.is_empty());
        stats.set(State::Following);
        stats.render(&mut out);
        assert!(out.contains(
            "cgg_clickhouse_state 3
"
        ));
        assert!(out.contains(
            "cgg_clickhouse_visible_seconds_count 0
"
        ));
    }

    #[test]
    fn visibility_is_measured_from_the_post_timestamp() {
        let made = format!("{}.5", unix_ms() - 2_000);
        let d = visible_after(&made).unwrap();
        assert!((1_900..2_200).contains(&d.as_millis()), "{d:?}");
        assert_eq!(visible_after("not a time"), None);
    }

    #[test]
    fn comment_delete_for_an_older_post_is_queued() {
        let mut b = Batch::default();
        b.delete_comment(CommentDelete {
            id: Some(3),
            uuid: "u3".into(),
            raw_text: String::new(),
        });
        assert_eq!(b.deletes.len(), 1);
    }
}

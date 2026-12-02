use crate::clickhouse::{Client, num, tsv_rows};
use crate::config::ClickhouseConfig;
use ahash::AHashMap as HashMap;
use anyhow::Result;
use post_codec::{Flag, derive, tsv};
use sqlx::mysql::MySqlPool;
use stats::models::{Post, SpeedEntry, SplitSpeedEntry, Thread};
use stats::speed::{RunLength, boundary_lookups_needed, speed_records, split_speed_records};
use stats::stats_engine::classify_posts;

pub const SPEED_RECORD_TABLE: &str = "CREATE TABLE IF NOT EXISTS speed_record (threadId UInt16, kind UInt8, \
     endId UInt64, startUuid String, endUuid String, timeUs Int64, startCount String, endCount String, \
     startNumber Int64, endNumber Int64, endMs Int64, qualified Array(String), fake UInt8, v UInt64) \
     ENGINE = ReplacingMergeTree(v) ORDER BY (threadId, kind, endId)";

const POST_COLUMNS: &str =
    "id, tsUs, uuidRest, flags, validCountNumber, authorUUID, countContent, rawCountRaw, uuidRaw, tsRaw, thread";
const BATCH: usize = 200_000;
const MAX_TAIL: usize = 100_000;
const GET: u8 = 1;
const SPLIT: u8 = 2;

fn has(flags: u32, f: Flag) -> bool {
    flags & f.bit() != 0
}

fn post_from(cols: &[Option<String>]) -> Post {
    let text = |i: usize| cols.get(i).cloned().flatten().unwrap_or_default();
    let flags: u32 = num(cols, 3);
    let ts_us: u64 = num(cols, 1);
    let raw_count = if has(flags, Flag::RawCountNull) {
        None
    } else if has(flags, Flag::RawCountRaw) {
        Some(text(7))
    } else if has(flags, Flag::CountContentPresent) {
        Some(text(6))
    } else {
        Some(String::new())
    };
    Post {
        id: num(cols, 0),
        uuid: if has(flags, Flag::UuidRaw) {
            text(8)
        } else {
            derive::uuid_from_rest(ts_us, num(cols, 2))
        },
        thread: text(10),
        author_uuid: text(5),
        timestamp: if has(flags, Flag::TsRaw) {
            text(9)
        } else {
            derive::timestamp_of(ts_us)
        },
        is_count: has(flags, Flag::IsCount),
        is_valid_count: has(flags, Flag::ValidKnown).then(|| has(flags, Flag::Valid)),
        valid_count_number: has(flags, Flag::ValidCountNumberPresent).then(|| num(cols, 4)),
        raw_count,
        has_comment: has(flags, Flag::HasComment),
    }
}

async fn posts(c: &Client, where_sql: &str) -> Result<Vec<Post>> {
    let body = c
        .exec(
            &format!("SELECT {POST_COLUMNS} FROM post WHERE {where_sql} FORMAT TSV"),
            &[],
        )
        .await?;
    Ok(tsv_rows(&body).map(|cols| post_from(&cols)).collect())
}

fn valid_mask() -> u32 {
    Flag::ValidKnown.bit() | Flag::Valid.bit()
}

async fn boundaries(c: &Client, thread: &Thread, lookups: &[(String, i64)]) -> Result<HashMap<(String, i64), Post>> {
    let numbers: Vec<String> = lookups.iter().map(|(_, n)| n.to_string()).collect();
    if numbers.is_empty() {
        return Ok(HashMap::new());
    }
    let found = posts(
        c,
        &format!(
            "threadId = {} AND bitAnd(flags, {m}) = {m} AND validCountNumber IN ({})",
            thread.id,
            numbers.join(", "),
            m = valid_mask()
        ),
    )
    .await?;
    Ok(found
        .into_iter()
        .filter_map(|p| Some(((p.thread.clone(), p.valid_count_number?), p)))
        .collect())
}

async fn last_mistake_before(c: &Client, thread: &Thread, before_id: u64) -> Result<Option<Post>> {
    let mask = Flag::IsCount.bit() | valid_mask();
    let mistake = Flag::IsCount.bit() | Flag::ValidKnown.bit();
    Ok(posts(
        c,
        &format!(
            "threadId = {} AND bitAnd(flags, {mask}) = {mistake} AND id < {before_id} ORDER BY id DESC LIMIT 1",
            thread.id
        ),
    )
    .await?
    .pop())
}

fn is_mistake(p: &Post) -> bool {
    p.is_count && p.is_valid_count == Some(false)
}

struct Progress {
    tail: Vec<Post>,
    last_mistake: Option<Post>,
}

fn next_tail(tail: Vec<Post>, batch: Vec<Post>, gets: &[Post], splits: &[Post], thread: &Thread) -> Vec<Post> {
    let mut all = tail;
    all.extend(batch);
    let keep_from = [gets.last(), splits.last()].into_iter().flatten().map(|p| p.id).min();
    let floor = all.len().saturating_sub(thread.get_size().max(1) as usize * 2);
    let start = keep_from
        .map(|id| all.partition_point(|p| p.id < id))
        .unwrap_or(floor)
        .min(floor)
        .max(all.len().saturating_sub(MAX_TAIL));
    all.split_off(start)
}

struct Records {
    gets: Vec<SpeedEntry>,
    splits: Vec<SplitSpeedEntry>,
    ids: HashMap<String, u64>,
}

async fn step(
    c: &Client,
    thread: &Thread,
    batch: &[Post],
    progress: &Progress,
) -> Result<(Records, Vec<Post>, Vec<Post>)> {
    let (gets, _, splits) = classify_posts(batch, thread);
    let mut lookups = boundary_lookups_needed(&gets, thread, false);
    lookups.extend(boundary_lookups_needed(&splits, thread, true));
    let bounds = boundaries(c, thread, &lookups).await?;
    let mistake = progress.last_mistake.as_ref();
    let records = Records {
        gets: if gets.is_empty() {
            Vec::new()
        } else {
            speed_records(batch, &progress.tail, &gets, thread, &bounds, mistake, RunLength::Any)
        },
        splits: if splits.is_empty() || thread.counts_per_split <= 0 {
            Vec::new()
        } else {
            split_speed_records(batch, &progress.tail, &splits, thread, &bounds, mistake, RunLength::Any)
        },
        ids: progress
            .tail
            .iter()
            .chain(batch)
            .map(|p| (p.uuid.clone(), p.id))
            .collect(),
    };
    Ok((records, gets, splits))
}

fn record_row(out: &mut String, thread: u16, kind: u8, end_id: u64, e: RecordFields, fake: bool, v: u64) {
    let mut field = |s: &str| {
        tsv::escape(s, out);
        out.push('\t');
    };
    field(&thread.to_string());
    field(&kind.to_string());
    field(&end_id.to_string());
    field(e.start);
    field(e.end);
    field(&e.time.to_string());
    field(e.start_count);
    field(e.end_count);
    field(&e.start_number.to_string());
    field(&e.end_number.to_string());
    field(&(stats::models::uuid_parse_to_nano(e.end) / 1_000_000).to_string());
    let qualified: Vec<String> = e
        .qualified
        .iter()
        .map(|q| format!("'{}'", q.replace('\\', "\\\\").replace('\'', "\\'")))
        .collect();
    field(&format!("[{}]", qualified.join(",")));
    field(if fake { "1" } else { "0" });
    out.push_str(&v.to_string());
    out.push('\n');
}

struct RecordFields<'a> {
    start: &'a str,
    end: &'a str,
    time: i64,
    start_count: &'a str,
    end_count: &'a str,
    start_number: i64,
    end_number: i64,
    qualified: &'a [String],
}

async fn store(c: &Client, thread: &Thread, records: &Records) -> Result<usize> {
    let Ok(t) = u16::try_from(thread.id) else {
        return Ok(0);
    };
    let v = chrono::Utc::now().timestamp_millis().max(0) as u64;
    let mut out = String::new();
    let mut n = 0;
    for r in &records.gets {
        if let Some(&end_id) = records.ids.get(&r.end) {
            let fields = RecordFields {
                start: &r.start,
                end: &r.end,
                time: r.time,
                start_count: &r.start_count,
                end_count: &r.end_count,
                start_number: r.start_count_number,
                end_number: r.end_count_number,
                qualified: &r.qualified_counters,
            };
            record_row(&mut out, t, GET, end_id, fields, false, v);
            n += 1;
        }
    }
    for r in &records.splits {
        if let Some(&end_id) = records.ids.get(&r.end) {
            let fields = RecordFields {
                start: &r.start,
                end: &r.end,
                time: r.time,
                start_count: &r.start_count,
                end_count: &r.end_count,
                start_number: r.start_count_number,
                end_number: r.end_count_number,
                qualified: &r.qualified_counters,
            };
            record_row(&mut out, t, SPLIT, end_id, fields, r.is_fake, v);
            n += 1;
        }
    }
    if n > 0 {
        let token = format!("speed-{}-{v}-{n}", thread.id);
        c.insert("INSERT INTO speed_record FORMAT TSV", &token, out).await?;
    }
    Ok(n)
}

async fn run_from(c: &Client, thread: &Thread, from_id: u64) -> Result<usize> {
    let mut progress = Progress {
        tail: Vec::new(),
        last_mistake: if thread.reset_on_mistakes {
            last_mistake_before(c, thread, from_id).await?
        } else {
            None
        },
    };
    let mut cursor = from_id;
    let mut stored = 0;
    loop {
        let batch = posts(
            c,
            &format!("threadId = {} AND id >= {cursor} ORDER BY id LIMIT {BATCH}", thread.id),
        )
        .await?;
        let Some(last) = batch.last().map(|p| p.id) else {
            break;
        };
        let (records, gets, splits) = step(c, thread, &batch, &progress).await?;
        stored += store(c, thread, &records).await?;
        if let Some(m) = batch.iter().rev().find(|p| is_mistake(p)) {
            progress.last_mistake = Some(m.clone());
        }
        let full = batch.len() == BATCH;
        progress.tail = next_tail(std::mem::take(&mut progress.tail), batch, &gets, &splits, thread);
        cursor = last + 1;
        if !full {
            break;
        }
    }
    Ok(stored)
}

fn tracked(threads: &[Thread]) -> impl Iterator<Item = &Thread> {
    threads
        .iter()
        .filter(|t| t.get_size() > 0 && u16::try_from(t.id).is_ok())
}

async fn resume_points(c: &Client) -> Result<HashMap<u16, u64>> {
    let body = c
        .exec(
            "SELECT threadId, min(last) FROM (SELECT threadId, kind, max(endId) AS last FROM speed_record \
             GROUP BY threadId, kind) GROUP BY threadId FORMAT TSV",
            &[],
        )
        .await?;
    Ok(tsv_rows(&body).map(|cols| (num(&cols, 0), num(&cols, 1))).collect())
}

const RECENT_US: u64 = 2 * 86_400 * 1_000_000;

async fn recent_starts(c: &Client) -> Result<HashMap<u16, u64>> {
    let since = (chrono::Utc::now().timestamp_micros().max(0) as u64).saturating_sub(RECENT_US);
    let body = c
        .exec(
            &format!("SELECT threadId, min(id) FROM post WHERE tsUs >= {since} GROUP BY threadId FORMAT TSV"),
            &[],
        )
        .await?;
    Ok(tsv_rows(&body).map(|cols| (num(&cols, 0), num(&cols, 1))).collect())
}

pub async fn refresh(c: &Client, threads: &[Thread]) -> Result<()> {
    let points = resume_points(c).await?;
    let recent = recent_starts(c).await?;
    for thread in tracked(threads) {
        let Ok(t) = u16::try_from(thread.id) else {
            continue;
        };
        let Some(from) = points.get(&t).or_else(|| recent.get(&t)).copied() else {
            continue;
        };
        run_from(c, thread, from).await?;
    }
    Ok(())
}

pub async fn rebuild(c: &Client, threads: &[Thread]) -> Result<()> {
    c.exec(SPEED_RECORD_TABLE, &[]).await?;
    c.exec("TRUNCATE TABLE speed_record", &[]).await?;
    for thread in tracked(threads) {
        let n = run_from(c, thread, 0).await?;
        println!("thread {}: {n} speed records", thread.id);
    }
    Ok(())
}

pub async fn rebuild_command(cfg: ClickhouseConfig, pool: MySqlPool) -> Result<()> {
    let c = Client::new(cfg);
    rebuild(&c, &stats::db::load_all_threads(&pool).await?).await?;
    println!("speed records rebuilt");
    Ok(())
}

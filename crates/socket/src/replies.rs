use crate::clickhouse::{Client, num, tsv_rows};
use anyhow::Result;
use post_codec::Flag;
use post_codec::milestone::valid_count;

pub const POST_REPLY_TABLE: &str = "CREATE TABLE IF NOT EXISTS post_reply (threadId UInt16, \
    id UInt64 CODEC(Delta, ZSTD(3)), tsUs UInt64 CODEC(Delta, T64, ZSTD(3)), flags UInt32 CODEC(ZSTD(3)), \
    authorId UInt32 CODEC(ZSTD(3)), authorUUID LowCardinality(String), \
    validCountNumber Int64 CODEC(Delta, ZSTD(3)), target Int64 CODEC(Delta, ZSTD(3)), gapMs UInt32 CODEC(ZSTD(3))) \
    ENGINE = ReplacingMergeTree ORDER BY (threadId, id)";

const SETTLE_US: u64 = 3_600_000_000;
const CHUNK_ROWS: u64 = 1_000_000;

fn not_deleted() -> String {
    format!("bitAnd(flags, {}) = 0", Flag::Deleted.bit())
}

fn append_sql() -> String {
    let valid = valid_count();
    format!(
        "INSERT INTO post_reply (threadId, id, tsUs, flags, authorId, authorUUID, validCountNumber, target, gapMs) \
         SELECT threadId, id, tsUs, flags, authorId, authorUUID, validCountNumber, target, gapMs FROM ( \
           SELECT threadId, id, tsUs, flags, authorId, authorUUID, validCountNumber, \
             toUInt32(least(intDiv(tsUs - lagInFrame(tsUs, 1, tsUs) OVER w, 1000), 4294967295)) AS gapMs, \
             if({valid}, validCountNumber, greatest({{seed:Int64}}, max(if({valid}, validCountNumber, 0)) OVER (PARTITION BY threadId \
               ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)) + 1) AS target \
           FROM post WHERE threadId = {{t:UInt16}} AND {live} AND id >= {{last:UInt64}} \
             AND tsUs < {{before:UInt64}} AND id < {{upto:UInt64}} \
           WINDOW w AS (PARTITION BY threadId ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) \
         WHERE id > {{last:UInt64}}",
        live = not_deleted(),
    )
}

async fn threads(c: &Client) -> Result<Vec<u16>> {
    let body = c
        .exec("SELECT DISTINCT threadId FROM post ORDER BY threadId FORMAT TSV", &[])
        .await?;
    Ok(tsv_rows(&body).map(|cols| num(&cols, 0)).collect())
}

async fn chunk_end(c: &Client, t: &str, last: u64, before_us: u64) -> Result<Option<u64>> {
    let body = c
        .exec(
            &format!(
                "SELECT id FROM post WHERE threadId = {{t:UInt16}} AND {} AND id > {{last:UInt64}} \
                 AND tsUs < {{before:UInt64}} ORDER BY id LIMIT 1 OFFSET {CHUNK_ROWS} FORMAT TSV",
                not_deleted()
            ),
            &[
                ("param_t", t),
                ("param_last", &last.to_string()),
                ("param_before", &before_us.to_string()),
            ],
        )
        .await?;
    Ok(tsv_rows(&body).next().map(|cols| num(&cols, 0)))
}

#[derive(Clone, Copy, Default)]
pub struct Edge {
    last: u64,
    seed: i64,
}

async fn edge_after(c: &Client, t: &str, from: Edge) -> Result<Edge> {
    let valid = valid_count();
    let body = c
        .exec(
            &format!(
                "SELECT max(id), maxIf(validCountNumber, {valid}) FROM post_reply                  WHERE threadId = {{t:UInt16}} AND id > {{last:UInt64}} FORMAT TSV"
            ),
            &[("param_t", t), ("param_last", &from.last.to_string())],
        )
        .await?;
    let cols = tsv_rows(&body).next().unwrap_or_default();
    Ok(Edge {
        last: from.last.max(num(&cols, 0)),
        seed: from.seed.max(num(&cols, 1)),
    })
}

async fn append_chunk(c: &Client, t: &str, before_us: u64, edge: Edge) -> Result<(bool, Edge)> {
    let end = chunk_end(c, t, edge.last, before_us).await?;
    c.exec(
        &append_sql(),
        &[
            ("param_t", t),
            ("param_last", &edge.last.to_string()),
            ("param_seed", &edge.seed.to_string()),
            ("param_before", &before_us.to_string()),
            ("param_upto", &end.unwrap_or(u64::MAX).to_string()),
        ],
    )
    .await?;
    Ok((end.is_some(), edge_after(c, t, edge).await?))
}

fn settled_before_us() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_micros())
        .unwrap_or_default()
        .saturating_sub(SETTLE_US)
}

pub type Edges = ahash::AHashMap<u16, Edge>;

pub async fn refresh(c: &Client, edges: &mut Edges) -> Result<()> {
    let before = settled_before_us();
    for thread in threads(c).await? {
        let t = thread.to_string();
        let edge = match edges.get(&thread) {
            Some(e) => *e,
            None => edge_after(c, &t, Edge::default()).await?,
        };
        let (_, next) = append_chunk(c, &t, before, edge).await?;
        edges.insert(thread, next);
    }
    Ok(())
}

pub async fn rebuild(c: &Client) -> Result<()> {
    let before = settled_before_us();
    for thread in threads(c).await? {
        let t = thread.to_string();
        let mut edge = edge_after(c, &t, Edge::default()).await?;
        loop {
            let (more, next) = append_chunk(c, &t, before, edge).await?;
            edge = next;
            if !more {
                break;
            }
        }
        println!("thread {thread}: replies appended");
    }
    c.exec("OPTIMIZE TABLE post_reply FINAL", &[]).await.map(|_| ())
}

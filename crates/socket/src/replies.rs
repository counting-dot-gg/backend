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

fn append_sql() -> String {
    let valid = valid_count();
    format!(
        "INSERT INTO post_reply (threadId, id, tsUs, flags, authorId, authorUUID, validCountNumber, target, gapMs) \
         SELECT threadId, id, tsUs, flags, authorId, authorUUID, validCountNumber, target, gapMs FROM ( \
           SELECT threadId, id, tsUs, flags, authorId, authorUUID, validCountNumber, \
             toUInt32(least(intDiv(tsUs - lagInFrame(tsUs, 1, tsUs) OVER w, 1000), 4294967295)) AS gapMs, \
             if({valid}, validCountNumber, greatest({{seed:Int64}}, max(if({valid}, validCountNumber, 0)) OVER (PARTITION BY threadId \
               ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)) + 1) AS target \
           FROM post WHERE threadId = {{t:UInt16}} AND bitAnd(flags, {deleted}) = 0 AND id >= {{last:UInt64}} \
             AND tsUs < {{before:UInt64}} \
           WINDOW w AS (PARTITION BY threadId ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) \
         WHERE id > {{last:UInt64}}",
        deleted = Flag::Deleted.bit(),
    )
}

async fn threads(c: &Client) -> Result<Vec<u16>> {
    let body = c
        .exec("SELECT DISTINCT threadId FROM post ORDER BY threadId FORMAT TSV", &[])
        .await?;
    Ok(tsv_rows(&body).map(|cols| num(&cols, 0)).collect())
}

async fn append_thread(c: &Client, thread: u16, before_us: u64) -> Result<()> {
    let t = thread.to_string();
    let valid = valid_count();
    let edge = c
        .exec(
            &format!(
                "SELECT max(id), maxIf(validCountNumber, {valid}) FROM post_reply WHERE threadId = {{t:UInt16}} FORMAT TSV"
            ),
            &[("param_t", &t)],
        )
        .await?;
    let cols = tsv_rows(&edge).next().unwrap_or_default();
    let (last, seed): (u64, i64) = (num(&cols, 0), num(&cols, 1));
    c.exec(
        &append_sql(),
        &[
            ("param_t", &t),
            ("param_last", &last.to_string()),
            ("param_seed", &seed.to_string()),
            ("param_before", &before_us.to_string()),
        ],
    )
    .await
    .map(|_| ())
}

fn settled_before_us() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_micros())
        .unwrap_or_default()
        .saturating_sub(SETTLE_US)
}

pub async fn refresh(c: &Client) -> Result<()> {
    let before = settled_before_us();
    for thread in threads(c).await? {
        append_thread(c, thread, before).await?;
    }
    Ok(())
}

pub async fn rebuild(c: &Client) -> Result<()> {
    let before = settled_before_us();
    for thread in threads(c).await? {
        append_thread(c, thread, before).await?;
        println!("thread {thread}: replies appended");
    }
    c.exec("OPTIMIZE TABLE post_reply FINAL", &[]).await.map(|_| ())
}

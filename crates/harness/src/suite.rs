use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::MySqlPool;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::time::{Duration, Instant};

use crate::clickhouse::{Clickhouse, expected_rows, first_difference};
use crate::client::{Client, Event};
use crate::env::{Account, Target, ThreadSpec, seed};
use crate::server::Socket;

const WAIT: Duration = Duration::from_secs(15);
const ACCOUNTS_PER_CASE: usize = 2;

#[derive(Serialize)]
pub struct CaseResult {
    pub name: &'static str,
    pub passed: bool,
    pub ms: u128,
    pub error: Option<String>,
}

struct Ctx {
    socket: Socket,
    target: Target,
    pool: MySqlPool,
    accounts: Vec<Account>,
    first_account: usize,
}

impl Ctx {
    fn account(&self, who: usize) -> &Account {
        &self.accounts[self.first_account + who]
    }

    async fn client(&self, who: usize) -> Result<Client> {
        let acc = self.account(who);
        Ok(Client::connect(self.socket.port, Some(&acc.cookie))
            .await?
            .authored_by(&acc.uuid))
    }

    async fn watching(&self, who: usize, thread: &str) -> Result<Client> {
        let mut c = self.client(who).await?;
        c.watch(thread).await?;
        Ok(c)
    }
}

type Case = for<'a> fn(&'a mut Ctx) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>;

const THREADS: [ThreadSpec; 23] = [
    ThreadSpec {
        name: "main",
        allow_double_posts: false,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_order",
        allow_double_posts: false,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_mistake",
        allow_double_posts: false,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_double",
        allow_double_posts: false,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_rapid",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_anon",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_react",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_origin",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_expired",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_restart",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_resend",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_ggbot",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_ggbot_q",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_ggbot_hidden",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_ggbot_fuzzy",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_moddel",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_split",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_refill",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_clickhouse",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_daily",
        allow_double_posts: true,
        per_get: Some((5, 2)),
        reset_on_mistakes: true,
    },
    ThreadSpec {
        name: "h_total",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_catchup",
        allow_double_posts: true,
        per_get: None,
        reset_on_mistakes: false,
    },
    ThreadSpec {
        name: "h_rollups",
        allow_double_posts: false,
        per_get: None,
        reset_on_mistakes: false,
    },
];

const CASES: [(&str, Case); 28] = [
    ("counts_alternate_in_order", |c| Box::pin(counts_alternate_in_order(c))),
    ("wrong_count_is_rejected", |c| Box::pin(wrong_count_is_rejected(c))),
    ("double_post_is_rejected", |c| Box::pin(double_post_is_rejected(c))),
    ("rapid_posts_keep_arrival_order", |c| {
        Box::pin(rapid_posts_keep_arrival_order(c))
    }),
    ("anonymous_post_is_ignored", |c| Box::pin(anonymous_post_is_ignored(c))),
    ("reaction_is_broadcast_and_saved", |c| {
        Box::pin(reaction_is_broadcast_and_saved(c))
    }),
    ("cookie_from_another_site_is_ignored", |c| {
        Box::pin(cookie_from_another_site_is_ignored(c))
    }),
    ("expired_session_is_ignored", |c| {
        Box::pin(expired_session_is_ignored(c))
    }),
    ("connections_per_ip_are_capped", |c| {
        Box::pin(connections_per_ip_are_capped(c))
    }),
    ("repeated_chat_watch_broadcasts_once", |c| {
        Box::pin(repeated_chat_watch_broadcasts_once(c))
    }),
    ("reddit_post_is_not_relayed", |c| {
        Box::pin(reddit_post_is_not_relayed(c))
    }),
    ("crash_recovers_from_wal", |c| Box::pin(crash_recovers_from_wal(c))),
    ("resent_post_is_saved_once", |c| Box::pin(resent_post_is_saved_once(c))),
    ("connection_report_names_a_slow_upload", |c| {
        Box::pin(connection_report_names_a_slow_upload(c))
    }),
    ("ggbot_answers_in_the_thread", |c| {
        Box::pin(ggbot_answers_in_the_thread(c))
    }),
    ("ggbot_links_a_saved_query", |c| Box::pin(ggbot_links_a_saved_query(c))),
    ("ggbot_finds_the_closest_saved_query", |c| {
        Box::pin(ggbot_finds_the_closest_saved_query(c))
    }),
    ("ggbot_ignores_a_hidden_query", |c| {
        Box::pin(ggbot_ignores_a_hidden_query(c))
    }),
    ("moderator_deletes_a_comment", |c| {
        Box::pin(moderator_deletes_a_comment(c))
    }),
    ("chosen_shuffle_seed_pays_no_xp", |c| {
        Box::pin(chosen_shuffle_seed_pays_no_xp(c))
    }),
    ("split_lands_at_a_hundred", |c| Box::pin(split_lands_at_a_hundred(c))),
    ("split_feed_refills_from_history", |c| {
        Box::pin(split_feed_refills_from_history(c))
    }),
    ("clickhouse_matches_mysql", |c| Box::pin(clickhouse_matches_mysql(c))),
    ("watch_catches_up_from_the_newest_seen", |c| {
        Box::pin(watch_catches_up_from_the_newest_seen(c))
    }),
    ("daily_board_tallies_milestones", |c| {
        Box::pin(daily_board_tallies_milestones(c))
    }),
    ("sitewide_total_survives_restarts", |c| {
        Box::pin(sitewide_total_survives_restarts(c))
    }),
    ("rob_reveals_nothing_to_watchers", |c| {
        Box::pin(rob_reveals_nothing_to_watchers(c))
    }),
    ("rollup_copies_and_boards_follow_counts", |c| {
        Box::pin(rollup_copies_and_boards_follow_counts(c))
    }),
];

pub async fn run(bin: &Path, target: &Target, workdir: &Path, only: Option<&str>) -> Result<Vec<CaseResult>> {
    target.reset().await?;
    let pool = target.pool().await?;
    let accounts = seed(&pool, target, &THREADS, ACCOUNTS_PER_CASE * CASES.len()).await?;
    let socket = Socket::start(bin, target, workdir, true).await?;
    let mut ctx = Ctx {
        socket,
        target: target.clone(),
        pool,
        accounts,
        first_account: 0,
    };
    let mut results = Vec::new();
    for (i, (name, case)) in CASES
        .iter()
        .enumerate()
        .filter(|(_, (n, _))| only.is_none_or(|o| n.contains(o)))
    {
        ctx.first_account = i * ACCOUNTS_PER_CASE;
        let started = Instant::now();
        let outcome = case(&mut ctx).await;
        let r = CaseResult {
            name,
            passed: outcome.is_ok(),
            ms: started.elapsed().as_millis(),
            error: outcome.err().map(|e| format!("{e:#}")),
        };
        println!(
            "{} {name} ({} ms){}",
            if r.passed { "PASS" } else { "FAIL" },
            r.ms,
            r.error.as_deref().map(|e| format!(": {e}")).unwrap_or_default()
        );
        results.push(r);
    }
    Ok(results)
}

fn verdict(e: &Event) -> (bool, Option<i64>) {
    let p = &e.data["post"];
    (
        p["isValidCount"].as_bool().unwrap_or(false),
        p["validCountNumber"].as_i64(),
    )
}

async fn post_and_see(c: &mut Client, thread: &str, text: &str) -> Result<(bool, Option<i64>)> {
    c.post(thread, text)?;
    Ok(verdict(&c.own_post(text, WAIT).await?))
}

async fn counts_alternate_in_order(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_order").await?;
    let mut b = ctx.watching(1, "h_order").await?;
    for n in 1..=40i64 {
        let poster = if n % 2 == 1 { &mut a } else { &mut b };
        let seen = post_and_see(poster, "h_order", &n.to_string()).await?;
        ensure!(seen == (true, Some(n)), "count {n} came back as {seen:?}");
    }
    Ok(())
}

async fn wrong_count_is_rejected(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_mistake").await?;
    let mut b = ctx.watching(1, "h_mistake").await?;
    ensure!(post_and_see(&mut a, "h_mistake", "1").await?.0, "1 should be valid");
    ensure!(
        !post_and_see(&mut b, "h_mistake", "3").await?.0,
        "3 after 1 should be invalid"
    );
    let seen = post_and_see(&mut b, "h_mistake", "2").await?;
    ensure!(
        seen == (true, Some(2)),
        "2 should still be the next count, came back as {seen:?}"
    );
    Ok(())
}

async fn double_post_is_rejected(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_double").await?;
    let mut b = ctx.watching(1, "h_double").await?;
    ensure!(post_and_see(&mut a, "h_double", "1").await?.0, "1 should be valid");
    ensure!(
        !post_and_see(&mut a, "h_double", "2").await?.0,
        "a second post in a row should be invalid"
    );
    let seen = post_and_see(&mut b, "h_double", "2").await?;
    ensure!(
        seen == (true, Some(2)),
        "another counter's 2 should be valid, came back as {seen:?}"
    );
    Ok(())
}

async fn rapid_posts_keep_arrival_order(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_rapid").await?;
    for n in 1..=20 {
        a.post("h_rapid", &n.to_string())?;
    }
    for n in 1..=20i64 {
        let e = a
            .wait_for(WAIT, |e| e.name == "post")
            .await
            .map_err(|e| e.context(format!("waiting for post {n} of 20")))?;
        let text = e.data["post"]["rawText"].as_str().unwrap_or_default().to_owned();
        ensure!(text == n.to_string(), "expected {n}, got {text}");
        ensure!(
            verdict(&e) == (true, Some(n)),
            "count {n} came back as {:?}",
            verdict(&e)
        );
    }
    Ok(())
}

async fn anonymous_post_is_ignored(ctx: &mut Ctx) -> Result<()> {
    let mut observer = ctx.watching(0, "h_anon").await?;
    let mut anon = Client::connect(ctx.socket.port, None).await?;
    anon.watch("h_anon").await?;
    anon.post("h_anon", "1")?;
    observer.quiet_for(Duration::from_secs(1), |e| e.name == "post").await
}

async fn reaction_is_broadcast_and_saved(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_react").await?;
    let b = ctx.watching(1, "h_react").await?;
    a.post("h_react", "1")?;
    let posted = a.own_post("1", WAIT).await?;
    let post_uuid = posted.data["post"]["uuid"].as_str().unwrap_or_default().to_owned();
    b.emit("updateReactions", json!({ "post_uuid": post_uuid, "id": "smile" }))?;
    let reactor = ctx.account(1).uuid.clone();
    let update = a
        .wait_for(WAIT, |e| {
            e.name == "updateReaction" && e.data["post_uuid"] == post_uuid.as_str()
        })
        .await?;
    ensure!(
        update.data["reactions"]["smile"][0] == reactor.as_str(),
        "broadcast reactions were {}",
        update.data["reactions"]
    );
    poll(Duration::from_secs(10), || async {
        let saved: Option<String> = sqlx::query_scalar("SELECT CAST(reactions AS CHAR) FROM post WHERE uuid = ?")
            .bind(&post_uuid)
            .fetch_optional(&ctx.pool)
            .await?;
        Ok(saved.is_some_and(|r| r.contains("smile") && r.contains(&reactor)))
    })
    .await
}

async fn cookie_from_another_site_is_ignored(ctx: &mut Ctx) -> Result<()> {
    let mut observer = ctx.watching(0, "h_origin").await?;
    let cookie = ctx.account(1).cookie.clone();
    let author = ctx.account(1).uuid.clone();

    let mut foreign = Client::connect_with(
        ctx.socket.port,
        &[("cookie", &cookie), ("origin", "https://attacker.example")],
    )
    .await?;
    foreign.watch("h_origin").await?;
    foreign.post("h_origin", "1")?;
    observer.quiet_for(Duration::from_secs(1), |e| e.name == "post").await?;

    let mut own = Client::connect_with(
        ctx.socket.port,
        &[("cookie", &cookie), ("origin", crate::env::SITE_ORIGIN)],
    )
    .await?
    .authored_by(&author);
    own.watch("h_origin").await?;
    own.post("h_origin", "1")?;
    own.own_post("1", WAIT).await?;
    Ok(())
}

async fn expired_session_is_ignored(ctx: &mut Ctx) -> Result<()> {
    let mut observer = ctx.watching(0, "h_expired").await?;
    let uuid = ctx.account(1).uuid.clone();
    let cookie = crate::env::expired_session_cookie(&ctx.pool, &ctx.target, &uuid).await?;
    let mut stale = Client::connect(ctx.socket.port, Some(&cookie)).await?;
    stale.watch("h_expired").await?;
    stale.post("h_expired", "1")?;
    observer.quiet_for(Duration::from_secs(1), |e| e.name == "post").await
}

async fn connections_per_ip_are_capped(ctx: &mut Ctx) -> Result<()> {
    const CAP: usize = 300;
    let ip = [("x-forwarded-for", "203.0.113.7")];
    let mut open = Vec::with_capacity(CAP);
    for n in 0..CAP {
        open.push(
            Client::connect_with(ctx.socket.port, &ip)
                .await
                .map_err(|e| e.context(format!("connection {} of {CAP}", n + 1)))?,
        );
    }
    ensure!(
        Client::connect_with(ctx.socket.port, &ip).await.is_err(),
        "connection {} from one IP was accepted",
        CAP + 1
    );
    ensure!(
        Client::connect_with(ctx.socket.port, &[("x-forwarded-for", "203.0.113.8")])
            .await
            .is_ok(),
        "another IP was refused"
    );
    open.pop();
    poll(Duration::from_secs(5), || async {
        Ok(Client::connect_with(ctx.socket.port, &ip).await.is_ok())
    })
    .await
    .map_err(|e| e.context("a closed connection did not free its slot"))
}

async fn repeated_chat_watch_broadcasts_once(ctx: &mut Ctx) -> Result<()> {
    let mut listener = ctx.client(0).await?;
    listener.emit("chat_watch", Value::Null)?;
    listener.wait_for(WAIT, |e| e.name == "chat_watcher_count").await?;
    let spammer = ctx.client(1).await?;
    for _ in 0..50 {
        spammer.emit("chat_watch", Value::Null)?;
    }
    listener.wait_for(WAIT, |e| e.name == "chat_watcher_count").await?;
    listener
        .quiet_for(Duration::from_secs(1), |e| e.name == "chat_watcher_count")
        .await
}

fn reveals_the_bank(e: &Event) -> bool {
    matches!(e.name.as_str(), "bank" | "dailyRobs" | "setCounter")
}

async fn rob_reveals_nothing_to_watchers(ctx: &mut Ctx) -> Result<()> {
    let mut watcher = ctx.watching(0, "main").await?;
    watcher.quiet_for(Duration::from_secs(1), reveals_the_bank).await?;
    let mut robber = ctx.watching(1, "main").await?;
    ensure!(post_and_see(&mut robber, "main", "1").await?.0, "1 should be valid");
    robber.emit("rob", Value::Null)?;
    robber.wait_for(WAIT, |e| e.name == "rob_result").await?;
    watcher.quiet_for(Duration::from_secs(1), reveals_the_bank).await
}

async fn reddit_post_is_not_relayed(ctx: &mut Ctx) -> Result<()> {
    let mut viewer = Client::connect(ctx.socket.port, None).await?;
    viewer.emit("reddit_watch", json!("harness"))?;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let anon = Client::connect(ctx.socket.port, None).await?;
    anon.emit("reddit_post", json!("harness"))?;
    viewer.quiet_for(Duration::from_secs(1), |e| e.name == "post").await
}

async fn crash_recovers_from_wal(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_restart").await?;
    for n in 1..=10 {
        post_and_see(&mut a, "h_restart", &n.to_string()).await?;
    }
    drop(a);
    ctx.socket.kill_and_restart().await?;
    let mut a = ctx.watching(0, "h_restart").await?;
    let seen = post_and_see(&mut a, "h_restart", "11").await?;
    ensure!(seen == (true, Some(11)), "after a crash, 11 came back as {seen:?}");
    let stored = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM post p JOIN thread t ON t.uuid = p.thread WHERE t.name = 'h_restart'",
        )
        .fetch_one(&ctx.pool)
        .await
    };
    if poll(Duration::from_secs(15), || async { Ok(stored().await? == 11) })
        .await
        .is_err()
    {
        bail!("{} of 11 posts reached MySQL", stored().await?);
    }
    Ok(())
}

fn post_with_hash(c: &Client, text: &str, hash: &str) -> Result<()> {
    c.emit(
        "post",
        json!({ "thread_name": "h_resend", "text": text, "post_hash": hash }),
    )
}

async fn known_hash(c: &mut Client, hash: &str) -> Result<()> {
    c.wait_for(WAIT, |e| e.name == "post_known" && e.data["post_hash"] == hash)
        .await
        .map(drop)
}

async fn resent_post_is_saved_once(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_resend").await?;
    post_with_hash(&a, "1", "resend-1")?;
    a.own_post("1", WAIT).await?;
    post_with_hash(&a, "1", "resend-1")?;
    known_hash(&mut a, "resend-1").await?;
    drop(a);
    ctx.socket.kill_and_restart().await?;
    let mut a = ctx.watching(0, "h_resend").await?;
    post_with_hash(&a, "1", "resend-1")?;
    known_hash(&mut a, "resend-1")
        .await
        .map_err(|e| anyhow!("after a restart the resent post was not recognised: {e}"))?;
    let seen = post_and_see(&mut a, "h_resend", "2").await?;
    ensure!(seen == (true, Some(2)), "2 after the resend came back as {seen:?}");
    let stored = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM post p JOIN thread t ON t.uuid = p.thread WHERE t.name = 'h_resend'",
        )
        .fetch_one(&ctx.pool)
        .await
    };
    if poll(Duration::from_secs(15), || async { Ok(stored().await? == 2) })
        .await
        .is_err()
    {
        bail!("{} posts stored, expected 2", stored().await?);
    }
    Ok(())
}

async fn poll<F, Fut>(timeout: Duration, mut check: F) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let started = Instant::now();
    while started.elapsed() < timeout {
        if check().await? {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("condition not met within {timeout:?}")
}

pub fn summary(results: &[CaseResult]) -> Value {
    json!({ "passed": results.iter().all(|r| r.passed), "cases": results })
}

fn spread(p50: u64, p95: u64, max: u64) -> Value {
    json!({ "p50": p50, "p95": p95, "max": max })
}

fn latency_report(round_trip: u64, uplink: u64, downlink: u64) -> Value {
    json!({
        "t": 0, "thread": "h_conn", "transport": "websocket", "n": 20,
        "roundTrip": spread(round_trip / 2, round_trip, round_trip + 10),
        "processing": spread(3, 5, 8),
        "unaccounted": spread(round_trip / 2, round_trip, round_trip + 10),
        "bands": { "scheduling": 0, "dbRead": 0, "dbWrite": 0, "other": 0 },
        "ping": spread(60, uplink.max(80), uplink.max(80) + 5),
        "blockedMs": 0, "longtask": true,
        "uplink": spread(40, uplink, uplink + 5),
        "downlink": spread(40, downlink, downlink + 5),
        "loopLag": spread(1, 4, 9), "paint": spread(8, 16, 20),
    })
}

async fn report_from(c: &mut Client, timeout: Duration) -> Result<Value> {
    Ok(c.wait_for(timeout, |e| e.name == "connection_report").await?.data)
}

async fn connection_report_names_a_slow_upload(ctx: &mut Ctx) -> Result<()> {
    let staff_uuid = ctx.account(1).uuid.clone();
    sqlx::query("UPDATE counters SET roles = '[\"counter\",\"admin\"]' WHERE uuid = ?")
        .bind(&staff_uuid)
        .execute(&ctx.pool)
        .await?;
    let target_uuid = ctx.account(0).uuid.clone();
    let target_name: String = sqlx::query_scalar("SELECT username FROM counters WHERE uuid = ?")
        .bind(&target_uuid)
        .fetch_one(&ctx.pool)
        .await?;
    let mut crowd = vec![ctx.client(1).await?];
    for _ in 0..3 {
        crowd.push(Client::connect(ctx.socket.port, None).await?);
    }
    for c in &crowd {
        c.emit("client_latency", latency_report(120, 60, 50))?;
    }
    let mut target = ctx.client(0).await?;
    for _ in 0..3 {
        target.emit("client_latency", latency_report(4500, 4400, 90))?;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    target.emit("connection_check", json!({ "minutes": 30 }))?;
    let own = report_from(&mut target, WAIT).await?;
    ensure!(own["verdict"] == "upload", "own verdict was {}", own["verdict"]);
    ensure!(own["target"]["self"] == true, "target was {}", own["target"]);
    let proof = &own["proof"]["evidence"][0];
    ensure!(
        proof[0] == "upload" && proof[1].as_f64() == Some(4400.0) && proof[2].as_f64().is_some_and(|o| o <= 60.0),
        "proof was {proof}"
    );
    let mut nosy = ctx.client(0).await?;
    nosy.emit("connection_check", json!({ "username": "harness_anyone" }))?;
    let refused = report_from(&mut nosy, WAIT).await?;
    ensure!(
        refused["error"] == "forbidden",
        "a counter looking up someone else got {refused}"
    );
    let mut staff = ctx.client(1).await?;
    staff.emit("connection_check", json!({ "username": target_name, "minutes": 30 }))?;
    let looked_up = report_from(&mut staff, WAIT).await?;
    ensure!(
        looked_up["verdict"] == "upload" && looked_up["target"]["uuid"] == target_uuid.as_str(),
        "staff lookup was {} for {}",
        looked_up["verdict"],
        looked_up["target"]
    );
    Ok(())
}

async fn ggbot_answers_in_the_thread(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_ggbot").await?;
    a.post("h_ggbot", "1 ggbot help")?;
    let reply = a
        .wait_for(WAIT, |e| e.name == "post" && e.data["post"]["authorUUID"] == "[SYSTEM]")
        .await?;
    let text = reply.data["post"]["rawText"].as_str().unwrap_or_default();
    ensure!(text.starts_with("Here are my commands"), "bot said {text}");
    Ok(())
}

async fn ggbot_links_a_saved_query(ctx: &mut Ctx) -> Result<()> {
    sqlx::query(cgg_core::query_preset::TABLE_SQL)
        .execute(&ctx.pool)
        .await?;
    let owner = ctx.account(0).uuid.clone();
    let saved = sqlx::query(
        "INSERT INTO query_preset (ownerUuid, title, slug, search, bot, createdAt, updatedAt)          VALUES (?, 'Harness board', 'harness-board', 'by=counter', '{}', 0, 0)",
    )
    .bind(&owner)
    .execute(&ctx.pool)
    .await?;
    let id = saved.last_insert_id();
    let mut a = ctx.watching(0, "h_ggbot_q").await?;
    a.post("h_ggbot_q", &format!("1 ggbot stats harness-board-{id}"))?;
    let reply = a
        .wait_for(WAIT, |e| e.name == "post" && e.data["post"]["authorUUID"] == "[SYSTEM]")
        .await?;
    let text = reply.data["post"]["rawText"].as_str().unwrap_or_default();
    ensure!(
        text.ends_with(&format!("/q/harness-board-{id}?for={owner})")),
        "bot said {text}"
    );
    a.post("h_ggbot_q", &format!("2 ggbot stats harness-board-{id}"))?;
    a.wait_for(WAIT, |e| e.name == "post" && e.data["post"]["authorUUID"] == "[SYSTEM]")
        .await
        .context("asking again straight away got no reply")?;
    let (uses,): (i32,) = sqlx::query_as("SELECT uses FROM query_preset WHERE id = ?")
        .bind(id)
        .fetch_one(&ctx.pool)
        .await?;
    ensure!(uses == 2, "uses {uses}");
    Ok(())
}

async fn ggbot_finds_the_closest_saved_query(ctx: &mut Ctx) -> Result<()> {
    sqlx::query(cgg_core::query_preset::TABLE_SQL)
        .execute(&ctx.pool)
        .await?;
    let owner = ctx.account(0).uuid.clone();
    let saved = sqlx::query(
        "INSERT INTO query_preset (ownerUuid, title, slug, search, bot, createdAt, updatedAt)          VALUES (?, 'Fuzzy weekly board', 'fuzzy-weekly-board', 'by=counter', '{}', 0, 0)",
    )
    .bind(&owner)
    .execute(&ctx.pool)
    .await?;
    let id = saved.last_insert_id();
    let mut a = ctx.watching(0, "h_ggbot_fuzzy").await?;
    a.post("h_ggbot_fuzzy", "1 ggbot q fuzy weekly")?;
    let reply = a
        .wait_for(WAIT, |e| e.name == "post" && e.data["post"]["authorUUID"] == "[SYSTEM]")
        .await?;
    let text = reply.data["post"]["rawText"].as_str().unwrap_or_default();
    ensure!(
        text.ends_with(&format!("/q/fuzzy-weekly-board-{id}?for={owner})")),
        "bot said {text}"
    );
    Ok(())
}

async fn ggbot_ignores_a_hidden_query(ctx: &mut Ctx) -> Result<()> {
    sqlx::query(cgg_core::query_preset::TABLE_SQL)
        .execute(&ctx.pool)
        .await?;
    let owner = ctx.account(0).uuid.clone();
    let saved = sqlx::query(
        "INSERT INTO query_preset (ownerUuid, title, slug, search, bot, hidden, createdAt, updatedAt)          VALUES (?, 'Hidden board', 'hidden-board', 'by=counter', '{}', 1, 0, 0)",
    )
    .bind(&owner)
    .execute(&ctx.pool)
    .await?;
    let id = saved.last_insert_id();
    let mut a = ctx.watching(0, "h_ggbot_hidden").await?;
    a.post("h_ggbot_hidden", &format!("1 ggbot q hidden-board-{id}"))?;
    let reply = a
        .wait_for(WAIT, |e| e.name == "post" && e.data["post"]["authorUUID"] == "[SYSTEM]")
        .await?;
    let text = reply.data["post"]["rawText"].as_str().unwrap_or_default();
    ensure!(text.starts_with("I don't know a saved query"), "bot said {text}");
    Ok(())
}

async fn moderator_deletes_a_comment(ctx: &mut Ctx) -> Result<()> {
    let mod_uuid = ctx.account(1).uuid.clone();
    sqlx::query("UPDATE counters SET roles = '[\"counter\",\"mod\"]' WHERE uuid = ?")
        .bind(&mod_uuid)
        .execute(&ctx.pool)
        .await?;
    let mut a = ctx.watching(0, "h_moddel").await?;
    let m = ctx.watching(1, "h_moddel").await?;
    a.post("h_moddel", "1 hello there")?;
    let posted = a.own_post("1 hello there", WAIT).await?;
    let uuid = posted.data["post"]["uuid"].as_str().unwrap_or_default().to_owned();
    m.emit("deleteComment", json!({ "uuid": uuid }))?;
    a.wait_for(WAIT, |e| e.name == "deleteComment" && e.data["uuid"] == uuid.as_str())
        .await?;
    Ok(())
}

async fn catch_up_after(ctx: &Ctx, after: &str) -> Result<Value> {
    let mut b = ctx.client(1).await?;
    b.emit("watch", json!({ "thread_name": "h_catchup", "after": after }))?;
    Ok(b.wait_for(WAIT, |e| e.name == "catchUp").await?.data)
}

async fn watch_catches_up_from_the_newest_seen(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_catchup").await?;
    let mut uuids = Vec::new();
    for n in 1..=4 {
        let text = format!("{n} catch");
        a.post("h_catchup", &text)?;
        let seen = a.own_post(&text, WAIT).await?;
        uuids.push(seen.data["post"]["uuid"].as_str().unwrap_or_default().to_owned());
    }
    let got = catch_up_after(ctx, &uuids[1]).await?;
    let texts: Vec<&str> = got["posts"]
        .as_array()
        .map(|p| p.iter().filter_map(|x| x["rawText"].as_str()).collect())
        .unwrap_or_default();
    ensure!(
        got["complete"] == true,
        "catch-up after a known post was incomplete: {got}"
    );
    ensure!(texts == ["3 catch", "4 catch"], "caught up with {texts:?}");
    ensure!(
        got["counters"].as_array().is_some_and(|c| !c.is_empty()),
        "catch-up came without authors"
    );
    let newest = catch_up_after(ctx, &uuids[3]).await?;
    ensure!(
        newest["complete"] == true && newest["posts"].as_array().is_some_and(|p| p.is_empty()),
        "catch-up from the newest post: {newest}"
    );
    let unknown = catch_up_after(ctx, "not-a-post").await?;
    ensure!(unknown["complete"] == false, "catch-up from an unknown post: {unknown}");
    Ok(())
}

async fn clickhouse_disagreement(ctx: &Ctx, ch: &Clickhouse, posts: i64) -> Result<Option<String>> {
    let stored: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM post p JOIN thread t ON t.uuid = p.thread WHERE t.name = 'h_clickhouse'",
    )
    .fetch_one(&ctx.pool)
    .await?;
    if stored != posts {
        return Ok(Some(format!("{stored} of {posts} posts in MySQL")));
    }
    if let Some(diff) = first_difference(&expected_rows(&ctx.pool).await?, &ch.stored_rows().await?) {
        return Ok(Some(diff));
    }
    ch.comment_copy_difference().await
}

async fn clickhouse_agrees(ctx: &Ctx, ch: &Clickhouse, posts: i64, when: &str) -> Result<()> {
    let started = Instant::now();
    loop {
        match clickhouse_disagreement(ctx, ch, posts).await? {
            None => return Ok(()),
            Some(diff) if started.elapsed() > WAIT => bail!("{when}: {diff}"),
            Some(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
}

async fn clickhouse_matches_mysql(ctx: &mut Ctx) -> Result<()> {
    let Some(url) = ctx.target.clickhouse_url.clone() else {
        return Ok(());
    };
    let ch = Clickhouse::new(&url)?;
    sqlx::query("UPDATE counters SET roles = '[\"counter\",\"mod\"]' WHERE uuid = ?")
        .bind(&ctx.account(1).uuid)
        .execute(&ctx.pool)
        .await?;
    let mut a = ctx.watching(0, "h_clickhouse").await?;
    let m = ctx.watching(1, "h_clickhouse").await?;
    let mut uuid = String::new();
    for text in ["1 one", "2", "3 three", "5", "4 four"] {
        a.post("h_clickhouse", text)?;
        let posted = a.own_post(text, WAIT).await?;
        if text == "3 three" {
            uuid = posted.data["post"]["uuid"].as_str().unwrap_or_default().to_owned();
        }
    }
    m.emit("deleteComment", json!({ "uuid": uuid }))?;
    a.wait_for(WAIT, |e| e.name == "deleteComment" && e.data["uuid"] == uuid.as_str())
        .await?;
    clickhouse_agrees(ctx, &ch, 5, "live posts and a comment delete").await?;
    drop((a, m));

    ctx.socket.kill_and_restart().await?;
    let mut a = ctx.watching(0, "h_clickhouse").await?;
    a.post("h_clickhouse", "6 after a crash")?;
    a.own_post("6 after a crash", WAIT).await?;
    clickhouse_agrees(ctx, &ch, 6, "after a crash").await?;
    drop(a);

    ctx.socket.stop().await?;
    ch.query("TRUNCATE TABLE post").await?;
    let _ = std::fs::remove_file(ctx.socket.wal_dir().join("clickhouse.cursor"));
    ctx.socket.start_again().await?;
    let mut a = ctx.watching(0, "h_clickhouse").await?;
    a.post("h_clickhouse", "7")?;
    a.own_post("7", WAIT).await?;
    clickhouse_agrees(ctx, &ch, 7, "after ClickHouse lost everything").await
}

async fn copy_differs(ch: &Clickhouse, table: &str, filled: bool) -> Result<Option<String>> {
    let digest = |t: &str| format!("SELECT count(), groupBitXor(cityHash64(*)) FROM {t} FINAL FORMAT TSV");
    let (source, copy) = (
        ch.query(&digest(table)).await?,
        ch.query(&digest(&format!("{table}_author"))).await?,
    );
    let empty = filled && source.starts_with("0\t");
    Ok((source != copy || empty).then(|| format!("{table} {source} vs copy {copy}")))
}

async fn rollup_copies_and_boards_follow_counts(ctx: &mut Ctx) -> Result<()> {
    let Some(url) = ctx.target.clickhouse_url.clone() else {
        return Ok(());
    };
    let ch = Clickhouse::new(&url)?;
    let mut a = ctx.watching(0, "h_rollups").await?;
    let mut b = ctx.watching(1, "h_rollups").await?;
    for n in 1..=6i64 {
        let poster = if n % 2 == 1 { &mut a } else { &mut b };
        let seen = post_and_see(poster, "h_rollups", &n.to_string()).await?;
        ensure!(seen == (true, Some(n)), "count {n} came back as {seen:?}");
    }
    drop((a, b));
    ctx.socket.kill_and_restart().await?;
    let started = Instant::now();
    for (table, filled) in [("count_hour", true), ("milestone_hour", false)] {
        while let Some(diff) = copy_differs(&ch, table, filled).await? {
            ensure!(started.elapsed() < WAIT * 4, "per-counter copy never caught up: {diff}");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    let built = ctx.socket.run_command(&["clickhouse-rollups", "boards"]).await?;
    ensure!(built.contains("period boards rebuilt"), "boards build said: {built}");
    let meta = ch
        .query("SELECT count(), countIf(upto = toDate(now('America/New_York'))) FROM board_meta FINAL FORMAT TSV")
        .await?;
    let mut cols = meta.trim().split('\t');
    let (scopes, current) = (cols.next().unwrap_or("0"), cols.next().unwrap_or("-"));
    ensure!(
        scopes != "0" && scopes == current,
        "board snapshot not current for every scope: {meta}"
    );
    Ok(())
}

async fn split_feed_refills_from_history(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_refill").await?;
    for n in 1..=100 {
        a.post("h_refill", &n.to_string())?;
        a.own_post(&n.to_string(), WAIT).await?;
        tokio::time::sleep(Duration::from_millis(45)).await;
    }
    a.wait_for(WAIT, |e| e.name == "split").await.context("live split")?;
    let client = redis::Client::open(ctx.target.redis_url.as_str())?;
    let mut r = client.get_multiplexed_async_connection().await?;
    let keys: Vec<String> = redis::cmd("KEYS").arg("thread_splits:*").query_async(&mut r).await?;
    for key in keys {
        redis::cmd("DEL").arg(key).query_async::<_, ()>(&mut r).await?;
    }
    let mut b = ctx.watching(1, "h_refill").await?;
    let feed = b
        .wait_for(WAIT, |e| e.name == "recent_splits")
        .await
        .context("refilled feed")?;
    let first = &feed.data[0];
    ensure!(first["number"] == "100", "refilled feed was {}", feed.data);
    let me = ctx.account(0).uuid.clone();
    ensure!(
        first["counters"] == json!([me]),
        "refilled counters were {}",
        first["counters"]
    );
    Ok(())
}

async fn split_lands_at_a_hundred(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_split").await?;
    for n in 1..=100 {
        a.post("h_split", &n.to_string())?;
        a.own_post(&n.to_string(), WAIT).await?;
        tokio::time::sleep(Duration::from_millis(45)).await;
    }
    let split = a.wait_for(WAIT, |e| e.name == "split").await?;
    ensure!(split.data["number"] == "100", "split was {}", split.data);
    ensure!(split.data["validCountNumber"] == 100, "split was {}", split.data);
    let me = ctx.account(0).uuid.clone();
    ensure!(
        split.data["counters"] == json!([me]),
        "split counters were {}",
        split.data["counters"]
    );
    ensure!(
        split.data["at"].as_i64().is_some_and(|at| at > 0),
        "split had no finish time: {}",
        split.data
    );
    Ok(())
}

async fn own_daily_entry(ctx: &mut Ctx) -> Result<Value> {
    let mut a = ctx.watching(0, "h_daily").await?;
    let board = a.wait_for(WAIT, |e| e.name == "dailyHOC").await?;
    let me = ctx.account(0).uuid.clone();
    Ok(board.data[&me].clone())
}

async fn total_after(ctx: &mut Ctx, text: &str) -> Result<i64> {
    let mut site = ctx.client(1).await?;
    site.emit("watch", Value::String("all".into()))?;
    let _ = site.wait_for(Duration::from_secs(1), |e| e.name == "defaultPage").await;
    let mut a = ctx.watching(0, "h_total").await.context("watch h_total")?;
    a.post("h_total", text)?;
    a.own_post(text, WAIT)
        .await
        .with_context(|| format!("own post {text}"))?;
    let e = site
        .wait_for(WAIT, |e| e.name == "post" && e.data["post"]["rawText"] == text)
        .await
        .with_context(|| format!("sitewide post {text}"))?;
    e.data["total_counts"]
        .as_i64()
        .ok_or_else(|| anyhow::anyhow!("no total_counts on {text}: {}", e.data))
}

async fn bot_message(ctx: &Ctx, thread: &str) -> Result<()> {
    let nest = cgg_web::nest::Caller::new("harness", format!("127.0.0.1:{}", ctx.socket.nest_port));
    nest.call("addBotMessage", json!({ "thread": { "name": thread } }), WAIT)
        .await
        .ok_or_else(|| anyhow::anyhow!("addBotMessage got no reply"))?;
    Ok(())
}

async fn sitewide_total_survives_restarts(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_total").await?;
    ensure!(post_and_see(&mut a, "h_total", "1").await?.0, "1 should be valid");
    drop(a);
    ctx.socket.kill_and_restart().await?;
    let start = total_after(ctx, "2").await?;
    for _ in 0..3 {
        bot_message(ctx, "h_total").await?;
    }
    total_after(ctx, "3").await?;
    tokio::time::sleep(Duration::from_secs(65)).await;
    ctx.socket.kill_and_restart().await?;
    let after = total_after(ctx, "4").await?;
    ensure!(
        after == start + 2,
        "total after bot posts, a saved snapshot and a restart: {after}, expected {}",
        start + 2
    );
    Ok(())
}

async fn daily_board_tallies_milestones(ctx: &mut Ctx) -> Result<()> {
    let mut a = ctx.watching(0, "h_daily").await?;
    let mut w = ctx.watching(1, "h_daily").await?;
    for n in 1..=12i64 {
        let seen = post_and_see(&mut a, "h_daily", &n.to_string()).await?;
        ensure!(seen == (true, Some(n)), "count {n} came back as {seen:?}");
    }
    let mut live = [0i64; 4];
    while let Ok(e) = w.wait_for(Duration::from_secs(2), |e| e.name == "dailyHits").await {
        for (i, k) in ["gets", "assists", "palindromes", "repdigits"].into_iter().enumerate() {
            live[i] += e.data[k].as_i64().unwrap_or(0);
        }
    }
    ensure!(live == [1, 1, 10, 10], "live hits added up to {live:?}");
    drop(a);
    drop(w);
    let want = json!({ "counts": 12, "gets": 1, "assists": 1, "palindromes": 10, "repdigits": 10 });
    let check = |e: &Value, when: &str| -> Result<()> {
        for k in ["counts", "gets", "assists", "palindromes", "repdigits"] {
            ensure!(e[k] == want[k], "{when}: {k} was {} in {e}", e[k]);
        }
        let (hour, best) = (e["hour"].as_i64().unwrap_or(0), e["bestHour"].as_i64().unwrap_or(0));
        ensure!(
            hour > 0 && hour + best == 12,
            "{when}: hour {hour} and best hour {best} in {e}"
        );
        Ok(())
    };
    let e = own_daily_entry(ctx).await?;
    check(&e, "live")?;
    ensure!(e["mistakes"].is_null(), "mistakes before any: {e}");
    ctx.socket.kill_and_restart().await?;
    check(&own_daily_entry(ctx).await?, "after a restart")?;
    let mut a = ctx.watching(0, "h_daily").await?;
    let seen = post_and_see(&mut a, "h_daily", "99").await?;
    ensure!(!seen.0, "the mistake 99 was accepted");
    drop(a);
    let e = own_daily_entry(ctx).await?;
    check(&e, "after a reset")?;
    ensure!(e["mistakes"] == 1, "live mistakes after 99: {e}");
    ctx.socket.kill_and_restart().await?;
    let e = own_daily_entry(ctx).await?;
    ensure!(e["mistakes"] == 1, "mistakes after a restart: {e}");
    Ok(())
}

async fn xp_of(ctx: &Ctx, uuid: &str) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT CAST(xp AS SIGNED) FROM counters WHERE uuid = ?")
            .bind(uuid)
            .fetch_one(&ctx.pool)
            .await?,
    )
}

fn shuffle_spots(seed: &str, size: usize) -> Vec<usize> {
    let mut rng = counting::seedrandom::SeedRandom::new(seed);
    let numbers: Vec<i64> = (0..size)
        .map(|_| (rng.next_f64() * 1000.0).floor() as i64 + 1)
        .collect();
    numbers
        .iter()
        .enumerate()
        .map(|(i, n)| numbers.iter().filter(|m| *m < n).count() + numbers[..i].iter().filter(|m| *m == n).count())
        .collect()
}

async fn win_shuffle(ctx: &Ctx, client: &mut Client, start: Value) -> Result<String> {
    client.emit("number_shuffle", start)?;
    let game = client.wait_for(WAIT, |e| e.name == "number_shuffle").await?;
    let seed_id = game.data["seed_id"].as_str().unwrap_or_default().to_owned();
    let seed: String = sqlx::query_scalar("SELECT seed FROM numbershuffle WHERE fakeSeed = ? ORDER BY id DESC LIMIT 1")
        .bind(&seed_id)
        .fetch_one(&ctx.pool)
        .await?;
    let mut status = String::new();
    for spot in shuffle_spots(&seed, 20) {
        tokio::time::sleep(Duration::from_millis(80)).await;
        client.emit("number_shuffle", json!({ "newMoveSpot": spot, "seed_id": seed_id }))?;
        let e = client.wait_for(WAIT, |e| e.name == "number_shuffle").await?;
        status = e.data["gameStatus"].as_str().unwrap_or_default().to_owned();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(status)
}

async fn chosen_shuffle_seed_pays_no_xp(ctx: &mut Ctx) -> Result<()> {
    let uuid = ctx.account(0).uuid.clone();
    let mut a = ctx.client(0).await?;
    let before = xp_of(ctx, &uuid).await?;
    let status = win_shuffle(ctx, &mut a, json!({ "isDaily": false, "size": 20 })).await?;
    ensure!(status == "won", "server-seeded game ended {status}");
    let after_server_seed = xp_of(ctx, &uuid).await?;
    ensure!(
        after_server_seed - before == 20000,
        "a server-seeded win paid {}",
        after_server_seed - before
    );
    let chosen = json!({ "isDaily": false, "size": 20, "seed": format!("harness{}", fastrand::u64(..)) });
    let status = win_shuffle(ctx, &mut a, chosen).await?;
    ensure!(status == "won", "chosen-seed game ended {status}");
    let after_chosen = xp_of(ctx, &uuid).await?;
    ensure!(
        after_chosen == after_server_seed,
        "a chosen-seed win paid {}",
        after_chosen - after_server_seed
    );
    Ok(())
}

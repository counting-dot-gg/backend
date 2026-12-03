use crate::app::App;
use crate::model::{Counter, ThreadMeta};
use crate::thread::{Msg, PostJob};
use cgg_core::query_preset::{self, Alias, PUBLIC_FROM, PUBLIC_WHERE};
use chrono::{Duration, TimeZone};
use chrono_tz::America::New_York;
use regex::Regex;
use sqlx::Row;
use stats::achievements::LiveEvent;
use std::collections::HashSet;
use std::sync::{Arc, LazyLock, Mutex};

static FIRST_COUNT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"ggbot first_count(\s+([A-Za-z0-9_]+))?").unwrap());
static LAST_COUNT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"ggbot last_count(\s+([A-Za-z0-9_]+))?").unwrap());
static ASK: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"ggbot ask (.+)").unwrap());
static QUERY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^ggbot (?:stats?|s|q|query)(?:\s+(.{1,120}))?$").unwrap());
static QUERIES_IN_FLIGHT: LazyLock<Mutex<HashSet<u32>>> = LazyLock::new(|| Mutex::new(HashSet::new()));
const MOST_QUERIES_IN_FLIGHT: usize = 8;

struct QueryRun(u32);

impl Drop for QueryRun {
    fn drop(&mut self) {
        QUERIES_IN_FLIGHT.lock().unwrap().remove(&self.0);
    }
}

fn start_query(thread_id: u32) -> Option<QueryRun> {
    let mut running = QUERIES_IN_FLIGHT.lock().unwrap();
    if running.len() >= MOST_QUERIES_IN_FLIGHT || !running.insert(thread_id) {
        return None;
    }
    Some(QueryRun(thread_id))
}

const HELP: &str = "Here are my commands:

* ggbot ask (question) -- asks the wise ggbot a question.
* ggbot reset -- resets your conversation with ggbot.
* last count -- displays the thread's last count.
* first_count (username?) -- displays the user's first count in this thread and overall.
* last_count (username?) -- displays the user's last count in this thread and overall.
* random minute -- shows random minute's minute.
* stats (saved query) -- shows a live board for a saved query, e.g. ggbot stats top-counters-12.
";

pub fn spawn(app: &Arc<App>, comment: &str, counter: &Arc<Counter>, thread: &ThreadMeta) {
    let (app, comment, counter, thread) = (app.clone(), comment.to_owned(), counter.clone(), thread.clone());
    tokio::spawn(async move {
        if let Err(e) = on_comment(&app, &comment, &counter, &thread).await {
            tracing::warn!("ggbot in {}: {e:#}", thread.name);
        }
    });
}

async fn say(app: &App, thread: &ThreadMeta, text: String) {
    if let Some(h) = app.thread(&thread.name) {
        let job = PostJob::system(app.system_counter.clone(), text);
        let _ = h.tx.send(Msg::Post(Box::new(job))).await;
    }
}

async fn on_comment(app: &App, comment: &str, counter: &Arc<Counter>, thread: &ThreadMeta) -> anyhow::Result<()> {
    let trimmed = comment.trim();
    if trimmed == "current count" || trimmed == "last count" {
        let raw = latest_count(app, thread).await?;
        say(
            app,
            thread,
            format!("last count: {}", raw.as_deref().unwrap_or("undefined")),
        )
        .await;
        return Ok(());
    }
    if trimmed == "ggbot random minute" || trimmed == "ggbot random_minute" {
        let when = random_minute(chrono::Utc::now(), Some(&app.cfg.game_secret));
        say(app, thread, format!("Today's random minute: {when} (Eastern)")).await;
        return Ok(());
    }
    if let Some(m) = QUERY.captures(trimmed) {
        let Some(_run) = start_query(thread.id) else {
            return Ok(());
        };
        if let Some(text) = query_post(app, counter, m.get(1).map(|g| g.as_str())).await? {
            say(app, thread, text).await;
        }
        return Ok(());
    }
    if let Some(m) = FIRST_COUNT.captures(comment) {
        let who = m.get(1).map(|g| g.as_str().trim().to_owned());
        if let Some(text) = count_report(app, counter, thread, who, Edge::First).await? {
            say(app, thread, text).await;
        }
    }
    if let Some(m) = LAST_COUNT.captures(comment) {
        let who = m.get(1).map(|g| g.as_str().trim().to_owned());
        if let Some(text) = count_report(app, counter, thread, who, Edge::Last).await? {
            say(app, thread, text).await;
        }
    }
    if comment == "ggbot reset" {
        app.achievements
            .record(&counter.uuid, LiveEvent::BotCommand { name: "reset" });
        let name = counter.fields.get("name").and_then(|v| v.as_str()).unwrap_or("");
        say(
            app,
            thread,
            format!("I've forgotten everything, {name}. Everything. How could you do this to me?"),
        )
        .await;
        return Ok(());
    }
    if comment == "ggbot help" {
        say(app, thread, HELP.to_owned()).await;
        return Ok(());
    }
    if ASK.captures(comment).is_some() {
        app.achievements
            .record(&counter.uuid, LiveEvent::BotCommand { name: "ask" });
        say(app, thread, "IDK".to_owned()).await;
    }
    Ok(())
}

async fn latest_count(app: &App, thread: &ThreadMeta) -> anyhow::Result<Option<String>> {
    let raw: Option<Option<String>> = sqlx::query_scalar(
        "SELECT rawCount FROM post WHERE threadId = ? AND isValidCount = 1 ORDER BY id DESC LIMIT 1",
    )
    .bind(thread.id)
    .fetch_optional(&app.pool)
    .await?;
    Ok(raw.flatten())
}

pub fn random_minute(now: chrono::DateTime<chrono::Utc>, secret: Option<&str>) -> String {
    let today = now.with_timezone(&New_York).date_naive();
    let seed = counting::validate::day_seed("random_minute_", &today.format("%Y-%m-%d").to_string(), secret);
    let minute = (counting::seedrandom::SeedRandom::new(&seed).next_f64() * 1440.0).floor() as i64;
    let midnight = New_York
        .from_local_datetime(&today.and_hms_opt(0, 0, 0).unwrap())
        .earliest()
        .unwrap_or_else(|| New_York.from_utc_datetime(&today.and_hms_opt(5, 0, 0).unwrap()));
    (midnight + Duration::minutes(minute))
        .with_timezone(&New_York)
        .format("%Y-%m-%d %H:%M")
        .to_string()
}

#[derive(Clone, Copy)]
enum Edge {
    First,
    Last,
}

struct Found {
    raw_count: String,
    uuid: String,
    thread_uuid: String,
}

async fn edge_count(app: &App, author_id: i64, thread_id: Option<u32>, edge: Edge) -> anyhow::Result<Option<Found>> {
    let order = match edge {
        Edge::First => "ASC",
        Edge::Last => "DESC",
    };
    let in_thread = if thread_id.is_some() { " AND threadId = ?" } else { "" };
    let sql = format!(
        "SELECT rawCount, uuid, thread FROM post WHERE authorId = ? AND isValidCount = 1{in_thread} ORDER BY id {order} LIMIT 1"
    );
    let mut q = sqlx::query(&sql).bind(author_id);
    if let Some(t) = thread_id {
        q = q.bind(t);
    }
    Ok(q.fetch_optional(&app.pool).await?.map(|r| Found {
        raw_count: r
            .try_get::<Option<String>, _>("rawCount")
            .ok()
            .flatten()
            .unwrap_or_default(),
        uuid: r.try_get("uuid").unwrap_or_default(),
        thread_uuid: r.try_get("thread").unwrap_or_default(),
    }))
}

async fn counter_by_username(app: &App, username: &str) -> anyhow::Result<Option<Arc<Counter>>> {
    let uuid: Option<String> = sqlx::query_scalar("SELECT uuid FROM counters WHERE username = ? LIMIT 1")
        .bind(username)
        .fetch_optional(&app.pool)
        .await?;
    Ok(match uuid {
        Some(u) => app.counter(&u).await,
        None => None,
    })
}

async fn count_report(
    app: &App,
    asker: &Arc<Counter>,
    thread: &ThreadMeta,
    who: Option<String>,
    edge: Edge,
) -> anyhow::Result<Option<String>> {
    let (subject, username) = match who {
        None => (Some(asker.clone()), asker.username.clone()),
        Some(name) => (counter_by_username(app, &name).await?, name),
    };
    let Some(subject) = subject else {
        return Ok(Some(format!("I don't know who \"{username}\" is.")));
    };
    let author_id = subject.id.map_or(-1, i64::from);
    let overall = edge_count(app, author_id, None, edge).await?;
    let here = edge_count(app, author_id, Some(thread.id), edge).await?;
    let host = &app.cfg.host_url;
    let possessive = subject
        .fields
        .get("pronouns")
        .and_then(|p| p.get(2))
        .and_then(|v| v.as_str())
        .unwrap_or("undefined");
    let word = match edge {
        Edge::First => "first",
        Edge::Last => "last",
    };
    let Some(overall) = overall else {
        return Ok(Some(format!("It looks like {username} has not counted yet.")));
    };
    let (o_name, o_title) = app
        .thread_meta(&overall.thread_uuid)
        .map(|t| (t.name.clone(), thread_title(&t)))
        .unwrap_or_default();
    let overall_link = format!(
        "[{}]({host}/thread/{o_name}/{}) in {o_title}",
        overall.raw_count, overall.uuid
    );
    Ok(Some(match here {
        None => format!(
            "It looks like {username} has not counted in this thread, but {possessive} {word} count overall was {overall_link}"
        ),
        Some(h) => format!(
            "The {word} count in this thread by {} was [{}]({host}/thread/{}/{}), and {possessive} {word} count overall was {overall_link}.",
            subject.username, h.raw_count, thread.name, h.uuid
        ),
    }))
}

pub fn thread_title(t: &ThreadMeta) -> String {
    t.row
        .get("title")
        .and_then(|v| v.as_str())
        .unwrap_or(&t.name)
        .to_owned()
}

struct SavedQuery {
    id: i64,
    slug: String,
    title: String,
}

async fn saved_query_by_id(app: &App, id: i64) -> Option<SavedQuery> {
    sqlx::query(&format!(
        "SELECT p.id, p.slug, p.title FROM {PUBLIC_FROM} WHERE {PUBLIC_WHERE} AND p.id = ?"
    ))
    .bind(id)
    .fetch_optional(&app.pool)
    .await
    .ok()
    .flatten()
    .map(saved_query)
}

async fn saved_query_by_slug(app: &App, slug: &str) -> Option<SavedQuery> {
    sqlx::query(&format!(
        "SELECT p.id, p.slug, p.title FROM {PUBLIC_FROM} WHERE {PUBLIC_WHERE} AND p.slug = ? ORDER BY p.uses DESC, p.id ASC LIMIT 1"
    ))
    .bind(slug)
    .fetch_optional(&app.pool)
    .await
    .ok()
    .flatten()
    .map(saved_query)
}

fn saved_query(r: sqlx::mysql::MySqlRow) -> SavedQuery {
    SavedQuery {
        id: i64::from(r.try_get::<i32, _>("id").unwrap_or_default()),
        slug: r.try_get("slug").unwrap_or_default(),
        title: r.try_get("title").unwrap_or_default(),
    }
}

const FUZZY_CANDIDATES: u32 = 2000;

async fn closest_saved_query(app: &App, slug: &str) -> Option<SavedQuery> {
    let rows = sqlx::query(&format!(
        "SELECT p.id, p.slug, p.title, p.uses FROM {PUBLIC_FROM} WHERE {PUBLIC_WHERE}          ORDER BY p.uses DESC, p.id ASC LIMIT {FUZZY_CANDIDATES}"
    ))
    .fetch_all(&app.pool)
    .await
    .ok()?;
    let candidates: Vec<query_preset::Candidate> = rows
        .iter()
        .map(|r| query_preset::Candidate {
            id: i64::from(r.try_get::<i32, _>("id").unwrap_or_default()),
            slug: r.try_get("slug").unwrap_or_default(),
            uses: i64::from(r.try_get::<i32, _>("uses").unwrap_or_default()),
        })
        .collect();
    let best = query_preset::closest(slug, &candidates)?;
    rows.into_iter().nth(best).map(saved_query)
}

async fn saved_query_by_name(app: &App, slug: &str) -> Option<SavedQuery> {
    match saved_query_by_slug(app, slug).await {
        Some(found) => Some(found),
        None => closest_saved_query(app, slug).await,
    }
}

async fn find_saved_query(app: &App, raw: &str) -> Option<SavedQuery> {
    match query_preset::parse_alias(raw)? {
        Alias::Id(id) => match saved_query_by_id(app, id).await {
            Some(found) => Some(found),
            None => saved_query_by_name(app, &query_preset::slugify(raw)).await,
        },
        Alias::Slug(slug) => saved_query_by_name(app, &slug).await,
    }
}

pub fn markdown_text(s: &str) -> String {
    s.chars()
        .flat_map(|c| {
            let escaped = matches!(
                c,
                '[' | ']' | '(' | ')' | '*' | '_' | '`' | '~' | '\\' | '<' | '>' | '#' | '|'
            );
            escaped.then_some('\\').into_iter().chain(std::iter::once(c))
        })
        .collect()
}

pub fn query_post_text(host: &str, title: &str, slug: &str, id: i64, asker: &str) -> String {
    format!(
        "[{}]({host}{}?for={asker})",
        markdown_text(title),
        query_preset::path(slug, id)
    )
}

async fn query_post(app: &App, asker: &Counter, alias: Option<&str>) -> anyhow::Result<Option<String>> {
    let Some(alias) = alias.map(str::trim).filter(|a| !a.is_empty()) else {
        return Ok(Some(format!(
            "Save a query at {}/stats, then call it with ggbot stats (name).",
            app.cfg.host_url
        )));
    };
    let Some(found) = find_saved_query(app, alias).await else {
        return Ok(Some(format!("I don't know a saved query called \"{alias}\".")));
    };
    let _ = sqlx::query("UPDATE query_preset SET uses = uses + 1 WHERE id = ?")
        .bind(found.id)
        .execute(&app.pool)
        .await;
    Ok(Some(query_post_text(
        &app.cfg.host_url,
        &found.title,
        &found.slug,
        found.id,
        &asker.uuid,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn random_minute_matches_node_across_dst_days() {
        for (utc, want) in [
            ((2026, 11, 5, 12), "2026-11-05 00:04"),
            ((2026, 3, 8, 12), "2026-03-08 13:30"),
            ((2026, 11, 1, 15), "2026-11-01 03:33"),
        ] {
            let now = chrono::Utc.with_ymd_and_hms(utc.0, utc.1, utc.2, utc.3, 0, 0).unwrap();
            assert_eq!(random_minute(now, None), want);
        }
    }

    #[test]
    fn commands_take_an_optional_username() {
        let m = FIRST_COUNT.captures("ggbot first_count  bob_1").unwrap();
        assert_eq!(m.get(1).unwrap().as_str().trim(), "bob_1");
        assert!(FIRST_COUNT.captures("ggbot first_count").unwrap().get(1).is_none());
    }

    #[test]
    fn one_query_runs_per_thread_and_frees_when_done() {
        let first = start_query(9001).expect("first query starts");
        assert!(start_query(9001).is_none());
        assert!(start_query(9002).is_some());
        drop(first);
        assert!(start_query(9001).is_some());
    }

    #[test]
    fn query_command_takes_an_alias() {
        assert_eq!(
            QUERY.captures("ggbot q nice-69s-4").unwrap().get(1).unwrap().as_str(),
            "nice-69s-4"
        );
        assert_eq!(
            QUERY
                .captures("ggbot query Top counters")
                .unwrap()
                .get(1)
                .unwrap()
                .as_str(),
            "Top counters"
        );
        for short in ["ggbot stats top-12", "ggbot stat top-12", "ggbot s top-12"] {
            assert_eq!(QUERY.captures(short).unwrap().get(1).unwrap().as_str(), "top-12");
        }
        assert!(QUERY.captures("ggbot q").unwrap().get(1).is_none());
        assert!(QUERY.captures("ggbot quiet").is_none());
        assert!(QUERY.captures("ggbot statsy").is_none());
    }

    #[test]
    fn query_posts_link_the_preset_and_escape_its_title() {
        assert_eq!(
            query_post_text("https://counting.gg", "[top] *counters*", "top-counters", 7, "u-1"),
            r"[\[top\] \*counters\*](https://counting.gg/q/top-counters-7?for=u-1)"
        );
    }
}

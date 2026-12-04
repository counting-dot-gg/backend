use crate::db;
use crate::error::{ApiError, ApiResult};
use crate::http::{JsonBody, Reply, reply};
use crate::routes::thread::{is_staff, viewer};
use crate::session::{Authed, MaybeUser, SessionUser};
use crate::state::AppState;
use axum::Router;
use axum::extract::{Path, Query as UrlQuery, State};
use axum::routing::get;
use cgg_core::query_preset::{self, PUBLIC_FROM, PUBLIC_WHERE, STAR_COLUMNS, STAR_TABLE_SQL, TABLE_SQL};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::Row;
use tokio::sync::OnceCell;

const TITLE_MAX: usize = 120;
const SEARCH_MAX: usize = 2000;
const PER_OWNER_MAX: i64 = 200;
const LIST_DEFAULT: i64 = 24;
const LIST_MAX: i64 = 100;
const BOT_ROWS: [u64; 4] = [3, 5, 10, 25];
const DEFAULT_BOT_ROWS: u64 = 5;
const SEARCH_KEYS: [&str; 23] = [
    "m", "by", "split", "t", "xt", "u", "xu", "ban", "from", "to", "n", "pat", "arg", "sort", "lim", "rs", "v",
    "stack", "pct", "cum", "log", "swap", "title",
];

static TABLE: OnceCell<()> = OnceCell::const_new();

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/query/presets", get(list).post(create))
        .route("/query/presets/{id}", get(one).post(update).delete(remove))
        .route("/query/presets/{id}/hide", axum::routing::post(hide))
        .route("/query/presets/{id}/star", axum::routing::post(star))
}

async fn ensure_table(state: &AppState) -> ApiResult<()> {
    TABLE
        .get_or_try_init(|| async {
            sqlx::query(TABLE_SQL).execute(&state.pool).await?;
            sqlx::query(STAR_TABLE_SQL).execute(&state.pool).await.map(|_| ())
        })
        .await?;
    Ok(())
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub fn clean_title(raw: Option<&str>) -> Option<String> {
    let t: String = raw?.split_whitespace().collect::<Vec<_>>().join(" ");
    let t: String = t.chars().take(TITLE_MAX).collect();
    (!t.is_empty()).then_some(t)
}

pub fn clean_search(raw: &str) -> String {
    let kept: Vec<&str> = raw
        .trim_start_matches('?')
        .split('&')
        .filter(|pair| {
            let key = pair.split('=').next().unwrap_or_default();
            SEARCH_KEYS.contains(&key)
        })
        .collect();
    let joined = kept.join("&");
    if joined.len() > SEARCH_MAX {
        String::new()
    } else {
        joined
    }
}

const BOT_SHOWS: [&str; 5] = ["bars", "table", "lines", "area", "donut"];

pub fn clean_bot(v: &Value) -> Value {
    let rows = v
        .get("rows")
        .and_then(Value::as_u64)
        .filter(|r| BOT_ROWS.contains(r))
        .unwrap_or(DEFAULT_BOT_ROWS);
    json!({
        "rows": rows,
        "open": v.get("open").and_then(Value::as_bool).unwrap_or(false),
        "here": v.get("here").and_then(Value::as_bool).unwrap_or(true),
        "shows": v.get("shows").and_then(Value::as_str).filter(|s| BOT_SHOWS.contains(s)).unwrap_or(BOT_SHOWS[0]),
    })
}

fn preset_json(row: &sqlx::mysql::MySqlRow, owner: Option<&Value>) -> Value {
    let id: i32 = row.try_get("id").unwrap_or_default();
    let slug: String = row.try_get("slug").unwrap_or_default();
    let bot: Value = row
        .try_get::<sqlx::types::Json<Value>, _>("bot")
        .map(|j| clean_bot(&j.0))
        .unwrap_or_else(|_| clean_bot(&Value::Null));
    json!({
        "id": id,
        "slug": slug,
        "path": query_preset::path(&slug, i64::from(id)),
        "title": row.try_get::<String, _>("title").unwrap_or_default(),
        "search": row.try_get::<String, _>("search").unwrap_or_default(),
        "bot": bot,
        "uses": row.try_get::<i32, _>("uses").unwrap_or_default(),
        "stars": row.try_get::<i64, _>("stars").unwrap_or_default(),
        "starred": row.try_get::<i64, _>("starred").unwrap_or_default() != 0,
        "createdAt": row.try_get::<i64, _>("createdAt").unwrap_or_default(),
        "updatedAt": row.try_get::<i64, _>("updatedAt").unwrap_or_default(),
        "ownerUuid": row.try_get::<String, _>("ownerUuid").unwrap_or_default(),
        "hidden": row.try_get::<i8, _>("hidden").unwrap_or_default() != 0,
        "owner": owner.cloned().unwrap_or(Value::Null),
    })
}

async fn with_owners(state: &AppState, rows: &[sqlx::mysql::MySqlRow]) -> ApiResult<Vec<Value>> {
    let mut uuids: Vec<String> = rows
        .iter()
        .filter_map(|r| r.try_get::<String, _>("ownerUuid").ok())
        .collect();
    uuids.sort_unstable();
    uuids.dedup();
    let owners = db::find_counters(state, &uuids).await?;
    Ok(rows
        .iter()
        .map(|r| {
            let owner_uuid: String = r.try_get("ownerUuid").unwrap_or_default();
            let owner = owners
                .iter()
                .find(|c| c.get("uuid").and_then(Value::as_str) == Some(owner_uuid.as_str()));
            preset_json(r, owner)
        })
        .collect())
}

pub fn restricted(counter: Option<&Value>) -> bool {
    counter.is_none_or(|c| db::has_role(c, "banned") || db::has_role(c, "muted"))
}

async fn fetch(state: &AppState, id: i64, viewer_uuid: &str) -> ApiResult<Option<sqlx::mysql::MySqlRow>> {
    ensure_table(state).await?;
    Ok(sqlx::query(&format!(
        "SELECT p.*, {STAR_COLUMNS} FROM query_preset p WHERE p.id = ? AND p.deleted = 0"
    ))
    .bind(viewer_uuid)
    .bind(id)
    .fetch_optional(&state.pool)
    .await?)
}

#[derive(Deserialize)]
struct ListParams {
    owner: Option<String>,
    sort: Option<String>,
    limit: Option<i64>,
    q: Option<String>,
    mine: Option<bool>,
}

const TERM_MAX: usize = 80;

fn like_pattern(term: &str) -> String {
    let escaped: String = term
        .chars()
        .take(TERM_MAX)
        .flat_map(|c| match c {
            '%' | '_' | '\\' => vec!['\\', c],
            _ => vec![c],
        })
        .collect();
    format!("%{escaped}%")
}

async fn list(
    State(state): State<AppState>,
    MaybeUser(user): MaybeUser,
    UrlQuery(p): UrlQuery<ListParams>,
) -> ApiResult<Reply> {
    ensure_table(&state).await?;
    let limit = p.limit.unwrap_or(LIST_DEFAULT).clamp(1, LIST_MAX);
    let order = if p.sort.as_deref() == Some("new") {
        "p.id DESC"
    } else {
        "stars DESC, p.id DESC"
    };
    let me = user.as_ref().map(|u| u.uuid.clone()).unwrap_or_default();
    let mine = p.mine == Some(true) && !me.is_empty();
    let owner = p.owner.as_deref().filter(|o| crate::search::is_uuid(o));
    let term = p.q.as_deref().map(str::trim).filter(|t| !t.is_empty());
    let mut conds = String::new();
    if owner.is_some() {
        conds.push_str(" AND p.ownerUuid = ?");
    }
    if mine {
        conds.push_str(
            " AND (p.ownerUuid = ? OR EXISTS(SELECT 1 FROM query_preset_star y WHERE y.presetId = p.id AND y.counterUuid = ?))",
        );
    }
    if term.is_some() {
        conds.push_str(" AND (p.title LIKE ? OR c.name LIKE ? OR c.username LIKE ?)");
    }
    let sql =
        format!("SELECT p.*, {STAR_COLUMNS} FROM {PUBLIC_FROM} WHERE {PUBLIC_WHERE}{conds} ORDER BY {order} LIMIT ?");
    let mut query = sqlx::query(&sql).bind(me.clone());
    if let Some(o) = owner {
        query = query.bind(o);
    }
    if mine {
        query = query.bind(me.clone()).bind(me.clone());
    }
    if let Some(t) = term {
        let pattern = like_pattern(t);
        query = query.bind(pattern.clone()).bind(pattern.clone()).bind(pattern);
    }
    let rows = query.bind(limit).fetch_all(&state.pool).await?;
    Ok(reply(json!({ "presets": with_owners(&state, &rows).await? })))
}

async fn publicly_visible(state: &AppState, id: i64) -> ApiResult<bool> {
    Ok(sqlx::query(&format!(
        "SELECT p.id FROM {PUBLIC_FROM} WHERE {PUBLIC_WHERE} AND p.id = ?"
    ))
    .bind(id)
    .fetch_optional(&state.pool)
    .await?
    .is_some())
}

async fn render(state: &AppState, row: sqlx::mysql::MySqlRow) -> ApiResult<Reply> {
    Ok(reply(with_owners(state, std::slice::from_ref(&row)).await?.remove(0)))
}

async fn one(State(state): State<AppState>, MaybeUser(user): MaybeUser, Path(id): Path<i64>) -> ApiResult<Reply> {
    let row = fetch(&state, id, user.as_ref().map_or("", |u| u.uuid.as_str()))
        .await?
        .ok_or_else(|| ApiError::not_found("No such query."))?;
    let owner: String = row.try_get("ownerUuid").unwrap_or_default();
    let viewer = viewer(&state, user.as_ref()).await?;
    let own = user.as_ref().is_some_and(|u| u.uuid == owner);
    if !own && !is_staff(viewer.as_ref()) && !publicly_visible(&state, id).await? {
        return Err(ApiError::not_found("No such query."));
    }
    render(&state, row).await
}

async fn saved(state: &AppState, id: i64, viewer_uuid: &str) -> ApiResult<Reply> {
    let row = fetch(state, id, viewer_uuid)
        .await?
        .ok_or_else(|| ApiError::not_found("No such query."))?;
    render(state, row).await
}

async fn may_save(state: &AppState, user: &SessionUser) -> ApiResult<Option<Value>> {
    let counter = viewer(state, Some(user)).await?;
    if restricted(counter.as_ref()) {
        return Err(ApiError::forbidden("You can't save queries."));
    }
    Ok(counter)
}

struct Fields {
    title: String,
    slug: String,
    search: String,
    bot: Value,
}

fn fields(body: &JsonBody) -> ApiResult<Fields> {
    let title = clean_title(body.str("title")).ok_or_else(|| ApiError::bad_request("A title is required."))?;
    let search = clean_search(body.str("search").unwrap_or_default());
    Ok(Fields {
        slug: query_preset::slugify(&title),
        title,
        search,
        bot: clean_bot(body.get("bot")),
    })
}

async fn create(State(state): State<AppState>, Authed(user): Authed, body: JsonBody) -> ApiResult<Reply> {
    ensure_table(&state).await?;
    may_save(&state, &user).await?;
    let f = fields(&body)?;
    let (owned,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM query_preset WHERE ownerUuid = ? AND deleted = 0")
        .bind(&user.uuid)
        .fetch_one(&state.pool)
        .await?;
    if owned >= PER_OWNER_MAX {
        return Err(ApiError::bad_request("You have too many saved queries."));
    }
    let now = now_ms();
    let done = sqlx::query(
        "INSERT INTO query_preset (ownerUuid, title, slug, search, bot, createdAt, updatedAt) VALUES (?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&user.uuid)
    .bind(&f.title)
    .bind(&f.slug)
    .bind(&f.search)
    .bind(sqlx::types::Json(&f.bot))
    .bind(now)
    .bind(now)
    .execute(&state.pool)
    .await?;
    saved(&state, done.last_insert_id() as i64, &user.uuid).await
}

async fn ownership(state: &AppState, user: &SessionUser, id: i64) -> ApiResult<(bool, bool)> {
    let row = fetch(state, id, &user.uuid)
        .await?
        .ok_or_else(|| ApiError::not_found("No such query."))?;
    let owner: String = row.try_get("ownerUuid").unwrap_or_default();
    let counter = viewer(state, Some(user)).await?;
    Ok((
        owner == user.uuid && !restricted(counter.as_ref()),
        is_staff(counter.as_ref()),
    ))
}

async fn editable(state: &AppState, user: &SessionUser, id: i64) -> ApiResult<()> {
    match ownership(state, user, id).await? {
        (true, _) => Ok(()),
        _ => Err(ApiError::forbidden("Only the owner can change this query.")),
    }
}

async fn removable(state: &AppState, user: &SessionUser, id: i64) -> ApiResult<()> {
    match ownership(state, user, id).await? {
        (true, _) | (_, true) => Ok(()),
        _ => Err(ApiError::forbidden("Only the owner can delete this query.")),
    }
}

async fn update(
    State(state): State<AppState>,
    Authed(user): Authed,
    Path(id): Path<i64>,
    body: JsonBody,
) -> ApiResult<Reply> {
    editable(&state, &user, id).await?;
    let f = fields(&body)?;
    sqlx::query("UPDATE query_preset SET title = ?, slug = ?, search = ?, bot = ?, updatedAt = ? WHERE id = ?")
        .bind(&f.title)
        .bind(&f.slug)
        .bind(&f.search)
        .bind(sqlx::types::Json(&f.bot))
        .bind(now_ms())
        .bind(id)
        .execute(&state.pool)
        .await?;
    saved(&state, id, &user.uuid).await
}

async fn star(
    State(state): State<AppState>,
    Authed(user): Authed,
    Path(id): Path<i64>,
    body: JsonBody,
) -> ApiResult<Reply> {
    may_save(&state, &user).await?;
    let row = fetch(&state, id, &user.uuid)
        .await?
        .ok_or_else(|| ApiError::not_found("No such query."))?;
    let owner: String = row.try_get("ownerUuid").unwrap_or_default();
    if owner != user.uuid && !publicly_visible(&state, id).await? {
        return Err(ApiError::not_found("No such query."));
    }
    if body.get("starred").as_bool().unwrap_or(true) {
        sqlx::query("INSERT IGNORE INTO query_preset_star (presetId, counterUuid, createdAt) VALUES (?, ?, ?)")
            .bind(id)
            .bind(&user.uuid)
            .bind(now_ms())
            .execute(&state.pool)
            .await?;
    } else {
        sqlx::query("DELETE FROM query_preset_star WHERE presetId = ? AND counterUuid = ?")
            .bind(id)
            .bind(&user.uuid)
            .execute(&state.pool)
            .await?;
    }
    saved(&state, id, &user.uuid).await
}

async fn hide(
    State(state): State<AppState>,
    Authed(user): Authed,
    Path(id): Path<i64>,
    body: JsonBody,
) -> ApiResult<Reply> {
    if !is_staff(viewer(&state, Some(&user)).await?.as_ref()) {
        return Err(ApiError::forbidden("Only moderators can hide queries."));
    }
    fetch(&state, id, &user.uuid)
        .await?
        .ok_or_else(|| ApiError::not_found("No such query."))?;
    let hidden = body.get("hidden").as_bool().unwrap_or(true);
    sqlx::query("UPDATE query_preset SET hidden = ?, updatedAt = ? WHERE id = ?")
        .bind(i8::from(hidden))
        .bind(now_ms())
        .bind(id)
        .execute(&state.pool)
        .await?;
    saved(&state, id, &user.uuid).await
}

async fn remove(State(state): State<AppState>, Authed(user): Authed, Path(id): Path<i64>) -> ApiResult<Reply> {
    removable(&state, &user, id).await?;
    sqlx::query("UPDATE query_preset SET deleted = 1, updatedAt = ? WHERE id = ?")
        .bind(now_ms())
        .bind(id)
        .execute(&state.pool)
        .await?;
    Ok(reply(json!({ "ok": true })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_terms_match_literally() {
        assert_eq!(like_pattern("top"), "%top%");
        assert_eq!(like_pattern("50%_off"), "%50\\%\\_off%");
    }

    #[test]
    fn search_keeps_only_query_keys() {
        assert_eq!(
            clean_search("?m=posts&by=month&evil=1&title=Hi%20there&v=area"),
            "m=posts&by=month&title=Hi%20there&v=area"
        );
        assert_eq!(clean_search(&"m=posts&".repeat(400)), "");
    }

    #[test]
    fn titles_are_trimmed_and_capped() {
        assert_eq!(clean_title(Some("  Nice   69s ")), Some("Nice 69s".into()));
        assert_eq!(clean_title(Some("   ")), None);
        assert_eq!(clean_title(Some(&"x".repeat(500))).unwrap().len(), TITLE_MAX);
    }

    #[test]
    fn banned_muted_and_anonymous_counters_cannot_save() {
        assert!(restricted(None));
        assert!(restricted(Some(&json!({ "roles": ["counter", "banned"] }))));
        assert!(restricted(Some(&json!({ "roles": ["counter", "muted"] }))));
        assert!(!restricted(Some(&json!({ "roles": ["counter"] }))));
    }

    #[test]
    fn bot_settings_fall_back_to_defaults() {
        assert_eq!(
            clean_bot(&json!({ "rows": 7, "open": "yes", "shows": "pie" })),
            json!({ "rows": 5, "open": false, "here": true, "shows": "bars" })
        );
        assert_eq!(
            clean_bot(&json!({ "rows": 10, "open": true, "here": false, "shows": "lines" })),
            json!({ "rows": 10, "open": true, "here": false, "shows": "lines" })
        );
    }
}

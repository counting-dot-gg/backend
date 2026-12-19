use crate::db::has_role;
use crate::error::{ApiError, ApiResult};
use crate::http::{JsonBody, Reply, reply};
use crate::routes::thread::{is_staff, viewer};
use crate::session::{Authed, SessionUser};
use crate::state::AppState;
use axum::Router;
use axum::extract::{Path, Query as UrlQuery, State};
use axum::routing::get;
use cgg_core::query_preset::slugify;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sqlx::Row;
use sqlx::mysql::MySqlRow;
use tokio::sync::OnceCell;

const NAME_MAX: usize = 32;
const DAILY_MAX: i64 = 200;
const LIVE_MAX: i64 = 1000;
const LIST_DEFAULT: i64 = 8;
const LIST_MAX: i64 = 50;
const TERM_MAX: usize = 80;
const DAY_MS: i64 = 86_400_000;
const NUMBER_MAX: f64 = 100_000.0;
const MODES: [&str; 3] = ["natural", "patient", "strict"];
const RECOVERY_STYLES: [&str; 2] = ["fade", "catchup"];
const TIMING_KEYS: [&str; 24] = [
    "selfReplyMs",
    "fastestSelfMs",
    "jitterFasterPercent",
    "jitterSlowerPercent",
    "followPercent",
    "phasePercent",
    "transitionBumpPercent",
    "maxStrikes",
    "keepGoingPercent",
    "noticeStrikeMs",
    "anticipateWindowMs",
    "anticipateMs",
    "reactMs",
    "reactPerLatePercent",
    "reactCapMs",
    "slipPercent",
    "carryPercent",
    "carryAfterMs",
    "recoverSlowMs",
    "recoverFastMs",
    "recoverFastCycles",
    "mistakeFirstPercent",
    "mistakeNextPercent",
    "mistakeFadePercent",
];

const TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS ghost_preset (\
    id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, \
    ownerUuid VARCHAR(255) NOT NULL, \
    name VARCHAR(64) NOT NULL, \
    slug VARCHAR(80) NOT NULL, \
    runner JSON NOT NULL, \
    createdAt BIGINT NOT NULL, \
    updatedAt BIGINT NOT NULL, \
    deleted TINYINT NOT NULL DEFAULT 0, \
    KEY ghost_preset_owner (ownerUuid, createdAt), \
    KEY ghost_preset_name (name)\
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci";

const PUBLIC_FROM: &str = "ghost_preset g JOIN counters c ON c.uuid = g.ownerUuid";
const PUBLIC_WHERE: &str = "g.deleted = 0 AND c.roles NOT LIKE '%banned%'";

static TABLE: OnceCell<()> = OnceCell::const_new();

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/ghost/presets", get(list).post(create))
        .route("/ghost/presets/{alias}", get(one).post(update).delete(remove))
}

async fn ensure_table(state: &AppState) -> ApiResult<()> {
    TABLE
        .get_or_try_init(|| async { sqlx::query(TABLE_SQL).execute(&state.pool).await.map(|_| ()) })
        .await?;
    Ok(())
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub(crate) fn may_use(counter: Option<&Value>) -> bool {
    counter.is_some_and(|c| has_role(c, "counter") && !has_role(c, "banned"))
}

fn muted(counter: &Value) -> bool {
    has_role(counter, "muted")
}

pub(crate) async fn member(state: &AppState, user: &SessionUser) -> ApiResult<Value> {
    viewer(state, Some(user))
        .await?
        .filter(|c| may_use(Some(c)))
        .ok_or_else(|| ApiError::forbidden("You can't make ghosts."))
}

fn generic_name(id: i64) -> String {
    format!("Ghost {id}")
}

fn clean_name(raw: Option<&str>) -> Option<String> {
    let joined = raw?.split_whitespace().collect::<Vec<_>>().join(" ");
    let name: String = joined.chars().take(NAME_MAX).collect();
    (!name.is_empty()).then_some(name)
}

fn ghost_slug(name: &str) -> String {
    match slugify(name) {
        s if s == cgg_core::query_preset::FALLBACK_SLUG => "ghost".into(),
        s => s,
    }
}

fn is_hex_color(s: &str) -> bool {
    s.len() == 7 && s.starts_with('#') && s[1..].bytes().all(|b| b.is_ascii_hexdigit())
}

fn clean_runner(raw: &Value) -> Value {
    let mut out = Map::new();
    if let Some(color) = raw["color"].as_str().filter(|c| is_hex_color(c)) {
        out.insert("color".into(), json!(color.to_lowercase()));
    }
    if let Some(mode) = raw["mode"].as_str().filter(|m| MODES.contains(m)) {
        out.insert("mode".into(), json!(mode));
    }
    if let Some(style) = raw["recovery"].as_str().filter(|r| RECOVERY_STYLES.contains(r)) {
        out.insert("recovery".into(), json!(style));
    }
    for key in TIMING_KEYS {
        if let Some(v) = raw[key].as_f64().filter(|v| v.is_finite() && *v >= 0.0) {
            out.insert(key.into(), json!(v.min(NUMBER_MAX).round() as i64));
        }
    }
    Value::Object(out)
}

fn parse_alias(raw: &str) -> Option<i64> {
    let tail = raw.trim().rsplit_once('-').map_or(raw.trim(), |(_, t)| t);
    tail.trim_start_matches('#').parse::<i64>().ok().filter(|id| *id > 0)
}

fn ghost_json(row: &MySqlRow, me: &str) -> Value {
    let id: i32 = row.try_get("id").unwrap_or_default();
    let slug: String = row.try_get("slug").unwrap_or_default();
    let owner: String = row.try_get("ownerUuid").unwrap_or_default();
    json!({
        "id": id,
        "name": row.try_get::<String, _>("name").unwrap_or_default(),
        "ref": format!("{slug}-{id}"),
        "runner": row.try_get::<sqlx::types::Json<Value>, _>("runner").map(|j| j.0).unwrap_or(Value::Null),
        "mine": owner == me,
        "ownerName": row.try_get::<Option<String>, _>("ownerName").ok().flatten(),
        "updatedAt": row.try_get::<i64, _>("updatedAt").unwrap_or_default(),
    })
}

const SELECT: &str = "SELECT g.*, COALESCE(NULLIF(c.name, ''), c.username) AS ownerName";

async fn fetch_public(state: &AppState, id: i64) -> ApiResult<Option<MySqlRow>> {
    ensure_table(state).await?;
    Ok(sqlx::query(&format!(
        "{SELECT} FROM {PUBLIC_FROM} WHERE {PUBLIC_WHERE} AND g.id = ?"
    ))
    .bind(id)
    .fetch_optional(&state.pool)
    .await?)
}

#[derive(Deserialize)]
struct ListParams {
    q: Option<String>,
    mine: Option<bool>,
    limit: Option<i64>,
}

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
    Authed(user): Authed,
    UrlQuery(p): UrlQuery<ListParams>,
) -> ApiResult<Reply> {
    member(&state, &user).await?;
    ensure_table(&state).await?;
    let limit = p.limit.unwrap_or(LIST_DEFAULT).clamp(1, LIST_MAX);
    let term = p.q.as_deref().map(str::trim).filter(|t| !t.is_empty());
    let by_id = term.and_then(parse_alias);
    let mut conds = String::new();
    if p.mine == Some(true) {
        conds.push_str(" AND g.ownerUuid = ?");
    } else {
        conds.push_str(" AND g.ownerUuid <> ?");
    }
    if term.is_some() {
        conds.push_str(" AND (g.name LIKE ? OR c.username LIKE ? OR g.id = ?)");
    }
    let sql = format!("{SELECT} FROM {PUBLIC_FROM} WHERE {PUBLIC_WHERE}{conds} ORDER BY g.updatedAt DESC LIMIT ?");
    let mut query = sqlx::query(&sql).bind(&user.uuid);
    if let Some(t) = term {
        let pattern = like_pattern(t);
        query = query.bind(pattern.clone()).bind(pattern).bind(by_id.unwrap_or(0));
    }
    let rows = query.bind(limit).fetch_all(&state.pool).await?;
    let ghosts: Vec<Value> = rows.iter().map(|r| ghost_json(r, &user.uuid)).collect();
    Ok(reply(json!({ "ghosts": ghosts })))
}

async fn one(State(state): State<AppState>, Authed(user): Authed, Path(alias): Path<String>) -> ApiResult<Reply> {
    member(&state, &user).await?;
    let id = parse_alias(&alias).ok_or_else(not_found)?;
    let row = fetch_public(&state, id).await?.ok_or_else(not_found)?;
    Ok(reply(ghost_json(&row, &user.uuid)))
}

fn not_found() -> ApiError {
    ApiError::not_found("No such ghost.")
}

async fn create(State(state): State<AppState>, Authed(user): Authed, body: JsonBody) -> ApiResult<Reply> {
    let counter = member(&state, &user).await?;
    ensure_table(&state).await?;
    let now = now_ms();
    let (made_today,): (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM ghost_preset WHERE ownerUuid = ? AND createdAt > ?")
            .bind(&user.uuid)
            .bind(now - DAY_MS)
            .fetch_one(&state.pool)
            .await?;
    let (live,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM ghost_preset WHERE ownerUuid = ? AND deleted = 0")
        .bind(&user.uuid)
        .fetch_one(&state.pool)
        .await?;
    if made_today >= DAILY_MAX || live >= LIVE_MAX {
        return Err(ApiError::throttled());
    }
    let runner = clean_runner(body.get("runner"));
    let wanted = clean_name(body.str("name")).filter(|_| !muted(&counter));
    let placeholder = wanted.clone().unwrap_or_else(|| "Ghost".into());
    let done = sqlx::query(
        "INSERT INTO ghost_preset (ownerUuid, name, slug, runner, createdAt, updatedAt) VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(&user.uuid)
    .bind(&placeholder)
    .bind(ghost_slug(&placeholder))
    .bind(sqlx::types::Json(&runner))
    .bind(now)
    .bind(now)
    .execute(&state.pool)
    .await?;
    let id = done.last_insert_id() as i64;
    if wanted.is_none() {
        let name = generic_name(id);
        sqlx::query("UPDATE ghost_preset SET name = ?, slug = ? WHERE id = ?")
            .bind(&name)
            .bind(ghost_slug(&name))
            .bind(id)
            .execute(&state.pool)
            .await?;
    }
    saved(&state, id, &user.uuid).await
}

async fn saved(state: &AppState, id: i64, me: &str) -> ApiResult<Reply> {
    let row = fetch_public(state, id).await?.ok_or_else(not_found)?;
    Ok(reply(ghost_json(&row, me)))
}

async fn owned(state: &AppState, user: &SessionUser, id: i64) -> ApiResult<MySqlRow> {
    let row = fetch_public(state, id).await?.ok_or_else(not_found)?;
    let owner: String = row.try_get("ownerUuid").unwrap_or_default();
    if owner != user.uuid {
        return Err(ApiError::forbidden("Only the owner can change this ghost."));
    }
    Ok(row)
}

async fn update(
    State(state): State<AppState>,
    Authed(user): Authed,
    Path(alias): Path<String>,
    body: JsonBody,
) -> ApiResult<Reply> {
    let counter = member(&state, &user).await?;
    let id = parse_alias(&alias).ok_or_else(not_found)?;
    let row = owned(&state, &user, id).await?;
    let current: String = row.try_get("name").unwrap_or_default();
    let name = if muted(&counter) {
        generic_name(id)
    } else {
        clean_name(body.str("name")).unwrap_or(current)
    };
    let runner = match body.get("runner") {
        Value::Null => row
            .try_get::<sqlx::types::Json<Value>, _>("runner")
            .map(|j| j.0)
            .unwrap_or(Value::Null),
        raw => clean_runner(raw),
    };
    sqlx::query("UPDATE ghost_preset SET name = ?, slug = ?, runner = ?, updatedAt = ? WHERE id = ?")
        .bind(&name)
        .bind(ghost_slug(&name))
        .bind(sqlx::types::Json(&runner))
        .bind(now_ms())
        .bind(id)
        .execute(&state.pool)
        .await?;
    saved(&state, id, &user.uuid).await
}

async fn remove(State(state): State<AppState>, Authed(user): Authed, Path(alias): Path<String>) -> ApiResult<Reply> {
    let id = parse_alias(&alias).ok_or_else(not_found)?;
    let counter = viewer(&state, Some(&user)).await?;
    let row = fetch_public(&state, id).await?.ok_or_else(not_found)?;
    let owner: String = row.try_get("ownerUuid").unwrap_or_default();
    if owner != user.uuid && !is_staff(counter.as_ref()) {
        return Err(ApiError::forbidden("Only the owner can delete this ghost."));
    }
    sqlx::query("UPDATE ghost_preset SET deleted = 1, updatedAt = ? WHERE id = ?")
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
    fn aliases_load_by_the_trailing_id() {
        assert_eq!(parse_alias("evil-pull-42"), Some(42));
        assert_eq!(parse_alias("42"), Some(42));
        assert_eq!(parse_alias("#42"), Some(42));
        assert_eq!(parse_alias("renamed-ghost-42"), Some(42));
        assert_eq!(parse_alias("evil-pull"), None);
        assert_eq!(parse_alias("0"), None);
    }

    #[test]
    fn only_unbanned_counters_may_use_ghosts() {
        assert!(!may_use(None));
        assert!(!may_use(Some(&json!({ "roles": [] }))));
        assert!(!may_use(Some(&json!({ "roles": ["counter", "banned"] }))));
        assert!(may_use(Some(&json!({ "roles": ["counter", "muted"] }))));
        assert!(may_use(Some(&json!({ "roles": ["counter"] }))));
    }

    #[test]
    fn runners_keep_only_known_settings() {
        let cleaned = clean_runner(&json!({
            "color": "#ABCDEF", "mode": "evil", "selfReplyMs": 250.4, "reactMs": -5, "hack": 1, "slipPercent": 1e9
        }));
        assert_eq!(
            cleaned,
            json!({ "color": "#abcdef", "selfReplyMs": 250, "slipPercent": 100000 })
        );
    }

    #[test]
    fn names_are_trimmed_and_capped() {
        assert_eq!(clean_name(Some("  evil   pull ")), Some("evil pull".into()));
        assert_eq!(clean_name(Some("   ")), None);
        assert_eq!(clean_name(Some(&"x".repeat(100))).unwrap().len(), NAME_MAX);
        assert_eq!(ghost_slug("!!!"), "ghost");
        assert_eq!(ghost_slug("evil pull"), "evil-pull");
    }
}

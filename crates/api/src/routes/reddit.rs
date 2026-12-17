use crate::error::{ApiError, ApiResult};
use crate::http::{Query, reply};
use crate::session::{Authed, MaybeUser, SessionUser};
use crate::state::AppState;
use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};

use super::auth::{auth_cookie, cookie_values, found};

const REFRESH_COOKIE: &str = "cgg_reddit";
const REFRESH_COOKIE_PATH: &str = "/api/auth";
const REFRESH_COOKIE_MAX_AGE_SECS: u64 = 400 * 24 * 60 * 60;
const TOKEN_URL: &str = "https://www.reddit.com/api/v1/access_token";
const REVOKE_URL: &str = "https://www.reddit.com/api/v1/revoke_token";
const LEGACY_AAD: &[u8] = b"";

type Key = [u8; 32];

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/auth/reddit", get(reddit_callback))
        .route("/auth/reddit_login", get(reddit_login))
        .route("/auth/reddit_token", get(reddit_token))
        .route("/auth/reddit_logout", get(reddit_logout))
}

fn key_from_secret(secret: &str) -> Option<Key> {
    if secret.is_empty() {
        return None;
    }
    let mut key = [0u8; 32];
    let params = scrypt::Params::new(14, 8, 1, 32).ok()?;
    scrypt::scrypt(secret.as_bytes(), b"countgg.reddit.token.v1", &params, &mut key).ok()?;
    Some(key)
}

fn reddit_key(state: &AppState) -> Option<Key> {
    let secret = cgg_core::var("REDDIT_TOKEN_SECRET").unwrap_or_else(|| state.cfg.cookie_secret.clone());
    key_from_secret(&secret)
}

fn seal(key: &Key, plain: &str, aad: &[u8]) -> Option<String> {
    let cipher = Aes256Gcm::new_from_slice(key).ok()?;
    let iv: [u8; 12] = crate::session::secure_bytes();
    let mut sealed = cipher
        .encrypt(
            Nonce::from_slice(&iv),
            Payload {
                msg: plain.as_bytes(),
                aad,
            },
        )
        .ok()?;
    let tag = sealed.split_off(sealed.len() - 16);
    Some(format!(
        "v1:{}:{}:{}",
        STANDARD.encode(iv),
        STANDARD.encode(tag),
        STANDARD.encode(sealed)
    ))
}

fn open(key: &Key, sealed: &str, aad: &[u8]) -> Option<String> {
    let mut parts = sealed.strip_prefix("v1:")?.split(':');
    let iv = STANDARD.decode(parts.next()?).ok()?;
    let tag = STANDARD.decode(parts.next()?).ok()?;
    let mut ct = STANDARD.decode(parts.next()?).ok()?;
    if iv.len() != 12 || parts.next().is_some() {
        return None;
    }
    ct.extend_from_slice(&tag);
    let cipher = Aes256Gcm::new_from_slice(key).ok()?;
    let plain = cipher.decrypt(Nonce::from_slice(&iv), Payload { msg: &ct, aad }).ok()?;
    String::from_utf8(plain).ok().filter(|p| !p.is_empty())
}

fn open_legacy(key: Option<&Key>, stored: Option<&str>) -> Option<String> {
    let stored = stored.filter(|s| !s.is_empty())?;
    if stored.starts_with("v1:") {
        open(key?, stored, LEGACY_AAD)
    } else {
        Some(stored.to_owned())
    }
}

fn cookie_aad(uuid: &str, reddit: &str) -> Vec<u8> {
    format!("reddit-refresh\n{uuid}\n{reddit}").into_bytes()
}

fn linked_name(user: &SessionUser) -> Option<&str> {
    user.str("reddit").filter(|r| !r.is_empty())
}

fn refresh_from_cookie(state: &AppState, headers: &HeaderMap, user: &SessionUser) -> Option<String> {
    let key = reddit_key(state)?;
    let aad = cookie_aad(&user.uuid, linked_name(user)?);
    cookie_values(headers, REFRESH_COOKIE).find_map(|v| open(&key, v, &aad))
}

fn set_cookie(response: &mut Response, cookie: &str) {
    if let Ok(v) = HeaderValue::from_str(cookie) {
        response.headers_mut().append(header::SET_COOKIE, v);
    }
}

fn store_refresh(state: &AppState, response: &mut Response, uuid: &str, reddit: &str, refresh: &str) -> ApiResult<()> {
    let key = reddit_key(state).ok_or_else(|| ApiError::Internal(anyhow::anyhow!("no reddit token key")))?;
    let sealed = seal(&key, refresh, &cookie_aad(uuid, reddit))
        .ok_or_else(|| ApiError::Internal(anyhow::anyhow!("reddit token seal failed")))?;
    set_cookie(
        response,
        &auth_cookie(
            state,
            REFRESH_COOKIE,
            &sealed,
            REFRESH_COOKIE_PATH,
            REFRESH_COOKIE_MAX_AGE_SECS,
        ),
    );
    Ok(())
}

pub fn clear_refresh_cookie(state: &AppState, response: &mut Response) {
    set_cookie(
        response,
        &auth_cookie(state, REFRESH_COOKIE, "", REFRESH_COOKIE_PATH, 0),
    );
}

enum TokenFailure {
    Refused,
    Unavailable,
}

async fn token_request(state: &AppState, url: &str, params: &[(&str, &str)]) -> Result<Value, TokenFailure> {
    let r = state
        .http
        .post(url)
        .basic_auth(&state.cfg.reddit.client_id, Some(&state.cfg.reddit.client_secret))
        .header("user-agent", "counting.gg")
        .form(params)
        .send()
        .await
        .map_err(|_| TokenFailure::Unavailable)?;
    let status = r.status();
    if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
        return Err(TokenFailure::Unavailable);
    }
    if !status.is_success() {
        return Err(TokenFailure::Refused);
    }
    let body: Value = r.json().await.map_err(|_| TokenFailure::Unavailable)?;
    if body["error"].is_string() {
        return Err(TokenFailure::Refused);
    }
    Ok(body)
}

async fn revoke(state: &AppState, token: Option<String>, hint: &str) {
    if let Some(t) = token.filter(|t| !t.is_empty()) {
        let _ = token_request(state, REVOKE_URL, &[("token", &t), ("token_type_hint", hint)]).await;
    }
}

async fn forget_stored_tokens(state: &AppState, uuid: &str) -> ApiResult<()> {
    sqlx::query("UPDATE users SET redditAccess = NULL, redditRefresh = NULL WHERE uuid = ?")
        .bind(uuid)
        .execute(&state.pool)
        .await?;
    Ok(())
}

fn livecounting_page(state: &AppState) -> Response {
    found(&format!(
        "{}/r/livecounting",
        state.cfg.host_url.as_deref().unwrap_or("")
    ))
}

fn link_state(state: &AppState, uuid: &str) -> String {
    crate::session::hmac_tag(&state.cfg.cookie_secret, "reddit-link", uuid)
}

fn not_logged_in() -> ApiError {
    ApiError::unauthorized("User not logged in")
}

async fn reddit_login(State(state): State<AppState>, MaybeUser(user): MaybeUser) -> ApiResult<Response> {
    let user = user.ok_or_else(not_logged_in)?;
    let st = link_state(&state, &user.uuid);
    let url = format!(
        "https://www.reddit.com/api/v1/authorize?client_id={}&response_type=code&state={st}&redirect_uri={}&duration=permanent&scope=identity,read,submit",
        state.cfg.reddit.client_id, state.cfg.reddit.redirect_url
    );
    Ok(found(&url))
}

async fn reddit_callback(State(state): State<AppState>, MaybeUser(user): MaybeUser, q: Query) -> ApiResult<Response> {
    let user = user.ok_or_else(not_logged_in)?;
    if q.str("state") != Some(link_state(&state, &user.uuid).as_str()) {
        return Err(ApiError::bare(StatusCode::FORBIDDEN));
    }
    let code = q.str("code").unwrap_or("");
    let data = token_request(
        &state,
        TOKEN_URL,
        &[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", state.cfg.reddit.redirect_url.as_str()),
        ],
    )
    .await
    .map_err(|_| ApiError::Internal(anyhow::anyhow!("reddit token exchange failed")))?;
    let access = data["access_token"].as_str().unwrap_or_default();
    let refresh = data["refresh_token"].as_str().filter(|r| !r.is_empty());
    let me: Option<Value> = match state
        .http
        .get("https://oauth.reddit.com/api/v1/me")
        .bearer_auth(access)
        .header("user-agent", "counting.gg")
        .send()
        .await
    {
        Ok(r) => r.json().await.ok(),
        Err(_) => None,
    };
    let mut response = livecounting_page(&state);
    let Some(name) = me.as_ref().and_then(|m| m["name"].as_str()) else {
        return Ok(response);
    };
    sqlx::query("UPDATE users SET reddit = ?, redditAccess = NULL, redditRefresh = NULL WHERE uuid = ?")
        .bind(name)
        .bind(&user.uuid)
        .execute(&state.pool)
        .await?;
    match refresh {
        Some(r) => store_refresh(&state, &mut response, &user.uuid, name, r)?,
        None => clear_refresh_cookie(&state, &mut response),
    }
    Ok(response)
}

fn relink(state: &AppState, message: &str) -> Response {
    let mut response = ApiError::conflict(message.to_owned()).into_response();
    clear_refresh_cookie(state, &mut response);
    response
}

async fn reddit_token(State(state): State<AppState>, Authed(user): Authed, headers: HeaderMap) -> ApiResult<Response> {
    let Some(reddit) = linked_name(&user) else {
        return Ok(relink(&state, "Reddit is not linked."));
    };
    let from_cookie = refresh_from_cookie(&state, &headers, &user);
    let legacy = match from_cookie {
        Some(_) => None,
        None => open_legacy(reddit_key(&state).as_ref(), user.str("redditRefresh")),
    };
    let Some(refresh) = from_cookie.or_else(|| legacy.clone()) else {
        return Ok(relink(&state, "Reddit is not linked on this device; re-link."));
    };
    let data = match token_request(
        &state,
        TOKEN_URL,
        &[("grant_type", "refresh_token"), ("refresh_token", &refresh)],
    )
    .await
    {
        Ok(d) if d["access_token"].is_string() => d,
        Err(TokenFailure::Unavailable) => {
            return Err(ApiError::status(
                StatusCode::SERVICE_UNAVAILABLE,
                "Reddit is unavailable.",
            ));
        }
        _ => {
            if legacy.is_some() {
                forget_stored_tokens(&state, &user.uuid).await?;
            }
            return Ok(relink(&state, "Reddit refused the refresh token; re-link."));
        }
    };
    let access = data["access_token"].as_str().unwrap_or_default();
    let next_refresh = data["refresh_token"]
        .as_str()
        .filter(|r| !r.is_empty())
        .unwrap_or(&refresh);
    let mut response = reply(json!({ "redditAccess": access })).into_response();
    store_refresh(&state, &mut response, &user.uuid, reddit, next_refresh)?;
    if legacy.is_some() {
        forget_stored_tokens(&state, &user.uuid).await?;
    }
    Ok(response)
}

async fn reddit_logout(
    State(state): State<AppState>,
    MaybeUser(user): MaybeUser,
    headers: HeaderMap,
) -> ApiResult<Response> {
    let user = user.ok_or_else(not_logged_in)?;
    let key = reddit_key(&state);
    revoke(&state, refresh_from_cookie(&state, &headers, &user), "refresh_token").await;
    revoke(
        &state,
        open_legacy(key.as_ref(), user.str("redditRefresh")),
        "refresh_token",
    )
    .await;
    revoke(&state, user.str("redditAccess").map(str::to_owned), "access_token").await;
    sqlx::query("UPDATE users SET reddit = NULL, redditAccess = NULL, redditRefresh = NULL WHERE uuid = ?")
        .bind(&user.uuid)
        .execute(&state.pool)
        .await?;
    let mut response = livecounting_page(&state);
    clear_refresh_cookie(&state, &mut response);
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> Key {
        key_from_secret("test-secret").unwrap()
    }

    #[test]
    fn sealed_token_opens_only_for_the_same_account_and_reddit_name() {
        let k = key();
        let aad = cookie_aad("uuid-a", "alice");
        let sealed = seal(&k, "refresh-123", &aad).unwrap();
        assert_eq!(open(&k, &sealed, &aad).as_deref(), Some("refresh-123"));
        assert_eq!(open(&k, &sealed, &cookie_aad("uuid-b", "alice")), None);
        assert_eq!(open(&k, &sealed, &cookie_aad("uuid-a", "bob")), None);
        assert_eq!(open(&key_from_secret("other").unwrap(), &sealed, &aad), None);
    }

    #[test]
    fn cookie_never_accepts_an_unsealed_token() {
        assert_eq!(open(&key(), "refresh-123", &cookie_aad("u", "r")), None);
        assert_eq!(open(&key(), "", &cookie_aad("u", "r")), None);
    }

    #[test]
    fn legacy_database_tokens_still_open() {
        let k = key();
        let sealed = seal(&k, "old-refresh", LEGACY_AAD).unwrap();
        assert_eq!(open_legacy(Some(&k), Some(&sealed)).as_deref(), Some("old-refresh"));
        assert_eq!(open_legacy(Some(&k), Some("plain-old")).as_deref(), Some("plain-old"));
        assert_eq!(open_legacy(None, Some(&sealed)), None);
        assert_eq!(open_legacy(Some(&k), Some("")), None);
        assert_eq!(open_legacy(Some(&k), None), None);
    }

    #[test]
    fn sealed_token_is_a_valid_cookie_value() {
        let sealed = seal(&key(), "refresh-123", &cookie_aad("u", "r")).unwrap();
        assert!(
            sealed
                .bytes()
                .all(|b| b.is_ascii_graphic() && !matches!(b, b'"' | b',' | b';' | b'\\'))
        );
    }
}

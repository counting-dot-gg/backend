pub mod api;
pub mod auth;
pub mod bingo;
pub mod counter;
pub mod emote;
pub mod features;
pub mod feedback;
pub mod games;
pub mod ghost;
pub mod ghost_presets;
pub mod metrics;
pub mod personal_stats;
pub mod query_presets;
pub mod rank;
pub mod reddit;
pub mod regional;
pub mod server;
pub mod sitegoals;
pub mod speed_board;
pub mod speed_stats;
pub mod stats_query;
pub mod thread;
pub mod user;

use crate::error::ApiError;
use crate::state::AppState;
use crate::throttle::{Limit, Rule};
use crate::{cors, http, session, throttle};
use axum::Router;
use axum::extract::{Request, State};
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use std::time::{Duration, Instant};
use tower_http::services::ServeDir;
use tower_http::set_header::SetResponseHeaderLayer;

pub fn throttle_rule(key: &str) -> Rule {
    const GENEROUS: Limit = Limit {
        limit: 300,
        ttl: Duration::from_secs(60),
    };
    const TEXT_SEARCH: Limit = Limit {
        limit: 120,
        ttl: Duration::from_secs(60),
    };
    if key.starts_with("POST ") && key.ends_with("/thread/searchPosts") {
        return Rule::Custom(TEXT_SEARCH);
    }
    const STATS_QUERY: Limit = Limit {
        limit: 80,
        ttl: Duration::from_secs(60),
    };
    if key.starts_with("POST ") && key.ends_with("/stats/query") {
        return Rule::Custom(STATS_QUERY);
    }
    const PERSONAL_STATS: Limit = Limit {
        limit: 40,
        ttl: Duration::from_secs(60),
    };
    if key.starts_with("POST ") && key.ends_with("/stats/personal") {
        return Rule::Custom(PERSONAL_STATS);
    }
    if key.starts_with("POST ") && (key.ends_with("/stats/speed") || key.ends_with("/stats/personal/detail")) {
        return Rule::Custom(GENEROUS);
    }
    match key.strip_prefix("GET ") {
        Some(p) if p.ends_with("/thread/{name}") || p.ends_with("/thread/recentOnLoadFull/{thread_name}") => {
            Rule::Custom(GENEROUS)
        }
        _ => Rule::Default,
    }
}

fn api() -> Router<AppState> {
    Router::new()
        .merge(features::routes())
        .merge(regional::routes())
        .merge(sitegoals::routes())
        .merge(server::routes())
        .merge(emote::routes())
        .merge(crate::macros::routes())
        .merge(user::routes())
        .merge(feedback::routes())
        .merge(api::routes())
        .merge(auth::routes())
        .merge(reddit::routes())
        .merge(metrics::routes())
        .merge(bingo::routes())
        .merge(games::routes())
        .merge(rank::routes())
        .merge(counter::routes())
        .merge(thread::routes())
        .merge(stats_query::routes())
        .merge(speed_board::routes())
        .merge(query_presets::routes())
        .merge(personal_stats::routes())
        .merge(speed_stats::routes())
        .merge(ghost::routes())
        .merge(ghost_presets::routes())
}

async fn not_found(req: Request) -> Response {
    ApiError::route_not_found(req.method().as_str(), req.uri().path()).into_response()
}

async fn timeout(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let limit = state.cfg.request_timeout;
    let what = format!("{} {}", req.method(), req.uri());
    let _ticket = state.in_flight.enter(what.clone());
    let start = Instant::now();
    match tokio::time::timeout(limit, next.run(req)).await {
        Ok(r) => r,
        Err(_) => {
            tracing::warn!("HTTP timeout {what} after {}ms", start.elapsed().as_millis());
            ApiError::timeout(limit.as_millis()).into_response()
        }
    }
}

pub fn build(state: AppState) -> Router {
    let uploads = Router::new()
        .nest_service("/uploads", ServeDir::new(&state.cfg.uploads_dir))
        .layer(SetResponseHeaderLayer::if_not_present(
            axum::http::header::CACHE_CONTROL,
            axum::http::HeaderValue::from_static("public, max-age=604800"),
        ));
    Router::new()
        .nest("/api", api())
        .route_layer(from_fn_with_state(state.clone(), throttle::layer))
        .route_layer(from_fn(http::post_created))
        .merge(uploads)
        .fallback(not_found)
        .method_not_allowed_fallback(not_found)
        .layer(from_fn_with_state(state.clone(), session::layer))
        .layer(from_fn_with_state(state.clone(), timeout))
        .layer(from_fn_with_state(state.clone(), cors::layer))
        .with_state(state)
}

pub fn start_background(state: &AppState) {
    crate::pool_guard::start(state);
    crate::daily_report::start(state);
    ghost::start_typical_refresh(state);
    let s = state.clone();
    tokio::spawn(async move {
        match auth::counter_role_total(&s).await {
            Ok(n) => s
                .caches
                .counter_role_total
                .store(n, std::sync::atomic::Ordering::Relaxed),
            Err(e) => tracing::warn!("counter role total failed: {e:?}"),
        }
        if let Err(e) = api::startup_tasks(&s).await {
            tracing::error!("startup tasks failed: {e:?}");
        }
        if let Err(e) = sitegoals::create_goals_in_code(&s).await {
            tracing::error!("site goals seed failed: {e:?}");
        }
        let mut tick = tokio::time::interval(Duration::from_secs(15 * 60));
        loop {
            tick.tick().await;
            match user::compute_pref_stats(&s).await {
                Ok(v) => *s.caches.pref_stats.lock().unwrap() = Some(v),
                Err(e) => tracing::warn!("Failed to refresh prefStats cache: {e:?}"),
            }
        }
    });
    let s = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(60));
        loop {
            tick.tick().await;
            s.throttle.sweep();
        }
    });
}

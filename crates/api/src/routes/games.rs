use crate::error::{ApiError, ApiResult};
use crate::http::{Reply, reply};
use crate::state::AppState;
use axum::Router;
use axum::extract::{Path, State};
use axum::routing::get;
use cgg_core::games::LRWOED_TABLE_SQL;
use serde_json::json;
use std::collections::BTreeMap;
use tokio::sync::OnceCell;

static LRWOED_TABLE: OnceCell<()> = OnceCell::const_new();

pub fn routes() -> Router<AppState> {
    Router::new().route("/games/stats/{uuid}", get(stats))
}

fn is_uuid(s: &str) -> bool {
    s.len() == 36 && s.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
}

#[derive(Default)]
struct SizeStats {
    played: i64,
    won: i64,
    best: i64,
}

async fn stats(State(state): State<AppState>, Path(uuid): Path<String>) -> ApiResult<Reply> {
    if !is_uuid(&uuid) {
        return Err(ApiError::bad_request("Invalid counter uuid."));
    }
    LRWOED_TABLE
        .get_or_try_init(|| async { sqlx::query(LRWOED_TABLE_SQL).execute(&state.pool).await.map(|_| ()) })
        .await?;

    let words: Vec<(i8, i32, i32)> =
        sqlx::query_as("SELECT won, guesses, maxGuesses FROM lrwoed_result WHERE counterUuid = ?")
            .bind(&uuid)
            .fetch_all(&state.pool)
            .await?;
    let mut guesses: BTreeMap<i32, i64> = BTreeMap::new();
    let mut max_guesses = 0;
    for (won, n, max) in &words {
        max_guesses = max_guesses.max(*max);
        if *won != 0 {
            *guesses.entry(*n).or_default() += 1;
        }
    }
    let lrwoed_won: i64 = guesses.values().sum();

    let shuffles: Vec<(i32, String, i32, i8)> = sqlx::query_as(
        "SELECT size, gameStatus, score, day IS NOT NULL FROM numbershuffle \
         WHERE user_uuid = ? AND gameStatus IN ('won', 'lost')",
    )
    .bind(&uuid)
    .fetch_all(&state.pool)
    .await?;
    let mut sizes: BTreeMap<i32, SizeStats> = BTreeMap::new();
    for (size, status, score, _) in &shuffles {
        let s = sizes.entry(*size).or_default();
        s.played += 1;
        s.won += i64::from(status == "won");
        s.best = s.best.max(i64::from(*score));
    }

    Ok(reply(json!({
        "lrwoed": {
            "played": words.len(),
            "won": lrwoed_won,
            "maxGuesses": max_guesses,
            "guesses": guesses.iter().map(|(n, c)| json!([n, c])).collect::<Vec<_>>(),
        },
        "shuffle": {
            "played": shuffles.len(),
            "won": sizes.values().map(|s| s.won).sum::<i64>(),
            "daily": shuffles.iter().filter(|g| g.3 != 0).count(),
            "sizes": sizes
                .iter()
                .map(|(size, s)| json!({ "size": size, "played": s.played, "won": s.won, "best": s.best }))
                .collect::<Vec<_>>(),
        },
    })))
}

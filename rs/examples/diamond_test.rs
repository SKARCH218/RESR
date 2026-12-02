//! Standard RESR test scenario: right-click a diamond block -> latency message + 1 emerald.
//!
//!     cargo run --release --example diamond_test

use resr_script::{Event, ResrApp, Result};

#[tokio::main]
async fn main() -> Result {
    let server_id = std::env::var("RESR_SERVER_ID").unwrap_or_else(|_| "lobby".into());
    let redis_uri = std::env::var("RESR_REDIS_URI").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());

    let mut app = ResrApp::new(server_id, redis_uri);

    app.on_interact("DIAMOND_BLOCK", "RIGHT_CLICK_BLOCK", |event: Event| async move {
        let latency_ms = event.latency_ms(); // now (epoch ms) - event.ts
        event
            .player
            .send_message(&format!(
                "<aqua>[Rust]</aqua> 클릭 감지! 왕복 전 지연: <yellow>{latency_ms:.2}ms"
            ))
            .await?;
        event.player.give_item("EMERALD", 1).await
    });

    tokio::select! {
        result = app.run() => result,
        _ = tokio::signal::ctrl_c() => Ok(()),
    }
}

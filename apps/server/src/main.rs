//! nats-studio-server — NATS Studio as a local web app, for local development.
//!
//! Serves the built frontend plus the desktop command surface over one WebSocket
//! (`/api/ws`). Single user, no login: keep it bound to localhost.
//!
//! Env: `NS_BIND` (default `127.0.0.1:8080`), `NS_DATA_DIR` (`data`),
//! `NS_STATIC_DIR` (`apps/desktop/dist`), `NS_ALLOWED_HOSTS`
//! (`localhost,127.0.0.1,[::1]`: host names the browser may use to reach it).
#![forbid(unsafe_code)]

mod dispatch;
mod secrets;
// The desktop composition root, shared verbatim so the two shells can't drift.
#[path = "../../desktop/src-tauri/src/state.rs"]
mod state;
mod ws;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use axum::routing::get;
use axum::Router;
use tower_http::services::ServeDir;

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_owned())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // reqwest/rustls need a process-wide crypto provider (ADR-0004: ring).
    let _ = rustls::crypto::ring::default_provider().install_default();
    let log_store = ns_telemetry::init_telemetry(10_000)?;

    let data_dir = PathBuf::from(env_or("NS_DATA_DIR", "data"));
    let static_dir = env_or("NS_STATIC_DIR", "apps/desktop/dist");
    let bind: SocketAddr = env_or("NS_BIND", "127.0.0.1:8080")
        .parse()
        .context("parse NS_BIND")?;
    let allowed_hosts = env_or("NS_ALLOWED_HOSTS", "localhost,127.0.0.1,[::1]")
        .split(',')
        .map(|h| h.trim().to_owned())
        .collect();

    let secrets = Arc::new(secrets::FileSecretStore::new(data_dir.join("secrets.json")));
    let state = Arc::new(state::build_state(&data_dir, secrets, log_store).await?);

    let app = Router::new()
        .route("/api/ws", get(ws::upgrade))
        .fallback_service(ServeDir::new(static_dir))
        .with_state(ws::Shared {
            state,
            allowed_hosts: Arc::new(allowed_hosts),
        });

    let listener = tokio::net::TcpListener::bind(bind)
        .await
        .with_context(|| format!("bind {bind}"))?;
    tracing::info!(%bind, "NATS Studio web server listening");
    axum::serve(listener, app).await?;
    Ok(())
}

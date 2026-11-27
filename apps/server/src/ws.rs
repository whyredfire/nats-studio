//! The WebSocket transport: one socket per browser tab carries command calls
//! (`{id, cmd, args}` -> `{id, ok}` | `{id, err}`), streaming channel frames
//! (`{channel, data}`, the web stand-in for Tauri Channels) and bridged bus
//! events (`{event}`).

use std::sync::{Arc, Mutex};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;

use crate::state::AppState;

const MAX_MESSAGE: usize = 512 * 1024 * 1024;

#[derive(Clone)]
pub struct Shared {
    pub state: Arc<AppState>,
    pub allowed_hosts: Arc<Vec<String>>,
}

/// One connected tab: its outbound frame queue and the subscriptions it opened.
pub struct Conn {
    // Unbounded like a Tauri Channel: a slow tab buffers rather than dropping messages.
    out: mpsc::UnboundedSender<String>,
    pub subs: Mutex<Vec<String>>,
}

impl Conn {
    pub fn new(out: mpsc::UnboundedSender<String>) -> Self {
        Self {
            out,
            subs: Mutex::new(Vec::new()),
        }
    }

    /// Queue a frame; `false` once the tab has gone away.
    fn send(&self, frame: &Value) -> bool {
        self.out.send(frame.to_string()).is_ok()
    }

    /// Deliver `data` to the client-side channel `id`; `false` once the tab has gone.
    pub fn channel(&self, id: u64, data: &impl Serialize) -> bool {
        self.send(&json!({ "channel": id, "data": data }))
    }
}

#[derive(Deserialize)]
struct Rpc {
    id: u64,
    cmd: String,
    #[serde(default)]
    args: Value,
}

pub async fn upgrade(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    State(shared): State<Shared>,
) -> Response {
    if !origin_allowed(&headers, &shared.allowed_hosts) {
        return (StatusCode::FORBIDDEN, "origin not allowed").into_response();
    }
    // Tauri IPC has no size cap and the inline (base64) object upload has none either;
    // axum's 16 MiB frame default would drop the socket on a ~12 MB upload.
    ws.max_message_size(MAX_MESSAGE)
        .max_frame_size(MAX_MESSAGE)
        .on_upgrade(move |socket| serve(socket, shared))
}

/// WebSockets ignore the same-origin policy, so without this any page open in the
/// browser (or a DNS-rebinding domain) could drive the server.
fn origin_allowed(headers: &HeaderMap, allowed_hosts: &[String]) -> bool {
    let get = |name| headers.get(name).and_then(|v| v.to_str().ok());
    let (Some(host), Some(origin)) = (get(header::HOST), get(header::ORIGIN)) else {
        return false;
    };
    let origin_authority = origin.split_once("://").map_or("", |(_, rest)| rest);
    origin_authority == host && allowed_hosts.iter().any(|h| h == hostname(host))
}

/// `localhost:8080` -> `localhost`, `[::1]:8080` -> `[::1]`.
fn hostname(authority: &str) -> &str {
    if authority.starts_with('[') {
        authority.split_inclusive(']').next().unwrap_or(authority)
    } else {
        authority.split(':').next().unwrap_or(authority)
    }
}

async fn serve(socket: WebSocket, shared: Shared) {
    let (mut sink, mut stream) = socket.split();
    let (out, mut out_rx) = mpsc::unbounded_channel::<String>();
    let conn = Arc::new(Conn::new(out));
    let mut events = shared.state.events.subscribe();

    loop {
        tokio::select! {
            frame = out_rx.recv() => {
                let Some(frame) = frame else { break };
                if sink.send(Message::Text(frame.into())).await.is_err() {
                    break;
                }
            }
            event = events.recv() => match event {
                Ok(event) => {
                    conn.send(&json!({ "event": ns_ipc::to_app_event(&event) }));
                }
                Err(RecvError::Lagged(n)) => tracing::warn!(dropped = n, "web event bridge lagged"),
                Err(RecvError::Closed) => break,
            },
            msg = stream.next() => match msg {
                Some(Ok(Message::Text(text))) => match serde_json::from_str::<Rpc>(&text) {
                    Ok(rpc) => {
                        let (state, conn) = (Arc::clone(&shared.state), Arc::clone(&conn));
                        // Concurrent like Tauri commands: a slow request must not block the rest.
                        tokio::spawn(async move {
                            let frame = match crate::dispatch::dispatch(&state, &conn, &rpc.cmd, rpc.args).await {
                                Ok(ok) => json!({ "id": rpc.id, "ok": ok }),
                                Err(err) => json!({ "id": rpc.id, "err": err }),
                            };
                            conn.send(&frame);
                        });
                    }
                    Err(err) => tracing::warn!(error = %err, "malformed frame from web client"),
                },
                Some(Ok(_)) => {} // ping/pong/binary/close: close is followed by None
                Some(Err(_)) | None => break,
            },
        }
    }

    // The tab closed or reloaded: stop its live subscriptions, as the desktop
    // shell does when the WebView's Channel goes away.
    let subs = std::mem::take(&mut *conn.subs.lock().expect("subscription list poisoned"));
    for id in subs {
        shared.state.subscriptions.cancel(&id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(host: &str, origin: Option<&str>) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(header::HOST, host.parse().unwrap());
        if let Some(origin) = origin {
            h.insert(header::ORIGIN, origin.parse().unwrap());
        }
        h
    }

    #[test]
    fn origin_check() {
        let allowed = vec!["localhost".to_owned(), "[::1]".to_owned()];
        assert!(origin_allowed(
            &headers("localhost:8080", Some("http://localhost:8080")),
            &allowed
        ));
        assert!(origin_allowed(
            &headers("[::1]:8080", Some("http://[::1]:8080")),
            &allowed
        ));
        // another site open in the browser
        assert!(!origin_allowed(
            &headers("localhost:8080", Some("https://evil.example")),
            &allowed
        ));
        // DNS rebinding: origin matches host, but the host name isn't ours
        assert!(!origin_allowed(
            &headers("evil.example:8080", Some("http://evil.example:8080")),
            &allowed
        ));
        assert!(!origin_allowed(&headers("localhost:8080", None), &allowed));
    }
}

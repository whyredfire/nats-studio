//! The web twin of `apps/desktop/src-tauri/src/commands.rs`: the same commands,
//! same argument shapes (`{ req }`, plus `limit` / channel ids) and same `IpcError`s,
//! routed by name. A test pins it to the desktop's registered command list.

use std::sync::Arc;

use ns_core::{SavedRequestId, SavedRequestRepo, SettingsRepo, SubscriptionId};
use ns_ipc::map_ipc;
use ns_types::{
    AppInfo, ConnectRequest, ConnectionRef, CreateSavedRequestRequest, DeleteProfileRequest,
    DeleteSavedRequestRequest, ErrorCode, HealthStatus, IpcError, ListConnectionsResponse,
    ListProfilesResponse, ListSavedRequestsResponse, MonitorRequest, ObjectProgress,
    SavedRequestDto, SubStreamEvent, SubscribeRequest, SubscriptionHandle, UnsubscribeRequest,
    UpdateSavedRequestRequest, UpdateSettingsRequest,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;

use crate::state::AppState;
use crate::ws::Conn;

fn bad_args(err: impl std::fmt::Display) -> IpcError {
    IpcError::new(
        ErrorCode::InvalidArgument,
        format!("invalid arguments: {err}"),
        false,
    )
}

fn arg<T: DeserializeOwned>(args: &mut Value, key: &str) -> Result<T, IpcError> {
    let value = args.get_mut(key).map(Value::take).unwrap_or(Value::Null);
    serde_json::from_value(value).map_err(bad_args)
}

fn channel(args: &Value, key: &str) -> Result<u64, IpcError> {
    args.get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| bad_args(format!("missing channel `{key}`")))
}

fn reply<T: Serialize>(result: Result<T, IpcError>) -> Result<Value, IpcError> {
    result.and_then(|v| {
        serde_json::to_value(v)
            .map_err(|e| IpcError::new(ErrorCode::Serialization, e.to_string(), false))
    })
}

macro_rules! svc {
    ($call:expr) => {
        reply(map_ipc($call.await))
    };
}

fn progress(conn: Arc<Conn>, ch: u64) -> impl Fn(u64, u64) + Send + Sync {
    move |bytes, total| {
        conn.channel(
            ch,
            &ObjectProgress {
                bytes,
                total,
                done: bytes >= total,
            },
        );
    }
}

#[allow(clippy::too_many_lines)] // one flat arm per command, mirroring commands.rs
pub async fn dispatch(
    s: &AppState,
    conn: &Arc<Conn>,
    cmd: &str,
    mut args: Value,
) -> Result<Value, IpcError> {
    let a = &mut args;
    match cmd {
        "app_info" => reply(Ok(AppInfo {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            app_schema_version: ns_types::APP_SCHEMA_VERSION,
            plugin_api_version: "0.1.0".to_owned(),
            storage_schema_version: 1,
            os: std::env::consts::OS.to_owned(),
            arch: std::env::consts::ARCH.to_owned(),
            build_channel: "web".to_owned(),
        })),
        "app_health" => {
            let uptime_ms = u64::try_from(s.started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
            let active =
                u32::try_from(s.connections.list_connections().await.len()).unwrap_or(u32::MAX);
            reply(Ok(HealthStatus {
                healthy: true,
                uptime_ms,
                active_connections: active,
            }))
        }
        "settings_get" => {
            let stored = map_ipc(s.settings_repo.load().await)?;
            reply(Ok(stored.unwrap_or_else(ns_core::default_settings)))
        }
        "settings_update" => {
            svc!(s
                .settings_repo
                .save(&arg::<UpdateSettingsRequest>(a, "req")?.settings))
        }
        "log_query" => reply(Ok(s.log_store.query(arg(a, "limit")?, None))),
        "connection_list_profiles" => {
            let profiles = map_ipc(s.connections.list_profiles().await)?;
            reply(Ok(ListProfilesResponse { profiles }))
        }
        "connection_create_profile" => {
            svc!(s
                .connections
                .create_profile(arg::<ns_types::CreateProfileRequest>(a, "req")?.profile))
        }
        "connection_update_profile" => {
            svc!(s
                .connections
                .update_profile(arg::<ns_types::UpdateProfileRequest>(a, "req")?.profile))
        }
        "connection_delete_profile" => {
            svc!(s
                .connections
                .delete_profile(&arg::<DeleteProfileRequest>(a, "req")?.id))
        }
        "connection_connect" => {
            svc!(s
                .connections
                .connect(&arg::<ConnectRequest>(a, "req")?.profile_id))
        }
        "connection_disconnect" => {
            svc!(s
                .connections
                .disconnect(&arg::<ConnectionRef>(a, "req")?.connection_id))
        }
        "connection_list" => reply(Ok(ListConnectionsResponse {
            connections: s.connections.list_connections().await,
        })),
        "connection_get_status" => {
            let req: ConnectionRef = arg(a, "req")?;
            reply(Ok(s.connections.get_status(&req.connection_id).await))
        }
        "connection_ping" => svc!(s
            .connections
            .ping(&arg::<ConnectionRef>(a, "req")?.connection_id)),
        "pubsub_publish" => svc!(s.pubsub.publish(arg(a, "req")?)),
        "pubsub_request" => svc!(s.pubsub.request(arg(a, "req")?)),
        "pubsub_subscribe" => {
            let req: SubscribeRequest = arg(a, "req")?;
            let ch = channel(a, "onEvent")?;
            let mut subscription = map_ipc(s.pubsub.open_subscription(&req).await)?;
            let subscription_id = SubscriptionId::new().to_string();
            let cancel = s.subscriptions.register(&subscription_id);
            conn.subs
                .lock()
                .expect("subscription list poisoned")
                .push(subscription_id.clone());
            let pubsub = Arc::clone(&s.pubsub);
            let registry = Arc::clone(&s.subscriptions);
            let conn = Arc::clone(conn);
            let task_id = subscription_id.clone();

            tokio::spawn(async move {
                let mut seq: u64 = 0;
                loop {
                    tokio::select! {
                        () = cancel.cancelled() => {
                            let _ = subscription.unsubscribe().await;
                            break;
                        }
                        message = subscription.next() => match message {
                            Some(msg) => {
                                seq += 1;
                                if !conn.channel(ch, &SubStreamEvent::Message(pubsub.view(seq, &msg))) {
                                    break; // the tab went away
                                }
                            }
                            None => {
                                conn.channel(ch, &SubStreamEvent::Ended);
                                break;
                            }
                        }
                    }
                }
                registry.remove(&task_id);
            });
            reply(Ok(SubscriptionHandle { subscription_id }))
        }
        "pubsub_unsubscribe" => {
            s.subscriptions
                .cancel(&arg::<UnsubscribeRequest>(a, "req")?.subscription_id);
            reply(Ok(()))
        }
        "js_list_streams" => svc!(s.jetstream.list_streams(arg(a, "req")?)),
        "js_get_stream" => svc!(s.jetstream.get_stream(arg(a, "req")?)),
        "js_create_stream" => svc!(s.jetstream.create_stream(arg(a, "req")?)),
        "js_delete_stream" => svc!(s.jetstream.delete_stream(arg(a, "req")?)),
        "js_purge_stream" => svc!(s.jetstream.purge_stream(arg(a, "req")?)),
        "js_list_consumers" => svc!(s.jetstream.list_consumers(arg(a, "req")?)),
        "js_create_consumer" => svc!(s.jetstream.create_consumer(arg(a, "req")?)),
        "js_delete_consumer" => svc!(s.jetstream.delete_consumer(arg(a, "req")?)),
        "js_fetch_messages" => svc!(s.jetstream.fetch_messages(arg(a, "req")?)),
        "js_get_messages" => svc!(s.jetstream.get_messages(arg(a, "req")?)),
        "js_delete_message" => svc!(s.jetstream.delete_message(arg(a, "req")?)),
        "js_list_buckets" => svc!(s.jetstream.list_buckets(arg(a, "req")?)),
        "js_kv_keys" => svc!(s.jetstream.kv_keys(arg(a, "req")?)),
        "js_kv_get" => svc!(s.jetstream.kv_get(arg(a, "req")?)),
        "js_kv_put" => svc!(s.jetstream.kv_put(arg(a, "req")?)),
        "js_kv_delete" => svc!(s.jetstream.kv_delete(arg(a, "req")?)),
        "js_kv_create_bucket" => svc!(s.jetstream.kv_create_bucket(arg(a, "req")?)),
        "js_list_object_buckets" => svc!(s.jetstream.list_object_buckets(arg(a, "req")?)),
        "js_list_objects" => svc!(s.jetstream.list_objects(arg(a, "req")?)),
        "js_get_object" => svc!(s.jetstream.get_object(arg(a, "req")?)),
        "js_delete_object" => svc!(s.jetstream.delete_object(arg(a, "req")?)),
        "js_object_create_bucket" => svc!(s.jetstream.object_create_bucket(arg(a, "req")?)),
        "js_object_put" => svc!(s.jetstream.object_put(arg(a, "req")?)),
        // Paths here are on the server's filesystem (inside the container).
        "js_object_put_file" => {
            let req = arg(a, "req")?;
            let cb = progress(Arc::clone(conn), channel(a, "onProgress")?);
            svc!(s.jetstream.object_put_file(req, &cb))
        }
        "js_object_get_file" => {
            let req = arg(a, "req")?;
            let cb = progress(Arc::clone(conn), channel(a, "onProgress")?);
            svc!(s.jetstream.object_get_file(req, &cb))
        }
        "monitor_varz" => svc!(s.monitor.varz(&arg::<MonitorRequest>(a, "req")?.base_url)),
        "monitor_connz" => svc!(s.monitor.connz(&arg::<MonitorRequest>(a, "req")?.base_url)),
        "saved_requests_list" => {
            let requests = map_ipc(s.saved_requests.list().await)?;
            reply(Ok(ListSavedRequestsResponse { requests }))
        }
        "saved_requests_create" => {
            let input = arg::<CreateSavedRequestRequest>(a, "req")?.saved_request;
            let request = SavedRequestDto {
                id: SavedRequestId::new().to_string(),
                name: input.name,
                subject: input.subject,
                mode: input.mode,
                payload: input.payload,
                encoding: input.encoding,
                headers: input.headers,
                timeout_ms: input.timeout_ms,
            };
            map_ipc(s.saved_requests.upsert(&request).await)?;
            reply(Ok(request))
        }
        "saved_requests_update" => {
            let request = arg::<UpdateSavedRequestRequest>(a, "req")?.saved_request;
            map_ipc(s.saved_requests.upsert(&request).await)?;
            reply(Ok(request))
        }
        "saved_requests_delete" => {
            svc!(s
                .saved_requests
                .delete(&arg::<DeleteSavedRequestRequest>(a, "req")?.id))
        }

        _ => Err(IpcError::new(
            ErrorCode::NotFound,
            format!("unknown command `{cmd}`"),
            false,
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::sync::mpsc;

    /// Every command the desktop shell registers must have an arm here.
    #[tokio::test]
    async fn dispatches_every_desktop_command() {
        let main_rs = include_str!("../../desktop/src-tauri/src/main.rs");
        let commands: Vec<&str> = main_rs
            .lines()
            .filter_map(|l| l.trim().strip_prefix("commands::"))
            .map(|l| l.trim_end_matches(','))
            .collect();
        assert!(
            commands.len() > 40,
            "parsed only {} commands",
            commands.len()
        );

        let dir = std::env::temp_dir().join(format!("ns-server-test-{}", SubscriptionId::new()));
        let secrets = Arc::new(crate::secrets::FileSecretStore::new(
            dir.join("secrets.json"),
        ));
        let state = crate::state::build_state(&dir, secrets, ns_telemetry::LogStore::new(16))
            .await
            .expect("build state");
        let (out, _rx) = mpsc::unbounded_channel();
        let conn = Arc::new(Conn::new(out));

        for cmd in commands {
            // Empty args: most fail on validation, which is fine; "unknown" is not.
            if let Err(err) = dispatch(&state, &conn, cmd, json!({})).await {
                assert!(
                    !err.message.starts_with("unknown command"),
                    "`{cmd}` has no dispatch arm"
                );
            }
        }
        assert!(dispatch(&state, &conn, "nope", json!({})).await.is_err());
        let _ = std::fs::remove_dir_all(dir);
    }
}

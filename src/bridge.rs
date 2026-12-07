//! MCP 2025-11-25 Stdio 服务端与 Kotone Bridge 双向 JSON-RPC 2.0 客户端。

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use serde_json::{json, Map, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};

use crate::manifest;
use crate::obs_ws::{BridgeSink, ObsClient};
use crate::tools;

pub const NAME: &str = "kotone-plugin-obs";
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const PROTOCOL_VERSION: &str = "2025-11-25";
const UI_EXTENSION: &str = "io.modelcontextprotocol/ui";
const BRIDGE_TIMEOUT: Duration = Duration::from_secs(10);

const INSTRUCTIONS: &str = "控制本机 OBS Studio（obs-websocket v5）：查看连接与录制状态（obs.status）、列出场景（obs.scenes）、切换场景（obs.switch_scene）、控制录屏（obs.record）、控制直播推流（obs.stream）、控制回放缓存（obs.replay_buffer）以及保存高光回放（obs.save_replay）。开始推流前请先向玩家确认。";

/// 原创矢量图标（摄影机与高光星标）。
const ICON_SVG: &str = r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64"><rect width="64" height="64" rx="14" fill="#1e2433"/><circle cx="32" cy="32" r="19" fill="#2d374e" stroke="#6f9cff" stroke-width="3"/><circle cx="32" cy="32" r="9" fill="#6f9cff"/><circle cx="46" cy="18" r="4.5" fill="#ff6b6b"/></svg>"##;

fn icon_data_uri() -> String {
    format!(
        "data:image/svg+xml;base64,{}",
        STANDARD.encode(ICON_SVG.as_bytes())
    )
}

#[derive(Debug, Clone)]
pub struct BridgeError {
    pub code: i64,
    pub message: String,
}

type PendingMap = Mutex<HashMap<String, oneshot::Sender<Result<Value, BridgeError>>>>;

/// 双向 JSON-RPC 出站通道：负责发给宿主请求与响应。
#[derive(Clone)]
pub struct BridgeClient {
    out_tx: mpsc::UnboundedSender<Value>,
    pending: Arc<PendingMap>,
    next_id: Arc<AtomicU64>,
    kotone_enabled: Arc<AtomicBool>,
}

impl BridgeClient {
    fn new(out_tx: mpsc::UnboundedSender<Value>) -> Self {
        Self {
            out_tx,
            pending: Arc::new(Mutex::new(HashMap::new())),
            next_id: Arc::new(AtomicU64::new(1)),
            kotone_enabled: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn enable_kotone(&self) {
        self.kotone_enabled.store(true, Ordering::SeqCst);
    }

    pub fn is_kotone(&self) -> bool {
        self.kotone_enabled.load(Ordering::SeqCst)
    }

    fn send_raw(&self, msg: Value) {
        let _ = self.out_tx.send(msg);
    }

    fn respond(&self, id: Value, result: Value) {
        self.send_raw(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": result,
        }));
    }

    fn respond_error(&self, id: Value, code: i64, message: impl Into<String>) {
        self.send_raw(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": code,
                "message": message.into(),
            }
        }));
    }

    fn handle_response(&self, id: &Value, msg: &Value) {
        let key = id_key(id);
        let tx = self
            .pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&key);
        let Some(tx) = tx else {
            return;
        };
        if let Some(err) = msg.get("error") {
            let code = err.get("code").and_then(Value::as_i64).unwrap_or(-32603);
            let message = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("bridge error")
                .to_string();
            let _ = tx.send(Err(BridgeError { code, message }));
        } else {
            let result = msg.get("result").cloned().unwrap_or(Value::Null);
            let _ = tx.send(Ok(result));
        }
    }

    /// 向 Kotone 宿主发送 JSON-RPC 请求（例如 `kotone/settings.get`）。
    pub async fn request(&self, method: &str, params: Value) -> Result<Value, BridgeError> {
        if !self.is_kotone() {
            return Err(BridgeError {
                code: -32056,
                message: "not connected to Kotone bridge".to_string(),
            });
        }
        let id_str = format!("obs-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        let key = id_key(&Value::String(id_str.clone()));
        let (tx, rx) = oneshot::channel();
        {
            self.pending
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(key.clone(), tx);
        }
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id_str,
            "method": method,
            "params": params,
        });
        if self.out_tx.send(payload).is_err() {
            self.pending
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&key);
            return Err(BridgeError {
                code: -32060,
                message: "stdout closed".to_string(),
            });
        }
        match tokio::time::timeout(BRIDGE_TIMEOUT, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(BridgeError {
                code: -32060,
                message: "bridge response dropped".to_string(),
            }),
            Err(_) => {
                self.pending
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&key);
                Err(BridgeError {
                    code: -32058,
                    message: format!("bridge request {method} timed out"),
                })
            }
        }
    }

    pub async fn settings_get(&self) -> Result<Map<String, Value>, BridgeError> {
        let res = self.request("kotone/settings.get", json!({})).await?;
        Ok(res
            .get("values")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default())
    }

    pub async fn secret_get(&self, name: &str) -> Result<Option<String>, BridgeError> {
        let res = self
            .request("kotone/secret.get", json!({ "name": name }))
            .await?;
        Ok(res.get("value").and_then(Value::as_str).map(str::to_string))
    }
}

impl BridgeSink for BridgeClient {
    fn patch_state(&self, patch: Value) {
        if !self.is_kotone() {
            return;
        }
        let client = self.clone();
        tokio::spawn(async move {
            let _ = client
                .request("kotone/state.patch", json!({ "patch": patch }))
                .await;
        });
    }

    fn emit_event(&self, event: &str, data: Value) {
        if !self.is_kotone() {
            return;
        }
        let client = self.clone();
        let event_name = event.to_string();
        tokio::spawn(async move {
            let _ = client
                .request(
                    "kotone/event.emit",
                    json!({ "event": event_name, "data": data }),
                )
                .await;
        });
    }
}

fn id_key(id: &Value) -> String {
    match id {
        Value::String(s) => format!("s:{s}"),
        Value::Number(n) => format!("n:{n}"),
        other => other.to_string(),
    }
}

/// 通过标准输入输出启动 MCP 服务器。
pub async fn serve_stdio(obs: ObsClient) -> Result<(), String> {
    serve_streams(tokio::io::stdin(), tokio::io::stdout(), obs).await
}

/// 在任意异步字节流上运行 MCP 2025-11-25 服务端 + Kotone Bridge（方便测试与 stdio 复用）。
pub async fn serve_streams<R, W>(reader: R, mut writer: W, obs: ObsClient) -> Result<(), String>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Value>();
    let bridge = Arc::new(BridgeClient::new(out_tx));
    obs.set_sink(bridge.clone());

    let writer_task = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            let Ok(mut line) = serde_json::to_string(&msg) else {
                continue;
            };
            line.push('\n');
            if writer.write_all(line.as_bytes()).await.is_err() {
                break;
            }
            if writer.flush().await.is_err() {
                break;
            }
        }
    });

    let mut lines = BufReader::new(reader).lines();
    let worker_started = Arc::new(AtomicBool::new(false));
    let log_level = Arc::new(Mutex::new("warning".to_string()));
    let mut worker_handle: Option<tokio::task::JoinHandle<()>> = None;

    while let Ok(Some(line)) = lines.next_line().await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };

        let method = msg.get("method").and_then(Value::as_str);
        let id = msg.get("id").cloned();

        match (method, id) {
            // 宿主回复我们发出的 kotone/* 请求
            (None, Some(resp_id)) => {
                bridge.handle_response(&resp_id, &msg);
            }
            // 宿主发来的通知
            (Some(method), None) => {
                handle_notification(
                    method,
                    msg.get("params").cloned().unwrap_or(Value::Null),
                    &bridge,
                    &obs,
                    &worker_started,
                    &mut worker_handle,
                );
            }
            // 宿主发来的请求
            (Some(method), Some(req_id)) => {
                let params = msg.get("params").cloned().unwrap_or(Value::Null);
                let bridge_c = bridge.clone();
                let obs_c = obs.clone();
                let log_level_c = log_level.clone();
                let method_s = method.to_string();
                tokio::spawn(async move {
                    handle_request(&method_s, req_id, params, &bridge_c, &obs_c, &log_level_c)
                        .await;
                });
            }
            (None, None) => {}
        }
    }

    obs.shutdown();
    if let Some(handle) = worker_handle {
        handle.abort();
    }
    drop(bridge);
    let _ = writer_task.await;
    Ok(())
}

fn handle_notification(
    method: &str,
    _params: Value,
    bridge: &Arc<BridgeClient>,
    obs: &ObsClient,
    worker_started: &Arc<AtomicBool>,
    worker_handle: &mut Option<tokio::task::JoinHandle<()>>,
) {
    match method {
        "notifications/initialized" => {
            if !worker_started.swap(true, Ordering::SeqCst) {
                let bridge_c = bridge.clone();
                let obs_c = obs.clone();
                let handle = tokio::spawn(async move {
                    if bridge_c.is_kotone() {
                        sync_kotone_settings(&bridge_c, &obs_c).await;
                        obs_c.sync_bridge_state();
                    }
                    obs_c.spawn_worker();
                });
                *worker_handle = Some(handle);
            }
        }
        "notifications/kotone/settings_changed" => {
            if bridge.is_kotone() {
                let bridge_c = bridge.clone();
                let obs_c = obs.clone();
                tokio::spawn(async move {
                    sync_kotone_settings(&bridge_c, &obs_c).await;
                });
            }
        }
        "notifications/kotone/stop" => {
            // 玩家按了「停下」：取消当前插件内可能等待的操作（OBS 本体由玩家自管）
        }
        _ => {}
    }
}

async fn sync_kotone_settings(bridge: &BridgeClient, obs: &ObsClient) {
    let mut cfg = obs.config();
    let values = bridge.settings_get().await.ok();
    let password = bridge.secret_get("ws_password").await.ok().flatten();
    if let Some(vals) = values {
        cfg.apply_kotone_settings(&vals, password);
        obs.update_config(cfg);
    } else if password.is_some() {
        cfg.ws_password = password.filter(|s| !s.is_empty());
        obs.update_config(cfg);
    }
}

async fn handle_request(
    method: &str,
    id: Value,
    params: Value,
    bridge: &BridgeClient,
    obs: &ObsClient,
    log_level: &Mutex<String>,
) {
    match method {
        "initialize" => {
            let has_kotone_cap = params
                .pointer("/capabilities/experimental/kotone")
                .is_some();
            let has_kotone_env = std::env::var("KOTONE_BRIDGE_API").is_ok()
                || std::env::var("KOTONE_PLUGIN_ID").is_ok()
                || std::env::var("KOTONE_PLUGIN_DATA").is_ok();
            if has_kotone_cap || has_kotone_env {
                bridge.enable_kotone();
            }

            bridge.respond(
                id,
                json!({
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {
                        "tools": {},
                        "resources": {},
                        "logging": {},
                        "extensions": {
                            UI_EXTENSION: {
                                "mimeTypes": [manifest::APP_MIME]
                            }
                        }
                    },
                    "serverInfo": {
                        "name": NAME,
                        "title": "OBS 控台",
                        "version": VERSION,
                        "description": "连接本机 OBS Studio（obs-websocket v5）：切场景、开停录屏与推流、保存高光回放",
                        "websiteUrl": "https://github.com/l1veIn/kotone-plugin-obs",
                        "icons": [{"src": icon_data_uri(), "mimeType": "image/svg+xml"}]
                    },
                    "instructions": INSTRUCTIONS
                }),
            );
        }
        "ping" => {
            bridge.respond(id, json!({}));
        }
        "logging/setLevel" => {
            if let Some(lvl) = params.get("level").and_then(Value::as_str) {
                *log_level.lock().unwrap_or_else(|p| p.into_inner()) = lvl.to_string();
            }
            bridge.respond(id, json!({}));
        }
        "tools/list" => {
            bridge.respond(id, json!({ "tools": manifest::tools_list() }));
        }
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                bridge.respond_error(id, -32602, "missing tool name");
                return;
            };
            let args = params
                .get("arguments")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            match tools::call(obs, name, &args).await {
                Some(outcome) => bridge.respond(id, tools::result_to_mcp_json(outcome)),
                None => bridge.respond_error(id, -32602, format!("unknown tool: {name}")),
            }
        }
        "resources/list" => {
            bridge.respond(
                id,
                json!({
                    "resources": [
                        {
                            "uri": manifest::HOME_URI,
                            "name": "obs-home",
                            "title": "OBS 控台",
                            "description": "OBS Studio 控台页面：连接状态、场景切换、录屏与推流控制、保存高光回放",
                            "mimeType": manifest::APP_MIME
                        },
                        {
                            "uri": manifest::URI,
                            "name": "kotone-manifest",
                            "title": "Kotone 清单",
                            "description": "Kotone 插件标准 0.2 清单：工具、事件、状态、页面与设置",
                            "mimeType": manifest::MIME
                        }
                    ]
                }),
            );
        }
        "resources/read" => {
            let Some(uri) = params.get("uri").and_then(Value::as_str) else {
                bridge.respond_error(id, -32602, "missing resource uri");
                return;
            };
            match uri {
                manifest::HOME_URI => {
                    bridge.respond(
                        id,
                        json!({
                            "contents": [{
                                "uri": manifest::HOME_URI,
                                "mimeType": manifest::APP_MIME,
                                "text": manifest::home_html(VERSION),
                                "_meta": { "ui": { "prefersBorder": true } }
                            }]
                        }),
                    );
                }
                manifest::URI => {
                    bridge.respond(
                        id,
                        json!({
                            "contents": [{
                                "uri": manifest::URI,
                                "mimeType": manifest::MIME,
                                "text": manifest::text()
                            }]
                        }),
                    );
                }
                other => {
                    bridge.respond_error(id, -32002, format!("resource not found: {other}"));
                }
            }
        }
        other => {
            bridge.respond_error(id, -32601, format!("method not found: {other}"));
        }
    }
}

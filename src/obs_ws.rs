//! obs-websocket v5 协议客户端与重连管理。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, oneshot, Notify};
use tokio_tungstenite::tungstenite::Message;

use crate::state::{diff_state_patch, ObsConfig, ObsState};

/// EventSubscription 位掩码：General (1) | Scenes (4) | Outputs (64)
pub const EVENT_SUBSCRIPTIONS: u32 = 1 | 4 | 64;

const BACKOFF_SECS: [u64; 6] = [1, 2, 4, 8, 15, 30];
const REQUEST_TIMEOUT: Duration = Duration::from_secs(8);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REPLAY_EVENT_WAIT: Duration = Duration::from_millis(1500);

/// obs-websocket v5 帧操作码。
pub mod op {
    pub const HELLO: u8 = 0;
    pub const IDENTIFY: u8 = 1;
    pub const IDENTIFIED: u8 = 2;
    pub const REIDENTIFY: u8 = 3;
    pub const EVENT: u8 = 5;
    pub const REQUEST: u8 = 6;
    pub const REQUEST_RESPONSE: u8 = 7;
}

pub const REPLAY_BUFFER_UNAVAILABLE_MSG: &str = "OBS 未启用回放缓存：请先在 OBS Studio 打开「设置 → 输出 → 回放缓存」，勾选「启用回放缓存」并点击确定，再回到这里开启。";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObsError {
    NotConnected(String),
    Rpc { code: i64, message: String },
    Timeout,
    Protocol(String),
}

impl std::fmt::Display for ObsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ObsError::NotConnected(msg) => f.write_str(msg),
            ObsError::Rpc { code, message } => {
                if message == REPLAY_BUFFER_UNAVAILABLE_MSG {
                    f.write_str(message)
                } else {
                    write!(f, "OBS 返回错误（{code}）：{message}")
                }
            }
            ObsError::Timeout => f.write_str("等待 OBS 响应超时"),
            ObsError::Protocol(msg) => write!(f, "OBS 协议错误：{msg}"),
        }
    }
}

fn format_rpc_error(request_type: &str, status: &RequestStatus) -> ObsError {
    let comment = status.comment.as_deref().unwrap_or("");
    let is_replay_request = matches!(
        request_type,
        "StartReplayBuffer" | "SaveReplayBuffer" | "GetReplayBufferStatus"
    );
    let is_replay_unavailable = status.code == 604
        || (is_replay_request
            && (comment.contains("Replay buffer is not available")
                || comment.contains("OutputNotRunning")));
    if is_replay_unavailable {
        return ObsError::Rpc {
            code: status.code,
            message: REPLAY_BUFFER_UNAVAILABLE_MSG.to_string(),
        };
    }
    let msg = status
        .comment
        .clone()
        .unwrap_or_else(|| format!("请求 {request_type} 失败"));
    ObsError::Rpc {
        code: status.code,
        message: msg,
    }
}

impl std::error::Error for ObsError {}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WsFrame {
    pub op: u8,
    pub d: Value,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HelloPayload {
    pub obs_web_socket_version: Option<String>,
    pub rpc_version: u32,
    pub authentication: Option<AuthChallenge>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AuthChallenge {
    pub challenge: String,
    pub salt: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentifyPayload {
    pub rpc_version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authentication: Option<String>,
    pub event_subscriptions: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventPayload {
    pub event_type: String,
    #[allow(dead_code)]
    pub event_intent: Option<u32>,
    #[serde(default)]
    pub event_data: Value,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestPayload {
    pub request_type: String,
    pub request_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_data: Option<Value>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestResponsePayload {
    pub request_type: String,
    pub request_id: String,
    pub request_status: RequestStatus,
    #[serde(default)]
    pub response_data: Option<Value>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RequestStatus {
    pub result: bool,
    pub code: i64,
    pub comment: Option<String>,
}

/// 按 obs-websocket v5 官方规范计算认证字符串：
/// `auth = base64(sha256(base64(sha256(password + salt)) + challenge))`
pub fn compute_auth(password: &str, salt: &str, challenge: &str) -> String {
    let mut step1 = Sha256::new();
    step1.update(password.as_bytes());
    step1.update(salt.as_bytes());
    let secret = STANDARD.encode(step1.finalize());

    let mut step2 = Sha256::new();
    step2.update(secret.as_bytes());
    step2.update(challenge.as_bytes());
    STANDARD.encode(step2.finalize())
}

/// 构造 Op 1 `Identify` 帧。
pub fn build_identify_frame(
    hello: &HelloPayload,
    password: Option<&str>,
) -> Result<WsFrame, ObsError> {
    let auth = match &hello.authentication {
        Some(ch) => {
            let pw = password.filter(|s| !s.is_empty()).ok_or_else(|| {
                ObsError::NotConnected(
                    "OBS 开启了连接口令验证，请在插件设置中填写连接口令".to_string(),
                )
            })?;
            Some(compute_auth(pw, &ch.salt, &ch.challenge))
        }
        None => None,
    };
    let payload = IdentifyPayload {
        rpc_version: hello.rpc_version.max(1),
        authentication: auth,
        event_subscriptions: EVENT_SUBSCRIPTIONS,
    };
    Ok(WsFrame {
        op: op::IDENTIFY,
        d: serde_json::to_value(payload).map_err(|e| ObsError::Protocol(e.to_string()))?,
    })
}

/// 构造 Op 6 `Request` 帧。
pub fn build_request_frame(
    request_id: impl Into<String>,
    request_type: impl Into<String>,
    request_data: Option<Value>,
) -> WsFrame {
    let payload = RequestPayload {
        request_type: request_type.into(),
        request_id: request_id.into(),
        request_data,
    };
    WsFrame {
        op: op::REQUEST,
        d: serde_json::to_value(payload).expect("RequestPayload 应当能序列化"),
    }
}

/// 向 Kotone 宿主转发状态变更与事件回调的轻量接口。
pub trait BridgeSink: Send + Sync {
    fn patch_state(&self, patch: Value);
    fn emit_event(&self, event: &str, data: Value);
}

struct ObsClientInner {
    config: RwLock<ObsConfig>,
    state: RwLock<ObsState>,
    last_pushed_state: Mutex<Option<Value>>,
    outbound: Mutex<Option<mpsc::Sender<Message>>>,
    pending: Mutex<HashMap<String, oneshot::Sender<Result<Value, ObsError>>>>,
    replay_waiters: Mutex<Vec<oneshot::Sender<String>>>,
    next_req_id: AtomicU64,
    reconnect_notify: Notify,
    stop_notify: Notify,
    stopped: AtomicU64,
    sink: Mutex<Option<Arc<dyn BridgeSink>>>,
}

#[derive(Clone)]
pub struct ObsClient {
    inner: Arc<ObsClientInner>,
}

impl ObsClient {
    pub fn new(config: ObsConfig) -> Self {
        Self {
            inner: Arc::new(ObsClientInner {
                config: RwLock::new(config),
                state: RwLock::new(ObsState::default()),
                last_pushed_state: Mutex::new(None),
                outbound: Mutex::new(None),
                pending: Mutex::new(HashMap::new()),
                replay_waiters: Mutex::new(Vec::new()),
                next_req_id: AtomicU64::new(1),
                reconnect_notify: Notify::new(),
                stop_notify: Notify::new(),
                stopped: AtomicU64::new(0),
                sink: Mutex::new(None),
            }),
        }
    }

    pub fn set_sink(&self, sink: Arc<dyn BridgeSink>) {
        *self.inner.sink.lock().unwrap_or_else(|p| p.into_inner()) = Some(sink);
    }

    pub fn config(&self) -> ObsConfig {
        self.inner
            .config
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn update_config(&self, next: ObsConfig) {
        {
            let mut guard = self.inner.config.write().unwrap_or_else(|p| p.into_inner());
            *guard = next;
        }
        self.inner.reconnect_notify.notify_waiters();
    }

    pub fn state_snapshot(&self) -> ObsState {
        self.inner
            .state
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn shutdown(&self) {
        self.inner.stopped.store(1, Ordering::SeqCst);
        self.inner.stop_notify.notify_waiters();
        self.inner.reconnect_notify.notify_waiters();
    }

    /// 推送当前状态与之前状态的差量到 Kotone 宿主（如状态未变化则不发送）。
    pub fn sync_bridge_state(&self) {
        let sink = self
            .inner
            .sink
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let Some(sink) = sink else {
            return;
        };
        let next = self.state_snapshot().to_bridge_json();
        let mut prev_guard = self
            .inner
            .last_pushed_state
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(patch) = diff_state_patch(prev_guard.as_ref(), &next) {
            *prev_guard = Some(next);
            drop(prev_guard);
            sink.patch_state(patch);
        }
    }

    fn emit_bridge_event(&self, event: &str, data: Value) {
        let sink = self
            .inner
            .sink
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if let Some(sink) = sink {
            sink.emit_event(event, data);
        }
    }

    /// 启动后台连接与指数退避重连循环。
    pub fn spawn_worker(&self) -> tokio::task::JoinHandle<()> {
        let client = self.clone();
        tokio::spawn(async move {
            client.worker_loop().await;
        })
    }

    async fn worker_loop(self) {
        let mut attempt = 0usize;
        while self.inner.stopped.load(Ordering::SeqCst) == 0 {
            let cfg = self.config();
            if !cfg.auto_connect {
                self.set_disconnected_state(Some("自动连接已关闭".to_string()));
                tokio::select! {
                    _ = self.inner.reconnect_notify.notified() => {
                        attempt = 0;
                    }
                    _ = self.inner.stop_notify.notified() => break,
                }
                continue;
            }

            let started_at = std::time::Instant::now();
            let err = self.run_single_session(&cfg).await;
            if self.inner.stopped.load(Ordering::SeqCst) != 0 {
                break;
            }
            if started_at.elapsed() >= Duration::from_secs(10) {
                attempt = 0;
            }
            match err {
                Ok(()) => {
                    attempt = 0;
                }
                Err(reason) => {
                    self.set_disconnected_state(Some(reason));
                }
            }

            let delay_secs = BACKOFF_SECS[attempt.min(BACKOFF_SECS.len() - 1)];
            attempt = attempt.saturating_add(1);
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(delay_secs)) => {}
                _ = self.inner.reconnect_notify.notified() => {
                    attempt = 0;
                }
                _ = self.inner.stop_notify.notified() => break,
            }
        }
    }

    fn set_disconnected_state(&self, reason: Option<String>) {
        {
            *self
                .inner
                .outbound
                .lock()
                .unwrap_or_else(|p| p.into_inner()) = None;
        }
        {
            let mut pending = self.inner.pending.lock().unwrap_or_else(|p| p.into_inner());
            for (_, tx) in pending.drain() {
                let _ = tx.send(Err(ObsError::NotConnected(
                    "OBS WebSocket 连接已断开".to_string(),
                )));
            }
        }
        {
            let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
            st.set_disconnected(reason);
        }
        self.sync_bridge_state();
    }

    async fn run_single_session(&self, cfg: &ObsConfig) -> Result<(), String> {
        let url = cfg.ws_url();
        let connect_res =
            tokio::time::timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async(&url)).await;
        let (ws_stream, _) = match connect_res {
            Ok(Ok(pair)) => pair,
            Ok(Err(e)) => {
                return Err(format!("无法连接到 {url}：{e}"));
            }
            Err(_) => {
                return Err(format!("连接 {url} 超时"));
            }
        };

        let (mut ws_write, mut ws_read) = ws_stream.split();

        // 1. 等待 Op 0 Hello
        let hello_msg = tokio::time::timeout(CONNECT_TIMEOUT, ws_read.next())
            .await
            .map_err(|_| "等待 OBS Hello 握手超时".to_string())?
            .ok_or_else(|| "OBS 在握手前关闭了连接".to_string())?
            .map_err(|e| format!("读取 OBS Hello 失败：{e}"))?;
        let hello_frame = parse_text_frame(hello_msg)?;
        if hello_frame.op != op::HELLO {
            return Err(format!(
                "期望 OBS Hello (op 0)，实际收到 op {}",
                hello_frame.op
            ));
        }
        let hello: HelloPayload = serde_json::from_value(hello_frame.d)
            .map_err(|e| format!("解析 OBS Hello 失败：{e}"))?;

        // 2. 发送 Op 1 Identify
        let identify =
            build_identify_frame(&hello, cfg.ws_password.as_deref()).map_err(|e| e.to_string())?;
        let identify_json =
            serde_json::to_string(&identify).map_err(|e| format!("序列化 Identify 失败：{e}"))?;
        ws_write
            .send(Message::Text(identify_json.into()))
            .await
            .map_err(|e| format!("发送 Identify 失败：{e}"))?;

        // 3. 等待 Op 2 Identified
        let ident_msg = tokio::time::timeout(CONNECT_TIMEOUT, ws_read.next())
            .await
            .map_err(|_| "等待 OBS Identified 超时".to_string())?
            .ok_or_else(|| "OBS 拒绝连接或连接口令错误".to_string())?
            .map_err(|e| format!("等待 OBS 认证结果失败：{e}"))?;
        let ident_frame = parse_text_frame(ident_msg)?;
        if ident_frame.op != op::IDENTIFIED {
            return Err(format!("OBS 认证失败（op {}）", ident_frame.op));
        }

        // 4. 注册出站发送通道
        let (out_tx, mut out_rx) = mpsc::channel::<Message>(64);
        *self
            .inner
            .outbound
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(out_tx);

        let writer_task = tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                if ws_write.send(msg).await.is_err() {
                    break;
                }
            }
        });

        // 5. 拉取初始状态
        let init_client = self.clone();
        tokio::spawn(async move {
            let _ = init_client.sync_all_from_obs().await;
        });

        // 6. 消息读取 + 录屏时长码刷新循环
        let mut poll_tick = tokio::time::interval(Duration::from_secs(2));
        poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let disconnect_reason = loop {
            tokio::select! {
                _ = self.inner.stop_notify.notified() => {
                    break None;
                }
                _ = self.inner.reconnect_notify.notified() => {
                    break Some("配置已更新，正在重新连接 OBS".to_string());
                }
                _ = poll_tick.tick() => {
                    let is_recording = self.inner.state.read().unwrap_or_else(|p| p.into_inner()).recording;
                    if is_recording {
                        let poll_client = self.clone();
                        tokio::spawn(async move {
                            if let Ok(data) = poll_client.request("GetRecordStatus", None).await {
                                let mut st = poll_client.inner.state.write().unwrap_or_else(|p| p.into_inner());
                                st.recording = data.get("outputActive").and_then(Value::as_bool).unwrap_or(st.recording);
                                st.recording_timecode = data.get("outputTimecode").and_then(Value::as_str).map(str::to_string);
                                drop(st);
                                poll_client.sync_bridge_state();
                            }
                        });
                    }
                }
                next_msg = ws_read.next() => {
                    match next_msg {
                        Some(Ok(Message::Text(text))) => {
                            if let Ok(frame) = serde_json::from_str::<WsFrame>(&text) {
                                self.handle_frame(frame);
                            }
                        }
                        Some(Ok(Message::Close(frame))) => {
                            let reason = frame
                                .map(|f| f.reason.to_string())
                                .filter(|s| !s.is_empty())
                                .unwrap_or_else(|| "OBS Studio 关闭了 WebSocket 连接".to_string());
                            break Some(reason);
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            if let Some(tx) = self.inner.outbound.lock().unwrap_or_else(|p| p.into_inner()).clone() {
                                let _ = tx.try_send(Message::Pong(payload));
                            }
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => {
                            break Some(format!("OBS WebSocket 通信中断：{e}"));
                        }
                        None => {
                            break Some("OBS WebSocket 连接已关闭".to_string());
                        }
                    }
                }
            }
        };

        writer_task.abort();
        if let Some(reason) = disconnect_reason {
            Err(reason)
        } else {
            Ok(())
        }
    }

    pub fn handle_frame(&self, frame: WsFrame) {
        match frame.op {
            op::REQUEST_RESPONSE => {
                if let Ok(resp) = serde_json::from_value::<RequestResponsePayload>(frame.d) {
                    let tx = self
                        .inner
                        .pending
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&resp.request_id);
                    if let Some(tx) = tx {
                        if resp.request_status.result {
                            let _ = tx.send(Ok(resp.response_data.unwrap_or(Value::Null)));
                        } else {
                            let _ = tx.send(Err(format_rpc_error(
                                &resp.request_type,
                                &resp.request_status,
                            )));
                        }
                    }
                }
            }
            op::EVENT => {
                if let Ok(ev) = serde_json::from_value::<EventPayload>(frame.d) {
                    self.handle_event(ev);
                }
            }
            _ => {}
        }
    }

    fn handle_event(&self, ev: EventPayload) {
        match ev.event_type.as_str() {
            "CurrentProgramSceneChanged" => {
                if let Some(scene) = ev.event_data.get("sceneName").and_then(Value::as_str) {
                    let prev = {
                        let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                        let prev = st.current_scene.clone();
                        st.current_scene = Some(scene.to_string());
                        prev
                    };
                    self.sync_bridge_state();
                    self.emit_bridge_event(
                        "obs.scene_changed",
                        json!({
                            "scene": scene,
                            "previousScene": prev,
                        }),
                    );
                }
            }
            "SceneListChanged" => {
                if let Some(scenes) = ev.event_data.get("scenes").and_then(Value::as_array) {
                    let names = extract_scene_names(scenes);
                    {
                        let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                        st.scenes = names;
                    }
                    self.sync_bridge_state();
                } else {
                    let client = self.clone();
                    tokio::spawn(async move {
                        let _ = client.refresh_scenes().await;
                    });
                }
            }
            "RecordStateChanged" => {
                let active = ev
                    .event_data
                    .get("outputActive")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let state = ev
                    .event_data
                    .get("outputState")
                    .and_then(Value::as_str)
                    .unwrap_or("UNKNOWN")
                    .to_string();
                let output_path = ev
                    .event_data
                    .get("outputPath")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                {
                    let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                    st.recording = active;
                    if !active {
                        st.recording_timecode = None;
                    }
                }
                self.sync_bridge_state();
                self.emit_bridge_event(
                    "obs.recording_changed",
                    json!({
                        "active": active,
                        "state": state,
                        "outputPath": output_path,
                    }),
                );
            }
            "StreamStateChanged" => {
                let active = ev
                    .event_data
                    .get("outputActive")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let state = ev
                    .event_data
                    .get("outputState")
                    .and_then(Value::as_str)
                    .unwrap_or("UNKNOWN")
                    .to_string();
                {
                    let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                    st.streaming = active;
                }
                self.sync_bridge_state();
                self.emit_bridge_event(
                    "obs.streaming_changed",
                    json!({
                        "active": active,
                        "state": state,
                    }),
                );
            }
            "ReplayBufferStateChanged" => {
                let active = ev
                    .event_data
                    .get("outputActive")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                {
                    let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                    st.replay_buffer_active = active;
                }
                self.sync_bridge_state();
            }
            "ReplayBufferSaved" => {
                if let Some(path) = ev.event_data.get("savedReplayPath").and_then(Value::as_str) {
                    let path_str = path.to_string();
                    {
                        let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                        st.push_replay(path_str.clone());
                    }
                    {
                        let mut waiters = self
                            .inner
                            .replay_waiters
                            .lock()
                            .unwrap_or_else(|p| p.into_inner());
                        for tx in waiters.drain(..) {
                            let _ = tx.send(path_str.clone());
                        }
                    }
                    self.sync_bridge_state();
                    self.emit_bridge_event("obs.replay_saved", json!({ "path": path_str }));
                }
            }
            _ => {}
        }
    }

    pub async fn request(
        &self,
        request_type: &str,
        request_data: Option<Value>,
    ) -> Result<Value, ObsError> {
        let tx =
            self.inner
                .outbound
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone()
                .ok_or_else(|| {
                    let last_err = self
                        .inner
                        .state
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .last_error
                        .clone();
                    let msg = match last_err {
                        Some(e) => format!("OBS Studio 未连接：{e}"),
                        None => "OBS Studio 未连接（请确认 OBS 已启动并开启 obs-websocket v5）"
                            .to_string(),
                    };
                    ObsError::NotConnected(msg)
                })?;

        let req_id = format!(
            "kotone-{}",
            self.inner.next_req_id.fetch_add(1, Ordering::Relaxed)
        );
        let frame = build_request_frame(req_id.clone(), request_type, request_data);
        let json_text =
            serde_json::to_string(&frame).map_err(|e| ObsError::Protocol(e.to_string()))?;

        let (resp_tx, resp_rx) = oneshot::channel();
        {
            self.inner
                .pending
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(req_id.clone(), resp_tx);
        }

        if tx.send(Message::Text(json_text.into())).await.is_err() {
            self.inner
                .pending
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&req_id);
            return Err(ObsError::NotConnected(
                "OBS WebSocket 发送失败，连接可能已断开".to_string(),
            ));
        }

        match tokio::time::timeout(REQUEST_TIMEOUT, resp_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(ObsError::NotConnected(
                "OBS WebSocket 连接已断开".to_string(),
            )),
            Err(_) => {
                self.inner
                    .pending
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&req_id);
                Err(ObsError::Timeout)
            }
        }
    }

    /// 同步版本、场景、录屏、推流、回放缓存全量状态。
    pub async fn sync_all_from_obs(&self) -> Result<ObsState, ObsError> {
        let ver = self.request("GetVersion", None).await?;
        let obs_version = ver
            .get("obsVersion")
            .and_then(Value::as_str)
            .map(str::to_string);

        let scenes_res = self.request("GetSceneList", None).await?;
        let current_scene = scenes_res
            .get("currentProgramSceneName")
            .and_then(Value::as_str)
            .map(str::to_string);
        let scenes = scenes_res
            .get("scenes")
            .and_then(Value::as_array)
            .map(|a| extract_scene_names(a))
            .unwrap_or_default();

        let rec_res = self.request("GetRecordStatus", None).await.ok();
        let stream_res = self.request("GetStreamStatus", None).await.ok();
        let replay_res = self.request("GetReplayBufferStatus", None).await.ok();

        {
            let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
            st.connected = true;
            st.last_error = None;
            st.obs_version = obs_version;
            st.current_scene = current_scene;
            st.scenes = scenes;
            if let Some(rec) = rec_res {
                st.recording = rec
                    .get("outputActive")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                st.recording_timecode = if st.recording {
                    rec.get("outputTimecode")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                } else {
                    None
                };
            }
            if let Some(stream) = stream_res {
                st.streaming = stream
                    .get("outputActive")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
            }
            if let Some(replay) = replay_res {
                st.replay_buffer_active = replay
                    .get("outputActive")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
            } else {
                st.replay_buffer_active = false;
            }
        }
        self.sync_bridge_state();
        Ok(self.state_snapshot())
    }

    pub async fn refresh_scenes(&self) -> Result<(Option<String>, Vec<String>), ObsError> {
        let data = self.request("GetSceneList", None).await?;
        let current = data
            .get("currentProgramSceneName")
            .and_then(Value::as_str)
            .map(str::to_string);
        let scenes = data
            .get("scenes")
            .and_then(Value::as_array)
            .map(|a| extract_scene_names(a))
            .unwrap_or_default();
        {
            let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
            st.current_scene = current.clone();
            st.scenes = scenes.clone();
        }
        self.sync_bridge_state();
        Ok((current, scenes))
    }

    pub async fn switch_scene(&self, scene: &str) -> Result<(), ObsError> {
        self.request(
            "SetCurrentProgramScene",
            Some(json!({ "sceneName": scene })),
        )
        .await?;
        {
            let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
            st.current_scene = Some(scene.to_string());
        }
        self.sync_bridge_state();
        Ok(())
    }

    pub async fn record_action(
        &self,
        action: &str,
    ) -> Result<(ObsState, Option<String>), ObsError> {
        let mut output_path = None;
        match action {
            "start" => {
                self.request("StartRecord", None).await?;
                let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                st.recording = true;
            }
            "stop" => {
                let res = self.request("StopRecord", None).await?;
                output_path = res
                    .get("outputPath")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                st.recording = false;
                st.recording_timecode = None;
            }
            "toggle" => {
                let cur = self.request("GetRecordStatus", None).await?;
                let active = cur
                    .get("outputActive")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if active {
                    let res = self.request("StopRecord", None).await?;
                    output_path = res
                        .get("outputPath")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                    st.recording = false;
                    st.recording_timecode = None;
                } else {
                    self.request("StartRecord", None).await?;
                    let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                    st.recording = true;
                }
            }
            _ => {
                let cur = self.request("GetRecordStatus", None).await?;
                let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                st.recording = cur
                    .get("outputActive")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                st.recording_timecode = if st.recording {
                    cur.get("outputTimecode")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                } else {
                    None
                };
            }
        }
        self.sync_bridge_state();
        Ok((self.state_snapshot(), output_path))
    }

    pub async fn stream_action(&self, action: &str) -> Result<ObsState, ObsError> {
        match action {
            "start" => {
                self.request("StartStream", None).await?;
                let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                st.streaming = true;
            }
            "stop" => {
                self.request("StopStream", None).await?;
                let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                st.streaming = false;
            }
            "toggle" => {
                let cur = self.request("GetStreamStatus", None).await?;
                let active = cur
                    .get("outputActive")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if active {
                    self.request("StopStream", None).await?;
                    let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                    st.streaming = false;
                } else {
                    self.request("StartStream", None).await?;
                    let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                    st.streaming = true;
                }
            }
            _ => {
                let cur = self.request("GetStreamStatus", None).await?;
                let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                st.streaming = cur
                    .get("outputActive")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
            }
        }
        self.sync_bridge_state();
        Ok(self.state_snapshot())
    }

    pub async fn replay_buffer_action(&self, action: &str) -> Result<ObsState, ObsError> {
        match action {
            "start" => {
                self.request("StartReplayBuffer", None).await?;
                let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                st.replay_buffer_active = true;
            }
            "stop" => {
                self.request("StopReplayBuffer", None).await?;
                let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                st.replay_buffer_active = false;
            }
            _ => {
                let cur = self.request("GetReplayBufferStatus", None).await?;
                let mut st = self.inner.state.write().unwrap_or_else(|p| p.into_inner());
                st.replay_buffer_active = cur
                    .get("outputActive")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
            }
        }
        self.sync_bridge_state();
        Ok(self.state_snapshot())
    }

    pub async fn save_replay(&self) -> Result<Option<String>, ObsError> {
        let (wait_tx, wait_rx) = oneshot::channel();
        {
            self.inner
                .replay_waiters
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(wait_tx);
        }
        if let Err(err) = self.request("SaveReplayBuffer", None).await {
            self.inner
                .replay_waiters
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clear();
            return Err(err);
        }
        let saved = tokio::time::timeout(REPLAY_EVENT_WAIT, wait_rx)
            .await
            .ok()
            .and_then(|r| r.ok());
        Ok(saved)
    }
}

fn parse_text_frame(msg: Message) -> Result<WsFrame, String> {
    match msg {
        Message::Text(text) => {
            serde_json::from_str::<WsFrame>(&text).map_err(|e| format!("解析 OBS JSON 失败：{e}"))
        }
        Message::Close(c) => Err(format!(
            "OBS 关闭了连接：{}",
            c.map(|f| f.reason.to_string()).unwrap_or_default()
        )),
        other => Err(format!("收到非文本 WebSocket 帧：{other:?}")),
    }
}

fn extract_scene_names(scenes: &[Value]) -> Vec<String> {
    scenes
        .iter()
        .rev()
        .filter_map(|item| {
            item.get("sceneName")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn obs_websocket_v5_auth_vector_matches_spec() {
        // 验证 obs-websocket v5 官方 SHA-256 + Base64 认证算法向量
        let auth = compute_auth(
            "supersecretpassword",
            "lM1G2345678901234567890123456789012345678901",
            "+IxRgETH/+0723456789012345678901234567890123",
        );
        assert_eq!(auth, "CveAh/QJUM8CHpyGHOVN0xNLu/oZjB8EtNOm+q8gtmg=");
    }

    #[test]
    fn identify_frame_includes_auth_only_when_challenged() {
        let hello_no_auth = HelloPayload {
            obs_web_socket_version: Some("5.5.0".into()),
            rpc_version: 1,
            authentication: None,
        };
        let frame = build_identify_frame(&hello_no_auth, None).unwrap();
        assert_eq!(frame.op, op::IDENTIFY);
        assert!(frame.d.get("authentication").is_none());
        assert_eq!(frame.d["eventSubscriptions"], EVENT_SUBSCRIPTIONS);

        let hello_auth = HelloPayload {
            obs_web_socket_version: Some("5.5.0".into()),
            rpc_version: 1,
            authentication: Some(AuthChallenge {
                challenge: "chal".into(),
                salt: "salt".into(),
            }),
        };
        assert!(build_identify_frame(&hello_auth, None).is_err());
        let frame2 = build_identify_frame(&hello_auth, Some("pw")).unwrap();
        assert_eq!(
            frame2.d["authentication"],
            compute_auth("pw", "salt", "chal")
        );
    }

    #[test]
    fn frame_serialization_and_event_handling_update_state() {
        let req = build_request_frame(
            "id-1",
            "SetCurrentProgramScene",
            Some(json!({"sceneName": "Game"})),
        );
        let raw = serde_json::to_string(&req).unwrap();
        let parsed: WsFrame = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed.op, op::REQUEST);
        assert_eq!(parsed.d["requestType"], "SetCurrentProgramScene");
        assert_eq!(parsed.d["requestId"], "id-1");
        assert_eq!(parsed.d["requestData"]["sceneName"], "Game");

        let client = ObsClient::new(ObsConfig::default());
        client.handle_frame(WsFrame {
            op: op::EVENT,
            d: json!({
                "eventType": "CurrentProgramSceneChanged",
                "eventIntent": 4,
                "eventData": { "sceneName": "Gaming" }
            }),
        });
        assert_eq!(
            client.state_snapshot().current_scene.as_deref(),
            Some("Gaming")
        );

        client.handle_frame(WsFrame {
            op: op::EVENT,
            d: json!({
                "eventType": "ReplayBufferSaved",
                "eventIntent": 64,
                "eventData": { "savedReplayPath": "C:/Videos/Replay 2026-12-08.mp4" }
            }),
        });
        assert_eq!(
            client.state_snapshot().last_replay_path.as_deref(),
            Some("C:/Videos/Replay 2026-12-08.mp4")
        );
    }

    #[test]
    fn replay_buffer_604_and_unavailable_errors_map_to_friendly_guidance() {
        let client = ObsClient::new(ObsConfig::default());
        let (tx, mut rx) = oneshot::channel();
        {
            client
                .inner
                .pending
                .lock()
                .unwrap()
                .insert("req-604".to_string(), tx);
        }
        client.handle_frame(WsFrame {
            op: op::REQUEST_RESPONSE,
            d: json!({
                "requestType": "StartReplayBuffer",
                "requestId": "req-604",
                "requestStatus": {
                    "result": false,
                    "code": 604,
                    "comment": "Replay buffer is not available."
                }
            }),
        });
        let err = rx.try_recv().unwrap().unwrap_err();
        assert_eq!(err.to_string(), REPLAY_BUFFER_UNAVAILABLE_MSG);

        let err_output_not_running = format_rpc_error(
            "SaveReplayBuffer",
            &RequestStatus {
                result: false,
                code: 501,
                comment: Some("OutputNotRunning".to_string()),
            },
        );
        assert_eq!(
            err_output_not_running.to_string(),
            REPLAY_BUFFER_UNAVAILABLE_MSG
        );

        let err_get_status = format_rpc_error(
            "GetReplayBufferStatus",
            &RequestStatus {
                result: false,
                code: 600,
                comment: Some("Replay buffer is not available.".to_string()),
            },
        );
        assert_eq!(err_get_status.to_string(), REPLAY_BUFFER_UNAVAILABLE_MSG);

        let other_err = format_rpc_error(
            "SetCurrentProgramScene",
            &RequestStatus {
                result: false,
                code: 600,
                comment: Some("No scene was found by that name.".to_string()),
            },
        );
        assert_eq!(
            other_err.to_string(),
            "OBS 返回错误（600）：No scene was found by that name."
        );
    }
}

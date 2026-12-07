//! OBS 插件设置与共享状态模型。

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

pub const DEFAULT_WS_HOST: &str = "127.0.0.1";
pub const DEFAULT_WS_PORT: u16 = 4455;
const MAX_RECENT_REPLAYS: usize = 10;

/// 插件设置（对应 `plugin.toml` 的 `[settings]`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObsConfig {
    pub ws_host: String,
    pub ws_port: u16,
    pub ws_password: Option<String>,
    pub auto_connect: bool,
}

impl Default for ObsConfig {
    fn default() -> Self {
        Self {
            ws_host: DEFAULT_WS_HOST.to_string(),
            ws_port: DEFAULT_WS_PORT,
            ws_password: None,
            auto_connect: true,
        }
    }
}

impl ObsConfig {
    /// 从环境变量读取默认设置（脱离 Kotone 单独跑 MCP 时使用）。
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Ok(host) = std::env::var("OBS_WS_HOST") {
            let trimmed = host.trim();
            if !trimmed.is_empty() {
                cfg.ws_host = trimmed.to_string();
            }
        }
        if let Ok(port) = std::env::var("OBS_WS_PORT") {
            if let Ok(p) = port.trim().parse::<u16>() {
                if p > 0 {
                    cfg.ws_port = p;
                }
            }
        }
        if let Ok(pw) = std::env::var("OBS_WS_PASSWORD") {
            if !pw.is_empty() {
                cfg.ws_password = Some(pw);
            }
        }
        if let Ok(auto) = std::env::var("OBS_AUTO_CONNECT") {
            if matches!(
                auto.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "no"
            ) {
                cfg.auto_connect = false;
            }
        }
        cfg
    }

    /// 合并 Kotone `kotone/settings.get` 的值与 `ws_password`。
    pub fn apply_kotone_settings(&mut self, values: &Map<String, Value>, password: Option<String>) {
        if let Some(host) = values.get("ws_host").and_then(Value::as_str) {
            let trimmed = host.trim();
            if !trimmed.is_empty() {
                self.ws_host = trimmed.to_string();
            }
        }
        if let Some(port) = values.get("ws_port").and_then(Value::as_u64) {
            if (1..=65535).contains(&port) {
                self.ws_port = port as u16;
            }
        }
        if let Some(auto) = values.get("auto_connect").and_then(Value::as_bool) {
            self.auto_connect = auto;
        }
        self.ws_password = password.filter(|s| !s.is_empty());
    }

    pub fn ws_url(&self) -> String {
        let host = self.ws_host.trim();
        let formatted_host = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]")
        } else {
            host.to_string()
        };
        format!("ws://{formatted_host}:{}", self.ws_port)
    }
}

/// OBS 实时状态快照。
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ObsState {
    pub connected: bool,
    pub obs_version: Option<String>,
    pub current_scene: Option<String>,
    pub scenes: Vec<String>,
    pub recording: bool,
    pub recording_timecode: Option<String>,
    pub streaming: bool,
    pub replay_buffer_active: bool,
    pub last_replay_path: Option<String>,
    pub recent_replays: Vec<String>,
    pub last_error: Option<String>,
}

impl ObsState {
    /// 记录最近保存的高光切片路径（去重并置顶，最多保留 10 条）。
    pub fn push_replay(&mut self, path: String) {
        self.last_replay_path = Some(path.clone());
        self.recent_replays.retain(|p| p != &path);
        self.recent_replays.insert(0, path);
        self.recent_replays.truncate(MAX_RECENT_REPLAYS);
    }

    /// 清空在线状态并写入断线原因（保留最近保存的回放路径）。
    pub fn set_disconnected(&mut self, error: Option<String>) {
        self.connected = false;
        self.obs_version = None;
        self.current_scene = None;
        self.scenes.clear();
        self.recording = false;
        self.recording_timecode = None;
        self.streaming = false;
        self.replay_buffer_active = false;
        self.last_error = error;
    }

    /// 导出严格符合 `plugin.toml` `[state]` Schema 的 JSON 对象。
    pub fn to_bridge_json(&self) -> Value {
        json!({
            "connected": self.connected,
            "obsVersion": self.obs_version,
            "currentScene": self.current_scene,
            "scenes": self.scenes,
            "recording": self.recording,
            "recordingTimecode": self.recording_timecode,
            "streaming": self.streaming,
            "replayBufferActive": self.replay_buffer_active,
            "lastReplayPath": self.last_replay_path,
            "lastError": self.last_error,
        })
    }

    /// 导出给 `obs.status` 工具与前端页面的完整状态（含 `recentReplays`）。
    pub fn to_status_json(&self) -> Value {
        json!({
            "connected": self.connected,
            "obsVersion": self.obs_version,
            "currentScene": self.current_scene,
            "scenes": self.scenes,
            "recording": self.recording,
            "recordingTimecode": self.recording_timecode,
            "streaming": self.streaming,
            "replayBufferActive": self.replay_buffer_active,
            "lastReplayPath": self.last_replay_path,
            "recentReplays": self.recent_replays,
            "lastError": self.last_error,
        })
    }
}

/// 计算两个状态快照之间的最小 RFC 7386 Merge Patch。
pub fn diff_state_patch(prev: Option<&Value>, next: &Value) -> Option<Value> {
    let next_obj = next.as_object()?;
    let Some(prev_obj) = prev.and_then(Value::as_object) else {
        return Some(next.clone());
    };
    let mut patch = Map::new();
    for (k, v) in next_obj {
        if prev_obj.get(k) != Some(v) {
            patch.insert(k.clone(), v.clone());
        }
    }
    if patch.is_empty() {
        None
    } else {
        Some(Value::Object(patch))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_applies_kotone_settings_and_formats_url() {
        let mut cfg = ObsConfig::default();
        let mut map = Map::new();
        map.insert("ws_host".into(), json!("192.168.1.10"));
        map.insert("ws_port".into(), json!(4466));
        map.insert("auto_connect".into(), json!(false));
        cfg.apply_kotone_settings(&map, Some("secret123".into()));

        assert_eq!(cfg.ws_host, "192.168.1.10");
        assert_eq!(cfg.ws_port, 4466);
        assert!(!cfg.auto_connect);
        assert_eq!(cfg.ws_password.as_deref(), Some("secret123"));
        assert_eq!(cfg.ws_url(), "ws://192.168.1.10:4466");
    }

    #[test]
    fn state_diff_emits_only_changed_fields() {
        let mut s1 = ObsState::default();
        let j1 = s1.to_bridge_json();
        assert_eq!(diff_state_patch(None, &j1), Some(j1.clone()));
        assert_eq!(diff_state_patch(Some(&j1), &j1), None);

        s1.connected = true;
        s1.current_scene = Some("游戏".into());
        let j2 = s1.to_bridge_json();
        let patch = diff_state_patch(Some(&j1), &j2).unwrap();
        assert_eq!(patch, json!({"connected": true, "currentScene": "游戏"}));
    }

    #[test]
    fn push_replay_deduplicates_and_caps_at_ten() {
        let mut state = ObsState::default();
        for i in 0..12 {
            state.push_replay(format!("clip-{i}.mp4"));
        }
        state.push_replay("clip-5.mp4".into());
        assert_eq!(state.last_replay_path.as_deref(), Some("clip-5.mp4"));
        assert_eq!(state.recent_replays.len(), 10);
        assert_eq!(state.recent_replays[0], "clip-5.mp4");
    }
}

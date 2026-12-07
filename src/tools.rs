//! OBS Studio MCP 工具实现。

use serde_json::{json, Map, Value};

use crate::obs_ws::ObsClient;

#[derive(Debug, Clone, PartialEq)]
pub struct ToolOutput {
    pub text: String,
    pub structured: Value,
}

pub type ToolOutcome = Result<ToolOutput, String>;

pub fn result_to_mcp_json(outcome: ToolOutcome) -> Value {
    match outcome {
        Ok(out) => json!({
            "content": [{"type": "text", "text": out.text}],
            "structuredContent": out.structured,
            "isError": false,
        }),
        Err(msg) => json!({
            "content": [{"type": "text", "text": msg}],
            "isError": true,
        }),
    }
}

pub async fn call(obs: &ObsClient, name: &str, args: &Map<String, Value>) -> Option<ToolOutcome> {
    Some(match name {
        "obs.status" => status(obs).await,
        "obs.scenes" => scenes(obs).await,
        "obs.switch_scene" => switch_scene(obs, args).await,
        "obs.record" => record(obs, args).await,
        "obs.stream" => stream(obs, args).await,
        "obs.replay_buffer" => replay_buffer(obs, args).await,
        "obs.save_replay" => save_replay(obs).await,
        _ => return None,
    })
}

async fn status(obs: &ObsClient) -> ToolOutcome {
    let snap = if obs.state_snapshot().connected {
        match obs.sync_all_from_obs().await {
            Ok(fresh) => fresh,
            Err(_) => obs.state_snapshot(),
        }
    } else {
        obs.state_snapshot()
    };

    let summary = if snap.connected {
        let mut parts = vec![format!(
            "OBS {} 已连接",
            snap.obs_version.as_deref().unwrap_or("Studio")
        )];
        if let Some(scene) = &snap.current_scene {
            parts.push(format!("当前场景：{scene}"));
        }
        parts.push(if snap.recording {
            match &snap.recording_timecode {
                Some(tc) => format!("录屏中（{tc}）"),
                None => "录屏中".to_string(),
            }
        } else {
            "未录屏".to_string()
        });
        parts.push(if snap.streaming {
            "推流中".to_string()
        } else {
            "未推流".to_string()
        });
        parts.push(if snap.replay_buffer_active {
            "回放缓存已开启".to_string()
        } else {
            "回放缓存未开启".to_string()
        });
        parts.join("；")
    } else {
        match &snap.last_error {
            Some(err) => format!("OBS 未连接：{err}"),
            None => "OBS 未连接（请确认 OBS Studio 已启动并开启 obs-websocket v5）".to_string(),
        }
    };

    Ok(ToolOutput {
        text: summary,
        structured: snap.to_status_json(),
    })
}

async fn scenes(obs: &ObsClient) -> ToolOutcome {
    let (current, list) = obs.refresh_scenes().await.map_err(|e| e.to_string())?;
    let text = if list.is_empty() {
        "OBS 中暂无场景".to_string()
    } else {
        format!(
            "当前场景：{}；全部场景（{} 个）：{}",
            current.as_deref().unwrap_or("无"),
            list.len(),
            list.join("、")
        )
    };
    Ok(ToolOutput {
        text,
        structured: json!({
            "currentScene": current,
            "scenes": list,
        }),
    })
}

async fn switch_scene(obs: &ObsClient, args: &Map<String, Value>) -> ToolOutcome {
    let Some(scene) = args.get("scene").and_then(Value::as_str).map(str::trim) else {
        return Err("缺少参数 scene（目标场景名称）".to_string());
    };
    if scene.is_empty() {
        return Err("参数 scene 不能为空".to_string());
    }
    obs.switch_scene(scene).await.map_err(|e| e.to_string())?;
    Ok(ToolOutput {
        text: format!("已切换到场景：{scene}"),
        structured: json!({
            "scene": scene,
            "switched": true,
        }),
    })
}

async fn record(obs: &ObsClient, args: &Map<String, Value>) -> ToolOutcome {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("status");
    if !matches!(action, "start" | "stop" | "toggle" | "status") {
        return Err(format!(
            "不支持的录屏操作：{action}（可选 start / stop / toggle / status）"
        ));
    }
    let (snap, output_path) = obs.record_action(action).await.map_err(|e| e.to_string())?;
    let text = match action {
        "start" => "OBS 已开始录屏".to_string(),
        "stop" => match &output_path {
            Some(path) => format!("OBS 已停止录屏，文件：{path}"),
            None => "OBS 已停止录屏".to_string(),
        },
        "toggle" => {
            if snap.recording {
                "OBS 已开始录屏".to_string()
            } else {
                match &output_path {
                    Some(path) => format!("OBS 已停止录屏，文件：{path}"),
                    None => "OBS 已停止录屏".to_string(),
                }
            }
        }
        _ => {
            if snap.recording {
                match &snap.recording_timecode {
                    Some(tc) => format!("OBS 正在录屏（{tc}）"),
                    None => "OBS 正在录屏".to_string(),
                }
            } else {
                "OBS 当前未在录屏".to_string()
            }
        }
    };
    Ok(ToolOutput {
        text,
        structured: json!({
            "recording": snap.recording,
            "recordingTimecode": snap.recording_timecode,
            "outputPath": output_path,
        }),
    })
}

async fn stream(obs: &ObsClient, args: &Map<String, Value>) -> ToolOutcome {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("status");
    if !matches!(action, "start" | "stop" | "toggle" | "status") {
        return Err(format!(
            "不支持的推流操作：{action}（可选 start / stop / toggle / status）"
        ));
    }
    let snap = obs.stream_action(action).await.map_err(|e| e.to_string())?;
    let text = if snap.streaming {
        "OBS 正在直播推流".to_string()
    } else {
        "OBS 当前未在推流".to_string()
    };
    Ok(ToolOutput {
        text,
        structured: json!({
            "streaming": snap.streaming,
        }),
    })
}

async fn replay_buffer(obs: &ObsClient, args: &Map<String, Value>) -> ToolOutcome {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("status");
    if !matches!(action, "start" | "stop" | "status") {
        return Err(format!(
            "不支持的回放缓存操作：{action}（可选 start / stop / status）"
        ));
    }
    let snap = obs
        .replay_buffer_action(action)
        .await
        .map_err(|e| e.to_string())?;
    let text = if snap.replay_buffer_active {
        "OBS 回放缓存已开启".to_string()
    } else {
        "OBS 回放缓存未开启".to_string()
    };
    Ok(ToolOutput {
        text,
        structured: json!({
            "replayBufferActive": snap.replay_buffer_active,
        }),
    })
}

async fn save_replay(obs: &ObsClient) -> ToolOutcome {
    let saved_path = obs.save_replay().await.map_err(|e| e.to_string())?;
    let text = match &saved_path {
        Some(path) => format!("已保存高光回放：{path}"),
        None => "已触发 OBS 保存高光回放".to_string(),
    };
    Ok(ToolOutput {
        text,
        structured: json!({
            "saved": true,
            "path": saved_path,
        }),
    })
}

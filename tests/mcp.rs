//! 集成测试：模拟 Kotone 宿主（MCP 2025-11-25 + 双向 kotone/* 桥请求）与模拟 obs-websocket v5 服务端端到端联调。

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use kotone_plugin_obs::bridge;
use kotone_plugin_obs::obs_ws::{compute_auth, op, ObsClient, WsFrame};
use kotone_plugin_obs::state::ObsConfig;

struct MockObsState {
    current_scene: String,
    scenes: Vec<String>,
    recording: bool,
    streaming: bool,
    replay_active: bool,
    received_requests: Vec<String>,
}

async fn start_mock_obs_server(password: Option<String>) -> (u16, Arc<Mutex<MockObsState>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let state = Arc::new(Mutex::new(MockObsState {
        current_scene: "待机".to_string(),
        scenes: vec!["待机".to_string(), "游戏".to_string(), "聊天".to_string()],
        recording: false,
        streaming: false,
        replay_active: true,
        received_requests: Vec::new(),
    }));
    let state_c = state.clone();

    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let (mut write, mut read) = ws.split();

            let salt = "test-salt-123456";
            let challenge = "test-challenge-abcdef";
            let hello = if password.is_some() {
                json!({
                    "op": op::HELLO,
                    "d": {
                        "obsWebSocketVersion": "5.5.4",
                        "rpcVersion": 1,
                        "authentication": {
                            "challenge": challenge,
                            "salt": salt
                        }
                    }
                })
            } else {
                json!({
                    "op": op::HELLO,
                    "d": {
                        "obsWebSocketVersion": "5.5.4",
                        "rpcVersion": 1
                    }
                })
            };
            write
                .send(Message::Text(hello.to_string().into()))
                .await
                .unwrap();

            // Expect Identify
            let ident_msg = read.next().await.unwrap().unwrap();
            let ident_frame: WsFrame = serde_json::from_str(ident_msg.to_text().unwrap()).unwrap();
            assert_eq!(ident_frame.op, op::IDENTIFY);
            if let Some(pw) = &password {
                let expected = compute_auth(pw, salt, challenge);
                assert_eq!(ident_frame.d["authentication"], expected);
            }

            write
                .send(Message::Text(
                    json!({ "op": op::IDENTIFIED, "d": { "negotiatedRpcVersion": 1 } })
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();

            while let Some(Ok(Message::Text(txt))) = read.next().await {
                let frame: WsFrame = serde_json::from_str(&txt).unwrap();
                if frame.op != op::REQUEST {
                    continue;
                }
                let req_type = frame.d["requestType"].as_str().unwrap().to_string();
                let req_id = frame.d["requestId"].as_str().unwrap().to_string();
                let req_data = frame.d.get("requestData").cloned().unwrap_or(Value::Null);

                let mut extra_events: Vec<Value> = Vec::new();
                let resp_data: Option<Value> = {
                    let mut st = state_c.lock().unwrap();
                    st.received_requests.push(req_type.clone());
                    match req_type.as_str() {
                        "GetVersion" => Some(json!({
                            "obsVersion": "31.0.1",
                            "obsWebSocketVersion": "5.5.4",
                            "rpcVersion": 1
                        })),
                        "GetSceneList" => Some(json!({
                            "currentProgramSceneName": st.current_scene,
                            "scenes": st.scenes.iter().rev().map(|s| json!({ "sceneName": s })).collect::<Vec<_>>()
                        })),
                        "SetCurrentProgramScene" => {
                            let target = req_data["sceneName"].as_str().unwrap().to_string();
                            st.current_scene = target.clone();
                            extra_events.push(json!({
                                "op": op::EVENT,
                                "d": {
                                    "eventType": "CurrentProgramSceneChanged",
                                    "eventIntent": 4,
                                    "eventData": { "sceneName": target }
                                }
                            }));
                            None
                        }
                        "GetRecordStatus" => Some(json!({
                            "outputActive": st.recording,
                            "outputPaused": false,
                            "outputTimecode": if st.recording { "00:01:23.456" } else { "00:00:00.000" }
                        })),
                        "StartRecord" => {
                            st.recording = true;
                            extra_events.push(json!({
                                "op": op::EVENT,
                                "d": {
                                    "eventType": "RecordStateChanged",
                                    "eventIntent": 64,
                                    "eventData": {
                                        "outputActive": true,
                                        "outputState": "OBS_WEBSOCKET_OUTPUT_STARTED",
                                        "outputPath": null
                                    }
                                }
                            }));
                            None
                        }
                        "StopRecord" => {
                            st.recording = false;
                            extra_events.push(json!({
                                "op": op::EVENT,
                                "d": {
                                    "eventType": "RecordStateChanged",
                                    "eventIntent": 64,
                                    "eventData": {
                                        "outputActive": false,
                                        "outputState": "OBS_WEBSOCKET_OUTPUT_STOPPED",
                                        "outputPath": "C:/Videos/rec-1.mp4"
                                    }
                                }
                            }));
                            Some(json!({ "outputPath": "C:/Videos/rec-1.mp4" }))
                        }
                        "GetStreamStatus" => Some(json!({
                            "outputActive": st.streaming
                        })),
                        "StartStream" => {
                            st.streaming = true;
                            extra_events.push(json!({
                                "op": op::EVENT,
                                "d": {
                                    "eventType": "StreamStateChanged",
                                    "eventIntent": 64,
                                    "eventData": {
                                        "outputActive": true,
                                        "outputState": "OBS_WEBSOCKET_OUTPUT_STARTED"
                                    }
                                }
                            }));
                            None
                        }
                        "StopStream" => {
                            st.streaming = false;
                            extra_events.push(json!({
                                "op": op::EVENT,
                                "d": {
                                    "eventType": "StreamStateChanged",
                                    "eventIntent": 64,
                                    "eventData": {
                                        "outputActive": false,
                                        "outputState": "OBS_WEBSOCKET_OUTPUT_STOPPED"
                                    }
                                }
                            }));
                            None
                        }
                        "GetReplayBufferStatus" => Some(json!({
                            "outputActive": st.replay_active
                        })),
                        "StartReplayBuffer" => {
                            st.replay_active = true;
                            extra_events.push(json!({
                                "op": op::EVENT,
                                "d": {
                                    "eventType": "ReplayBufferStateChanged",
                                    "eventIntent": 64,
                                    "eventData": {
                                        "outputActive": true,
                                        "outputState": "OBS_WEBSOCKET_OUTPUT_STARTED"
                                    }
                                }
                            }));
                            None
                        }
                        "StopReplayBuffer" => {
                            st.replay_active = false;
                            extra_events.push(json!({
                                "op": op::EVENT,
                                "d": {
                                    "eventType": "ReplayBufferStateChanged",
                                    "eventIntent": 64,
                                    "eventData": {
                                        "outputActive": false,
                                        "outputState": "OBS_WEBSOCKET_OUTPUT_STOPPED"
                                    }
                                }
                            }));
                            None
                        }
                        "SaveReplayBuffer" => {
                            extra_events.push(json!({
                                "op": op::EVENT,
                                "d": {
                                    "eventType": "ReplayBufferSaved",
                                    "eventIntent": 64,
                                    "eventData": {
                                        "savedReplayPath": "C:/Videos/Replay-Highlight.mp4"
                                    }
                                }
                            }));
                            None
                        }
                        _ => None,
                    }
                };

                let resp = json!({
                    "op": op::REQUEST_RESPONSE,
                    "d": {
                        "requestType": req_type,
                        "requestId": req_id,
                        "requestStatus": { "result": true, "code": 100 },
                        "responseData": resp_data
                    }
                });
                write
                    .send(Message::Text(resp.to_string().into()))
                    .await
                    .unwrap();
                for ev in extra_events {
                    write
                        .send(Message::Text(ev.to_string().into()))
                        .await
                        .unwrap();
                }
            }
        }
    });

    (port, state)
}

#[tokio::test]
async fn full_mcp_and_kotone_bridge_roundtrip_with_mock_obs() {
    let (obs_port, obs_state) = start_mock_obs_server(Some("kotone-pass".to_string())).await;

    let (client_to_srv_read, mut client_to_srv_write) = tokio::io::duplex(64 * 1024);
    let (srv_to_client_read, srv_to_client_write) = tokio::io::duplex(64 * 1024);

    let obs = ObsClient::new(ObsConfig {
        auto_connect: false,
        ..ObsConfig::default()
    });
    let server_handle = tokio::spawn(bridge::serve_streams(
        client_to_srv_read,
        srv_to_client_write,
        obs.clone(),
    ));

    let (bridge_tx, mut bridge_rx) = mpsc::unbounded_channel::<(String, Value)>();
    let (rpc_tx, mut rpc_rx) = mpsc::unbounded_channel::<Value>();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Value>();

    tokio::spawn(async move {
        while let Some(v) = out_rx.recv().await {
            let mut s = serde_json::to_string(&v).unwrap();
            s.push('\n');
            if client_to_srv_write.write_all(s.as_bytes()).await.is_err() {
                break;
            }
            let _ = client_to_srv_write.flush().await;
        }
    });

    let out_tx_c = out_tx.clone();
    tokio::spawn(async move {
        let mut lines = BufReader::new(srv_to_client_read).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let msg: Value = serde_json::from_str(&line).unwrap();
            if let Some(method) = msg.get("method").and_then(Value::as_str) {
                // 服务器发给宿主的 kotone/* 请求
                let id = msg["id"].clone();
                let params = msg.get("params").cloned().unwrap_or(Value::Null);
                let _ = bridge_tx.send((method.to_string(), params.clone()));
                let result = match method {
                    "kotone/settings.get" => json!({
                        "version": 1,
                        "values": {
                            "ws_host": "127.0.0.1",
                            "ws_port": obs_port,
                            "auto_connect": true
                        }
                    }),
                    "kotone/secret.get" => json!({ "value": "kotone-pass" }),
                    "kotone/state.patch" => json!({}),
                    "kotone/event.emit" => json!({ "id": "evt_1", "seq": 1 }),
                    _ => json!({}),
                };
                let _ = out_tx_c.send(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": result,
                }));
            } else {
                let _ = rpc_tx.send(msg);
            }
        }
    });

    // 1. initialize
    out_tx
        .send(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "capabilities": {
                    "experimental": {
                        "kotone": {
                            "bridgeApi": 1,
                            "kotone": "0.2.0",
                            "plugin": "obs",
                            "dirs": { "data": "d", "cache": "c", "logs": "l" }
                        }
                    }
                },
                "clientInfo": { "name": "Kotone", "version": "0.2.0" }
            }
        }))
        .unwrap();

    let init_resp = tokio::time::timeout(Duration::from_secs(3), rpc_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(init_resp["id"], 1);
    assert_eq!(init_resp["result"]["protocolVersion"], "2025-11-25");
    assert_eq!(
        init_resp["result"]["serverInfo"]["name"],
        "kotone-plugin-obs"
    );

    // 2. notifications/initialized -> triggers settings.get, secret.get, OBS connect & state.patch
    out_tx
        .send(json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
            "params": {}
        }))
        .unwrap();

    let mut saw_settings = false;
    let mut saw_secret = false;
    let mut saw_connected_patch = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline
        && !(saw_settings && saw_secret && saw_connected_patch)
    {
        if let Ok(Some((method, params))) =
            tokio::time::timeout(Duration::from_millis(500), bridge_rx.recv()).await
        {
            match method.as_str() {
                "kotone/settings.get" => saw_settings = true,
                "kotone/secret.get" => saw_secret = true,
                "kotone/state.patch"
                    if params.pointer("/patch/connected") == Some(&json!(true)) =>
                {
                    saw_connected_patch = true;
                }
                _ => {}
            }
        }
    }
    assert!(
        saw_settings && saw_secret && saw_connected_patch,
        "saw_settings={saw_settings}, saw_secret={saw_secret}, saw_connected_patch={saw_connected_patch}, state={:?}",
        obs.state_snapshot()
    );

    // 3. tools/list & resources/read
    out_tx
        .send(json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }))
        .unwrap();
    let tools_resp = rpc_rx.recv().await.unwrap();
    assert_eq!(tools_resp["result"]["tools"].as_array().unwrap().len(), 7);

    out_tx
        .send(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "resources/read",
            "params": { "uri": "kotone://manifest" }
        }))
        .unwrap();
    let manifest_resp = rpc_rx.recv().await.unwrap();
    let manifest_text = manifest_resp["result"]["contents"][0]["text"]
        .as_str()
        .unwrap();
    let manifest_json: Value = serde_json::from_str(manifest_text).unwrap();
    assert_eq!(manifest_json["id"], "obs");

    out_tx
        .send(json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "resources/read",
            "params": { "uri": "ui://obs/home" }
        }))
        .unwrap();
    let home_resp = rpc_rx.recv().await.unwrap();
    let home_html = home_resp["result"]["contents"][0]["text"].as_str().unwrap();
    assert!(home_html.contains("Save Highlight Replay"));

    // 4. tools/call: obs.switch_scene
    out_tx
        .send(json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "obs.switch_scene", "arguments": { "scene": "游戏" } }
        }))
        .unwrap();
    let switch_resp = rpc_rx.recv().await.unwrap();
    assert_eq!(switch_resp["result"]["isError"], false);
    assert_eq!(switch_resp["result"]["structuredContent"]["scene"], "游戏");

    // 5. tools/call: obs.record start & stop
    out_tx
        .send(json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": { "name": "obs.record", "arguments": { "action": "start" } }
        }))
        .unwrap();
    let rec_start = rpc_rx.recv().await.unwrap();
    assert_eq!(rec_start["result"]["structuredContent"]["recording"], true);

    out_tx
        .send(json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": { "name": "obs.record", "arguments": { "action": "stop" } }
        }))
        .unwrap();
    let rec_stop = rpc_rx.recv().await.unwrap();
    assert_eq!(rec_stop["result"]["structuredContent"]["recording"], false);
    assert_eq!(
        rec_stop["result"]["structuredContent"]["outputPath"],
        "C:/Videos/rec-1.mp4"
    );

    // 6. tools/call: obs.save_replay -> emits obs.replay_saved
    out_tx
        .send(json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": { "name": "obs.save_replay", "arguments": {} }
        }))
        .unwrap();
    let replay_resp = rpc_rx.recv().await.unwrap();
    assert_eq!(replay_resp["result"]["isError"], false);
    assert_eq!(
        replay_resp["result"]["structuredContent"]["path"],
        "C:/Videos/Replay-Highlight.mp4"
    );

    // Verify events emitted to Kotone bridge
    let mut emitted_events = Vec::new();
    while let Ok(Some((method, params))) =
        tokio::time::timeout(Duration::from_millis(250), bridge_rx.recv()).await
    {
        if method == "kotone/event.emit" {
            emitted_events.push(params["event"].as_str().unwrap().to_string());
        }
    }
    assert!(emitted_events.contains(&"obs.scene_changed".to_string()));
    assert!(emitted_events.contains(&"obs.recording_changed".to_string()));
    assert!(emitted_events.contains(&"obs.replay_saved".to_string()));

    // Verify OBS mock received expected commands
    assert!(obs_state
        .lock()
        .unwrap()
        .received_requests
        .contains(&"SetCurrentProgramScene".to_string()));

    // 7. ping & notifications/kotone/stop
    out_tx
        .send(json!({ "jsonrpc": "2.0", "id": 9, "method": "ping" }))
        .unwrap();
    let ping_resp = rpc_rx.recv().await.unwrap();
    assert_eq!(ping_resp["id"], 9);

    out_tx
        .send(json!({
            "jsonrpc": "2.0",
            "method": "notifications/kotone/stop",
            "params": { "reason": "user" }
        }))
        .unwrap();

    drop(out_tx);
    let _ = tokio::time::timeout(Duration::from_secs(3), server_handle).await;
}

#[tokio::test]
async fn disconnected_obs_degrades_gracefully() {
    let (client_to_srv_read, mut client_to_srv_write) = tokio::io::duplex(32 * 1024);
    let (srv_to_client_read, srv_to_client_write) = tokio::io::duplex(32 * 1024);

    let obs = ObsClient::new(ObsConfig {
        ws_host: "127.0.0.1".into(),
        ws_port: 59999,
        ws_password: None,
        auto_connect: false,
    });
    let server_handle = tokio::spawn(bridge::serve_streams(
        client_to_srv_read,
        srv_to_client_write,
        obs,
    ));

    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": { "protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": { "name": "test", "version": "1" } }
    });
    let status_call = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": { "name": "obs.status", "arguments": {} }
    });
    let switch_call = json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": { "name": "obs.switch_scene", "arguments": { "scene": "游戏" } }
    });

    for req in [init, status_call, switch_call] {
        let mut s = serde_json::to_string(&req).unwrap();
        s.push('\n');
        client_to_srv_write.write_all(s.as_bytes()).await.unwrap();
    }
    client_to_srv_write.flush().await.unwrap();

    let mut lines = BufReader::new(srv_to_client_read).lines();
    let mut responses = Vec::new();
    for _ in 0..3 {
        let line = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        responses.push(serde_json::from_str::<Value>(&line).unwrap());
    }
    responses.sort_by_key(|v| v["id"].as_u64().unwrap());

    assert_eq!(responses[1]["result"]["isError"], false);
    assert_eq!(
        responses[1]["result"]["structuredContent"]["connected"],
        false
    );
    assert_eq!(responses[2]["result"]["isError"], true);

    drop(client_to_srv_write);
    let _ = tokio::time::timeout(Duration::from_secs(3), server_handle).await;
}

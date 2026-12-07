//! `kotone-plugin-obs.exe`：基于 MCP 2025-11-25 与 obs-websocket v5 的 OBS Studio 控台插件。

use kotone_plugin_obs::bridge;
use kotone_plugin_obs::obs_ws::ObsClient;
use kotone_plugin_obs::state::ObsConfig;

const HELP: &str =
    "kotone-plugin-obs：OBS Studio 控台与高光回放插件（MCP 2025-11-25 / obs-websocket v5）。
由 MCP 宿主（如 Kotone）经标准输入输出启动。

环境变量（独立运行时可选）：
  OBS_WS_HOST       OBS WebSocket 地址（默认 127.0.0.1）
  OBS_WS_PORT       OBS WebSocket 端口（默认 4455）
  OBS_WS_PASSWORD   OBS WebSocket 连接口令
  OBS_AUTO_CONNECT  是否自动连接（true/false，默认 true）";

#[tokio::main]
async fn main() {
    let arg = std::env::args().nth(1);
    match arg.as_deref() {
        Some("--version" | "-V") => {
            println!("{} {}", bridge::NAME, bridge::VERSION);
            return;
        }
        Some("--help" | "-h") => {
            println!("{HELP}");
            return;
        }
        Some(other) => {
            eprintln!("不认识的参数：{other}\n\n{HELP}");
            std::process::exit(2);
        }
        None => {}
    }

    let obs = ObsClient::new(ObsConfig::from_env());
    if let Err(err) = bridge::serve_stdio(obs).await {
        eprintln!("MCP 服务运行失败：{err}");
        std::process::exit(1);
    }
}

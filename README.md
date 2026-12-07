# kotone-plugin-obs

[Kotone](https://github.com/l1veIn/kotone) 的 OBS Studio 控台与自动高光切片插件，遵循 **Kotone 插件标准 0.2**，通过本机 `obs-websocket v5` 协议连接 OBS Studio。

- 单个独立可执行文件（Rust），无需安装 Node.js 或 Python；
- 支持 `obs-websocket v5` SHA-256 认证与断线指数退避重连，OBS 未开启时平滑降级不崩溃；
- 提供 **MCP 2025-11-25** 工具、**MCP App** 控台页面（`ui://obs/home`）、状态同步、事件与自动化程序；
- MIT 许可证。

## 功能概览

### 工具（`[[tools]]`）

| 工具 | 影响分级 | 说明 | 参数 |
| --- | --- | --- | --- |
| `obs.status` | `read` | 查看连接状态、OBS 版本、当前场景、录屏/推流/回放缓存状态与最近回放路径 | 无 |
| `obs.scenes` | `read` | 获取 OBS 当前可用场景列表与当前主画面场景 | 无 |
| `obs.switch_scene` | `local` | 切换 OBS 主画面场景 | `scene`（场景名称） |
| `obs.record` | `local` | 查看或控制录屏 | `action`: `start` / `stop` / `toggle` / `status` |
| `obs.stream` | `external` | 查看或控制直播推流 | `action`: `start` / `stop` / `toggle` / `status` |
| `obs.replay_buffer` | `local` | 查看或控制回放缓存 | `action`: `start` / `stop` / `status` |
| `obs.save_replay` | `local` | 立刻保存当前回放缓存为高光切片视频 | 无 |

### 事件（`[[events]]`）与共享状态（`[state]`）

- `obs.scene_changed`：OBS 场景切换时触发（`scene`、`previousScene`）
- `obs.recording_changed`：录屏开始/停止时触发（`active`、`state`、`outputPath`）
- `obs.streaming_changed`：推流开始/停止时触发（`active`、`state`）
- `obs.replay_saved`：保存高光回放完成时触发（`path`）
- 状态表 `[state]`：`connected`、`obsVersion`、`currentScene`、`scenes`、`recording`、`recordingTimecode`、`streaming`、`replayBufferActive`、`lastReplayPath`、`lastError`

### 自带的自动化（`automations/`）

- `auto-highlight-replay.luau`：监听 `lol.multikill`、`lol.ace`、`lol.enemies_down`、`cs2.round_ended`、`cs2.bomb_defused`，在回放缓存开启时自动调用 `obs.save_replay` 保存高光切片（支持门槛、冷却与提醒方式配置）。
- `auto-scene-by-game.luau`：监听 `game-library.started` / `game-library.stopped`，开游戏时自动切到游戏场景、关闭游戏后切回待机场景。

### MCP App 页面（`ui://obs/home`）

- 实时连接状态徽标与 OBS 版本显示
- 醒目的 **保存高光回放** 按钮与当前场景展示
- 一键切换场景列表
- 录屏、推流、回放缓存开关卡片（含录屏时长码）
- 最近保存的高光切片列表与设置入口

## 安装到 Kotone

### 方式一：通过插件市场或 CLI 安装（推荐）

```sh
kotone-cli plugin install market:obs
# 或从 GitHub Releases 直装：
kotone-cli plugin install https://github.com/l1veIn/kotone-plugin-obs
```

### 方式二：在 OBS 中开启 WebSocket

1. 打开 OBS Studio → **工具** → **WebSocket 服务器设置**；
2. 勾选 **开启 WebSocket 服务器**（默认端口 `4455`）；
3. 在 Kotone 的 **OBS 控台 → 设置** 中核对连接地址（默认 `127.0.0.1`）、端口与连接口令（口令由系统密码库保管）。

## 编译与测试

```sh
cargo test
cargo build --release
```

---

## English

OBS Studio Console & Auto Highlight Clipping plugin for [Kotone](https://github.com/l1veIn/kotone), built on **MCP 2025-11-25** and **obs-websocket v5**.

- Standalone single binary in Rust (zero path dependencies);
- Supports obs-websocket v5 SHA-256 authentication, exponential-backoff reconnect, and graceful degradation when OBS is closed;
- Includes 7 MCP tools (`obs.status`, `obs.scenes`, `obs.switch_scene`, `obs.record`, `obs.stream`, `obs.replay_buffer`, `obs.save_replay`), MCP App dashboard (`ui://obs/home`), real-time Kotone state patching & event emission, skill guide, and bundled Luau automations (`auto-highlight-replay`, `auto-scene-by-game`).

Install via `kotone-cli plugin install market:obs` or `kotone-cli plugin install https://github.com/l1veIn/kotone-plugin-obs`. MIT licensed.

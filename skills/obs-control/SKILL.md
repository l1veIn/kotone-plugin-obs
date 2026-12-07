---
name: obs-control
description: 玩家要求操控 OBS Studio（查看状态、切换场景、开始或停止录屏、开关推流、开启回放缓存、保存高光回放）时先读这个技能。
---

# OBS Studio 控台

通过 `obs.*` 系列工具与本机运行的 OBS Studio（obs-websocket v5）交互。

## 工具清单

- `obs.status`（只读）：查看连接状态、OBS 版本、当前场景、全部场景、录屏与推流状态、回放缓存状态及最近一次保存的回放路径。
- `obs.scenes`（只读）：获取可用场景列表与当前主画面场景。
- `obs.switch_scene`（动本机）：将主画面切换到指定场景，参数 `{ "scene": "场景名称" }`。
- `obs.record`（动本机）：控制录屏，参数 `{ "action": "start" | "stop" | "toggle" | "status" }`。
- `obs.stream`（对外）：控制直播推流，参数 `{ "action": "start" | "stop" | "toggle" | "status" }`。开始推流前应先确认玩家确实要开启直播。
- `obs.replay_buffer`（动本机）：控制回放缓存，参数 `{ "action": "start" | "stop" | "status" }`。
- `obs.save_replay`（动本机）：立刻保存当前回放缓存为高光切片视频文件（需回放缓存已开启）。

## 使用建议

1. 切换场景或保存回放前，若不确定 OBS 是否已连接或场景名称叫什么，先调用 `obs.status` 或 `obs.scenes` 确认。
2. 玩家说“把刚才那波操作录下来 / 保存高光 / 切个回放”时，直接调用 `obs.save_replay`；若提示回放缓存未开启，询问玩家是否通过 `obs.replay_buffer`（`action: "start"`）开启。
3. OBS 未启动或未开启 obs-websocket v5 服务时，如实告知玩家去 OBS 的“工具 → WebSocket 服务器设置”开启并核对端口（默认 4455）与连接口令。

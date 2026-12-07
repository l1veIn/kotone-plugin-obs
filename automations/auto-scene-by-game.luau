--[[kotone
id = "auto-scene-by-game"
name = "开游戏自动切 OBS 场景"
description = "检测到游戏启动或关闭时，自动将 OBS 主画面切换到游戏场景或待机场景。"
on = { event = ["game-library.started", "game-library.stopped"] }
default_enabled = false

[[params]]
id = "game_scene"
type = "string"
label = "游戏场景名称"
description = "游戏启动后要切换到的 OBS 场景名称；留空则启动时不切换。"
default = "游戏"
tags = ["OBS", "场景", "游戏"]

[[params]]
id = "idle_scene"
type = "string"
label = "待机场景名称"
description = "游戏关闭后要切回的 OBS 场景名称；留空则关闭时不切换。"
default = "待机"
tags = ["OBS", "场景", "待机"]
]]
if state("obs.connected") ~= true then
  return
end

-- game-library.stopped 必带 played_seconds，game-library.started 不带
local is_stop = args.played_seconds ~= nil
local target = is_stop and (args.idle_scene or "") or (args.game_scene or "")
if target == "" then
  return
end

if state("obs.currentScene") == target then
  return
end

local ok = pcall(function()
  tool("obs.switch_scene", { scene = target })
end)
if ok then
  line("OBS · 已切换到场景：" .. target, { tone = "ok" })
end

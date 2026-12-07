--[[kotone
id = "auto-highlight-replay"
name = "高光时刻自动保存 OBS 回放"
description = "英雄联盟出现三杀/五杀、团灭或对面连续倒下多人，或 CS2 结束回合/拆包成功时，自动触发 OBS 保存高光回放切片。"
on = { event = ["lol.multikill", "lol.ace", "lol.enemies_down", "cs2.round_ended", "cs2.bomb_defused"], cooldown_seconds = 30 }
default_enabled = true

[[params]]
id = "min_enemies_down"
type = "number"
label = "对面连续倒下几人触发"
description = "英雄联盟收到对面又倒了人时，至少倒下这么多人再保存回放（三杀以上和团灭总是触发）。"
default = 3
min = 1
max = 5
tags = ["高光", "回放", "OBS"]

[[params]]
id = "cs2_win_only"
type = "boolean"
label = "CS2 仅在赢下回合时保存"
description = "开启后，CS2 回合结束时只有我方获胜才保存高光回放；关闭则每回合结束都尝试保存。"
default = true
tags = ["CS2", "回放", "OBS"]

[[params]]
id = "notify_mode"
type = "enum"
label = "保存后的提醒方式"
description = "触发保存高光回放后如何提醒：line 在悬浮窗弹一行字，say 说一句，silent 静默保存。"
options = ["line", "say", "silent"]
default = "line"
tags = ["提醒", "回放"]
]]
if state("obs.connected") ~= true or state("obs.replayBufferActive") ~= true then
  return
end

-- 区分触发事件：
-- 1) lol.enemies_down 带 soonest_respawn_seconds
if args.soonest_respawn_seconds ~= nil then
  local min_down = math.floor(args.min_enemies_down or 3)
  if (args.count or 0) < min_down then
    return
  end
-- 2) lol.ace 仅在我方团灭对面时触发
elseif args.team ~= nil and args.killer == nil then
  if args.team ~= "ally" then
    return
  end
-- 3) lol.multikill 仅在我方选手多杀时触发
elseif args.killer ~= nil and args.team ~= nil then
  if args.team ~= "ally" then
    return
  end
-- 4) cs2.round_ended 带 winner 字段
elseif args.winner ~= nil then
  if args.cs2_win_only and args.won == false then
    return
  end
end

local ok = pcall(function()
  tool("obs.save_replay", {})
end)
if not ok then
  return
end

if args.notify_mode == "say" then
  say("高光时刻已为你保存 OBS 回放", { urgency = 1, expires = 6 })
elseif args.notify_mode == "line" then
  line("OBS · 已保存高光回放切片", { tone = "good" })
end

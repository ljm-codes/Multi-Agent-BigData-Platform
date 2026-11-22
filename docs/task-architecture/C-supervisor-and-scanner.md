# C. Supervisor 事件流与扫描器（设计稿 v0.2）

> 2026-11-20 · 依赖 A（表/视图）与 B（状态机/run 契约）；本稿定运行面，不写代码。
> Supervisor 是纯代码：队列、调度、gate、租约、notice、提醒、扫描、恢复。它不做对话、不做总结。

## 0. 组件

| 组件                | 职责                                        |
|-------------------|-------------------------------------------|
| `TaskQueue`       | 从 `work.task` 重建可运行集合，按优先级/入队时间排队         |
| `RunManager`      | 起/停/恢复 worker 私有图；心跳；取消；落 run/report      |
| `GateManager`     | 开/答/取消 gate；决定 resume 还是新 run             |
| `NoticeService`   | 写 notice、WS 推送、给 router 尾部中间件取 pending    |
| `ReminderLoop`    | 扫到期 gate + 未归属 checker，发弹窗 + 飞书；永不代答      |
| `CheckerProposal` | 解析 workspace；解析不到留 `log.checker_log`，视图可见 |
| `WatchdogScanner` | 心跳/进度/环检测；只扫 `running`；取消、重试、升级           |
| `Recovery`        | 启动扫描：租约回收、孤儿 run、gate 提醒、队列重建             |
| `LeaseManager`    | 工作区写锁、提交锁；心跳续租、过期回收                       |

## 1. 事件流

### 1.1 人派发新任务

| 步  | 动作                                      | 写库                                                                                          | 推送        |
|----|-----------------------------------------|---------------------------------------------------------------------------------------------|-----------|
| 1  | 人话进 thread，router 归属                    | `work.turn`                                                                                 | —         |
| 2  | router 出 `dispatch` 命令                  | —                                                                                           | —         |
| 3  | 代码建卡/取既有卡，写归属                           | `work.task`（active）、`work.turn`（未消费 = inbox）                                                | WS 任务板    |
| 4  | router 回话，本轮 END                        | —                                                                                           | SSE       |
| 5  | supervisor 领任务：并发槽 + writer lease       | `work.lease`、`work.run`（running，`env` 快照）、`task.status=running`、`attempt_no=task.attempt+1` | WS        |
| 6  | 起 worker 私有图（pipeline）                  | —                                                                                           | WS run 进度 |
| 7  | 工具/模型步骤更新心跳/进度                          | `work.run.heartbeat_at/progress`                                                            | WS        |
| 8  | run 结束：写报告/信封，按状态机迁移                    | `work.report`、`work.run`、`work.task`                                                        | WS        |
| 9  | Supervisor 从 summary 投影 digest；写 notice | `work.digest`、`work.notice`                                                                 | WS 未读     |
| 10 | 下一次 router 请求注入 notice                  | —                                                                                           | SSE/WS    |

### 1.2 checker 提议

**先解析 workspace，不拉代码**：

```
app_id → YARN app_name → code.app_file_idx(app_type, app_name) → project_id / admin_id
```

- **命中**：`auto` 直接建 `work.task(status=active, source=checker)`；`ask_first` 建 `work.task(status=proposed)` +
  `work.gate(kind=proposal)`，问题“该应用属于项目 X，是否开始处理？”选项开始/拒绝。
- **未命中**：**不建 task**。`log.checker_log` 保留 `status='PENDING' and is_solved=false and workspace_id is null`；
    - 视图：`work.v_checker_pending`（现有 `/checker/app/error` 继续作为 UI）；
    - 提醒：`ReminderLoop` 按 `checker_intervals_s` 发飞书 + 前端提示，带 app/check 摘要；同一 app/check 节流；
    - 人在视图里选择已有工作区或新建 → 回填 `workspace_id/assigned_at/assigned_by` → **分配动作即确认**，直接建
      `active` task（不再开 proposal 门）；回填与建 task 同事务，失败回滚，避免“视图消失但没任务”；
    - 分配后提醒自然停止，不自动建 task、不自动代答。
- 已解析 workspace 的 ask_first 提案在任务板（`proposed` + proposal gate），由 gate 提醒；未解析的在
  `v_checker_pending`，由 checker 提醒。
- 双轨期：`architecture_enabled=true` 后，旧 `operations_main` **不再自动领取/拉取新检查项**；已分配的由 supervisor
  起 task，未分配的只走视图/提醒，避免同一 app 被两条链路重复处理。
- 建 task 时把 `CheckLog.id` 写进 `task.source_ref`；task 收尾回写：成功 `DONE/is_solved=true`，
  失败/停止 `ESCALATED/is_solved=false`，否则检查项会永远 PENDING。
- 批准 → `active`；拒绝 → `cancelled`；无答复只提醒，不自动处理。

### 1.3 后续消息与插队

- 用户消息 → router 按话题归属到 task → 写 `work.turn`；`consumed_at is null` 的行就是 inbox。
- 相关的小追问归属到已有 task，**不新开 task/thread**；只有完全不相关才 `task=new`（见 B §2.3）。
- 目标 run 正在跑：**不打断**；在安全点（启动、dev 报告后、verify 前、submit 前）由图内 inbox 节点通过代码回调
  读未消费 turn，消费后回写 `consumed_run_id/consumed_at`；不重跑、不重读整个 thread。
- 不同 task：各自 run，上下文隔离。
- 同工作区：默认排队；用户把 `pin_next`/`priority` 提高即可插队；若工作区被 `waiting_human` 持有，需显式“让出/接管”。

### 1.4 run 完成 → notice

1. `RunManager` 收尾：写 `work.report`，从工具痕迹/运行结果生成信封。
2. 按 B 的状态机迁移 `work.run`、`work.task`。
3. Supervisor 把刚落库的 summary 报告投影为 `work.digest`（版本 +1）；不调用专家模型。
4. `NoticeService` 写 `work.notice(admin_id, kind=completed/failed)`，WS 推任务板。
5. 下一次 router 请求：中间件按当前 `admin_id` 取 pending notice，注入尾部；标 `presented`。可再按当前 thread
   的 turn 过滤减负，但 `event_thread_id` 不是路由依据。
6. 用户不点开：板上一路未读，直到 `read`。

### 1.5 Gate → 答复 → 恢复

```
worker request_human
  → 代码建 work.gate(open) + run.status=paused + task.status=waiting_human
  → notice(gate) + 提醒
  → 人从对话或任务板答复
  → 代码写 answer / answered_at / answered_by
  → run 还 paused：Command(resume=answer) → task=running
  → run 已结束：task=active → 下次调度新 run（mode=resume）
```

- 对话答复：router 出 `answer_gate`；任务板答复：REST 直接提交。
- gate 是事实；checkpoint 丢了就重建 run。

### 1.6 失败 → 重试 → 升级

1. run 结束 `failed`；代码按 attempt/failure 分类。
2. 可重试且 `attempt < max_attempts`：生成 failure brief，task 回 `active`，下次新 run 带 brief。
3. 非重试/超限：`retry` gate（选项：换方案重试/停止），task `waiting_human`。
4. 人选择重试 → `active`；不重置 attempt（重开走 T18）；停止 → `failed`。下次 run 启动时才再 +1。
5. 非重试型硬失败（权限/配置缺失）直接 `failed` + notice，不再盲试。

### 1.7 环检测 → 取消/重试/升级

1. 扫描器按 §2 判环；达到阈值 → 发一次 `loop_detected`（run.error + notice）。
2. 安全点取消 run；生成 failure brief（记录环的序列）。
3. 本次 attempt 作废（run 启动时已计过，不重复 +1）：
    - 未超限 → `active`，新 run 带 brief，明确“不要重复这个环”；
    - 超限 → `waiting_human` + `loop_escalation` gate。
4. 同一 run 不再重复触发。

### 1.8 删会话 / 解绑

**删会话**：

1. `checkpointer.adelete_thread(router_thread_id)`（现有用法 `routers/ai_chat.py:1302`）。
2. 清 router 侧消息/投影；`work.*` 不动；worker thread 不动。
3. 任务继续跑；gate/notice 在任务板；新会话可从任务板续上。

**解绑任务**：

1. 按 A §6 删 gate/report/digest/notice/任务级 memory/run。
2. 每个 run 的 worker thread 调 `adelete_thread(task:<task_id>:run:<run_id>)`。
3. task 行保留为精简归档卡（`status` 终态 + `archived_at`）。

**解绑工作区**：每个任务按上一条做精简卡；删明细 + worker threads；workspace 行保留为精简记录；二次确认。

### 1.9 进程重启恢复

1. 回收过期 `work.lease`。
2. 扫非终态 task，重建队列。
3. `work.run` 的 `running/paused` 且无活进程：
    - `paused` + checkpoint 兼容 → 先重取 `workspace:<id>:writer`，取不到就挡住该工作区队列；成功再等 gate 答复后 resume；
    - `running` + checkpoint 兼容 → 可 resume；否则标 `interrupted`，用卡+报告重建新 run。
4. open gate 的 `next_remind_at` 过期 → 补发提醒；未归属 checker 的飞书提醒也在此恢复节流状态。
5. pending notice 保留未读。
6. 多进程：DB 锁 + `work.lease` 唯一索引，保证一个 task 只被一个实例领走。

## 2. 环检测算法

### 2.1 数据源

- `log.tool_trace`：工具、参数、结果、状态、耗时。
- `work.run.progress`：step / phase / checklist_done / checklist_total。
- `work.run.heartbeat_at / last_step_at`：判断静默卡死。

不建事件表；扫描器直接读这三处。

### 2.2 步签名

```
s_i = (
  tool,
  norm_args,        # 参数规范化（排序、去时间戳/随机量）
  result_digest,    # 结果内容 hash
  state_delta,      # 变更文件路径+内容hash / 产物 / 最后错误签名 / checklist 进度
  phase
)
```

`state_delta` 是“这一步有没有让工作状态前进”的核心；工具名和参数只是其中一维。

### 2.3 判环

- 窗口 `W`（默认 50 步）。
- 在窗口里找周期 `p`（1..W/2），满足最近 `2p` 步成对相等：`s[i] == s[i+p]`。
- 环闭合时计算 `cycle_hash = hash(s[-p:])`。
- 维护 `last_cycle_hash` 与 `repeat_count`：
    - 新环 hash 与上次相同 → `repeat_count += 1`；
    - 不同 → `repeat_count = 1`，更新 last。
- `repeat_count >= identical_cycle_threshold`（默认 3）→ 判死循环，**只触发一次**。

窗口与去重：

- **滑动窗口，不是滚动/翻滚窗口**：W 是最近 50 个**步**（不是时间），每来一个新步，尾部加一个、头部掉一个；跨窗口边界的环也能看到。翻滚窗口（0–49、50–99
  这种不重叠块）会漏掉边界上的环，不用。
- **每个步只消费一次**：每个 run 记 `processed_trace_seq`（`log.tool_trace.id`，bigserial，单调）；
  `trace_id` 是 tool_call_id，不可排序，不能当游标。每轮只读 `id > seq` 的新 trace，窗口增量维护，不重读整段轨迹。
- **环计数按“环闭合点”去重**：只有 `cycle_end_step > last_cycle_end_step` 时才计一个新环；同一窗口反复扫不会重复计数。
- **状态持久化**：`loop_last_hash / loop_repeat / last_cycle_end_step / loop_triggered` 写进 `run.progress`；重启后从最近
  W 条 trace 重建窗口、恢复游标，不重复触发。
- **窗口是“最近 W 步”，不是“两次扫描之间新增 W 步”**：上次处理 0–49、这次只来 50–61，窗口变成 12–61（掉 12 个旧步），仍是满窗；总步数不足
  50 时保留全部，不补零。
- **逐条消费**：一批是 0、1、12 还是 >W 都一样，每条 append → trim → 判环；不会漏掉在两次扫描之间闭合的环。
- **run 结束做 final flush**：把剩余新步消费完再收尾；检测到环就记入 failure
  brief/notice。还在生成但没有新工具步时窗口不变、不重算；长模型调用由心跳/阶段预算单独判断，不算空转。

```
def detect_cycle(sigs, max_period):
    n = len(sigs)
    for p in range(1, max_period + 1):
        if n >= 2 * p and sigs[-p:] == sigs[-2*p:-p]:
            return Cycle(sigs[-p:], end_step=sigs[-1].step_no)  # 全局步号，不是窗口内序号
    return None

def detect_on_window(run):
    cycle = detect_cycle(run.window, max_period=WINDOW // 2)
    if cycle is None:
        return Action.none()
    if cycle.end_step <= run.last_cycle_end_step:        # 同一闭合点只计一次
        return Action.none()
    run.last_cycle_end_step = cycle.end_step

    h = hash_cycle(cycle)
    if h == run.loop_last_hash:
        run.loop_repeat += 1
    else:
        run.loop_last_hash = h
        run.loop_repeat = 1

    if run.loop_repeat >= THRESHOLD and not run.loop_triggered:
        run.loop_triggered = True
        return Action.loop_detected(cycle)
    return Action.none()

def scan(run):
    if run.status != 'running':            # paused/ended/interrupted/failed 一律不扫
        return Action.none()
    if now() - run.heartbeat_at > HANG_S:
        return Action.cancel("heartbeat_timeout")

    new_sigs = signatures_since(run.processed_trace_seq)  # 按 log.tool_trace.id
    if not new_sigs:
        return Action.none()

    for sig in new_sigs:                  # 逐条消费：批小、批大、run 收尾都一样
        run.window.append(sig)
        if len(run.window) > WINDOW:
            run.window.pop(0)             # 不足 W 时保留全部，不补零
        run.processed_trace_seq = sig.trace_id  # 实际存 tool_trace.id
        act = detect_on_window(run)
        if act.triggered:
            return act
    return Action.none()
```

### 2.4 豁免

- **等待/轮询**：`wait/poll/status` 类工具 + `phase=waiting_external`，只计等待预算，不判环。
- **瞬时重试**：节点级 `RetryPolicy` 的重试（带退避、同一步）不计环；它们有上限。
- **状态在变**：`state_delta` 不同 → `cycle_hash` 不同 → 不算同一个环。
- 单步重复但结果/状态不变，且不属于等待：作为候选，但同样要连续 3 个相同环才触发，避免误杀“多试一次”。

### 2.5 动作

- 发一次 `loop_detected`：`run.error` 记环序列 + 写一条 `info` notice（`admin_id` 从 task 取）。
- 安全点取消（协作标志/取消 asyncio task），保留 checkpoint。
- 生成 failure brief，按 §1.7 处理本次 attempt 与升级。

## 3. 提醒循环

- 每 30~60s 扫 `work.gate`：`status='open' and next_remind_at <= now()`。
- 发 **WS 弹窗** + **飞书**（现有通道，做成 notifier sink）；写一条 `reminder` notice。
- `remind_count += 1`，按 `remind_policy` 算下一次；答复即停。
- 不自动代答、不自动拒绝、不自动过期。
- 发送失败只记日志并重试，不改变 gate 状态。

**checker 未归属提醒**：

- 扫 `log.checker_log`：`status='PENDING' and is_solved=false and workspace_id is null`（视图 `work.v_checker_pending`）。
- 按 `app_id/check_type` 聚合，发 **飞书**（WS 可选，按 ops 权限广播），带 app/check 摘要与前端入口；
  间隔用 `checker_intervals_s`。
- 同一 app/check 节流；分配后（回填 `workspace_id`）自动停。
- 不自动建 task、不自动选工作区；只提醒人确认/新建。

## 4. WS / API 面

### 4.1 REST

| 端点                                  | 用途                                                     |
|-------------------------------------|--------------------------------------------------------|
| `GET /task/workspaces/{id}/card`    | 工作卡头 + 队列（`v_workspace_card` + `v_workspace_queue`）    |
| `GET /task/tasks?workspace_id=`     | 任务列表（`v_task_card`）                                    |
| `GET /task/tasks/{task_id}`         | 单卡 + 当前 run + 报告元数据 + 未答 gate                          |
| `POST /task/gates/{gate_id}/answer` | 任务板答门                                                  |
| `POST /task/tasks/{task_id}/cancel` | 取消任务（安全点）                                              |
| `POST /task/tasks/{task_id}/unbind` | 解绑任务                                                   |
| `POST /task/workspaces/{id}/unbind` | 解绑工作区                                                  |
| `GET /checker/app/error`（现有）        | 未归属/待处理检查项视图；补 `workspace_id/assigned_at`              |
| `GET /task/notices?status=pending`  | router 中间件/前端按当前 `admin_id` 取未读；`event_thread_id` 可选过滤 |
| `POST /task/notices/{id}/read`      | 标记已读                                                   |

- 鉴权沿用现有 JWT；`admin_id` 校验归属；gate 只能被任务归属人答。
- 现有 `/ai/resume` 保留给 router 自己的对话续跑；**worker gate 的答复不走它**，走 gate 端点或 router 的 `answer_gate`。

### 4.2 WS

主题/事件：

- `task.board`：任务状态、队列变化；
- `task.event`：run 开始/结束、notice、gate 打开/答复；
- `run.progress`：`run.progress` 的增量；
- `gate`：门卡片与提醒；
- `checker.proposal`：未归属检查项新增/提醒/已分配。

WS 只做“回显/推送”，不承载恢复；恢复是 supervisor 的 `ainvoke`。

## 5. MVP 实施顺序（一次性迁移 + 新链路灰度）

| 阶段 | 内容                                                                    | 开关                          |
|----|-----------------------------------------------------------------------|-----------------------------|
| 0  | `work` schema + 视图 + 一次性迁移 + 改 7 个 FK + 删旧表                           | 维护窗；无灰度切读                   |
| 1  | Supervisor 骨架：TaskQueue、RunManager、Recovery；人派发单 pipeline（dev+verify） | `task.architecture_enabled` |
| 2  | Gate + Notice + 工作卡 API/WS + 提醒（WS/飞书）；checker 未归属视图/提醒               | 灰度一个用户                      |
| 3  | verify/submit + 失败 brief + attempt + 租约 + 环扫描                         | 按工作区开                       |
| 4  | digest/expert、analysis pipeline、memory 二期                             | 可选                          |
| 5  | 删旧 `background_handler`/主图 interrupt（旧表已在阶段 0 删除）                     | 回归通过后                       |

原则：项目表一次性切换（备份是唯一回滚）；新 supervisor 按工作区灰度；不再做双写/影子读。

## 6. 观测指标

- 任务级：成功率、平均 attempt、人工介入次数、gate 平均等待、队列等待、run 时长。
- 扫描器：环触发次数、误报（人工判定）、静默卡死次数、重试原因分布。
- 成本：每 run token/工具调用；每任务总成本。
- 恢复：重启后 resume 成功/重建次数。
- checker：未归属数量、平均等待、飞书提醒次数/送达率。
- 数据来源：`work.task/run/gate/notice` + `log.checker_log` + `log.tool_trace` + 现有 usage 台账。

## 7. 风险与对策

| 风险                     | 对策                                              |
|------------------------|-------------------------------------------------|
| resume 重放最近一步导致重复副作用   | submit/upload 用 `operation_key` + 租约；工具幂等       |
| 多进程重复领任务               | `work.lease` 唯一索引 + `SKIP LOCKED`/advisory lock |
| checkpoint 版本不兼容       | 恢复失败即用卡+报告重建，不硬 resume                          |
| `waiting_human` 长期占工作区 | 显示锁定原因；提供显式“让出/接管”                              |
| 飞书限流/失败                | notifier 重试 + 只记日志，不影响 gate 状态                  |
| 看板/notice 破坏 prompt 缓存 | 放当前用户消息之后；历史 append-only；不进 system              |
| 报告过大                   | `text` 存储 + 代码 2MB 软上限；超出拒绝并记录                  |
| checker 未归属提醒刷屏        | 按 app/check 聚合 + 节流；分配后立即停                      |
| 一次性迁移漏改读路径             | 迁移前 grep `admin_project` 全量清点；dry-run 差异报表闸门    |

## 8. 验收清单

1. 人派发 → run → 报告 → notice → router 下一轮转达，全链路可追踪。
2. checker auto/ask_first 两条路；proposal 门批准/拒绝/提醒；未归属时不建 task，视图可见、飞书提醒，
   分配后建卡。
3. gate 对话答、任务板答都能恢复；paused 与 ended 两种分支都覆盖。
4. 重启后：租约回收、孤儿 run 处理、队列重建、提醒补发。
5. 同工作区串行、不同工作区并行、插队生效；重复 dispatch/submit 幂等。
6. 环检测阈值 3、等待/瞬时重试豁免；触发后只报一次。
7. 删会话不碰任务；解绑任务删明细 + worker thread，留精简卡。
8. 历史全量进 router，动态块只在尾部；缓存前缀不动。
9. notice 按 `admin_id` 投递；换 thread/删会话仍能看到未读。
10. WS 推送与任务板状态一致；未读/已读语义正确。
11. 指标能从库里直接算出来，不依赖日志文本。

## 9. 与 A/B 的引用

- 表/视图：A §3、§3.1（含 `work.v_checker_pending`）。
- 状态机、run 输入/信封、gate、租约：B §1–§7。
- 队列顺序：B §5.1；看板视图：A §3.1。
- 环检测配置：`task.loop_detection.*`；checker 提醒：`task.reminders.checker_intervals_s`（A §7）。

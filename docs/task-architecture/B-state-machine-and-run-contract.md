# B. 状态机、Run 契约与 Gate（设计稿 v0.3）

> 2026-11-20 · 依赖 A（`work` schema）；本稿定行为，不写代码。
> 名词：Workspace 工作区、Task 任务卡、Run 一次执行、Gate 人工门、Report md 报告。
>
> **2026-11-21 修订（已拍板）**：无 workspace 走占位卡 + worker 初始化；`task.status` 只由
> supervisor 写；router ↔ supervisor 用 `submit_task` 真工具 + ack；supervisor 与 worker 是独立
> invocation；后台事件用 router 尾部中间件注入。细节见 §11。

## 0. 摘要

- `status` 只由 supervisor 代码写；worker 只交信封，router 只发命令。
- worker 是**一次尝试一个私有图**：`start → dev → ver → analyze? → summary`，独立 thread/checkpoint。
- run 在 supervisor 领任务时创建（不是派发时）；`attempt_no` 与 `task.attempt` 同事务更新，同一次尝试只 +1。
- `consult` 执行不落 `work.run`：独立 thread、不改任务状态，结果走 notice/report。
- gate 是库里的持久事实；`interrupt` 只负责暂停那一个 run；恢复用 `Command(resume=...)`，由 supervisor 调 `ainvoke`。
- 队列就是 `status='active'` 的 task 行；同工作区写者串行，全局有并发上限。
- 重试分三层：`RetryPolicy`（瞬时异常/超时）、task attempt（策略失败）、环检测（语义死循环）。
- 通知走 `notice` + router 尾部中间件 + WS；报告原文不进 router。

## 1. 状态机

### 1.1 状态

| status          | 含义          | 备注                     |
|-----------------|-------------|------------------------|
| `proposed`      | 已建卡、待人批准    | ask_first / checker 提议 |
| `active`        | 可调度，或在排队    | 队列来源                   |
| `running`       | 有 live run  | 一个 task 最多一个           |
| `waiting_human` | 有 open gate | run 可能是 paused 或已结束    |
| `blocked`       | 依赖/资源不满足    | 不是排队；要 reason          |
| `completed`     | 成功终态        |                        |
| `failed`        | 失败终态        |                        |
| `cancelled`     | 人取消/拒绝      |                        |

`archived_at` 是独立标志，不在 `status` 里，避免覆盖终态原因。

### 1.2 迁移表

| #   | from            | 事件                   | to                         | 谁          | 守卫/说明                                                                |
|-----|-----------------|----------------------|----------------------------|------------|----------------------------------------------------------------------|
| T1  | —               | 人派发 / auto 建卡 / 运维转交 | `active`                   | 代码         | 工作区有效、归属校验通过                                                         |
| T2  | —               | ask_first 建卡         | `proposed`                 | 代码         | 同时开 `proposal` gate                                                  |
| T3  | `proposed`      | 人批准                  | `active`                   | 代码（人触发）    | gate=answered                                                        |
| T4  | `proposed`      | 人拒绝                  | `cancelled`                | 代码（人触发）    | 保留卡，不删                                                               |
| T5  | `active`        | 拿到并发槽 + writer lease | `running`                  | supervisor | 建 run；`attempt_no = task.attempt+1`、`task.attempt = attempt_no`（同事务） |
| T6  | `active`        | 依赖/资源不满足             | `blocked`                  | supervisor | 写 reason                                                             |
| T7  | `blocked`       | 依赖恢复                 | `active`                   | 代码/人       | 清 reason                                                             |
| T8  | `running`       | run 成功，无后续           | `completed`                | 代码         | envelope=success                                                     |
| T9  | `running`       | run 要人决策             | `waiting_human`            | 代码         | 开 gate                                                               |
| T10 | `running`       | run 失败，可重试且未超限       | `active`                   | 代码         | 不 +1；下次 run 启动时再 +1，带 failure brief                                  |
| T11 | `running`       | run 失败，非重试或超限        | `waiting_human`            | 代码         | 开 `retry` gate                                                       |
| T12 | `running`       | 非重试型硬失败              | `failed`                   | 代码         | 写 reason + notice                                                    |
| T13 | `running`       | 环检测达到阈值              | `waiting_human` 或 `active` | supervisor | 本次 attempt 作废；未超限先重试，超限开 `loop_escalation`                           |
| T14 | `running`       | 人取消（安全点）             | `cancelled`                | 代码         | 不 mid-tool 杀                                                         |
| T15 | `waiting_human` | gate 答复：继续           | `running` 或 `active`       | 代码         | run 还在 → `Command(resume)`；run 已结束 → 新 run                           |
| T16 | `waiting_human` | gate 答复：停止           | `failed`/`cancelled`       | 代码（人触发）    | 保留 gate 答案                                                           |
| T17 | 任一非终态           | 人取消                  | `cancelled`                | 代码         | 安全点                                                                  |
| T18 | 终态              | 人显式重开                | `active`                   | **仅人**     | attempt 归零，旧 run 保留                                                  |
| T19 | 终态              | 归档                   | 加 `archived_at`            | 代码/人       | 不改 status                                                            |

### 1.3 建卡策略

- 配置 `creation_policy`: `auto` | `ask_first`；默认 `ask_first`，工作区 `settings` 可覆盖；本项目部署设 `auto`。
- 人直接派发：已经是人的决定，直接 `active`，不走 `proposed`。
- checker 触发：**只有能解析出 workspace（`app_file_idx` 命中）才建 task**；`ask_first` 用 `proposed` + `proposal`
  gate，`auto` 直接 `active`。解析不到时留在 `log.checker_log`，走视图 + 飞书提醒，不硬造 task（见 C §1.2/§3）。
- 运维转交：已有人的上下文，直接 `active`，`source='ops'`。
- **无 workspace 的新任务**：不能“选”，只能建。`work.task.workspace_id` 非空且带 FK，所以由
  `submit_task` 的代码先建占位 workspace + task（`project_date/project_name` 为 NULL，PG 唯一约束
  允许并存），worker 的 `initialize_project` 再建真实目录并回填坐标；初始化失败落 `failed/blocked`，
  不留一张 active 的假卡。若要求 worker 连 `work.workspace` 行一起建，必须另起 `provision` 执行
  （不落 `work.run`），MVP 不做。

### 1.4 attempt 与重试

- `attempt` 在 run 启动时 +1；`max_attempts` 默认 3。
- run 级失败才作废本次 attempt；worker 图内的 `RetryPolicy` 只处理节点异常/超时，不消耗 attempt。
- 每次重试都带一份 **failure brief**（见 §7.2），由代码生成、专家压缩措辞。
- 非重试型失败（权限、配置缺失、平台不支持）直接 `failed` 或开 `retry` gate，不再盲试。

### 1.5 非法迁移

- 模型/worker 改 status：拒绝并记日志。
- `proposed → running`（跳过批准）、`waiting_human → completed`（跳过答复）、`terminal → running`（跳过重开）：拒绝。
- 一个 task 同时两个 active run、两个 open gate：DB 唯一索引兜底。

## 2. 任务创建与归属

### 2.1 三个入口

| 入口      | source    | 建卡方式                                    | 初始状态                  |
|---------|-----------|-----------------------------------------|-----------------------|
| 人话派发    | `human`   | router 发 `dispatch` 命令                  | `active`              |
| checker | `checker` | 能解析 workspace 才建卡；否则留 `log.checker_log` | `active` / `proposed` |
| 运维转交    | `ops`     | supervisor 直接建                          | `active`              |

三个入口统一建 `work.task`，都带 `origin_thread_id` 和 `source_ref`。checker 解析不到 workspace 时不建 task；
`log.checker_log` 里 `workspace_id is null` 的记录就是待确认提案。

### 2.2 Router 输出：真工具 + 终止 schema

> 2026-11-21 改定：`submit_task` / `answer_gate` / `ask_task` / `cancel_task` 是**真实工具**，
> 由 ToolNode 执行；`RouterReply` 是最后一个 schema 工具，只负责结束本轮。`tool_choice="any"`
> 保证模型不回自由文本；这沿用 `dispatch_chat` 现有模式（见 `agent/develop_main_agent.py:421`）。
> 下面的 JSON 只描述 `RouterReply` / 工具参数的字段，不再是唯一的输出通道。

```json
{
  "task": "new | <task_id> | none",
  "reply": "本轮对用户说的话",
  "commands": [
    {
      "type": "dispatch",
      "workspace_id": "...",
      "task_title": "...",
      "task_goal": "...",
      "acceptance": "...",
      "pipeline": [
        "dev",
        "verify"
      ]
    },
    {
      "type": "answer_gate",
      "gate_id": "...",
      "answer": "..."
    },
    {
      "type": "ask_task",
      "task_id": "...",
      "question": "..."
    }
  ]
}
```

`submit_task` 的 ack（作为 ToolMessage 返回，供模型措辞；也是路由层的成功信号）：

```json
{
  "accepted": true,
  "task_id": "...",
  "workspace_id": "...",
  "status": "queued | running",
  "queue_pos": 1,
  "reason": null
}
```

- `accepted` 以 DB 行为准（task 行已落库且 supervisor 可扫描），进程内 signal 只是快路径；
  `rejected` 带 reason（workspace 不存在/不属于该用户、app_type 不匹配、重复 dispatch）；
  `degraded` 表示 supervisor 未启动，router 不能假装任务在跑。
- 代码校验 `task_id` 属于该 admin/工作区，再写 `work.turn`。
- `task=new` 且有 `dispatch` → 建卡；`task=none` → 纯对话，不建卡。
- `workspace_id` 由 `list_workspaces` 工具选出（或从已有 task 继承），代码校验；`task=new` 时必须有 workspace。
- `task` 指向已有 task 时不要求 `workspace_id`；归属跟随 task。
- router 永远不直接写库。

### 2.3 Turn 与 focus

- 每条人话一轮：`work.turn(thread_id, human_message_id, task_id, assigned_by)`。
- **router 按话题选 task**：候选来自任务板（title/goal/headline/workspace/status）；相关的小追问归属到已有 task，
  只有完全不相关才 `task=new`。focus（该 thread 最近一条 turn）只是提示，不是唯一规则。
- task 可以跨 router thread：`turn` 是 N:M；同一 task 可以在新 thread 里续聊，不需要重开 task/thread。
- 选中 task 且它正在跑：消息写 turn（`consumed_at is null`），到安全点由同一个 run 消费；这就是 inbox，不是新 task。
- “继续/它/那个”有歧义 → router 问一句，不猜。
- 后台事件不写 turn；它自带 `task_id`。

## 3. Run 契约

### 3.1 worker 私有图

```
start（读卡 + 清单 + pipeline）→ 按 pipeline 执行（dev / analysis / verify）→ summary
```

- 一个 run = 一次私有图 invocation；独立 `thread_id = task:<task_id>:run:<run_id>`。
- Router graph 与 supervisor/worker graph 是两次独立 invocation；router 不 `Send` 到 worker，
  也不与 worker 共享 thread/checkpoint。
- supervisor 每次 attempt 一次 graph invocation；driver 只做队列/租约/并发扫描和
  `asyncio.create_task` 调 worker graph，业务迁移在 supervisor 代码与图节点里。
- **worker 图可以 `interrupt()`**：只暂停该 run（checkpoint 留在 run.thread_id）；supervisor 接住，
  把 task 标 `waiting_human`、开 `work.gate`、通知 router/前端；答复后 supervisor 再用同一个 thread
  调 `Command(resume=...)`。worker 仍然不直接与人交流。
- worker 私图是 `start → dev → verify → summary`；没有 `dis_chat` 节点。
  `summary` 只产 summary md；`work.report` 的落库和 completed/failed notice 由 supervisor 完成。
- dev / verify / analysis / summary 各自是 root graph，不把子 Agent 的 state 塞进父图；
  thread 分别为 `...:dev` / `...:verify` / `...:analysis` / `...:summary`，父图只持有
  `task:<task_id>:run:<run_id>`。
- child 的 `interrupt()` 先在 child 返回 `__interrupt__`；父图的执行节点把它转成
  `worker_child_pending`，进入 `child_interrupt` 节点调用父图 `interrupt(payload)`。
  gate 答复后父图恢复，路由回同一个 child，用 `Command(resume=answer)` 继续 child thread。
- consult 直接复用目标 Agent 的原 thread（不新建 consult thread）；解绑时 parent/dev/verify/
  analysis/summary 全部 `adelete_thread`。
- run 行在 supervisor **领任务时**创建（不是派发时）；没有 queued run。
- `consult` 不建 `work.run`，也不新建 thread：直接复用 dev/verify/analysis/summary 的原 thread，
  不消耗 attempt、不改任务状态。
- 图内可以有自己的 `RetryPolicy`；不能写 `work.task`。
- 唯一允许的写：通过代码回调 `request_human`（开 gate）、`heartbeat`（更新 run 进度）、`consume_inbox`
  （把 `work.turn.consumed_*` 回写）。

### 3.2 输入（代码组装，worker 只读）

```json
{
  "mode": "attempt | resume",
  "pipeline": [
    "dev",
    "verify"
  ],
  "task": {
    "task_id": "...",
    "title": "...",
    "goal": "...",
    "constraints": "...",
    "acceptance": "...",
    "attempt": 2,
    "max_attempts": 3,
    "workspace": {
      "workspace_id": "...",
      "app_type": "spark",
      "project_date": "...",
      "project_name": "..."
    }
  },
  "inbox": [
    {
      "kind": "user_followup",
      "text": "...",
      "message_id": "..."
    }
  ],
  "reports": {
    "dev": "report_id",
    "verify": "report_id"
  },
  "failure_brief": {
    "reason": "...",
    "tried": "...",
    "avoid": "..."
  },
  "budgets": {
    "wall_s": 1800,
    "tool_calls": 200
  }
}
```

`pipeline` 是本次要跑的 worker 节点，按顺序执行，`summary` 隐含在最后：

- `dev`：Flink/Java 开发，只允许 `app_type=flink`；
- `analysis`：Spark/Python 分析，只允许 `app_type=spark`；
- `verify`：验证；单独传 `["verify"]` 表示只做重新验证。

为空时按 `app_type` 兜底：flink → `["dev","verify"]`，spark → `["analysis","verify"]`；代码校验不匹配直接拒绝。

`inbox` 由代码从 `work.turn` 里 `consumed_at is null` 的行组装（原文在 `meta.text`）：run 启动时带一份快照；
run 中新增的由安全点的 inbox 节点回调补拉。消费后回写 `consumed_run_id/consumed_at`。`consult` 执行走独立
thread，不落 `work.run`，不推进任务状态。

### 3.3 信封（代码生成，不解析 md）

```json
{
  "run_id": "...",
  "task_id": "...",
  "status": "succeeded | failed | needs_human | cancelled",
  "reports": [
    {
      "kind": "dev|verify|analysis",
      "report_id": "...",
      "content_md": "..."
    }
  ],
  "artifacts": [
    {
      "kind": "file",
      "path": "...",
      "hash": "..."
    }
  ],
  "submitted": false,
  "gate": {
    "kind": "info|submit|verify_manual|retry",
    "question": "...",
    "options": [
      "..."
    ]
  },
  "evidence": {
    "tool_trace_ids": [
      "..."
    ],
    "files_changed": [
      "..."
    ]
  },
  "usage": {
    "tokens_in": 0,
    "tokens_out": 0,
    "tool_calls": 0
  }
}
```

字段来源：

| 字段          | 来源                                    |
|-------------|---------------------------------------|
| `status`    | 图运行结果 / 异常 / 取消                       |
| `submitted` | submit 工具是否真被调用（工具痕迹）                 |
| `gate`      | `request_human` / interrupt 的 payload |
| `reports`   | dev/ver/analysis/summary 节点的 md 输出    |
| `artifacts` | 文件变更/上传工具痕迹                           |
| `usage`     | 现有 token 台账                           |

### 3.4 进度与心跳

- 工具/模型调用前后，中间件更新 `run.heartbeat_at`、`last_step_at`。
- `run.progress`：`{step, phase, checklist_done, checklist_total}`；扫描器和看板共用。
- 不写事件表；进度就是 run 的一行更新。

### 3.5 恢复

- run 还在暂停（gate 对应的 interrupt）：supervisor 调
  `ainvoke(Command(resume=answer), config={"thread_id": run.thread_id})`。
- run 已结束、gate 是在结束后开的（如提交确认）：走 `mode=resume` 的新 run。
- checkpoint 丢失/代码版本不兼容：用卡 + 报告 + gate 答案重建新 run，不硬 resume。
- **checkpoint 按 super-step 存，恢复可能重放最近一步**：submit/upload 必须有幂等键，不能靠“恢复只执行一次”。

### 3.6 报告与摘要

- 每个 run 产出的 md 落 `work.report`，不可变。
- **2026-11-22 修订**：不做专家/版本重建；Supervisor 在 summary 落库后写一条 `work.digest` 投影
  （`input_reports` 为本次报告 ID），任务板与 `ask_task` 仍读 summary。
- `ask_task` 细节通过 `consult` 执行（异步、独立 thread、不落 `work.run`，结果以 notice 回来）。

### 3.7 提交四态与验证已读

`work.submit.submit_mode` 是唯一区分：

| submit_mode             | 场景             | 提交前     |
|-------------------------|----------------|---------|
| `run`                   | 正常开发→验证后自动提交   | 无       |
| `standalone_unverified` | 接口提交，无可用验证     | 警告 gate |
| `standalone_unreviewed` | 接口提交，有验证但未达到已读 | 警告 gate |
| `standalone_reviewed`   | 接口提交，验证已读      | 直接提交    |

“验证已读”只看最新 verify report 的 `viewed_at`：

- `ask_task(target='verify')` 直接标记；
- `ask_task(target='auto'/'summary')` 由 summary Agent 判断 answer 是否包含验证结果，数值指标不算；
- 任务板返回 summary：前端滚到底后开始计时，可见停留 ≥5 秒才上报；只有 summary 的
  `meta.covers_verify=true` 才标记对应 verify report；
- 报告标记写 `viewed_at/viewed_by/viewed_via/read_ms`；`ask_task` 路径 `read_ms=0`。

## 4. Gate 生命周期

### 4.1 类型

| kind              | 场景             | 选项         |
|-------------------|----------------|------------|
| `proposal`        | checker 提议是否建卡 | 开始 / 拒绝    |
| `info`            | worker 缺信息     | 自由文本       |
| `submit`          | 是否提交到集群        | 提交 / 不提交   |
| `verify_manual`   | 深验初报人工确认       | 继续 / 中止    |
| `retry`           | 重试次数耗尽         | 换方案重试 / 停止 |
| `loop_escalation` | 死循环达到阈值        | 换方案重试 / 停止 |

### 4.2 状态

- `open → answered | cancelled`；`expired` 只留给人工/管理操作，**不自动过期**。
- 一个 task 同时最多一个 `open` gate；需要追问时等当前门答完。
- 门是事实：问题、选项、答复、时间、答复人都落库；interrupt 的原始 payload 存
  `work.gate.payload`。router 只读 `question`/短摘要，前端和任务板用 `get_task` 展示 payload 原文
  （尤其是深层验证前的浅层验证结果），避免 router 总结后丢失细节。

### 4.3 答复路径

1. **对话里答**：router 识别归属 → `answer_gate` 命令 → 代码校验 gate 属于该 task/user → 写答复。
2. **任务板答**：REST 直接带 `gate_id` → 代码校验 → 写答复，绕过 router。

答复后由 supervisor 决定：

- run 处于 `paused` 且可恢复 → `Command(resume=...)`，task 回 `running`。
- run 已结束 → task 回 `active`，下次调度起新 run（`mode=resume`）。

### 4.4 提醒

- 打开时写 `remind_policy`（间隔如 10min / 1h / 4h / 24h）和 `next_remind_at`。
- supervisor 的提醒循环到点发：WS 弹窗 + 飞书；`remind_count += 1`，写一条 `reminder` notice。
- 答复即停；永不自动代答；不因超时自动拒绝。

## 5. 并发、租约与队列

### 5.1 队列

- 来源：`work.task where status='active'`。
- 顺序：`pin_next desc, priority desc, enqueued_at asc, task_id`。
- 插队：用户改 `pin_next`/`priority`，落库；看板用 `work.v_workspace_queue` 显示。
- 队列是投影：进程重启后从 task 表重建，见 §6。

### 5.2 租约

| 租约    | key                                | 持有范围             |
|-------|------------------------------------|------------------|
| 工作区写锁 | `workspace:<workspace_id>:writer`  | 同一工作区同一时刻一个写 run |
| 提交锁   | `app:<app_type>:<app_name>:submit` | 提交段；防重复提交        |

- `AppLease` 是运维侧，不动、不交叉检查。
- 租约行有 `expires_at`；supervisor 心跳续租，过期由扫描器回收。
- 默认 `waiting_human` 仍持有工作区写锁（防止半成品被别的任务改）；用户可显式“让出工作区/接管”，接管要二次确认。

### 5.3 并发

- `concurrency.global`：全局同时跑的 run 数；MVP 先 1，后续 2~4。
- `concurrency.per_workspace`：固定 1（写者串行）。
- 多进程部署：`work.lease` 唯一索引 + `SELECT ... FOR UPDATE SKIP LOCKED`/advisory lock 保证一个 task 只被一个实例领走。

### 5.4 幂等

- 一个 task 只能有一个 active run（`uk_run_one_active`）。
- 重复 `dispatch` → 返回既有 task，不新建。
- 提交用 `operation_key = task_id:attempt:submit`；租约 + 已提交产物双重检查。
- 取消是协作式的：置取消标志/取消 asyncio task，在安全点结束，保留 checkpoint。

## 6. 启动与恢复

supervisor 启动时：

1. 收回所有过期 `work.lease`。
2. 扫 `work.task` 非终态，重建可运行集合（队列）。
3. `work.run` 里 `running/paused` 但没有活进程的 → 标 `interrupted`：
    - 有 checkpoint 且版本兼容 → 可 resume；
    - 否则用卡 + 报告 + gate 重建新 run。
    - 恢复 paused run 前先重取 `workspace:<id>:writer`；取不到就挡住该工作区队列，避免 resume 和别的任务同时写。
4. 扫 `work.gate` open 且 `next_remind_at` 已过 → 补提醒。
5. 扫 `work.notice` pending → 前端未读仍在。

## 7. 失败、重试、环

### 7.1 三层

| 层   | 机制                       | 处理                                                                 |
|-----|--------------------------|--------------------------------------------------------------------|
| 节点级 | `RetryPolicy`            | 异常/超时/瞬时失败，同一步重试 2~3 次，不消耗 attempt                                 |
| 任务级 | attempt / `max_attempts` | 策略失败，新 run 带 failure brief；本次 attempt 作废                           |
| 语义级 | 环检测                      | 相同环 hash 连续 N 次（默认 3）→ 取消 + 简报；本次 attempt 作废；超限开 `loop_escalation` |

### 7.2 failure brief

```markdown
[上次尝试]
目标：…
做到：…（文件/产物）
失败：…（错误类别、关键日志、复现命令）
已试过：…（不要重复）
本次要求：…
```

由代码从信封 + 报告 + 工具痕迹生成；专家只负责压缩措辞，不改事实。

### 7.3 环检测接口

- 输入：`log.tool_trace` + `run.progress` + 心跳。
- 判据：`state_digest` 的相同环连续出现 N 次；`wait/poll` 与瞬时重试豁免。
- 算法细节放 C 稿。

## 8. Router 上下文与命令契约

- **历史全量**：同会话 append-only，原样进 prompt；不折叠、不摘要替换。
- **动态尾部**：看板 + pending notice，放在当前用户消息之后（接口不允许则放之前），不进 system、不进历史。
- 看板用 `work.v_task_card` / `work.v_workspace_queue`；只放一行/卡，有预算。
- notice：按 `admin_id` 取 pending → 中间件注入 → 标 `presented`；板上未读直到用户点开/回复；离线走 WS。
  `event_thread_id` 只做展示，不承担归属。
- 工具：`list_workspaces`、`list_tasks`、`get_task`、`ask_task`、`submit_task`、`answer_gate`、`cancel_task`。
- `submit_task` 必须返回 §2.2 的 ack；`work.task.status` 的唯一写者是 supervisor，router 的
  `finalize_turn` 与 worker 的 CVA 都不得写（见 §11.2）。
- 后台事件（任务完成/gate）走 `work.notice` + router 的 `awrap_model_call` 尾部注入；只改本次模型
  请求的 messages，不写 state/history（见 §11.5）。
- `ask_task`：digest 同步优先；细节再起 `consult` 执行（异步 notice，不落 `work.run`）。
- 缓存规则：历史前缀不动；动态块只影响尾部；不许把看板放进 system 或历史中间。

## 9. 验收清单（设计验收，不是代码测试）

1. T1–T19 每条迁移都能对应到一个代码写入点，且没有模型写入。
2. `proposed` 批准/拒绝；checker auto/ask_first 两条路都能走通。
3. gate 从对话答、从任务板答都能恢复同一个 run；run 已结束时能起新 run。
4. 队列顺序、插队、重启重建；同工作区串行；全局上限。
5. 租约过期回收；重复 dispatch/submit 幂等。
6. notice 注入不落历史；缓存前缀不被打断。
7. 报告→digest 版本；`ask_task` 先 digest 后 consult。
8. failure brief 进入下一次 run；attempt 耗尽开 retry 门。
9. 环检测阈值 3、轮询/瞬时重试豁免。
10. 删会话不碰任务；解绑任务删明细和 worker thread，留精简卡。
11. checker 解析不到 workspace 时无 task：视图可见、飞书提醒；确认/新建工作区后才建卡。
12. run 行在领任务时创建；attempt 只 +1 一次；consult 不落 `work.run`。
13. `submit_task` 返回 accepted/queued/running/rejected/degraded 的 ack；accepted 以 DB 行为准，
    进程重启后队列仍能重建。
14. Router 与 supervisor/worker 是独立 invocation；router 不 `Send` 到 worker、不共享 thread。
15. flag 模式下 `finalize_turn` / `update_verification` / `mark_missing` 不写 `task.status`；
    项目列表改从 supervisor 的权威状态投影。
16. 后台事件在模型调用前以尾部块注入；不写历史、不改缓存前缀、不自动切任务。

## 10. 与 A 的对应

| B 的概念  | A 的字段/视图                                                 |
|--------|----------------------------------------------------------|
| 队列     | `work.task.status='active'` + `v_workspace_queue`        |
| 看板     | `v_task_card` / `v_workspace_queue` / `v_workspace_card` |
| 当前 run | `work.task.current_run_id` → `work.run`                  |
| 门      | `work.gate`                                              |
| 进度/心跳  | `work.run.progress / heartbeat_at / last_step_at`        |
| 报告/摘要  | `work.report` / `work.digest`                            |
| 项目状态   | `workspace.status / verify_status / summary`             |
| 运行环境   | `work.run.env`（起跑快照）                                     |
| 通知     | `work.notice`（按 `admin_id`，`event_thread_id` 仅展示）        |
| 归属/收件箱 | `work.turn`（`consumed_at is null` = inbox）               |
| 租约     | `work.lease`                                             |

配置默认值：`creation_policy` 默认 `ask_first`
（本项目部署 `auto`）、`max_attempts=3`、`concurrency.global=1`、`per_workspace=1`、`identical_cycle_threshold=3`、gate 提醒
10min/1h/4h/24h、checker 未归属提醒 1h/4h/24h。不做双写/影子读。

## 11. 2026-11-21 修订细节（已拍板）

### 11.1 新任务没有 workspace

- `work.task.workspace_id` 是 `NOT NULL` + FK，task 不能先于 workspace 存在。`submit_task` 的代码先
  建占位 `work.workspace`（`project_date/project_name` 为 NULL）+ `work.task(status='active')`。
  PG 的 `uk_workspace_coords` 默认 `NULLS DISTINCT`，多个占位可以并存。
- 真正的项目创建在 worker：`initialize_project` 建目录/pom/骨架、跑 `mvn clean install`、拷贝环境，
  成功后 `set_coordinates` 回填坐标；失败则本次 run 落 failed，task 跟着 failed/blocked。
- `submit_task` 的参数二选一：`workspace_id` 或 `workspace_spec`（`app_type/title/description`）；
  两者都缺则 rejected，模型不能凭空编 `workspace_id`。
- `creation_policy=ask_first` 时 task 先 `proposed` + `proposal` gate，批准后才 `active`；`auto` 直接
  `active`。本项目部署用 `auto`。

### 11.2 `task.status` 的唯一写者

- 唯一权威：supervisor 的迁移函数。router 和 worker 都不写 `task.status`。
- 旧写者收口（flag 打开时）：
    - `finalize_turn`（`Tasks/work_registry.py:443`，由 `routers/ai_chat.py:189` 调）：只写 workspace
      summary、verify_status、turn 终点；**不写 task.status**，不再自动建 task。
    - `update_verification`（`Tasks/work_registry.py:331`，由 CVA `agent/code_verify_agent.py:2417` 调）：
      CVA 作为 worker 只写 `workspace.verify_status` / 报告；**不写 task.status**；task 迁移由 supervisor
      按信封做。
    - `mark_missing`：只写 `workspace.status='missing'`；task 的 blocked 走 supervisor 迁移。
- 消费方：`project_status_of` / `v_task_card` / `v_workspace_queue` 读 task.status。项目列表改成从
  supervisor 维护的最新 task 状态投影；chat-only 轮次不产生任何 task 状态。
- 这不是“两套后台链路”的边角：新链路 dispatch 不再 interrupt，`finalize_turn` 默认会把刚建的任务
  写成 completed，supervisor 永远扫不到，所以 Phase 1 必须先收口。

### 11.3 Router ↔ Supervisor：`submit_task` 真工具 + ack

- `submit_task` 是 async 真工具，走 ToolNode；工具函数校验归属/workspace，写 `work.task` + `work.turn`，
  调 supervisor 的 `submit_task(task_id)`；`RouterReply` 终止 schema 负责结束本轮。
- ack：

```json
{
  "accepted": true,
  "task_id": "...",
  "workspace_id": "...",
  "status": "queued | running",
  "queue_pos": 1,
  "reason": null
}
```

- `accepted` 以 DB 行为准；`wait_started` 只做 1~2 秒快路径，超时返回 `queued`，不是失败。
- `rejected`：workspace 不存在/不属于该用户、app_type 不匹配、重复 dispatch；router 直接向用户
  说明，不建卡。
- `degraded`：supervisor 未启动；不能假装任务在跑，router 走旧路径或明确提示。
- 幂等：以 `human_message_id` 为键；重复 `submit_task` 返回既有 task_id，不新建。
- supervisor 侧拿到 task 后 `asyncio.create_task(worker_graph.ainvoke(...))`；同一事件循环，
  worker 用独立 `thread_id=task:<task_id>:run:<run_id>`。

### 11.4 Router graph 与 Supervisor/Worker graph 分开

- Router graph（现有 `develop_main_agent`）只做对话 + 命令；`submit_task` 写库后立即返回，不跑 worker。
- Supervisor 每次 attempt 一次独立 graph invocation：`claim → start → pipeline → summary → finalize`；
  `Send` 只用于一次 run 内并行分支，`Command` 用于阶段迁移和 `request_human → END`。
- 跨 graph 不用 `Send`/`Command`：它们不脱离当前 invocation；router 和 supervisor 通过
  `submit_task` 返回值 + `work.task` 行 + `work.notice` 通信。
- Driver 只负责扫 `status='active'`、租约、并发和启动 invocation；不是业务状态机。

### 11.5 后台事件在 router 轮次中的注入

- worker 完成 → supervisor 写 `work.notice(pending)` + WS。
- router 的 `TaskEventTailMiddleware`（`awrap_model_call`）在每次模型调用前拉 pending notice，
  只改本次 `request.messages` 的尾部，不写 state/history/checkpoint。
- 注入话术要求：保持当前主题不变，不切换焦点，不为事件 task 建 turn；在本次回复末尾告知并询问
  用户是否处理。渲染后标 `presented`；用户点开/回复才 `read`。
- 如果本次模型调用已经结束，事件留到下一轮；不改已经输出的内容。多个事件合并、限条数。

### 11.6 Phase 1 开工顺序（与 D 对应）

1. 旧写者收口（11.2）：先保证 dispatch 出来的 task 不会被 `finalize_turn` 立刻标 completed。
2. Supervisor 骨架 + per-attempt graph 入口 + driver（队列/租约/并发/恢复）。
3. Worker 私有图（先 Flink dev+verify）。
4. Router 的 `submit_task` 真工具 + `RouterReply` 终止 schema + ack。
5. lifespan 启停 + `architecture_enabled`（默认 false，flag 关时不启动 supervisor）。
6. 后台事件中间件属于 Phase 2，但接口在 11.5 先定住。

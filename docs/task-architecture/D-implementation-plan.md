# D. 实施计划（2026-11-20 开干）

> A/B/C 是设计，D 是执行顺序。原则：项目表一次性迁移（B 方案，备份是唯一回滚）；新 supervisor 按工作区灰度。
>
> **2026-11-20 Phase 0 已执行**：`work` schema + 一次性迁移 + 7 个 FK + 删旧表 + 代码切换；
> 备份 `cache/work_migration_backup_20261120_212806.sql`；cluster 回归 23 passed。
> 第一优先闭环：**人派发 → 建 task → supervisor 起 worker 私有图（dev+verify）→ 报告/notice → 提交门 → completed**。
> 第一个 pipeline 先接 **Flink dev+verify**（近期实测过提交）；要换 Spark 只改 pipeline，不动框架。
>
> **2026-11-21 状态更新**：
> - Phase 0/1/2/3 主链路已完成；提交四态、verify-only/submit-only、dev/verify consult 已完成。
> - Phase 1.2 变为：dev/verify/analysis/summary 各自 root graph + 独立 thread；
    > 父图新增 `child_interrupt`，把 child 的 `__interrupt__` 转成父图 gate，答复后 `Command(resume)` 回 child。
> - 单元/集成测试 `63/63`；真实 Postgres checkpointer E2E 已完成（dev→CVA verify→summary，
    > `verify_manual` 暂停/恢复，deep 8/8，consult/unbind 均通过；未提交集群）。
> - 尚未完成：Phase 4.1/4.3/4.4、Phase 5、前端任务板/WS（#14）、真实集群 submit-only/verify-only（#13）、
    > 正式打开 `task_architecture.enabled`、真实 dev `info_inquiry` 中断回归、`MainStateContext` 序列化 warning 收口。

## Phase 0 — schema、一次性迁移、切读写（维护窗）

| #   | 任务                                                                                     | 文件                               |
|-----|----------------------------------------------------------------------------------------|----------------------------------|
| 0.1 | `work` schema + 表 + 视图（A §3/§3.1，含 `v_checker_pending`）                                | `sql/work.sql`                   |
| 0.2 | SQLAlchemy 模型                                                                          | `SPO/work_model.py`              |
| 0.3 | 迁移 + 7 个 FK 重指（dry-run/差异报表，幂等）                                                        | `scripts/migrate_work_schema.py` |
| 0.4 | `ProjectRegistry` → workspace/task；`summary_project`/`ai_chat`/cluster_env 改读 `work.*` | `Tasks/work_registry.py` 等       |
| 0.5 | 开关与配置（`architecture_enabled`；**无** `dual_write`）                                       | `config.yaml.template`           |
| 0.6 | 维护窗执行：停写 → 备份 → 迁移 → 6 FK → 切代码 → 回归 → 删旧表                                             | runbook                          |

验收：

- dry-run：`admin_project` 行数 = workspace 数 = task 数；7 个 FK 全部改指成功；`app_file_idx.project_id` 值不变；
  `work.turn` 冲突清单可解释。
- 维护窗后：项目列表（`verify_status/summary/missing`）、命令、cluster_env 读写、旧后台续跑全部回归；
  `grep admin_project` 已无读路径。
- 旧表已删；`task.architecture_enabled=false`（只关新 supervisor）。

回滚：备份恢复 + 旧代码；迁移脚本可重跑。

## Phase 1 — Supervisor 骨架 + 私有图 + 人派发（已完成）

> **2026-11-21 追加**：先做 1.0 旧写者收口。新链路 dispatch 不 interrupt，`finalize_turn` 会把刚建的
> task 立刻标成 `completed`，supervisor 永远扫不到；1.0 是 1.1 的前置条件。

| #   | 任务                                                                                                                                                            | 文件                                                                                        |
|-----|---------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------|
| 1.0 | 旧写者收口：`finalize_turn` / `update_verification` / `mark_missing` 在 flag 下不写 `task.status`；项目列表改投影                                                               | `Tasks/work_registry.py`、`routers/ai_chat.py`、`agent/code_verify_agent.py`                |
| 1.1 | TaskQueue / RunManager / LeaseManager / Recovery；driver 扫队列、租约、并发、恢复                                                                                          | `Tasks/work_supervisor.py`                                                                |
| 1.2 | 私有图：start → dev → verify → summary；dev/verify/analysis/summary 各自 root graph + 独立 thread；父图 `child_interrupt` 转发 child 中断；summaryAgent 独立 create_agent thread | `agent/work_worker_graph.py`、`agent/work_summary_agent.py`、`agent/prompt/work_summary.md` |
| 1.3 | Router 接新链路（flag 后）：`submit_task` 真工具 + ack、终止 `RouterReply`、建 task/turn                                                                                      | `agent/develop_main_agent.py`                                                             |
| 1.4 | 生命周期启停（flag 关时不启动）                                                                                                                                            | `main.py`                                                                                 |
| 1.5 | `architecture_enabled` 配置（默认 false）                                                                                                                           | `config.yaml.template`                                                                    |

验收：

- 人派发 → `submit_task` 返回 `accepted` + `task_id` + `queued/running`；`work.task`/`work.run`/`work.report` 落库；
  会话不被 worker 阻塞。
- 未开 flag 的用户仍走旧 background 路径（已读 `work.*`）。
- 杀进程重启：租约回收、孤儿 run 标 `interrupted`、paused 写锁重取、队列重建。
- dispatch 轮次结束后 task 仍是 `active`，不会被 `finalize_turn` 标 completed；`update_verification`
  不再写 task.status。
- router 与 supervisor/worker 不共享 invocation/thread；supervisor 用独立 thread
  `task:<task_id>:run:<run_id>`。

## Phase 2 — Gate、Notice、工作卡、提醒（后端已完成；前端 #14 待接）

| #   | 任务                                                                             |
|-----|--------------------------------------------------------------------------------|
| 2.1 | `request_human` 工具 + GateManager；proposal gate                                 |
| 2.2 | NoticeService + router 尾部中间件（看板/notice）+ WS                                    |
| 2.3 | 工作卡 REST（A 的三个视图）+ gate 答复端点；gate 详情返回 `payload` 原文，前端与 router 摘要并排展示          |
| 2.4 | 提醒循环：WS 弹窗 + 飞书（现成通道）；永不代答                                                     |
| 2.5 | checker 入口 + workspace 解析 + `creation_policy`（auto / ask_first）                |
| 2.6 | 未归属 checker：`work.v_checker_pending` + `/checker/app/error` + 飞书提醒；停旧 ops 自动领取 |

验收：

- gate 对话答/任务板答都能恢复；paused 走 `Command(resume)`，ended 起新 run。
- proposal 批准/拒绝/提醒；未读语义正确。
- checker 解析不到 workspace 时不建 task：视图可见、飞书提醒、分配后建卡。
- 历史全量在 prompt，看板/notice 只在尾部，缓存前缀不被打断。

## Phase 3 — 提交、重试、租约、环扫描（已完成；含提交四态）

| #   | 任务                                      |
|-----|-----------------------------------------|
| 3.1 | submit gate + `work.lease`（AppLease 不动） |
| 3.2 | failure brief + attempt + retry gate    |
| 3.3 | WatchdogScanner：心跳、滑窗+游标环检测（阈值 3）、豁免、升级 |
| 3.4 | 同工作区串行、插队、重复 dispatch/submit 幂等         |

验收：

- 同工作区不并行写；不同工作区按全局上限并行。
- 构造一个 A→B→A→B 且状态不变的合成 run，第 3 个相同环触发一次；轮询/瞬时重试不误报。
- 重复提交被租约/幂等键挡住。

## Phase 4 — Digest/专家、analysis、memory

| #   | 任务                                                          |
|-----|-------------------------------------------------------------|
| 4.1 | 专家服务：digest 版本、headline、failure brief 压缩                    |
| 4.2 | `ask_task`：consult 已完成（dev/verify 复用原 thread）；digest 同步优先未做 |
| 4.3 | analysis pipeline（Spark/Python）                             |
| 4.4 | memory/postmortem（二期，可后置）                                   |

验收：

- router 永远看不到报告原文；`ask_task` 能按问题分流。
- digest 带 `input_reports`，报告变更能重建。

## Phase 5 — 旧链路退休

1. 删旧 `Tasks/background_handler.py` 的主图重跑、主图 `Send`/interrupt 派发路径。
2. 旧 `background_broker/registry` 由 supervisor 替代。
3. 旧表已在 Phase 0 删除；这里只做旧链路清理。

验收：全量回归、删会话/解绑语义、worker thread 无泄漏。

## 当前剩余（2026-11-21）

1. **#13 真实集群回归**：submit-only / verify-only；跑完按 app id 清 HDFS/YARN 日志。
2. **#14 前端任务板/WS**：后端 `/task/...` 接口已有，前端尚未接；summary 5 秒已读上报也待接。
3. **Phase 4.1/4.3/4.4**：digest/专家、Spark analysis pipeline、memory/postmortem。
4. **Phase 5**：旧 `background_handler`/broker/registry 与旧 `dis_chat` 链路退休。
5. **正式切 flag**：`task_architecture.enabled` 目前仍是 false；需要测试配置验证后再开。
6. **补真实 dev `info_inquiry` 中断回归**：本次 E2E 只触发了 CVA `verify_manual`。
7. **收 `MainStateContext` Pydantic 序列化 warning**：不影响运行，但日志噪音。

## 不做清单

- 旧表按 B 一次性迁移后删除；旧 checkpoint 不删，只做标记与可控清理。
- 不做双写、影子读、灰度切读。
- 不强制 worker 结构化输出（md + 代码信封）。
- 不把看板/digest 放进 router 的 system 或历史中间。
- 不自动代答任何 gate。
- 不用 AppLease 做我们的锁。
- 不 big-bang 删 `Send`；先 flag、先双轨。

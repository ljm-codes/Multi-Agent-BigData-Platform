# ReAct vs P-full 实验状态（2026-11-24）

> 明天（2026-11-25）做实际集群验证。本文只记录状态，不启动任何模型/集群操作。

## 1. 实际输入口径（以后以此为准）

- **实际 worker 输入**：`tests/react_vs_pipeline/task_pfull_worker.md`，**1390 字** =
  goal 前 1000 字（截在 `type=orde`）+ acceptance 330 字。
- P-full 的 DDA 和 ReAct 的 base 输入都是这一份；ReAct repair 只是在这份后面加编译错误。
- **不要**拿 `task_original.md`（3650 字）或完整 `task_goal`（3000 字）当这轮对照标准：
  它们没到 worker；实际审计以 1390 为准。
- 库里 `work.task.goal` 曾只有 1000 字（`_MAX_DESC` 截断）；生产已修（见 §5），
  但 P-full 的历史行不会回填。若以后要完整输入对照，必须新跑 P-full。

## 2. 两个项目

### P-full（Plan-and-Execute）

- task：`de10e19d-5ffb-4712-9556-f52d2d055234`
- workspace：`4b03e568-d0ef-4b7b-a872-bc8896a390cd`
- 项目：`tmp_code/flink/2026-11-24/itemcf-recommendation-system`
- 任务状态：`completed`；workspace `verify_status=failed`
- CVA：浅层 4/4，深层 6/7（CVA 说是自己测试输入写错，按你的口径不算业务缺陷）
- 未提交集群；Hive 走 HiveServer2 JDBC（你已接受）；冷启动窗口热度（你已接受）
- 已知代码问题（静态审计）：
  - **1h 多商品超时**：`OrderPayTimeoutProcessFunction:38/61-69` 每个 orderId 只存一个
    `OrderPayState`，多商品只有最后一个补 -0.5。
  - order message=取消订单 的 -0.5 未处理（只有 payStatus 取消走 -0.5；实际输入语义不完整，见 §4）。

### ReAct（单 create_agent）

- workspace/project_id：`2b75cb8f-4ddf-4f5f-bc73-f27d8a3858a3` / `itemcf_recommendation`
- 项目：`tmp_code/flink/2026-11-24/itemcf_recommendation`
- 失败首轮：`runs/20261124-214935`，7,073,720 input / 91,901 output；Windows `.bak` 文件锁中断
- repair 轮：`runs/20261124-220731`，1,272,482 input / 11,757 output，134.6s，`complete=true`
- 本地 `mvn test`：**13/13 通过**（自测；不是独立 CVA）
- 本轮只修了 `UserProfile.trim()`（真实业务代码缺陷）和一条自相矛盾的测试断言
- 已知代码问题：
  - order message=取消订单 的 -0.5 未处理（同上）
  - 冷启动是窗口热度；Hive 用 Flink HiveCatalog（实际输入只要求 Hive 分区写入，不是缺陷）
- **不是全新一轮**：这是失败首轮的 repair；报告需标注
- 当前 harness 用 `MemorySaver`，**不能真续跑**；下次长跑若要断点恢复，换 Postgres checkpointer（TODO）

## 3. 实际输入下的审计结论（已修正）

之前拿原始/完整需求扣的三项 **撤回**：

- 冷启动 24h：不在实际 input；两边都窗口热度，**不扣分**；
- Hive 写入机制：实际只要求 Hive 分区写入；P JDBC / ReAct Flink Hive 都满足，**不扣分**；
- userId 回退 userIP：不在实际 input；两边 username-only，**不扣分**。

按实际 1390 字：

- **唯一明确差异**：1h 多商品超时 —— P-full 只补最后一个商品，ReAct 用列表全补；
- order message=取消订单：实际 acceptance 只写“取消订单或放弃支付 -0.5”，没写 message 语义；
  两边 payStatus 取消/放弃都 -0.5，order message +0.4 属于完整 goal，标“条件缺陷”，不按实际判死；
- 其余 acceptance 项两边都满足：编译、JSON、权重、支付 ±0.5、1h、7d/3d、余弦 top10、
  水位线 30s、输出、不提交；
- 测试：P-full 独立 CVA 6/7；ReAct 自测 13/13，存在自评偏差；
- **不能据此说 ReAct 架构更好**：只有一项明确优势，且 ReAct 是 repair + 自测。

## 4. 明天实际集群验证待办

1. 启 VM/集群；确认 Kafka `node1/2/3:9092`、Hive `node1:10000`、YARN `node1:8088`。
2. 先定口径：原任务写“不提交集群”；实际验证若需要提交/跑作业，按你明天的决定执行，
   并使用测试 topic / 测试 Hive 表，不碰生产数据。
3. 两个产物分别验证：
   - P-full `itemcf-recommendation-system`（Hive JDBC、冷启动热度、1h 多商品已知缺陷）
   - ReAct `itemcf_recommendation`（Flink HiveCatalog、1h 多商品列表）
4. 重点观察：Kafka 消费/反序列化、打分、1h 超时（含多商品）、7d/3d 窗口触发、
   Top10/排除已交互、冷启动兜底、Hive dt 分区写入、Kafka 输出结构、不重复提交。
5. 结束后按既有约定清理集群作业（按 app id 删 HDFS 作业文件/YARN 日志；项目文件与 metrics 报告不动）。
6. **预算**：不再自动跑模型；任何 agent 运行先确认预算。实际集群验证只跑已构建产物。

## 5. 本轮修过的生产/harness 问题

- **goal 截断**：`Tasks/work_registry.py` 删除 `_MAX_DESC=1000`；新增 `_text()`，
  `goal/acceptance/constraints/description` 不再截断；`title` 仍 128（列长）、`summary` 1500；
  历史行不回填；`work.turn.meta.text` 的 4000 字审计副本未改。
- **Windows `.bak` 文件锁**：`_change_interval_content` 改为唯一 `.bak/.tmp` + `os.replace` 5 次重试，
  清理失败忽略；`ToolErrorMiddleware` 兜底。根因日志：`log/Tools/data_develop_agent_tools.log:3475`。
- **ReAct harness**：`tests/react_vs_pipeline/`
  - 工具：MA/DDA/DAA/CVA（排除 OM），68 个；MCP；thinking；`max_tokens=16384`；
  - middleware：ToolTrace、ToolCallHistory、ProjectResourceGuard、PerceptionBackground、
    CvaToolGate、CvaUpdateGateway、ToolError、ResourceSeed；
  - 完成闸门要求主类 + 测试；`--create-workspace` / `--seed-resources-from` / `--repair`；
  - CVA 首次 deep 是单 Agent 自动通过（生产是 `ver_manual` 人工，报告要标注）；
  - `MemorySaver`；Postgres checkpointer 待接。

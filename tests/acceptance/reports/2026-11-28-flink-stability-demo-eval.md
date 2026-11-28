# 2026-11-28 Flink 稳定性测试 / 架构 Demo 评估结论

> 原始目的：**just Demo**——演示多 Agent 的开发/验证/提交闭环，不是生产级端到端。
> 本次范围：ItemCF Flink + HBase sink；计划 pilot + stab1-3，实际跑通 stab3 的 dev + 手动提交。
> 结论：**Demo 级达成；端到端未达成。** 停止继续烧测试，保留资产与失败清单。

## 1. 一句话结论

- **Demo 级：达成。** 任务创建、router/worker 分工、CVA 本地验证、提交信息登记、YARN 部署都跑通了。
- **端到端：未达成。** source 在集群上 `AbstractMethodError`，数据没被消费，HBase 0 行；监控和 ops 还误判。
- 因此不是“全部泡沫”：已验证的底座可复用；未验证的 last mile 才是泡沫/待补。

## 2. Demo 级已验证的资产

- 多 Agent 分工：router / worker / CVA / ops；任务板、gate、notice。
- `work.task / work.run / work.turn / work.gate / work.notice` 持久化与恢复。
- CVA 本地 shallow/deep 验证；报告如实说明“未实际提交，提交/日志由运维 Agent 执行”。
- workspace 与 `cluster_env` 资源拷贝/校验；提交命令登记；YARN 部署；runtime monitor 基础。
- 项目工程：HBase sink 代码与单测；HBase 表创建；提交链。
- 关键证据：task `8ed54ff1`、run `4874fc53`、submit `660c20e6`、app `application_1795829002943_0008`。

## 3. 端到端暴露的问题（5 条）

1. **CVA 提交闸门误判（已修源码，待重启）**
   - `run_deep` 曾把 `shallow_result` 清空；闸门要求 shallow+deep 都存在 → 浅层 13/13、深层 20/20 全过仍报“验证未全部通过”。
   - 修复：`Tools/code_verify_agent_tools.py` 不再清空 shallow；`agent/code_verify_agent.py` 不再把缺失 shallow 当失败，并补后台回流判断与日志。
   - 状态：compile + helper 测试通过；**未**做完整 CVA 回归，平台重启后生效。

2. **集群 connector 契约缺失（本次 source 失败根因）**
   - 项目：`flink-connector-kafka:3.1.0-1.18`（unshaded），`BehaviorKafkaDeserializationSchema` import `org.apache.kafka...ConsumerRecord`。
   - 集群：`flink-sql-connector-kafka-3.2.0-1.18.jar`（shaded）。
   - 运行时报 `AbstractMethodError: deserialize(shaded ConsumerRecord, Collector) is abstract`；source task 反复失败，job RESTARTING。
   - 本地 CVA 只跑 mvn，覆盖不到集群 classpath。

3. **runtime monitor 假 RUNNING**
   - 提交记录看到 YARN app `RUNNING` 就认为成功；Flink job 实际 `RESTARTING`，task 0 running / 1 failed。
   - 需要看 job 状态/异常（Flink REST / YARN 日志），不是只看 YARN app state。

4. **ops/checker 误诊**
   - pilot `_0007` 同样 source 失败，ops 诊断成“水位线异常/静默丢弃”，没看到 TM 的 `AbstractMethodError`；pilot 的 0 行不是 HBase sink 的锅。

5. **CVA 报告边界 vs 平台标签**
   - CVA summary 是诚实的：实际提交未执行，提交/重启/查日志由运维 Agent 执行。
   - 平台侧 `verified/reviewed/RUNNING` 是本地/YARN 口径，容易被误读成端到端成功。

## 4. Demo 口径建议

- 可以演示：任务板建任务 → router/worker → dev 改代码 → CVA 本地验证 → 提交信息登记 → YARN 部署。
- 不要演示/不要声称：Kafka 消费、窗口触发、HBase 有数据。
- 如果一定要演示 HBase 数据：先做一次 **oracle 修复**（shaded connector + import），并明确标注“人工修复，不计入架构通过率”。

## 5. 以后优化时的最小闭环（按优先级）

1. **环境事实**：把集群 shaded connector 版本/import 写进项目模板、提示词或 `cluster_env`；不一定需要新工具。
2. **监控**：runtime monitor/ops 增加 Flink job 状态与异常检查（REST/YARN 日志）；不要用 source smoke（占线程、失败重试）。
3. **CVA 修复回归**：重启平台加载修复；补一条“shallow+deep 全过 → 允许提交”的回归。
4. **标准与实验**：先定义 Demo 级 vs 端到端级；基线未通不跑 N 轮；人工修复不计入通过率；架构对比必须同环境、同范围。
5. **可选**：一次 end-to-end oracle run，验证 Kafka→窗口→HBase 真实出数；单独记账。

## 6. 成本、当前状态与停止决定

- 投入：项目周期约 28 天，累计消耗 172.07；本次 Flink 稳定性测试约 3 天。产出：Demo 底座 + 5 条失败清单 + CVA/配置/项目补丁。
- 决定：停止 3-run 计划；不再自动跑测试/改代码；等用户决定是否优化。
- 当前状态：
  - app `_0008` 已 KILLED；`itemcf_stab3` 0 行；`itemcf_stab_pilot` 0 行；Kafka group offset=5。
  - 集群已回滚、关机；HBase/Kafka/YARN 测试产物不保留（本报告为历史记录）。
  - 收尾提交：CVA 闸门修复、runtime monitor 等源码入库；`config.yaml` 为本地忽略文件；`tmp_code` 下 stab pom 补丁不入库。

## 7. 证据索引

- CVA 闸门：`agent/code_verify_agent.py`、`Tools/code_verify_agent_tools.py`
- connector：`tmp_code/flink/2026-11-28/itemcf-hbase-stab3/pom.xml:74-79`、`.../BehaviorKafkaDeserializationSchema.java:12`
- 监控/提交：`Tasks/work_runtime_monitor.py`、`Tasks/work_submit_action.py`
- pilot 误诊：task `a0f7198b`、app `_0007`
- 失败 app：`application_1795829002943_0008`；日志 `log/routers/ai_chat.log`、`log/agent/code_verify_agent.log`

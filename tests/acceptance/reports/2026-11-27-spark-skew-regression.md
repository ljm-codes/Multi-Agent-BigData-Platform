# Spark 倾斜回归（修复后）报告（2026-11-27 晚）

## 结论

- 修复后的平台跑同一 Spark 倾斜场景：**最终提交成功，检查器 clean，独立验收 PASS**。
- 上一轮发现的四个框架缺陷全部端到端验证通过。
- 唯一遗留：Agent 在收到人工答复前仍先探 Hive；根因是 checker task goal 只带
  `check_describe`，没有把项目/源码交给 worker。已补代码（task goal + DAA 提示），
  单测通过，但未在运行中的平台加载；下一次 checker 场景再端到端验证。

## 本轮 ID

- 新应用：`application_1795779669956_0004`（故障，checker 检出）
- workspace：`18319673-c78d-42e1-af7f-1f3bedc4c1a3`
- checker row：`log.checker_log#19`
- checker task/run：`5a897528-6c16-4b06-8bab-cb3da9ccedd5` / `40d58434-5f88-474f-b051-47fdc3bb55b0`
- submit task/run：`793fd2a3-c19f-4817-b7ba-0e1770382c7d` / `2da6edad-6528-4d77-8898-97621214e2e4`
- submit：`24e8899c-66e1-4bf7-a441-4709f77be9f8`
- 修复应用：`application_1795779669956_0005`

## 四个修复的验证

| 修复 | 结果 | 证据 |
| --- | --- | --- |
| checker 不再提前 DONE | 通过 | task 21:52:38 完成，`checker_log#19` 仍 PENDING；21:55:45 submit 成功才 DONE（间隔 3m07s） |
| `code.app_file_idx` 自动更新 | 通过 | 21:55:23 索引已更新为新命令；平台日志无 `different loop` |
| DAA 能读根 README / `.sh` | 通过 | tool_trace：`list_analysis_project_files`、`view_analysis_app_code` 读 `README.md`/`submit.sh`/`spark_skew_job.py` |
| 主文件入口 + CVA 误报 | 通过 | 改的是原 `spark_skew_job.py`；主文件有 `if __name__`；CVA 收尾明确写 L171 入口，浅层 5/5、深层 2/2 |

## 结果

- 修复应用 `_0005`：FINISHED / SUCCEEDED。
- 检查器：`_0005/数据倾斜=clean`（21:56:18 起多轮）。
- 独立验收：输入 sha256 未变；输出 `hot=800000`、`c0..c6=40000`，PASS。
- 校验链路：task/run/gate/report/submit/app/output/oracle 齐全。

## 偏差与遗留

- Agent 在 info gate 前仍先查了 Hive（`get_hive_db`/`get_hive_table_desc`/`get_hive_data_by_table`）；
  用户按用户层口径回答“项目在本目录，先读 README/submit.sh”后，它才用新读工具。
- 根因不是用户提示词，而是 checker→worker 交接：`work_checker._task_fields` 只写
  `check_describe`；`task.source_ref` 也没有源码；`analysis_node`/`dev_node` 只把
  `task_list`、`project_name`、`is_repair` 交给 agent，**把 app_name/source_dir/检查证据丢掉**。
- 已补实际字段：
  - `work_checker._source_ref_for`：source_ref 带 `app_id/app_name/source_type/source_dir/
    commit_cmd/check_type/error_type/check_describe/check_data/error_describe/
    suggest/task_list/project_name/project_date`；
  - `agent/work_worker_graph._copy_source_fields`：dev/analysis 节点把这些字段注入
    `AgentDevelopInputState`；`task_list` 以 `task_list_ops` 注入，避免覆盖主任务清单；
  - `SPO/main_agent_state_model.AgentDevelopInputState` 声明这些字段；
  - DAA/DDA 的 checker/repair 分支把“应用/源码归档/检查证据/错误/建议/修复清单”
    写进首条消息，并明确“先读项目 README/submit.sh，不要先建 Hive 作业”。
- **注意**：`suggest`/`task_list` 是确定性兜底（读项目/源码、定位、重验），不是
  ops-Agent 的真实 `HandoverMsgModel` 诊断（文件/类/方法清单）。要保留 ops 的真实诊断，
  需要 checker 命中后先过 ops-Agent，再建 dev task；这是架构层的选择。
- 验证：字段探针输出 `stage=2, skew_ratio=40.0`、`source_dir=...`、
  `error_describe/suggest/task_list`；单测 `work_checker/work_worker_graph/work_analysis`
  共 39 passed。
- 该补丁未加载到当前平台进程；下一次 checker 场景（或重启后）再端到端验证。
- 当前平台仍是修复后但“补交接前”的代码；集群不需要重启。

## 下一步

- Spark 倾斜收口。
- 下一项：Flink 场景；开始前重启平台加载最新的 checker 交接补丁，集群保持。

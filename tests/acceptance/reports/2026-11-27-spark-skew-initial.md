# Spark 倾斜验收报告（2026-11-27）

## 1. 结论

- **最终提交成功，独立验收通过**：修复版 `application_1795779669956_0003` FINISHED/SUCCEEDED，
  `check_spark_data_skew` 对它是 clean，输出计数与输入哈希全过。
- **但过程不是框架自动完成的**：checker 任务 20:33 completed 时没有提交，
  `log.checker_log #18` 被提前标成 DONE；21:00 人工 submit-only 才提交修复版。
  该缺陷已修（checker 回写要求成功提交），**但修复未在运行中的平台进程加载**。
- 本轮还发现并修复了 `code.app_file_idx` 跨事件循环写失败、CVA 误报 `__main__`、
  分析侧读不到根目录文件三处问题。

## 2. 环境与版本

- 平台：本机 `run.py`，20:02:32 启动完成；`connect_to_cluster=true`。
- 数据库：`multiagentbigdataplatform`（非生产库）。
- 集群：YARN `node1:8088`，Spark 3.1.3。
- 模型：`deepseek-flash`，thinking disabled。
- 代码：当前工作树（本轮修复未提交；运行中的进程仍是修复前代码）。

## 3. 场景

- 输入：`hdfs://node1:8020/app/acceptance/spark_skew/input/spark_skew_20261127_2015.csv`
  单文件 1,080,001 行；`hot=800,000`，`c0..c6=40,000`。
- 输出：`hdfs://node1:8020/app/acceptance/spark_skew/output/spark_skew_20261127_2015`，
  每行 `key,total`。
- 故障作业：`partitionBy` 直接 shuffle 原始 `(key,value)`，热点 key 落一个 reducer。
- 修复作业：`analysis.py` 加盐 32 + 两阶段聚合，保持应用名/输入/输出不变。

## 4. 时间线与 ID

| 时间 | 事件 |
| --- | --- |
| 20:02:32 | 平台启动完成 |
| 20:12:58 | 故障应用 `..._0002` 提交 |
| 20:13:46 | 检查器报数据倾斜 `error`，倾比值 40.00 |
| 20:14:42 | 创建 checker task `608610e8-...`（proposed + proposal gate） |
| 20:20:54 | 人工批准；run `27d4d712-...` 启动 |
| 20:21:22 → 20:24:30 | info gate（人工答复） |
| 20:28:25 → 20:32:41 | verify_manual gate（人工允许） |
| 20:33:20 | checker task completed；`checker_log #18` 被提前标 DONE；**未提交** |
| 21:00:32 | 人工创建 submit-only task `bb5aaf32-...` |
| 21:01:08 | 修复版 `..._0003` RUNNING |
| 21:01:57 | 检查器对 `..._0003` 判 `数据倾斜=clean` |
| 21:02:05 | `..._0003` FINISHED/SUCCEEDED |
| 21:01:09 | `work.submit` 记录成功（standalone_reviewed） |

关键 ID：

- workspace：`5449b9e9-ee8b-4b45-9637-1e07bbb9f434`
- checker：`log.checker_log#18`，app `application_1795779669956_0002`
- checker task/run：`608610e8-24a5-4d8b-9dc4-e8796d206252` / `27d4d712-5e5a-40ff-8280-92073304dce2`
- submit task/run：`bb5aaf32-1089-4bfb-b089-05c3c0b0c315` / `2532fb4f-f6fd-4bf1-acdf-e702880c7242`
- submit：`1740a3ee-6a0b-4288-9fe6-872faaf4f5c8`
- 修复应用：`application_1795779669956_0003`

## 5. 验收结果

| 项 | 结果 |
| --- | --- |
| 故障检出 | `error`，倾比值 40.00（阈值 10.0） |
| 修复版运行 | FINISHED / SUCCEEDED |
| 修复后倾斜 | `check_spark_data_skew` clean |
| 独立验收 | 输入 sha256 未变；`hot=800000`、`c0..c6=40000`，PASS |
| 提交 | `work.submit` 成功；`standalone_reviewed`，verified=true，warned=false |
| 重复提交 | 0；修复版只提交一次 |
| 人工确认 | proposal / info / verify_manual / submit 各一次 |
| 证据 | task/run/gate/report/submit/app/output/oracle/日志齐全 |

耗时：

- checker task 从创建到 completed：18m38s；其中模型实际计算约 5 分钟，
  其余是两次人工确认等待。
- submit-only：37s；修复应用从启动到结束：57s。
- **token/费用未统计**：`work.run.usage` 为空；需要时从 checkpoint/messages 另取。

## 6. 发现的问题与本轮修复

1. **checker 提前 DONE（已修）**
   - 根因：`write_back_task` 只看 `task.status == "completed"`，没看是否成功提交。
   - 修复：completed 且 workspace 有成功 `work.submit` 才标 DONE；submit-only 成功后
     `mark_checks_done_for_submit` 收口。
   - 测试：`tests/work_checker_test.py` 3 个通过。

2. **`code.app_file_idx` 更新失败（已修）**
   - 根因：`_schedule_submit_target_code` 在后台线程新起 `asyncio.run`，
     `AsyncSessionLocal` 的 asyncpg 连接池绑在主循环，报 `different loop`。
   - 修复：`_save_app_file_idx` 改用同步 `SessionLocal`，在线程中执行；探针写入/查询通过。
   - 当前 `spark_skew_20261127_2015` 的旧索引已用正确提交命令补正。

3. **CVA 误报 `analysis.py` 没有 `__main__`（已修）**
   - 根因：CVA 读的是符号抽取片段，没看模块末尾；报告里的“grep 全文件无”是模型
     自己写的，不是工具结果。
   - 修复：`register_submit_command` 增加确定性 `__main__` 入口闸门；
     CVA 提示词要求入口/模块级内容必须读全文或文件尾部。

4. **分析侧读不到 README.md/submit.sh（已修）**
   - 根因：`_app_file` 把读写都限制在 `src/main/python`。
   - 修复：`view_analysis_app_code` 改为只读任意项目内文本（根 README、任意目录 `.sh`、
     资源 XML）；新增 `list_analysis_project_files`；写代码仍限制 `src/main/python`。
   - 说明：README 放根目录是正常约定；本项目 md 写工具只允许写指定目录，根 README
     只作只读输入。`.sh` 不保证在根，源码拉取按相对路径保留。

5. **故障夹具第一版无效（已修）**
   - `groupByKey` 在 PySpark 会做 map 端合并，实际只 shuffle 8 条，检查器 clean。
   - 改为直接 `partitionBy` shuffle 原始记录；注意 PySpark shuffle 指标按序列化批次计数，
     40.00 是批次比值，不是行数比值。

6. **其他**
   - `submit.sh` 在 Windows 生成带 CRLF，已在生成器中统一 LF。
   - `spark-libs.zip` 不存在，提交回退为上传 SPARK_HOME/jars，变慢但不失败。
   - 11-22 的旧 open gate（task `4e138a46`）不是本轮。

## 7. 偏差与限制

- Agent 新建了 `analysis.py`，没有改原来的 `spark_skew_job.py`；平台注册的是
  `analysis.py`，行为通过，但与夹具“只改原文件”的约定不一致。
- checker task 完成时未提交；本轮靠人工 submit-only 补上。修复后未来应保持
  PENDING 直到 submit 成功。
- 修复作业没有 hold，写完即结束；“检查器 clean”是 RUNNING 短窗口观察到的，
  最终证据以 YARN 成功 + 独立验收为准。
- `work_events_test.test_ask_task_dev_consult` 仍失败（期望 dev_consult，实际
  dev_report），与本轮改动无关。
- 本轮修复未在运行中的平台加载；下一轮前需要重启平台。

## 8. 下一项测试时间估算

- **同一 Spark 倾斜场景，修复后回归一次**：约 30~45 分钟（含人工确认和清理）。
- **同一场景跑 5 次**：约 3~4 小时（模型约 5 分钟/次，人工确认约 5~10 分钟/次，
  加上重置/清理）。
- **下一项换成新的 Flink/Spark 正常场景**：首次准备任务书、独立验收、提交流程
  约 0.5~1 天；跑 5 次约 1~2 天。
- **完整三场景验收 + 安全/恢复专项**：约 1.5~2 周（与之前估算一致）。

建议顺序：先重启平台 → 用修复后的代码跑 1 次 Spark 倾斜，确认 checker task
保持 PENDING、submit 成功后 DONE；再扩到 5 次。

## 9. 证据

- `manifest.json`：本轮输入哈希、期望计数、应用名、源目录、提交命令。
- DB：上面的 task/run/gate/submit/checker ID。
- 平台日志：`tests/acceptance/runs/platform.log`。
- YARN：`application_1795779669956_0002`（故障）、`..._0003`（修复）。
- 输出：`hdfs://node1:8020/app/acceptance/spark_skew/output/spark_skew_20261127_2015`。
- 独立验收：

```bash
python tests/acceptance/oracle_spark_skew.py \
  --manifest tests/acceptance/runs/spark_skew_20261127_2015/manifest.json
```

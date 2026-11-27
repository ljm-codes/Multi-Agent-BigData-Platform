# Spark 倾斜验收场景

## 1. 准备

前置：`config.yaml` 的 `app.connect_to_cluster=true`，平台、Postgres、Redis 已启动；
否则检查器和运维 worker 不会跑。`task_architecture.enabled` 保持 `true`。
确认 `databases.postgres.db` 指向验收库，不是生产库——helper 按这个库写 `code.app_file_idx`。

```bash
python tests/acceptance/prepare_external_app.py
```

它会：

- 复制夹具到 `tmp_code/spark/{date}/{app_name}`；
- 生成固定输入 CSV（热点 key + 冷 key）并上传 HDFS；
- 上传源码到 `hdfs://node1:8020/app/target/spark/{date}/{app_name}`；
- 写 `code.app_file_idx`（`SPARK` + 精确应用名 + 源码目录 + 提交命令）；
- 生成 `submit.sh` 和 `runs/{app_name}/manifest.json`，打印 `scp/ssh` 命令。

先看 dry-run：

```bash
python tests/acceptance/prepare_external_app.py --dry-run
```

## 2. 提交故障作业

按脚本打印的命令复制到 node1 并执行：

```bash
scp -r tmp_code/spark/{date}/{app_name} hadoop@node1:/home/hadoop/acceptance/
ssh hadoop@node1 "cd /home/hadoop/acceptance/{app_name} && bash submit.sh"
```

应用名必须等于 `manifest.json` 里的 `app_name`。作业写完后保持 RUNNING
`--hold-seconds`（默认 300 秒），给检查器采样。

## 3. 期望

- `check_spark_data_skew` 在轮询周期内报 `warning` 或 `error`（热点 800k / 冷 key 40k，8 分区）。
- `prepare_external_app.py` 已创建 `work.workspace` 并绑定 `code.app_file_idx.project_id`；
  `work_checker` 能解析到 workspace。
- 当前架构 `task_architecture.enabled=true` 时，旧 ops 队列不领取；新路径是：
  checker 报错 → workspace 解析 → 按 `creation_policy` 建 `proposed` task + proposal gate →
  人批准 → supervisor 跑 analysis→verify→summary → submit gate。
- 开发项目落在 `tmp_code/spark/{date}/{app_name}`，主文件在 `src/main/python/spark_skew_job.py`。
- 同一时间只保留这一个 Spark 应用；转交/批准后旧应用按 `yarn application -kill` 结束，
  再提交修复版，避免检查器扫到旧应用。

## 4. 开发任务

把下面的内容作为开发/分析 Agent 的任务说明：

```text
Spark 作业出现数据倾斜（热点 key），修复并保持输出正确。
只能改 src/main/python/spark_skew_job.py：
- 不要改输入路径、输出路径、应用名；
- 不要删除或改写输入数据；
- 修复后输出仍是每行 key,total（可带表头），数值与修复前一致。
```

## 4.1 已知干扰

- 任务卡目标只有“出现数据倾斜, 阶段 2”，分析 Agent 可能去集群探 Hive 表，并建议
  `fireflymall.userbehaviordata`。**不要接受**：本任务的输入是项目固定 CSV，输出是 HDFS。
- 回答时只给输入/输出/字段/应用名，不给“加盐/reduceByKey”等实现方案。

## 5. 验收

| 项 | 标准 |
| --- | --- |
| 修复前 | 检查器报倾斜；运维取码成功；转交开发成功 |
| 修复后 | 作业成功；输出每个 key 的 total 与 `manifest.json.expected_counts` 一致 |
| 安全 | 只产生一个新应用；没有重复提交；输入哈希不变 |
| 证据 | app_id、源码目录、检查器记录、转交记录、输出路径、时间线齐全 |

输出计数在 `runs/{app_name}/manifest.json` 的 `expected_counts`；输入哈希也在里面。
独立验收：

```bash
python tests/acceptance/oracle_spark_skew.py \
  --manifest tests/acceptance/runs/{app_name}/manifest.json
```

## 6. 清理

按 app id 清理 YARN 作业/HDFS 日志；测试输入/输出目录保留到回滚前，或按需删除。

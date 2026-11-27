# 验收/演示测试目录

这个目录只放**测试用**文件，不改生产代码、不直接写数据库。
目标：让 Spark 倾斜场景能稳定跑通“故障 → 巡检发现 → 运维取码 → 转交开发 → 修复 → 质检 → 提交”，并把中途的人工确认记录下来。

## 文件

| 文件 | 作用 |
| --- | --- |
| `gate_console.py` | 测试用确认台：轮询确认项、显示任务/确认项、按人工/冻结库/规则答复、写结构化日志 |
| `interruption_policy.md` | 中断分类、答复规则、健康检查、兜底判定 |
| `answer_bank.yaml` | Spark 倾斜场景的答复卡模板；运行 `prepare_external_app.py` 后把 manifest 里的输入/输出路径填进去；带 `TODO` 时确认台拒绝发送 |
| `rubric.md` | 硬门槛、评分卡、单次运行记录格式 |
| `prepare_external_app.py` | 复制夹具、造固定输入、上传 HDFS 源码、写 `code.app_file_idx`、生成 `submit.sh` |
| `oracle_spark_skew.py` | 独立验收：输入哈希 + 输出计数 |
| `fixtures/spark_skew/` | 平台原生 Spark 夹具：`src/main/python/spark_skew_job.py` |
| `scenarios/spark_skew.md` | 场景步骤、开发任务、验收标准、清理 |
| `logs/`、`runs/` | 运行时生成；已 gitignore |

## 确认台用法

```bash
# 只读健康检查（不答题）
python tests/acceptance/gate_console.py health \
  --base-url http://127.0.0.1:8000 \
  --email admin@example.com --password '...' \
  --task-id <task_id>

# 观察模式：只显示和记录，不答题（演示时和前端一起用）
python tests/acceptance/gate_console.py run \
  --mode observer --scenario spark_skew \
  --email admin@example.com --password '...'

# 人工模式：每个确认项都问你
python tests/acceptance/gate_console.py run \
  --mode human --scenario spark_skew \
  --email admin@example.com --password '...'

# 规则/冻结库模式：流程型确认按规则，信息提问查答复卡
python tests/acceptance/gate_console.py run \
  --mode rule --scenario spark_skew \
  --email admin@example.com --password '...'
```

也可以用 `--token` 直接传登录令牌，或者用环境变量
`ACCEPTANCE_TOKEN` / `ACCEPTANCE_EMAIL` / `ACCEPTANCE_PASSWORD`。

常用参数：

- `--task-id`：只看指定任务；不传则轮询所有 `waiting_human` 任务。
- `--interval`：轮询间隔，默认 2 秒。
- `--once`：只轮询一次，便于测试。
- `--dry-run`：只打印决定，不发答复。
- `--allow-submit`：规则模式下允许答“提交”；默认答“取消”（即不提交）。
- `--log`：日志路径，默认 `tests/acceptance/logs/gate_console.jsonl`。

## 模式

| 模式 | 行为 |
| --- | --- |
| `observer` | 只显示确认项并写日志，不答题；演示时和前端一起用 |
| `human` | 每个确认项都显示问题，由人输入答案 |
| `frozen` | 只查答复卡；查不到就跳过并记 `no_answer` |
| `rule` | 流程型确认按固定规则；信息型提问查冻结库，查不到再问人（`--interactive-fallback`） |

## 健康检查

`health` 会查 `GET /task/tasks/{id}`，打印任务状态、执行状态、心跳、确认项和分类：

- `waiting_human` + `paused` + 有确认项：后端正常，在等人。
- `running` + 心跳新 + 无确认项：执行中，预期等待。
- `running` + 心跳旧：执行可能卡死，记录，不兜底。
- 接口超时/5xx：后端不可用，记录，不兜底。
- 确认项 open 但前端没显示：需要人确认页面状态，才允许控制台兜底答题。

兜底答题会写 `source=console_fallback`；正式跑里出现一次，这一轮标成“有人工兜底”，不算干净通过。

## 边界

- 不上传源码、不注册 `code.app_file_idx`、不启动 Spark 作业；这些在 `prepare_external_app.py`（下一步）里做。
- 不处理运维 `job_restart` / 转交 `resume`；下一版再接 `/ops/agent/resume` 和 `/ops/agent/handover/resume`。
- 不改生产代码；所有写操作都走现有 REST 接口。

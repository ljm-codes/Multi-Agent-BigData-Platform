# ReAct 单 Agent 实验（ReAct 侧）

用 `create_agent` 把 DDA（Flink/Java）、DAA（Spark/Python）、CVA（验证）的工具放进**同一个上下文**，配一份合并后的系统提示词，开启 thinking，跑与流水线相同的任务。只写测试代码，不接生产主图，不动 supervisor。

## 文件

| 文件 | 作用 |
| --- | --- |
| `extract_task.py` | 从旧会话 checkpoint 恢复完整 `submit_task.task_goal`（历史库里可能只有 1000 字截断版）和原始用户消息 |
| `task_goal.md` | router 当时生成的完整任务目标（2606 字） |
| `task_original.md` | 用户原话（3578 + 72 字，已去掉“没问题”这类确认） |
| `combined_system_prompt.md` | 合并后的 DDA + DAA + CVA 提示词（单 Agent 版：可改业务代码、无人工转交） |
| `react_agent.py` | 工具收集/重命名、CVA state 网关、thinking 模型、`create_agent` |
| `run_react.py` | 跑一次实验，记录 transcript / token / 工具调用数 |

## 工具集

- 注册表取 **MA + DDA + DAA + CVA** 全量，**排除 OM（运维）**；不包含 `checkers`、`work_tools`（submit/list/get/answer gate）等架构工具。
- 同一个工具被多个 Agent 注册时按对象去重；重名的不同工具加前缀：
  - `initialize_project`（DDA） / `daa_initialize_project`（DAA）
  - `info_inquiry`（MA） / `dda_info_inquiry` / `daa_info_inquiry`
  - `register_submit_command`（DDA） / `daa_register_submit_command`
- Maven MCP（`mcp-maven-deps`）工具一并加入。
- 当前总数：**65 个注册工具 + 3 个 MCP 工具 = 68 个**（以 dry-run 输出为准）。
- `run_shallow` / `run_deep` 的返回值是 `{"update": ..., "content": ...}`；生产 CVA 图有网关负责写回 state，`create_agent` 没有。这里用 `CvaUpdateGateway` 还原成 `Command`，否则 `status/shallow_result/deep_result` 会丢。

## 任务输入

默认把 `task_goal.md` 和 `task_original.md` 拼成一条 user message（与生产 `submit_task` 的意图一致：任务目标 + 用户原话）。历史任务的 `work.task.goal` 可能被旧版 `_MAX_DESC=1000` 截断；新任务通道已移除此上限，`goal/acceptance/constraints` 不再截断。

## 运行

```bash
# 只构建 Agent、列工具、不调用模型
python tests/react_vs_pipeline/run_react.py --dry-run

# 正式跑（默认 thinking=on、MCP=on、超时 90 分钟）
python tests/react_vs_pipeline/run_react.py --project-name react-itemcf --timeout 5400
```

可选参数：

- `--project-id <workspace_id>`：有工作区/环境资源时传；`initialize_project` 会回填坐标并尝试拷贝 `cluster_resources`。不传则只做本地初始化，跳过环境配置拷贝。
- `--no-thinking`：关 thinking，用于和 pipeline 的 `thinking: disabled` 做控制变量。
- `--no-mcp`：不加载 Maven MCP，只留注册表工具。
- `--max-resumes`：遇到 `info_inquiry` / gate 时自动答复并 resume 的次数（默认 3）。
- `--date`：默认今天（Asia/Shanghai），决定项目落在 `tmp_code/flink/<date>/`。

产物：

- `runs/<时间戳>/summary.json`：时长、token、工具调用/失败数、中断次数、最终正文。
- `runs/<时间戳>/transcript.json`：完整消息（工具结果超过 20000 字符截断）。
- `runs/<时间戳>/task.md`：本次实际输入。
- 项目目录：`tmp_code/flink/<date>/<project_name>/`。

## 和 pipeline 对比时的注意

1. **P-full 必须用同样的完整输入**。历史 P-full 的 `work.task.goal` 被旧版 `_MAX_DESC=1000` 截断（现已移除）；新任务通道会完整存储 `goal/acceptance/constraints`。重跑 P-full 时直接用完整输入即可，不需要再改 `_MAX_DESC`。
2. **thinking 是变量**。生产 `config.yaml` 的 `model.params.thinking.type` 当前是 `disabled`；本实验默认 `enabled`。要么给 P-full 也开 thinking，要么用 `--no-thinking` 再跑一次 ReAct。
3. **`run_deep` 的人工确认**。生产 CVA 图把深层验证转人工确认；单 Agent 里没有这个人，`run_react.py` 会把 gate 自动答复为允许，并计入 `resumes`。这本身是实验的一部分，不能假装和生产一致。
4. **工具/守卫差异**。本实验只加了 `ToolTraceMiddleware` 和 `ToolCallHistoryGuard`，没有加 DDA 的 `ProjectResourceGuard`；生产 DDA 有它。这是为了让 ReAct 先跑通，报告里要写明。
5. **集群**。只查询环境，不提交集群；`register_submit_command` 只登记，不执行提交。没有集群资源时以本地 Maven 编译/测试为准。
6. **验收标准**。本实验只负责产出项目和 transcript；正确性要按原始需求清单 + 参考实现重叠部分逐项核对，不要拿旧的 2026-11-23 产物当正确答案。

## 已知限制

- 68 个工具放一个上下文会显著增加输入 token；这本身就是实验要观察的成本。
- `info_inquiry` 中断由脚本自动答复，不是真人决策；报告里要把它和“人工介入次数”分开看。
- 单 Agent 可以改业务代码（这是和多智能体最大的区别）；提示词已明确不能为了过测试改断言/删测试，但仍要在报告里核对。

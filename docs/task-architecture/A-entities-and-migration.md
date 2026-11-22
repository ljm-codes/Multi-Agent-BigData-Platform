# A. 实体、表结构与迁移（设计稿 v0.5）

> 2026-11-20 · 本稿只定 schema 与迁移，不写代码。
> **本文的 Workspace 指 `admin_project` 那套开发工作区，不是集群配置侧（cluster_profiles / cluster_env_project_resources）的
project。**
> 新表统一放 `work` schema；`admin_project` / `admin_project_conversation` 一次性迁移后删除（B 方案，不做双写/影子读）。

## 0. 摘要

- 持久实体：`workspace`（工作区）、`task`（任务卡）、`run`（一次执行）、`gate`（人工门）、`report`（md 报告）。
- 派生实体：`digest`（任务级摘要）、`notice`（一行通知）、`turn`（消息归属）、`memory`（复盘/片段）。
- 状态写卡、报告存原文；MVP 不建事件日志：扫描器读 `log.tool_trace` + `work.run` 心跳/进度，审计读卡 + 报告。
- **Workspace 1:N Task**：一个工作区下有 N 个 task，每个 task 只归属一个工作区；配置（环境/资源/命令）归属 workspace，不随
  task 走。
- 工作卡是读模型：`workspace` + `task` + `run` + 未答 gate 的视图，不落库。
- 不变量：一个 task 同时最多一个 open gate、一个 active run；一个工作区同时最多一个 writer lease。
- checker 未解析出 workspace 时不建 task：留在 `log.checker_log`，由视图 + 飞书提醒催人确认；确认后再建 task（见 C §1.2/§3）。
- 删除：删会话只删 router 消息/checkpoint；解绑任务删明细和 worker thread，留精简 task 卡 + workspace 记录。

表清单：

| 表                | 用途                       | MVP    |
|------------------|--------------------------|--------|
| `work.workspace` | 工作区（`admin_project` 的新家） | 是      |
| `work.task`      | 任务卡（权威状态）                | 是      |
| `work.run`       | 一次 worker 私有图执行          | 是      |
| `work.gate`      | 人工门                      | 是      |
| `work.report`    | dev/verify md 原文         | 是      |
| `work.notice`    | 完成/失败/门/提醒通知             | 是      |
| `work.turn`      | 人话→任务归属索引                | 是      |
| `work.lease`     | 工作区写锁 / 提交锁              | 是      |
| `work.submit`    | 提交审计（CVA / 仅提交共用）        | 是      |
| `work.digest`    | 任务级摘要（派生）                | 是（可后置） |
| `work.memory`    | postmortem/片段            | 否（二期）  |

`log.checker_log` 继续存“未归属工作区”的 checker 提案；不新增 proposal 表。

## 1. 实体与关系

```
workspace 1─N task 1─N run 1─N report
                    │       └─ 0..1 open gate
                    ├─ N gate
                    ├─ 1 current digest（历史版本保留）
                    ├─ N notice
                    ├─ N turn ──N:M── thread（会话）
                    └─ N memory
workspace ── 1 project_env / project_resource（配置归属，现有表）
run 0..1 ── 1 lease（owner）
task ── 0..1 current_run
```

术语：

- **Workspace**：工作区。坐标 `(admin_id, app_type, project_date, project_name)` → `tmp_code/...`
  ；拥有代码、命令（`code.app_file_idx.project_id` 还叫这个名，值指向 `workspace_id`）、环境引用。它是项目级的容器，1 个工作区下
  N 个任务。workspace 记录可以先于目录存在；目录缺失用 `status='missing'`。
- **Config**：环境（`cluster_env.project_env`）、资源（`cluster_env.project_resource`）、命令（`code.app_file_idx`）都只挂
  workspace；task 不持有配置，run 只记起跑时的环境快照（`work.run.env`）用于审计。
- **Task**：一次有目标/验收的工作。可跨 router thread（会话）；是归属、调度、记忆、追责的单位。
- **Run**：task 的一次尝试。每个 run 有自己的 worker thread/checkpoint，保留到解绑。
- **Gate**：需要人拍板的问题。库里的事实；`interrupt` 只是私有图暂停手段。
- **Report**：worker 产出的 md 原文，唯一证据；代码不解析。
- **Digest**：专家从本任务全量报告归纳的摘要，带锚点、版本化、可重建；不是事实源。
- **Notice**：面向用户的一行事件（`admin_id`）；router 尾部和任务板用；`event_thread_id` 仅展示。
- **Turn**：一条人话 → 一个 task 的归属索引；未消费的 turn 就是任务 inbox；后台事件自带 task_id，不经过这里。
- **Memory**：任务关闭后的复盘片段；按 workspace/app_type/环境指纹检索。

## 2. 不变量

1. `work.task.workspace_id` 必填；一个工作区可有多 task。
2. 一个 task 同时最多一个 `open` gate（`uk_gate_one_open`）。
3. 一个 task 同时最多一个 active run（`running`/`paused`，`uk_run_one_active`）。
4. 一个工作区同时最多一个 writer lease（`uk_lease_active`）；等待人工默认继续持有。
5. `work.report` 只插入不更新。
6. `status` 只由 supervisor 代码写；worker 只交信封，router 只发命令。
7. 终态用 `status` 表达；归档用 `archived_at` 标，不覆盖终态原因。
8. 命令属于工作区：`code.app_file_idx.project_id` 不变，加 `last_task_id` 仅溯源。
9. checker 未解析出 workspace 时不建 task；留在 `log.checker_log`，人工确认后再建。
10. notice 面向用户（`admin_id`）；`event_thread_id` 只做展示，不能拿它做任务归属。

## 3. DDL

```sql
create schema if not exists work;

-- ============ 工作区 ============
create table if not exists work.workspace
(
    id bigserial primary key,
    workspace_id  varchar(36)  not null unique,
    admin_id      bigint       not null,
    app_type      varchar(16)  not null check (app_type in ('spark', 'flink')),
    project_date  varchar(10),
    project_name  varchar(255),
    title         varchar(128) not null default '',
    description   text         not null default '',
    status        varchar(16)  not null default 'active'
        check (status in ('active', 'missing', 'archived')),
    verify_status varchar(16)  not null default 'unknown'
        check (verify_status in ('unknown', 'passed', 'failed', 'error', 'stale')),
    summary       text         not null default '',
    settings jsonb not null default '{}'::jsonb, -- 工作区级覆盖：creation_policy / concurrency / loop_detection / architecture_enabled
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    archived_at timestamptz,
    constraint uk_workspace_coords unique (admin_id, app_type, project_date, project_name)
);

create index if not exists idx_workspace_owner_time
    on work.workspace (admin_id, updated_at desc);

-- ============ 任务卡 ============
create table if not exists work.task
(
    id bigserial primary key,
    task_id          varchar(36)  not null unique,
    workspace_id     varchar(36)  not null,
    admin_id         bigint       not null,
    title            varchar(128) not null default '',
    goal             text         not null default '',
    constraints      text         not null default '',
    acceptance       text         not null default '',
    status           varchar(20)  not null default 'proposed'
        check (status in ('proposed', 'active', 'running', 'waiting_human',
                          'blocked', 'completed', 'failed', 'cancelled')),
    status_reason    text         not null default '',
    headline         text         not null default '', -- 看板一行；由 notice/digest 回填
    attempt          int          not null default 0,
    max_attempts     int          not null default 3,
    priority         int          not null default 0,
    pin_next         boolean      not null default false,
    source           varchar(16)  not null default 'human'
        check (source in ('human', 'checker', 'ops')),
    source_ref jsonb not null default '{}'::jsonb,
    origin_thread_id varchar(255),
    current_run_id   varchar(36),                      -- 不加 FK，避免循环；代码维护
    enqueued_at timestamptz not null default now(),
    started_at timestamptz,
    finished_at timestamptz,
    archived_at timestamptz,
    legacy_key       varchar(128) unique,              -- 迁移幂等：admin_project:<id>
    legacy jsonb not null default '{}'::jsonb,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    constraint fk_task_workspace foreign key (workspace_id)
        references work.workspace (workspace_id) on delete cascade
);

create index if not exists idx_task_queue
    on work.task (workspace_id, status, priority desc, enqueued_at asc);
create index if not exists idx_task_admin
    on work.task (admin_id, updated_at desc);
create index if not exists idx_task_status
    on work.task (status, updated_at);

-- ============ 执行记录 ============
create table if not exists work.run
(
    id bigserial primary key,
    run_id     varchar(36)  not null unique,
    task_id    varchar(36)  not null,
    attempt_no int          not null,
    thread_id  varchar(255) not null unique,     -- task:<task_id>:run:<run_id>
    status     varchar(16)  not null default 'running'
        check (status in ('running', 'paused', 'ended', 'cancelled', 'failed', 'interrupted')),
    outcome    varchar(16) check (outcome in ('succeeded', 'failed', 'needs_human', 'cancelled')),
    started_at timestamptz,
    ended_at timestamptz,
    heartbeat_at timestamptz,
    last_step_at timestamptz,
    progress jsonb not null default '{}'::jsonb, -- {step, phase, checklist_done, checklist_total, processed_trace_seq, loop_*}
    gate_id    varchar(36),
    error jsonb,
    usage jsonb not null default '{}'::jsonb,
    env jsonb not null default '{}'::jsonb,      -- 起跑时环境快照：profile_id/revision/bundle_hash/contract_id/env_version
    created_at timestamptz not null default now(),
    constraint fk_run_task foreign key (task_id)
        references work.task (task_id) on delete cascade,
    constraint uk_run_attempt unique (task_id, attempt_no)
);

create unique index if not exists uk_run_one_active
    on work.run (task_id) where status in ('running', 'paused');
create index if not exists idx_run_active
    on work.run (status, heartbeat_at);
create index if not exists idx_run_task
    on work.run (task_id, attempt_no desc);

-- consult 执行不落 work.run：它不消耗 attempt、不拿租约，见 B §3.2/C §1.4。

-- ============ 人工门 ============
create table if not exists work.gate
(
    id bigserial primary key,
    gate_id      varchar(36) not null unique,
    task_id      varchar(36) not null,
    run_id       varchar(36),
    kind         varchar(24) not null
        check (kind in ('info', 'submit', 'verify_manual', 'retry',
                        'loop_escalation', 'proposal')),
    question     text        not null,
    options jsonb not null default '[]'::jsonb,
    answer jsonb,
    status       varchar(16) not null default 'open'
        check (status in ('open', 'answered', 'expired', 'cancelled')),
    priority     int         not null default 0,
    remind_policy jsonb not null default '{}'::jsonb,
    remind_count int         not null default 0,
    next_remind_at timestamptz,
    created_at timestamptz not null default now(),
    answered_at timestamptz,
    answered_by  bigint,
    constraint fk_gate_task foreign key (task_id)
        references work.task (task_id) on delete cascade,
    constraint fk_gate_run foreign key (run_id)
        references work.run (run_id) on delete set null
);

create unique index if not exists uk_gate_one_open
    on work.gate (task_id) where status = 'open';
create index if not exists idx_gate_due
    on work.gate (next_remind_at) where status = 'open';

-- ============ 报告 ============
create table if not exists work.report
(
    id bigserial primary key,
    report_id  varchar(36) not null unique,
    task_id    varchar(36) not null,
    run_id     varchar(36) not null,
    kind       varchar(16) not null check (kind in ('dev', 'verify', 'analysis', 'summary')),
    content_md text        not null,         -- 直接存库；text 足够，不设存储列
    meta jsonb not null default '{}'::jsonb, -- anchors / tool_trace ids / artifacts
    viewed_at timestamptz,                   -- 达到已读条件的时间
    viewed_by  bigint,
    viewed_via varchar(16),                  -- ask_task / task_board
    read_ms    int,
    created_at timestamptz not null default now(),
    constraint fk_report_task foreign key (task_id)
        references work.task (task_id) on delete cascade,
    constraint fk_report_run foreign key (run_id)
        references work.run (run_id) on delete cascade
);

create index if not exists idx_report_task
    on work.report (task_id, created_at);

-- 已有库补列
alter table work.report
    add column if not exists viewed_at timestamptz,
    add column if not exists viewed_by bigint,
    add column if not exists viewed_via varchar(16),
    add column if not exists read_ms int;

-- ============ 摘要 ============
-- 2026-11-22 修订：digest 仅由 Supervisor 在 summary 落库后写投影；
-- 不新增专家 Agent、不做报告变更重建。version/input_reports 只记录投影。
create table if not exists work.digest
(
    id bigserial primary key,
    task_id    varchar(36) not null,
    version    int         not null,
    input_reports jsonb not null default '[]'::jsonb, -- report_id 列表
    headline   text        not null default '',
    content_md text        not null default '',
    created_at timestamptz not null default now(),
    constraint fk_digest_task foreign key (task_id)
        references work.task (task_id) on delete cascade,
    constraint uk_digest_version unique (task_id, version)
);

-- ============ 通知 ============
create table if not exists work.notice
(
    id bigserial primary key,
    notice_id       varchar(36) not null unique,
    task_id         varchar(36) not null,
    admin_id        bigint      not null, -- 通知面向用户；从 task/workspace 冗余，便于按用户查
    event_thread_id varchar(255),         -- 事件发生时的 router thread；可空，仅展示
    kind            varchar(16) not null
        check (kind in ('completed', 'failed', 'gate', 'reminder', 'info')),
    headline        text        not null,
    status          varchar(16) not null default 'pending'
        check (status in ('pending', 'presented', 'read')),
    created_at timestamptz not null default now(),
    presented_at timestamptz,
    read_at timestamptz,
    constraint fk_notice_task foreign key (task_id)
        references work.task (task_id) on delete cascade
);

create index if not exists idx_notice_pending
    on work.notice (admin_id, status, created_at);
create index if not exists idx_notice_task
    on work.notice (task_id, created_at desc);

-- ============ 消息归属 ============
create table if not exists work.turn
(
    id bigserial primary key,
    admin_id         bigint       not null,
    thread_id        varchar(255) not null,
    human_message_id varchar(64)  not null,
    task_id          varchar(36)  not null,
    assigned_by      varchar(16)  not null check (assigned_by in ('router', 'focus', 'human')),
    meta jsonb not null default '{}'::jsonb, -- 新消息把原文放 meta.text，供 inbox 组装
    consumed_at timestamptz,                 -- 已被某个 run 消费；NULL = 待消费（inbox）
    consumed_run_id  varchar(36),
    created_at timestamptz not null default now(),
    constraint uk_turn_msg unique (thread_id, human_message_id),
    constraint fk_turn_task foreign key (task_id)
        references work.task (task_id) on delete cascade
);

create index if not exists idx_turn_task
    on work.turn (task_id, created_at);
create index if not exists idx_turn_thread
    on work.turn (thread_id, created_at);
create index if not exists idx_turn_inbox
    on work.turn (task_id, created_at) where consumed_at is null;

-- ============ 租约 ============
create table if not exists work.lease
(
    id bigserial primary key,
    lease_key    varchar(128) not null, -- workspace:<id>:writer / app:<type>:<name>:submit
    owner_run_id varchar(36)  not null,
    task_id      varchar(36)  not null,
    acquired_at timestamptz not null default now(),
    heartbeat_at timestamptz not null default now(),
    expires_at timestamptz not null,
    released_at timestamptz
);

create unique index if not exists uk_lease_active
    on work.lease (lease_key) where released_at is null;
create index if not exists idx_lease_expiry
    on work.lease (expires_at) where released_at is null;

-- ============ 提交记录 ============
create table if not exists work.submit
(
    id bigserial primary key,
    submit_id     varchar(36)  not null unique,
    task_id       varchar(36)  not null,
    workspace_id  varchar(36)  not null,
    run_id        varchar(36),
    admin_id      bigint       not null,
    app_type      varchar(16)  not null check (app_type in ('spark', 'flink')),
    app_name      varchar(255) not null default '',
    submit_mode   varchar(24)  not null
        check (submit_mode in ('run', 'standalone_unverified',
                               'standalone_unreviewed', 'standalone_reviewed')),
    operation_key varchar(128),
    command       text         not null default '',
    verified      boolean      not null default false,
    warned        boolean      not null default false,
    gate_id       varchar(36),
    submitted_by  bigint,
    result jsonb not null default '{}'::jsonb,
    created_at timestamptz not null default now(),
    constraint fk_submit_task foreign key (task_id)
        references work.task (task_id) on delete cascade,
    constraint fk_submit_workspace foreign key (workspace_id)
        references work.workspace (workspace_id) on delete cascade,
    constraint fk_submit_run foreign key (run_id)
        references work.run (run_id) on delete set null,
    constraint uk_submit_operation unique (operation_key)
);

create index if not exists idx_submit_admin
    on work.submit (admin_id, created_at desc);
create index if not exists idx_submit_task
    on work.submit (task_id, created_at desc);
create index if not exists idx_submit_workspace
    on work.submit (workspace_id, created_at desc);
create index if not exists idx_submit_app
    on work.submit (app_type, app_name, created_at desc);

-- ============ 记忆（二期） ============
create table if not exists work.memory
(
    id bigserial primary key,
    memory_id       varchar(36) not null unique,
    workspace_id    varchar(36),
    app_type        varchar(16),
    env_fingerprint varchar(128),
    task_id         varchar(36),
    type            varchar(24) not null
        check (type in ('environment', 'decision', 'pitfall', 'failure_pattern',
                        'success_pattern', 'constraint', 'artifact')),
    content         text        not null,
    evidence jsonb not null default '{}'::jsonb, -- report_ids / tool_trace_ids
    strength        int         not null default 1,
    superseded_by   varchar(36),
    created_at timestamptz not null default now(),
    last_used_at timestamptz
);

create index if not exists idx_memory_scope
    on work.memory (workspace_id, app_type, type, created_at desc);

-- ============ 旧表改动 ============
alter table code.app_file_idx
    add column if not exists last_task_id varchar (36);
-- 仅溯源；命令仍属于工作区

-- checker 未归属工作区：workspace_id 为空时由视图 + 飞书提醒催人确认
alter table log.checker_log
    add column if not exists workspace_id varchar (36),
    add column if not exists assigned_at timestamptz,
    add column if not exists assigned_by bigint;
alter table log.checker_log
    drop constraint if exists fk_checker_workspace;
alter table log.checker_log
    add constraint fk_checker_workspace foreign key (workspace_id)
        references work.workspace (workspace_id) on delete set null;
```

## 3.1 工作卡读模型（视图）

工作卡不是表，是只读投影：工作区头 + 按队列排序的任务列表 + 当前 run 进度 + 未答 gate。不落库，UI/API 直接查。

```sql
-- 单任务卡：状态 + 当前 run + 未答 gate
create or replace view work.v_task_card as
select t.task_id,
       t.workspace_id,
       t.title,
       t.status,
       t.status_reason,
       t.headline,
       t.attempt,
       t.max_attempts,
       t.priority,
       t.pin_next,
       t.enqueued_at,
       t.updated_at,
       r.run_id   as current_run_id,
       r.attempt_no,
       r.status   as run_status,
       r.heartbeat_at,
       r.progress,
       g.gate_id,
       g.kind     as gate_kind,
       g.question as gate_question
from work.task t
         left join work.run r on r.run_id = t.current_run_id
         left join work.gate g on g.task_id = t.task_id and g.status = 'open';

-- 工作区排队：pin_next / running / waiting_human 优先，再按 priority、入队时间
create or replace view work.v_workspace_queue as
select t.*,
       row_number() over (
           partition by t.workspace_id
           order by t.pin_next desc,
               (t.status = 'running') desc,
               (t.status = 'waiting_human') desc,
               t.priority desc,
               t.enqueued_at asc
           ) as queue_pos
from work.task t
where t.status in ('active', 'running', 'waiting_human', 'blocked');

-- 工作区头：标题、坐标、计数
create or replace view work.v_workspace_card as
select w.workspace_id,
       w.admin_id,
       w.app_type,
       w.project_date,
       w.project_name,
       w.title,
       w.status,
       w.verify_status,
       w.summary,
       count(*) filter (where t.status in ('proposed', 'active', 'running', 'waiting_human', 'blocked')) as open_tasks, count(*) filter (where t.status = 'proposed') as proposed_tasks, count(*) filter (where t.status = 'running') as running_tasks, count(*) filter (where t.status = 'waiting_human') as waiting_tasks, w.updated_at
from work.workspace w
         left join work.task t on t.workspace_id = w.workspace_id
where w.archived_at is null
group by w.workspace_id, w.admin_id, w.app_type, w.project_date, w.project_name,
         w.title, w.status, w.verify_status, w.summary, w.updated_at;
```

```sql
-- checker 未归属工作区的提案（视图；UI 仍复用 /checker/app/error）
create or replace view work.v_checker_pending as
select id,
       app_id,
       app_type,
       check_type,
       error_type,
       check_describe,
       repeat_count,
       status,
       check_time,
       create_time,
       workspace_id,
       assigned_at,
       assigned_by
from log.checker_log
where status = 'PENDING'
  and is_solved = false
  and workspace_id is null;
```

- `queue_pos` 就是工作卡上的排队顺序；用户“插队”改 `pin_next`/`priority`，落库，视图自然反映。
- `v_workspace_queue` 不含 `proposed`（不可调度）；头卡用 `proposed_tasks` 单独计数。
- 视图只读；状态仍以 `work.task` 为准。
- `workspace_id` 为空 = 未归属；确认/新建工作区后回填，视图自动消失；飞书提醒扫同一条件。

## 4. 旧表与现有代码的对应

| 现有                                                                                                         | 目标                                   | 处理                                          |
|------------------------------------------------------------------------------------------------------------|--------------------------------------|---------------------------------------------|
| `admin_project`                                                                                            | `work.workspace` + `work.task`       | **一次性迁移后删除**；不做双写                           |
| `admin_project.project_id`                                                                                 | `work.workspace.workspace_id`        | **原值保留**，`app_file_idx` 不用改数据               |
| `admin_project` 的 `status`                                                                                 | `workspace.status` + `task.status`   | `missing`/`archived` 是 workspace 级；映射见 §5.1 |
| `admin_project.verify_status`                                                                              | `work.workspace.verify_status`       | 项目列表直接读                                     |
| `admin_project.summary`                                                                                    | `work.workspace.summary`             | 项目列表直接读；任务摘要另存 task.headline                |
| `admin_project.thread_id`                                                                                  | `work.task.origin_thread_id`         | 直接搬                                         |
| `admin_project_conversation`                                                                               | `work.turn`                          | 迁完删除                                        |
| `code.app_file_idx.project_id`                                                                             | 值不变，指向 `work.workspace.workspace_id` | FK 改指向；列名不改；加 `last_task_id`                |
| `cluster_env` 的 6 张表（project_env/project_resource/config_drift/config_snapshot/verification_run/env_event） | 值不变，FK 改指 `work.workspace`           | 见 §5.3                                      |
| `log.tool_trace`                                                                                           | 不变                                   | 通过 `run.thread_id` join 取 run/task          |
| `AppLease`                                                                                                 | **不动**（运维侧）                          | 我们的工作区写锁/提交锁都用 `work.lease`                 |
| `background_broker/registry`                                                                               | 由 supervisor 替代                      | 旧路径先切到 `work.*`，Phase 5 再删                  |

注：`create_project`（`agent/develop_main_agent.py:261`）只在“新项目 + 首个任务”时调用；已有 workspace 只建 task，
不重复建 workspace。

## 5. 迁移

### 5.1 映射表

| 旧 `admin_project.status` | 新 `workspace.status` | 新 `task.status`                                      | 备注                                  |
|--------------------------|----------------------|------------------------------------------------------|-------------------------------------|
| `active`                 | `active`             | `active`                                             | 继续可调度                               |
| `completed`              | `active`             | `completed`                                          | `finished_at = updated_at`          |
| `failed`                 | `active`             | `failed`                                             | `finished_at = updated_at`          |
| `missing`                | `missing`            | `blocked`                                            | `status_reason='workspace_missing'` |
| `archived`               | `archived`           | `verify_status='passed'` ? `completed` : `cancelled` | 同时 `archived_at = updated_at`       |

`verify_status`、`summary` 分别进 `work.workspace.verify_status/summary`；`start_message_id`、`end_message_id`
进 `task.legacy` 和 `turn.meta`，不丢审计。

### 5.2 迁移 SQL 草案

```sql
-- 1) 工作区：workspace_id 原值保留
insert into work.workspace
(workspace_id, admin_id, app_type, project_date, project_name,
 title, description, status, verify_status, summary,
 created_at, updated_at, archived_at)
select ap.project_id,
       ap.admin_id,
       ap.app_type,
       ap.project_date,
       ap.project_name,
       ap.title,
       ap.description,
       case ap.status
           when 'archived' then 'archived'
           when 'missing' then 'missing'
           else 'active'
           end,
       ap.verify_status,
       coalesce(ap.summary, ''),
       ap.created_at,
       ap.updated_at,
       case when ap.status = 'archived' then ap.updated_at end
from admin_project ap
on conflict
    (workspace_id)
do nothing;

-- 2) 任务：一个旧行 = 一个 task
insert into work.task
(task_id, workspace_id, admin_id, title, goal, constraints, acceptance,
 status, status_reason, headline, source, origin_thread_id,
 enqueued_at, finished_at, archived_at, legacy_key, legacy,
 created_at, updated_at)
select gen_random_uuid()::text, ap.project_id,
       ap.admin_id,
       ap.title,
       ap.description,
       '',
       '',
       case ap.status
           when 'active' then 'active'
           when 'completed' then 'completed'
           when 'failed' then 'failed'
           when 'missing' then 'blocked'
           when 'archived' then (case when ap.verify_status = 'passed' then 'completed' else 'cancelled' end)
           else 'active'
           end,
       case when ap.status = 'missing' then 'workspace_missing' else '' end,
       left(coalesce(ap.summary, ''), 200),
       'human',
       ap.thread_id,
       ap.created_at,
       case when ap.status in ('completed', 'failed') then ap.updated_at end,
       case when ap.status = 'archived' then ap.updated_at end,
       'admin_project:' || ap.id,
       jsonb_build_object(
               'old_status', ap.status,
               'verify_status', ap.verify_status,
               'summary', ap.summary,
               'start_message_id', ap.start_message_id,
               'end_message_id', ap.end_message_id),
       ap.created_at,
       ap.updated_at
from admin_project ap
where not exists (select 1
                  from work.task t
                  where t.legacy_key = 'admin_project:' || ap.id);

-- 3) 会话区间：粗回填（旧表只有区间，没有每条消息）
insert into work.turn
(admin_id, thread_id, human_message_id, task_id, assigned_by, meta, consumed_at, created_at)
select ap.admin_id,
       apc.thread_id,
       apc.start_message_id,
       t.task_id,
       'human',
       jsonb_build_object('end_message_id', apc.end_message_id, 'legacy', true),
       apc.updated_at, -- 历史区间直接标已消费，避免迁移后变成 inbox
       apc.created_at
from admin_project_conversation apc
         join admin_project ap on ap.project_id = apc.project_id
         join work.task t on t.legacy_key = 'admin_project:' || ap.id
on conflict
    (thread_id, human_message_id)
do nothing;
```

注意：第 3 步可能撞 `uk_turn_msg`（同一会话同一开始消息属于多个项目）。迁移时 `do nothing`，冲突清单单独出报表，人工决定归属。

### 5.3 一次性切换（B 方案）

前提：能接受短维护窗；旧表不保留在库；**备份是唯一回滚**。

1. 停写：API、后台 worker、checker/ops 调度全部停；库只读或停服。
2. 备份 `admin_project`、`admin_project_conversation`（pg_dump）。
3. 建 `work` schema、表、视图、`log.checker_log` 新列（§3）。
4. 跑迁移 SQL（§5.2），出差异报表：
    - `admin_project` 行数 = workspace 数 = task 数；
    - `app_file_idx.project_id` 值全部能在 workspace 找到；
    - `turn` 冲突清单可解释。
5. 改 7 个 FK（值不变，只换指向）：
    - `cluster_env.project_env`、`project_resource`、`config_drift`、`config_snapshot`、`verification_run`、
      `env_event` → `work.workspace(workspace_id)`；
    - `code.app_file_idx.project_id` → `work.workspace(workspace_id)`。
6. 切代码：`ProjectRegistry` → workspace/task；`summary_project`、`ai_chat`、`cluster_env`
   服务改读 `work.*`；旧 background 路径先用 `workspace_id`（值等于旧 `project_id`）。
7. 启动，回归：项目列表（`verify_status/summary/missing`）、命令、cluster_env 读写、会话归属、旧后台任务续跑。
8. 删 `admin_project`、`admin_project_conversation`。

不做：双写、影子读、按工作区灰度切读。

### 5.4 回滚

- 旧表已删，**没有切回旧路径的开关**；回滚 = 用第 2 步的备份恢复 + 旧代码。
- 因此第 4 步的 dry-run/差异报表是闸门；对不上就停在停写阶段，不往下走。
- 迁移脚本要幂等（按 `workspace_id`/`legacy_key`），允许在备份恢复后重跑。

## 6. 删除 / 解绑生命周期

| 操作    | 删                                                                        | 留                                                                   |
|-------|--------------------------------------------------------------------------|---------------------------------------------------------------------|
| 删会话   | router 消息/checkpoint、会话 UI                                               | task/run/report/gate/notice/submit/memory、**worker thread**、turn 归属 |
| 解绑任务  | worker thread/checkpoint、report、digest、gate、notice、submit、run、任务级 memory | 精简 task 卡（`archived_at` + 终态）、workspace 记录                          |
| 解绑工作区 | 工作区下所有任务按上一条删明细/worker threads                                           | 每个 task 的精简卡 + 精简 workspace 记录（`archived_at`）；二次确认                  |

解绑任务的执行顺序（先子后父）：

```sql
delete
from work.gate
where task_id = :task_id;
delete
from work.report
where task_id = :task_id;
delete
from work.digest
where task_id = :task_id;
delete
from work.notice
where task_id = :task_id;
delete
from work.memory
where task_id = :task_id; -- 任务级；workspace 级保留
delete
from work.submit
where task_id = :task_id;
delete
from work.run
where task_id = :task_id;
update work.turn
set consumed_at = coalesce(consumed_at, now())
where task_id = :task_id; -- 留归属，清 inbox，避免重开时回放
update work.task
set status         = case when status in ('completed', 'failed') then status else 'cancelled' end,
    archived_at    = now(),
    headline       = :slim_headline,
    status_reason  = coalesce(nullif(status_reason, ''), :slim_reason),
    goal           = '',
    constraints    = '',
    acceptance     = '',
    current_run_id = null,
    pin_next       = false,
    priority       = 0,
    updated_at     = now()
where task_id = :task_id;
```

精简卡保留：`task_id/workspace_id/admin_id/title/status/status_reason/headline/source/attempt/origin_thread_id/
created_at/started_at/finished_at/archived_at/legacy_key/legacy`
；清空 `goal/constraints/acceptance/current_run_id/pin_next/priority`；
`source_ref` 默认保留（checker 溯源）。

每个 run 的父 thread 和 child thread 都要 `checkpointer.adelete_thread(thread_id)`：
`task:<task_id>:run:<run_id>`、`...:dev`、`...:verify`、`...:analysis`、`...:summary`。
现成用例：`routers/ai_chat.py:1302`，内部清 `checkpoints / checkpoint_blobs / checkpoint_writes`。
解绑状态记在 `task.status/archived_at`，不写事件表。

## 7. 配置

```yaml
task:
  architecture_enabled: false      # 新 supervisor 开关；项目表一次性切换不受它控制
  creation_policy: auto            # 本项目测试用；默认 ask_first
  max_attempts: 3
  concurrency:
    global: 1                      # MVP；后续 2~4
    per_workspace: 1
  loop_detection:
    identical_cycle_threshold: 3   # 连续 N 个相同环才判死循环
    window: 50
    waiting_budget_s: 1800
  reminders:
    gate_intervals_s: [ 600, 3600, 14400, 86400 ]
    checker_intervals_s: [ 3600, 14400, 86400 ]  # 未归属工作区的 checker 提案
    channels: [ ws, feishu ]
```

工作区级覆盖写 `work.workspace.settings`，优先级：workspace.settings > 全局配置。

## 8. 已收口

1. schema 用 `work`。
2. 报告正文直接存 `text`；代码侧 2MB 软上限，不加存储列。
3. `work.lease` 独立使用；`AppLease` 是运维侧、层面不同，不动，也不做交叉检查。
4. `adelete_thread` 已确认可用（`routers/ai_chat.py:1302`），按现有用法删 worker thread。
5. `code.app_file_idx.project_id` 保留列名，不再改。
6. 不建 task 级配置引用（原 `config_ref` 已删）：环境/资源/命令归属 workspace；run 起跑时把环境版本快照写进 `work.run.env`。
7. 迁移用 B 方案：一次性迁移 + 改 7 个 FK + 删旧表；不做双写/影子读/灰度切读。
8. checker 未归属工作区时不建 task：留 `log.checker_log`，用 `work.v_checker_pending` 查看 + 飞书提醒；确认后再建。
9. `notice` 按 `admin_id` 查；`event_thread_id` 只做展示，不承担任务归属。
10. run 在 supervisor 领任务时创建：同事务 `attempt_no = task.attempt + 1`、`task.attempt = attempt_no`；不再有 queued run。
11. `consult` 复用 dev/verify/analysis/summary 的原 thread，不落 `work.run`、不新建 thread、不改任务状态。
12. inbox = `work.turn` 中 `consumed_at is null` 的行；安全点消费，不即时改 run。

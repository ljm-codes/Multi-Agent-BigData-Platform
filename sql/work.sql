-- work schema：工作区 / 任务卡 / run / submit / gate / report / notice / turn / lease
-- 依赖：postgresql.sql 已建 log.checker_log、code.app_file_idx
begin;

create schema if not exists work;

-- ============ 工作区 ============
create table if not exists work.workspace
(
    id bigserial primary key,
    workspace_id varchar(36)  not null unique,
    admin_id     bigint       not null,
    app_type     varchar(16)  not null check (app_type in ('spark', 'flink')),
    project_date varchar(10),
    project_name varchar(255),
    title        varchar(128) not null default '',
    description  text         not null default '',
    status       varchar(16)  not null default 'active'
        check (status in ('active', 'missing', 'archived')),
    verify_status varchar(16) not null default 'unknown'
        check (verify_status in ('unknown', 'passed', 'failed', 'error', 'stale')),
    summary      text         not null default '',
    settings jsonb not null default '{}'::jsonb, -- creation_policy / concurrency / loop_detection / architecture_enabled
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
    headline         text         not null default '',
    attempt          int          not null default 0,
    max_attempts     int          not null default 3,
    priority         int          not null default 0,
    pin_next         boolean      not null default false,
    source           varchar(16)  not null default 'human'
        check (source in ('human', 'checker', 'ops')),
    source_ref jsonb not null default '{}'::jsonb,
    origin_thread_id varchar(255),
    current_run_id   varchar(36),
    enqueued_at timestamptz not null default now(),
    started_at timestamptz,
    finished_at timestamptz,
    archived_at timestamptz,
    legacy_key       varchar(128) unique,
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
    progress jsonb not null default '{}'::jsonb, -- step/phase/checklist + processed_trace_seq/loop_*
    gate_id    varchar(36),
    error jsonb,
    usage jsonb not null default '{}'::jsonb,
    env jsonb not null default '{}'::jsonb,      -- 起跑时的 profile/contract 快照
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

-- ============ 提交记录 ============
create table if not exists work.submit
(
    id bigserial primary key,
    submit_id      varchar(36)  not null unique,
    task_id        varchar(36)  not null,
    workspace_id   varchar(36)  not null,
    run_id         varchar(36),
    admin_id       bigint       not null,
    app_type       varchar(16)  not null check (app_type in ('spark', 'flink')),
    app_name       varchar(255) not null default '',
    submit_mode    varchar(24)  not null
        check (submit_mode in ('run', 'standalone_unverified',
                               'standalone_unreviewed', 'standalone_reviewed')),
    operation_key  varchar(128),
    command        text         not null default '',
    verified       boolean      not null default false,
    warned         boolean      not null default false,
    gate_id        varchar(36),
    submitted_by   bigint,
    result         jsonb        not null default '{}'::jsonb,
    created_at     timestamptz  not null default now(),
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
    payload jsonb not null default '{}'::jsonb, -- interrupt() 原始 payload，前端原样展示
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
    content_md text        not null,
    meta jsonb not null default '{}'::jsonb,
    viewed_at  timestamptz,
    viewed_by  bigint,
    viewed_via varchar(16),
    read_ms    int,
    created_at timestamptz not null default now(),
    constraint fk_report_task foreign key (task_id)
        references work.task (task_id) on delete cascade,
    constraint fk_report_run foreign key (run_id)
        references work.run (run_id) on delete cascade
);

create index if not exists idx_report_task
    on work.report (task_id, created_at);

-- ============ 摘要 ============
create table if not exists work.digest
(
    id bigserial primary key,
    task_id    varchar(36) not null,
    version    int         not null,
    input_reports jsonb not null default '[]'::jsonb,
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
    notice_id varchar(36) not null unique,
    task_id   varchar(36) not null,
    admin_id  bigint      not null, -- 通知面向用户，按 admin_id 查
    event_thread_id varchar(255),   -- 事件发生时的 router thread，可空，仅展示
    kind      varchar(16) not null
        check (kind in ('completed', 'failed', 'gate', 'reminder', 'info')),
    headline  text        not null,
    status    varchar(16) not null default 'pending'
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

-- ============ 消息归属 / inbox ============
create table if not exists work.turn
(
    id bigserial primary key,
    admin_id         bigint       not null,
    thread_id        varchar(255) not null,
    human_message_id varchar(64)  not null,
    task_id          varchar(36)  not null,
    assigned_by      varchar(16)  not null check (assigned_by in ('router', 'focus', 'human')),
    meta jsonb not null default '{}'::jsonb, -- 新消息把原文放 meta.text
    consumed_at      timestamptz,            -- NULL = 待消费（inbox）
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
    evidence jsonb not null default '{}'::jsonb,
    strength        int         not null default 1,
    superseded_by   varchar(36),
    created_at timestamptz not null default now(),
    last_used_at timestamptz
);

create index if not exists idx_memory_scope
    on work.memory (workspace_id, app_type, type, created_at desc);

-- ============ 旧表补列 ============
alter table code.app_file_idx
    add column if not exists last_task_id varchar(36); -- 仅溯源；命令仍属于工作区
alter table code.app_file_idx
    drop constraint if exists uk_app_file_project;
alter table code.app_file_idx
    drop constraint if exists fk_app_file_workspace;
alter table code.app_file_idx
    add constraint fk_app_file_workspace foreign key (project_id)
        references work.workspace (workspace_id) on delete set null;

-- checker 未归属工作区：workspace_id 为空时由视图 + 飞书提醒催人确认
alter table log.checker_log
    add column if not exists workspace_id varchar(36),
    add column if not exists assigned_at timestamptz,
    add column if not exists assigned_by bigint;
alter table log.checker_log
    drop constraint if exists fk_checker_workspace;
alter table log.checker_log
    add constraint fk_checker_workspace foreign key (workspace_id)
        references work.workspace (workspace_id) on delete set null;

-- 已有库补列（gate 原文）
alter table work.gate
    add column if not exists payload jsonb not null default '{}'::jsonb;

-- 已有库补列（报告查看状态）
alter table work.report
    add column if not exists viewed_at timestamptz,
    add column if not exists viewed_by bigint,
    add column if not exists viewed_via varchar(16),
    add column if not exists read_ms int;

-- ============ 读模型视图 ============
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
       r.run_id as current_run_id,
       r.attempt_no,
       r.status as run_status,
       r.heartbeat_at,
       r.progress,
       g.gate_id,
       g.kind as gate_kind,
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

-- 工作区头：标题、坐标、验证状态、计数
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
       count(*) filter (where t.status in ('proposed', 'active', 'running', 'waiting_human', 'blocked')) as open_tasks,
       count(*) filter (where t.status = 'proposed') as proposed_tasks,
       count(*) filter (where t.status = 'running') as running_tasks,
       count(*) filter (where t.status = 'waiting_human') as waiting_tasks,
       w.updated_at
from work.workspace w
         left join work.task t on t.workspace_id = w.workspace_id
where w.archived_at is null
group by w.workspace_id, w.admin_id, w.app_type, w.project_date, w.project_name,
         w.title, w.status, w.verify_status, w.summary, w.updated_at;

-- checker 未归属工作区的提案（UI 仍复用 /checker/app/error）
create or replace view work.v_checker_pending as
select id, app_id, app_type, check_type, error_type, check_describe,
       repeat_count, status, check_time, create_time,
       workspace_id, assigned_at, assigned_by
from log.checker_log
where status = 'PENDING' and is_solved = false and workspace_id is null;

commit;

"""
work schema 一次性迁移（B 方案）。

前置：已执行 sql/work.sql（建 work.*、补 log.checker_log/code.app_file_idx 列）。

用法：
    python scripts/migrate_work_schema.py --dry-run
    python scripts/migrate_work_schema.py --apply
    python scripts/migrate_work_schema.py --apply --drop-old

注意：
    - 需要在维护窗内执行；脚本不负责停写。
    - --apply 会迁移数据并重指所有指向 public.admin_project 的 FK；
    - --drop-old 才会删 admin_project / admin_project_conversation；
    - 回滚只能靠执行前的 pg_dump。
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import psycopg
import yaml
from psycopg import sql

ROOT_DIR = Path(__file__).resolve().parent.parent

MIGRATE_SQL = """
-- 1) workspace：workspace_id 原值保留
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
from public.admin_project ap
on conflict (workspace_id) do nothing;

-- 2) task：一个旧行 = 一个 task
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
from public.admin_project ap
where not exists (
    select 1 from work.task t where t.legacy_key = 'admin_project:' || ap.id
);

-- 3) turn：历史区间粗回填，直接标已消费，避免变成 inbox
insert into work.turn
(admin_id, thread_id, human_message_id, task_id, assigned_by, meta, consumed_at, created_at)
select ap.admin_id,
       apc.thread_id,
       apc.start_message_id,
       t.task_id,
       'human',
       jsonb_build_object('end_message_id', apc.end_message_id, 'legacy', true),
       apc.updated_at,
       apc.created_at
from public.admin_project_conversation apc
         join public.admin_project ap on ap.project_id = apc.project_id
         join work.task t on t.legacy_key = 'admin_project:' || ap.id
on conflict (thread_id, human_message_id) do nothing;
"""

STATS_SQL = """
select
    (select count(*) from public.admin_project) as admin_projects,
    (select count(*) from work.workspace) as workspaces,
    (select count(*) from work.task) as tasks,
    (select count(*) from public.admin_project_conversation) as segments,
    (select count(*) from work.turn) as turns,
    (select count(*) from public.admin_project ap
      where not exists (select 1 from work.workspace w where w.workspace_id = ap.project_id)) as missing_workspaces,
    (select count(*) from public.admin_project ap
      where not exists (select 1 from work.task t where t.legacy_key = 'admin_project:' || ap.id)) as missing_tasks,
    (select count(*) from code.app_file_idx a
      left join work.workspace w on w.workspace_id = a.project_id
      where a.project_id is not null and w.workspace_id is null) as orphan_app_files,
    (select count(*) from (
        select thread_id, start_message_id
        from public.admin_project_conversation
        group by 1, 2
        having count(*) > 1
    ) x) as turn_conflicts
"""

FK_SQL = """
select con.conname,
       nsp_tbl.nspname || '.' || rel_tbl.relname as table_name,
       array_agg(att.attname order by att.attnum) as columns,
       con.confdeltype
from pg_constraint con
         join pg_class rel_tbl on rel_tbl.oid = con.conrelid
         join pg_namespace nsp_tbl on nsp_tbl.oid = rel_tbl.relnamespace
         join pg_class rel on rel.oid = con.confrelid
         join pg_namespace nsp on nsp.oid = rel.relnamespace
         join pg_attribute att on att.attrelid = con.conrelid and att.attnum = any (con.conkey)
where con.contype = 'f'
  and nsp.nspname = 'public'
  and rel.relname = 'admin_project'
group by con.conname, nsp_tbl.nspname, rel_tbl.relname, con.confdeltype
order by con.conname
"""

_DELETE_ACTION = {
    "c": "CASCADE",
    "n": "SET NULL",
    "r": "RESTRICT",
    "a": "NO ACTION",
    "d": "SET DEFAULT",
}


def _connect():
    config_path = ROOT_DIR / "config.yaml"
    if not config_path.is_file():
        raise SystemExit(f"找不到配置文件：{config_path}")
    pg = yaml.safe_load(config_path.read_text(encoding="utf-8"))["databases"]["postgres"]
    return psycopg.connect(
        host=pg["host"], port=pg["port"], user=pg["user"],
        password=pg["password"], dbname=pg["db"],
    )


def _require_work_tables(conn) -> None:
    exists = conn.execute(
        "select to_regclass('work.workspace'), to_regclass('work.task'), to_regclass('work.turn')"
    ).fetchone()
    if not all(exists):
        raise SystemExit("work.* 表不存在：先执行 sql/work.sql")


def _print_stats(conn) -> dict:
    row = conn.execute(STATS_SQL).fetchone()
    keys = ["admin_projects", "workspaces", "tasks", "segments", "turns",
            "missing_workspaces", "missing_tasks", "orphan_app_files", "turn_conflicts"]
    stats = dict(zip(keys, row))
    print("[检查] " + "  ".join(f"{k}={v}" for k, v in stats.items()))
    return stats


def _repoint_fks(conn, *, dry_run: bool) -> list[str]:
    rows = conn.execute(FK_SQL).fetchall()
    if not rows:
        print("[FK] 没有指向 public.admin_project 的外键（可能已重指）")
        return []

    planned: list[str] = []
    for conname, table_name, columns, deltype in rows:
        columns = list(columns or [])
        action = _DELETE_ACTION.get(deltype, "NO ACTION")
        target = f"work.workspace(workspace_id)"
        desc = f"{table_name}({', '.join(columns)}) -> {target} ON DELETE {action}"
        planned.append(desc)
        if dry_run:
            continue

        tbl = sql.SQL(".").join(sql.Identifier(part) for part in table_name.split("."))
        conn.execute(sql.SQL("alter table {} drop constraint {}").format(
            tbl, sql.Identifier(conname)))
        conn.execute(sql.SQL(
            "alter table {} add constraint {} foreign key ({}) "
            "references work.workspace(workspace_id) on delete {}"
        ).format(
            tbl,
            sql.Identifier(conname),
            sql.SQL(", ").join(sql.Identifier(c) for c in columns),
            sql.SQL(action),
        ))
    return planned


def _drop_old(conn) -> None:
    conn.execute("drop table if exists public.admin_project_conversation")
    conn.execute("drop table if exists public.admin_project")


def main() -> int:
    parser = argparse.ArgumentParser(description="work schema 一次性迁移（B 方案）")
    parser.add_argument("--dry-run", action="store_true", help="只检查并打印计划（默认）")
    parser.add_argument("--apply", action="store_true", help="执行迁移 + 重指 FK")
    parser.add_argument("--drop-old", action="store_true", help="迁移后删除旧表（需 --apply）")
    args = parser.parse_args()

    if not args.apply:
        args.dry_run = True
    if args.drop_old and not args.apply:
        parser.error("--drop-old 需要同时 --apply")

    with _connect() as conn:
        _require_work_tables(conn)
        if conn.execute("select to_regclass('public.admin_project')").fetchone()[0] is None:
            print("[完成] admin_project 已不存在，迁移已收口")
            return 0
        print("[模式] " + ("DRY RUN" if args.dry_run else "APPLY"))
        stats = _print_stats(conn)

        if args.dry_run:
            for desc in _repoint_fks(conn, dry_run=True):
                print(f"[FK 计划] {desc}")
            if stats["missing_workspaces"] or stats["missing_tasks"]:
                print("[提示] 数据尚未迁移；--apply 会先跑迁移 SQL")
            return 0

        if stats["admin_projects"] == 0:
            print("[提示] admin_project 为空；跳过数据迁移，仍重指 FK")
        else:
            print("[1/4] 迁移 workspace/task/turn")
            conn.execute(MIGRATE_SQL)
        stats = _print_stats(conn)
        if stats["missing_workspaces"] or stats["missing_tasks"]:
            raise SystemExit("迁移后仍有未映射的 admin_project，已回滚")
        if stats["orphan_app_files"]:
            raise SystemExit("code.app_file_idx 存在孤儿 project_id，已回滚")

        print("[2/4] 重指 FK")
        planned = _repoint_fks(conn, dry_run=False)
        for desc in planned:
            print(f"[FK] {desc}")

        if args.drop_old:
            print("[3/4] 删除旧表")
            _drop_old(conn)
        else:
            print("[3/4] 保留旧表（未加 --drop-old）")

        conn.commit()
        print("[4/4] 已提交")
    print("[完成] 迁移结束")
    return 0


if __name__ == "__main__":
    sys.exit(main())

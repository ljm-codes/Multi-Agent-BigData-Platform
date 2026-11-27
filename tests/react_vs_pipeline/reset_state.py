"""run 之间清任务/工作区状态，避免上一轮任务卡被 router 看到。

必须在 app 停止时执行；不动 checkpoint（thread 级证据）和 log.tool_trace。
"""
from __future__ import annotations

import argparse
import shutil
from pathlib import Path

import psycopg
import yaml

ROOT = Path(__file__).resolve().parents[2]
TABLES = [
    "work.turn", "work.digest", "work.memory", "work.report", "work.notice",
    "work.gate", "work.submit", "work.run", "work.task", "work.workspace",
    "work.lease", "public.app_leases", "code.app_file_idx",
    "cluster_env.project_resource", "cluster_env.project_env",
    "cluster_env.config_drift", "cluster_env.verification_run",
    "cluster_env.env_event", "cluster_env.env_conflict",
]


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--cache-target", default="",
                   help="把 cache/agent_cache.db 移到该路径（app 停止时）")
    args = p.parse_args()
    pg = yaml.safe_load((ROOT / "config.yaml").read_text(
        encoding="utf-8"))["databases"]["postgres"]
    with psycopg.connect(host=pg["host"], port=pg["port"], user=pg["user"],
                         password=pg["password"], dbname=pg["db"],
                         autocommit=True) as conn:
        existing = {r[0] for r in conn.execute(
            "select table_schema||'.'||table_name from information_schema.tables"
        ).fetchall()}
        targets = [t for t in TABLES if t in existing]
        conn.execute(f"truncate {', '.join(targets)} restart identity cascade")
        print(f"truncated {len(targets)} tables")
    if args.cache_target:
        src = ROOT / "cache" / "agent_cache.db"
        if src.exists():
            dst = Path(args.cache_target)
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(src), str(dst))
            print(f"moved cache -> {dst}")
        else:
            print("no agent_cache.db to move")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

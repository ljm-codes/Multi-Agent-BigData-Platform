"""汇总一次 run 的 checkpoint token 用量（主线程 + dev/verify/summary）。

用法：
    python tests/react_vs_pipeline/checkpoint_usage.py --out <run>/usage_checkpoint.json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

import psycopg
import yaml
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from Tasks.work_threads import dev_thread_id, summary_thread_id, verify_thread_id  # noqa: E402

# deepseek-flash 错峰价（USD / 1M tokens）
PRICE_CACHE = 0.003
PRICE_INPUT = 0.15
PRICE_OUTPUT = 0.60


def _db_cfg() -> dict:
    cfg = yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8"))
    return cfg["databases"]["postgres"]


def _sum(msgs) -> dict:
    calls = input_tokens = cache_read = output_tokens = 0
    for msg in msgs:
        usage = getattr(msg, "usage_metadata", None)
        if not usage:
            continue
        calls += 1
        input_tokens += int(usage.get("input_tokens") or 0)
        output_tokens += int(usage.get("output_tokens") or 0)
        details = usage.get("input_token_details") or {}
        cache_read += int(details.get("cache_read") or 0)
    uncached = max(0, input_tokens - cache_read)
    cost = (cache_read / 1e6 * PRICE_CACHE
            + uncached / 1e6 * PRICE_INPUT
            + output_tokens / 1e6 * PRICE_OUTPUT)
    return {"calls": calls, "input_tokens": input_tokens,
            "cache_read": cache_read, "uncached_input": uncached,
            "output_tokens": output_tokens,
            "cost_usd_offpeak": round(cost, 6)}


async def collect(task_id: str, run_id: str, main_thread: str) -> dict:
    pg = _db_cfg()
    url = (f"postgresql://{pg['user']}:{pg['password']}@"
           f"{pg['host']}:{pg['port']}/{pg['db']}")
    threads = {
        "main": main_thread,
        "dev": dev_thread_id(task_id, run_id),
        "verify": verify_thread_id(task_id, run_id),
        "summary": summary_thread_id(task_id, run_id),
    }
    out = {"task_id": task_id, "run_id": run_id, "threads": {}}
    total = {"calls": 0, "input_tokens": 0, "cache_read": 0,
             "uncached_input": 0, "output_tokens": 0,
             "cost_usd_offpeak": 0.0}
    async with AsyncPostgresSaver.from_conn_string(url) as saver:
        for name, tid in threads.items():
            if not tid:
                continue
            try:
                tup = await saver.aget_tuple({"configurable": {"thread_id": tid}})
            except Exception as exc:  # noqa: BLE001
                out["threads"][name] = {"thread_id": tid,
                                        "error": f"{type(exc).__name__}: {exc}"}
                continue
            msgs = ((tup.checkpoint or {}).get("channel_values", {})
                    .get("messages") or []) if tup else []
            stats = {"thread_id": tid, **_sum(msgs)}
            out["threads"][name] = stats
            for key in total:
                total[key] += stats.get(key, 0)
    total["cost_usd_offpeak"] = round(total["cost_usd_offpeak"], 6)
    out["total"] = total
    return out


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--task-id", default="")
    p.add_argument("--run-id", default="")
    p.add_argument("--main-thread", default="")
    p.add_argument("--out", required=True)
    args = p.parse_args()
    pg = _db_cfg()
    with psycopg.connect(host=pg["host"], port=pg["port"], user=pg["user"],
                         password=pg["password"], dbname=pg["db"],
                         row_factory=dict_row) as conn:
        if args.task_id:
            task = conn.execute("select * from work.task where task_id = %s",
                                (args.task_id,)).fetchone()
        else:
            task = conn.execute("select * from work.task order by created_at desc "
                                "limit 1").fetchone()
        if task is None:
            raise SystemExit("task not found")
        run_id = args.run_id or task["current_run_id"]
        run = conn.execute("select * from work.run where run_id = %s",
                           (run_id,)).fetchone()
        main_thread = args.main_thread or task["origin_thread_id"]
    report = asyncio.run(collect(task["task_id"], run_id, main_thread))
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2),
                   encoding="utf-8")
    print(json.dumps(report["total"], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

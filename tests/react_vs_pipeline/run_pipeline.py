"""跑一次生产流水线（H-full）任务，记录产物 / token / 工具调用 / 人工门。

用法：
    python tests/react_vs_pipeline/run_pipeline.py --run-id H1 --dry-run
    python tests/react_vs_pipeline/run_pipeline.py --run-id H1 --timeout 5400

数据归档：tests/arch_eval_data/<batch>/runs/<run-id>/，与旧框架的
tests/system_eval_data/ 分开。
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
import yaml
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tests.system_eval.api_client import ApiClient  # noqa: E402
from tests.system_eval.sse import iter_sse  # noqa: E402
TERMINAL = {"completed", "failed", "cancelled"}
FOLLOWUP = "确认。请按你整理的清单创建任务并开始执行；不要只回复说明。"
FOLLOWUP_LIMIT = 3


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _jsonable(value: Any) -> Any:
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    return str(value)


def _db():
    cfg = yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8"))
    pg = cfg["databases"]["postgres"]
    return psycopg.connect(
        host=pg["host"], port=pg["port"], user=pg["user"],
        password=pg["password"], dbname=pg["db"], row_factory=dict_row)


def _interrupt_value(payload: Any) -> Any:
    if isinstance(payload, list) and payload:
        item = payload[0]
        if isinstance(item, dict) and "value" in item:
            return item["value"]
        return item
    if isinstance(payload, dict) and "value" in payload:
        return payload["value"]
    return payload


from tests.react_vs_pipeline.answers import info_replies as _info_replies


def answer_main(value: Any) -> Any:
    """主线程 interrupt 的无人值守答复；submit_task 预览必须回 {'passed': bool}。"""
    if isinstance(value, str):
        return {"passed": True, "reason": None}
    if isinstance(value, dict):
        if isinstance(value.get("info_inquiry"), list):
            return _info_replies(value)
        kind = str(value.get("gate_kind") or value.get("kind") or "")
        if kind == "submit":
            return "no"
        if kind in ("retry", "loop_escalation"):
            return "stop"
        return {"pass": True, "msg": "", "force_terminate": False}
    return {"passed": True, "reason": None}


def answer_gate(kind: str, payload: dict[str, Any]) -> Any:
    if kind == "proposal":
        return "yes"
    if kind == "submit":
        return "no"
    if kind == "info":
        return _info_replies(payload)
    if kind in ("retry", "loop_escalation"):
        return "stop"
    return {"pass": True, "msg": "", "force_terminate": False}


def run_stream(api: ApiClient, prompt: str, run_dir: Path, timeout: float,
               *, thread_id: str | None = None,
               tag: str = "main") -> dict[str, Any]:
    resp = api.chat_stream(prompt, thread_id=thread_id, read_timeout=timeout)
    out: dict[str, Any] = {"thread_id": thread_id, "done": None, "error": None,
                           "interrupt": None, "events": 0}
    name = "events.jsonl" if tag == "main" else f"events_{tag}.jsonl"
    with (run_dir / name).open("w", encoding="utf-8") as f:
        for event, data in iter_sse(resp):
            out["events"] += 1
            f.write(json.dumps({"ts": _now(), "event": event,
                                "data": _jsonable(data)}, ensure_ascii=False) + "\n")
            if event == "meta":
                out["thread_id"] = data.get("thread_id")
            elif event == "interrupt":
                out["interrupt"] = data.get("interrupt")
            elif event == "done":
                out["done"] = data
            elif event == "error":
                out["error"] = data
    resp.close()
    return out


def resume_all(api: ApiClient, thread_id: str, interrupt: Any, run_dir: Path,
               timeout: float) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    current = interrupt
    while current is not None:
        value = _interrupt_value(current)
        answer = answer_main(value)
        entry = {"ts": _now(), "value": _jsonable(value), "answer": _jsonable(answer)}
        try:
            data = api.resume(thread_id, answer, timeout=timeout)
            entry["response"] = _jsonable(data)
            entries.append(entry)
            with (run_dir / "interrupts.jsonl").open("a", encoding="utf-8") as f:
                f.write(json.dumps(entry, ensure_ascii=False) + "\n")
            if not data.get("interrupted"):
                break
            current = data.get("interrupt")
        except Exception as exc:  # noqa: BLE001
            entry["error"] = f"{type(exc).__name__}: {exc}"
            entries.append(entry)
            with (run_dir / "interrupts.jsonl").open("a", encoding="utf-8") as f:
                f.write(json.dumps(entry, ensure_ascii=False) + "\n")
            break
    return entries


def tasks_for_thread(thread_id: str) -> list[dict[str, Any]]:
    with _db() as conn:
        return conn.execute(
            "select * from work.task where origin_thread_id = %s "
            "order by created_at", (thread_id,)).fetchall()


def open_gates(task_ids: list[str]) -> list[dict[str, Any]]:
    if not task_ids:
        return []
    with _db() as conn:
        return conn.execute(
            "select * from work.gate where task_id = any(%s) and status = 'open' "
            "order by created_at", (task_ids,)).fetchall()


def run_rows(task_ids: list[str]) -> list[dict[str, Any]]:
    if not task_ids:
        return []
    with _db() as conn:
        return conn.execute(
            "select * from work.run where task_id = any(%s) order by created_at",
            (task_ids,)).fetchall()


def workspace_of(workspace_id: str) -> dict[str, Any] | None:
    with _db() as conn:
        return conn.execute(
            "select * from work.workspace where workspace_id = %s",
            (workspace_id,)).fetchone()


def reports_of(task_ids: list[str]) -> list[dict[str, Any]]:
    if not task_ids:
        return []
    with _db() as conn:
        return conn.execute(
            "select task_id, run_id, kind, content_md, created_at from work.report "
            "where task_id = any(%s) order by created_at", (task_ids,)).fetchall()


def traces_of(threads: list[str]) -> list[dict[str, Any]]:
    threads = [t for t in threads if t]
    if not threads:
        return []
    with _db() as conn:
        return conn.execute(
            "select thread_id, agent, tool, args, output, status, error, "
            "started_at, finished_at, duration_ms from log.tool_trace "
            "where thread_id = any(%s) order by started_at", (threads,)).fetchall()


def wait_tasks(api: ApiClient, thread_id: str, run_dir: Path,
               timeout: float) -> dict[str, Any]:
    """等任务终态；期间把 waiting_human 的 gate 按策略答掉。"""
    deadline = time.monotonic() + timeout
    started = time.monotonic()
    answered: dict[str, list[Any]] = {}  # gate_id -> [attempts, last_ts]
    tasks: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        tasks = tasks_for_thread(thread_id)
        if tasks:
            break
        if time.monotonic() - started > 60:
            return {"error": "task_not_created", "tasks": []}
        time.sleep(2)

    while time.monotonic() < deadline:
        tasks = tasks_for_thread(thread_id)
        ids = [t["task_id"] for t in tasks]
        for gate in open_gates(ids):
            gid = str(gate["gate_id"])
            attempts, last = answered.get(gid, [0, 0.0])
            if attempts and time.monotonic() - last < 60:
                continue
            if attempts >= 3:
                continue
            answered[gid] = [attempts + 1, time.monotonic()]
            kind = str(gate.get("kind") or "info")
            answer = answer_gate(kind, gate.get("payload") or {})
            entry = {"ts": _now(), "gate_id": gid, "task_id": gate["task_id"],
                     "kind": kind, "question": gate.get("question"),
                     "answer": _jsonable(answer), "attempt": attempts + 1}
            try:
                api.post(f"/task/gates/{gid}/answer", json={"answer": answer},
                         timeout=120)
                entry["ok"] = True
            except Exception as exc:  # noqa: BLE001
                entry["ok"] = False
                entry["error"] = f"{type(exc).__name__}: {exc}"
            with (run_dir / "gates.jsonl").open("a", encoding="utf-8") as f:
                f.write(json.dumps(entry, ensure_ascii=False) + "\n")
            time.sleep(1)

        if tasks and all(str(t["status"]) in TERMINAL for t in tasks):
            return {"tasks": tasks}
        time.sleep(5)
    return {"error": "timeout", "tasks": tasks}


def collect(api: ApiClient, thread_id: str, wait: dict[str, Any]) -> dict[str, Any]:
    tasks = wait.get("tasks") or []
    ids = [t["task_id"] for t in tasks]
    runs = run_rows(ids)
    workspaces = {}
    for task in tasks:
        ws = workspace_of(task["workspace_id"])
        if ws:
            workspaces[task["workspace_id"]] = ws
    threads = [thread_id] + [str(r["thread_id"]) for r in runs]
    result = {
        "thread_id": thread_id,
        "tasks": _jsonable(tasks),
        "runs": _jsonable(runs),
        "workspaces": _jsonable(list(workspaces.values())),
        "reports": _jsonable(reports_of(ids)),
        "tool_traces": _jsonable(traces_of(threads)),
        "wait_error": wait.get("error"),
    }
    try:
        result["history"] = api.history(thread_id)
    except Exception as exc:  # noqa: BLE001
        result["history"] = {"error": f"{type(exc).__name__}: {exc}"}
    return result


def archive_projects(result: dict[str, Any], run_dir: Path) -> list[dict[str, Any]]:
    """把本轮产物移出 tmp_code，避免下一轮复用/覆盖同名目录。"""
    moves = []
    for ws in result.get("workspaces") or []:
        name, date = ws.get("project_name"), ws.get("project_date")
        if not name or not date:
            continue
        src = ROOT / "tmp_code" / str(ws.get("app_type") or "flink") / date / name
        if not src.is_dir():
            continue
        dst = run_dir / "project"
        if dst.exists():
            shutil.rmtree(dst)
        shutil.move(str(src), str(dst))
        moves.append({"from": str(src), "to": str(dst)})
    return moves


def write_usage_totals(summary: dict[str, Any]) -> dict[str, Any]:
    base_keys = ("input_tokens", "output_tokens", "total_tokens")
    totals = {key: 0 for key in base_keys}
    for run in summary.get("runs") or []:
        usage = run.get("usage") or {}
        for key in base_keys:
            try:
                totals[key] += int(usage.get(key) or 0)
            except (TypeError, ValueError):
                pass
    done = (summary.get("stream") or {}).get("done") or {}
    for key in ("usage", "usage_total"):
        if not isinstance(done.get(key), dict):
            continue
        for sub in base_keys:
            out_key = f"router_{key}_{sub}"
            totals[out_key] = totals.get(out_key, 0)
            try:
                totals[out_key] += int(done[key].get(sub) or 0)
            except (TypeError, ValueError):
                pass
    return totals


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--task-file", default=str(HERE / "task_original.md"))
    p.add_argument("--batch-dir", default="")
    p.add_argument("--base-url", default="http://127.0.0.1:8000")
    p.add_argument("--email", default="pilot@example.com")
    p.add_argument("--password", default="Pilot@2026!")
    p.add_argument("--timeout", type=float, default=5400)
    p.add_argument("--dry-run", action="store_true")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    task_text = Path(args.task_file).read_text(encoding="utf-8").strip()
    batch = Path(args.batch_dir) if args.batch_dir else (
        ROOT / "tests" / "arch_eval_data" /
        f"{datetime.now().strftime('%Y-%m-%d')}-pilot")
    run_dir = batch / "runs" / args.run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "task.md").write_text(task_text, encoding="utf-8")

    api = ApiClient(args.base_url)
    api.login(args.email, args.password)
    print(f"[api] login ok user={api.user}")
    if args.dry_run:
        print(f"[dry-run] endpoints ok, task={len(task_text)} chars, out={run_dir}")
        return 0

    started = time.monotonic()
    summary: dict[str, Any] = {"run_id": args.run_id, "started_at": _now(),
                               "task_chars": len(task_text), "batch": str(batch)}
    try:
        stream = run_stream(api, task_text, run_dir, args.timeout)
        summary["stream"] = stream
        summary["terminal_events"] = [
            e for e in (stream.get("done"), stream.get("error")) if e
        ]
        if stream.get("thread_id"):
            summary["thread_id"] = stream["thread_id"]
            last_output = ((stream.get("done") or {}).get("output_msg") or "").strip()
            if stream.get("interrupt") is not None:
                entries = resume_all(
                    api, stream["thread_id"], stream["interrupt"], run_dir,
                    args.timeout)
                summary["interrupts"] = entries
                for entry in reversed(entries):
                    response = entry.get("response") or {}
                    if str(response.get("output_msg") or "").strip():
                        last_output = str(response["output_msg"]).strip()
                        break
            followups: list[dict[str, Any]] = []
            for i in range(1, FOLLOWUP_LIMIT + 1):
                if tasks_for_thread(stream["thread_id"]):
                    break
                if not last_output:
                    break
                print(f"[followup] {i}: 确认并继续")
                fp = run_stream(api, FOLLOWUP, run_dir, args.timeout,
                                thread_id=stream["thread_id"],
                                tag=f"followup{i}")
                followups.append(fp)
                last_output = ((fp.get("done") or {}).get("output_msg") or "").strip()
                if fp.get("interrupt") is not None:
                    entries = resume_all(
                        api, stream["thread_id"], fp["interrupt"], run_dir,
                        args.timeout)
                    fp["interrupts"] = entries
                    for entry in reversed(entries):
                        response = entry.get("response") or {}
                        if str(response.get("output_msg") or "").strip():
                            last_output = str(response["output_msg"]).strip()
                            break
                stream = fp
            summary["followups"] = followups
            wait = wait_tasks(api, stream["thread_id"], run_dir, args.timeout)
            summary["wait"] = _jsonable(wait)
            result = collect(api, stream["thread_id"], wait)
            summary.update(result)
            summary["project_moves"] = archive_projects(result, run_dir)
        else:
            summary["error"] = stream.get("error") or "no thread_id"
    except Exception as exc:  # noqa: BLE001
        summary["error"] = f"{type(exc).__name__}: {exc}"
        summary["traceback"] = traceback.format_exc()
    summary["usage_totals"] = write_usage_totals(summary)
    summary["elapsed_seconds"] = round(time.monotonic() - started, 1)
    (run_dir / "summary.json").write_text(
        json.dumps(_jsonable(summary), ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[done] {args.run_id} elapsed={summary['elapsed_seconds']}s "
          f"status={[t.get('status') for t in (summary.get('tasks') or [])]}")
    print(f"[done] wait={summary.get('wait_error')} "
          f"usage={summary['usage_totals']}")
    print(f"[done] artifacts: {run_dir}")
    return 0 if not summary.get("error") and not summary.get("wait_error") else 1


if __name__ == "__main__":
    raise SystemExit(main())

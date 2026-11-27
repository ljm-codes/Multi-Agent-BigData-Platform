#!/usr/bin/env python3
"""测试用确认台：轮询等待人工确认的任务，按人工/冻结库/规则答复。

只调用现有 REST 接口，不直接写数据库，不改生产代码。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
import yaml

HERE = Path(__file__).resolve().parent
DEFAULT_BANK = HERE / "answer_bank.yaml"
DEFAULT_LOG = HERE / "logs" / "gate_console.jsonl"
AUTH_PREFIX = "Bearer token "


class ApiError(RuntimeError):
    pass


def _now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def _parse_ts(value: str | None) -> datetime | None:
    if not value:
        return None
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _age_s(value: str | None) -> float | None:
    dt = _parse_ts(value)
    if dt is None:
        return None
    return max(0.0, (datetime.now(timezone.utc) - dt).total_seconds())


def _contains_todo(value: Any) -> bool:
    if isinstance(value, str):
        return "TODO" in value
    if isinstance(value, dict):
        return any(_contains_todo(v) for v in value.values())
    if isinstance(value, list):
        return any(_contains_todo(v) for v in value)
    return False


class Api:
    def __init__(self, base_url: str, token: str = ""):
        self.base_url = base_url.rstrip("/")
        self.session = requests.Session()
        if token:
            self.session.headers["Authorization"] = AUTH_PREFIX + token

    def login(self, email: str, password: str) -> str:
        data = self._request(
            "POST", "/auth/admin/login",
            json={"email": email, "password": password},
        )
        token = str((data or {}).get("token") or "")
        if not token:
            raise ApiError("登录响应里没有 token")
        self.session.headers["Authorization"] = AUTH_PREFIX + token
        return token

    def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        timeout = kwargs.pop("timeout", 10)
        try:
            resp = self.session.request(method, self.base_url + path,
                                        timeout=timeout, **kwargs)
        except requests.RequestException as exc:
            raise ApiError(f"请求失败：{type(exc).__name__}: {exc}") from exc
        try:
            payload = resp.json()
        except ValueError as exc:
            raise ApiError(
                f"HTTP {resp.status_code}，响应不是 JSON：{resp.text[:200]!r}"
            ) from exc
        if resp.status_code == 401:
            raise ApiError("登录失效（401），请重新登录")
        if resp.status_code >= 400:
            msg = payload.get("msg") if isinstance(payload, dict) else ""
            raise ApiError(f"HTTP {resp.status_code}: {msg or resp.text[:200]}")
        if isinstance(payload, dict) and "code" in payload:
            if payload.get("code") != 0:
                raise ApiError(
                    f"{payload.get('msg') or '接口返回错误'} "
                    f"(code={payload.get('code')})"
                )
            return payload.get("data")
        return payload

    def list_waiting(self, limit: int = 50) -> list[dict[str, Any]]:
        data = self._request(
            "GET", "/task/tasks",
            params={"status": "waiting_human", "limit": limit},
        )
        return list((data or {}).get("tasks") or [])

    def get_task(self, task_id: str) -> dict[str, Any]:
        return self._request("GET", f"/task/tasks/{task_id}") or {}

    def answer(self, gate_id: str, answer: Any) -> dict[str, Any]:
        return self._request(
            "POST", f"/task/gates/{gate_id}/answer",
            json={"answer": answer},
        ) or {}


def load_bank(path: Path, scenario: str) -> dict[str, Any]:
    if not path.is_file():
        raise SystemExit(f"答复卡不存在：{path}")
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    scenarios = raw.get("scenarios") or {}
    bank = scenarios.get(scenario)
    if not isinstance(bank, dict):
        raise SystemExit(f"答复卡里没有场景 {scenario!r}")
    return bank


def match_info(bank: dict[str, Any], question: str) -> dict[str, Any] | None:
    text = (question or "").lower()
    for item in bank.get("info") or []:
        keys = [str(k).lower() for k in (item.get("match") or [])]
        if any(k and k in text for k in keys):
            return item
    return None


def rule_answer(bank: dict[str, Any], kind: str, question: str,
                allow_submit: bool) -> Any:
    gates = bank.get("gates") or {}
    if kind in gates:
        return gates[kind].get("answer")
    if kind == "verify_manual":
        return {"pass": True}
    if kind == "submit":
        return "提交" if allow_submit else "取消"
    if kind in ("retry", "loop_escalation"):
        return "停止"
    if kind == "proposal":
        return "批准"
    if kind == "info":
        item = match_info(bank, question)
        return item.get("answer") if item else None
    return None


def frozen_answer(bank: dict[str, Any], kind: str, question: str) -> Any:
    gates = bank.get("gates") or {}
    if kind in gates:
        return gates[kind].get("answer")
    if kind == "info":
        item = match_info(bank, question)
        return item.get("answer") if item else None
    return None


def prompt_answer(gate: dict[str, Any]) -> tuple[bool, Any]:
    print("\n" + "=" * 70)
    print(f"[{gate.get('kind')}] {gate.get('question') or ''}")
    options = gate.get("options") or []
    if options:
        print("选项：", ", ".join(str(o) for o in options))
    raw = input("答复（直接回车=跳过，q=退出，可输入 JSON）：").strip()
    if not raw:
        return False, None
    if raw.lower() in {"q", "quit", "exit"}:
        raise KeyboardInterrupt
    if raw.startswith("{") or raw.startswith("["):
        try:
            return True, json.loads(raw)
        except json.JSONDecodeError as exc:
            print(f"JSON 解析失败：{exc}")
            return prompt_answer(gate)
    return True, raw


def print_task(detail: dict[str, Any]) -> None:
    task = detail.get("task") or {}
    run = detail.get("run") or {}
    gate = detail.get("gate") or {}
    print("\n" + "-" * 70)
    print(f"任务：{task.get('title') or task.get('task_id')}")
    print(f"状态：task={task.get('status')} run={run.get('status')} "
          f"attempt={task.get('attempt')}/{task.get('max_attempts')}")
    if task.get("goal"):
        print(f"目标：{task['goal']}")
    if task.get("acceptance"):
        print(f"验收：{task['acceptance']}")
    if gate:
        print(f"确认项：{gate.get('gate_id')} [{gate.get('kind')}]")


def classify(detail: dict[str, Any], hang_timeout: float) -> str:
    task = detail.get("task") or {}
    run = detail.get("run") or {}
    gate = detail.get("gate") or {}
    status = str(task.get("status") or "")
    run_status = str(run.get("status") or "")
    age = _age_s(run.get("heartbeat_at"))
    if gate:
        if status == "waiting_human" and run_status == "paused":
            return "等待人工确认（后端正常）"
        if run_status == "running":
            return "确认项已开但执行仍在跑（异常，勿答题）"
        return "确认项已开，任务/执行状态待确认"
    if run_status == "running":
        if age is not None and age > hang_timeout:
            return f"执行可能卡死（心跳 {age:.0f}s 前）"
        return "执行中（预期等待）"
    if status in {"completed", "failed", "cancelled"}:
        return "任务已结束，无确认项"
    if status == "waiting_human":
        return "等待人工但无开着的确认项（异常）"
    return "状态待确认"


def health(api: Api, task_id: str | None, hang_timeout: float) -> int:
    try:
        if task_id:
            tasks = [{"task_id": task_id}]
        else:
            tasks = api.list_waiting()
        if not tasks:
            print("没有 waiting_human 的任务。")
            return 0
        for row in tasks:
            tid = str(row.get("task_id") or "")
            started = time.perf_counter()
            detail = api.get_task(tid)
            latency_ms = int((time.perf_counter() - started) * 1000)
            print_task(detail)
            run = detail.get("run") or {}
            gate = detail.get("gate") or {}
            age = _age_s(run.get("heartbeat_at"))
            print(f"接口延迟：{latency_ms} ms")
            print(f"心跳：{'无' if age is None else f'{age:.0f}s 前'}")
            if gate:
                print(f"确认项状态：open（{gate.get('gate_id')}）")
            print(f"分类：{classify(detail, hang_timeout)}")
            print("UI：请确认页面是否显示同一个确认项；"
                  "WS 指示为“实时已连接”时 5 秒内应出现，断开时等一个轮询周期。")
    except ApiError as exc:
        print(f"后端不可用：{exc}")
        return 2
    return 0


def log_line(path: Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")


def handle_gate(api: Api, detail: dict[str, Any], bank: dict[str, Any],
                mode: str, scenario: str, log_path: Path, *,
                dry_run: bool, allow_submit: bool,
                interactive_fallback: bool,
                fallback_reason: str) -> None:
    gate = detail.get("gate") or {}
    task = detail.get("task") or {}
    run = detail.get("run") or {}
    if not gate or not gate.get("gate_id"):
        return
    gate_id = str(gate["gate_id"])
    kind = str(gate.get("kind") or "")
    question = str(gate.get("question") or "")
    started = time.perf_counter()
    answer: Any = None
    source = mode
    note = ""

    if mode == "observer":
        source = "observer"
        note = "只观察，不答题"
    elif mode == "human":
        source = "console_fallback" if fallback_reason else "human"
        note = fallback_reason
        try:
            ok, answer = prompt_answer(gate)
        except KeyboardInterrupt:
            raise
        if not ok:
            source = "skip"
            note = note or "人工跳过"
    elif mode == "frozen":
        answer = frozen_answer(bank, kind, question)
        source = "frozen"
        if answer is None:
            if interactive_fallback:
                try:
                    ok, answer = prompt_answer(gate)
                except KeyboardInterrupt:
                    raise
                if ok:
                    source = "human"
                else:
                    source = "skip"
                    note = "人工跳过"
            else:
                source = "skip"
                note = "答复卡没有匹配项"
    elif mode == "rule":
        answer = rule_answer(bank, kind, question, allow_submit)
        source = "rule"
        if answer is None and interactive_fallback:
            try:
                ok, answer = prompt_answer(gate)
            except KeyboardInterrupt:
                raise
            if ok:
                source = "human"
            else:
                source = "skip"
                note = "人工跳过"
        elif answer is None:
            source = "skip"
            note = "规则/答复卡没有匹配项"
    else:
        raise SystemExit(f"未知模式：{mode}")

    if _contains_todo(answer):
        print("答复里还有 TODO，拒绝发送；请先填 answer_bank.yaml。")
        source = "skip"
        note = "答复含 TODO"

    record = {
        "ts": _now_iso(),
        "scenario": scenario,
        "mode": mode,
        "task_id": task.get("task_id"),
        "run_id": run.get("run_id"),
        "gate_id": gate_id,
        "kind": kind,
        "question": question,
        "options": gate.get("options") or [],
        "answer": answer,
        "source": source,
        "latency_ms": int((time.perf_counter() - started) * 1000),
        "verdict": "",
        "note": note,
        "fallback_reason": fallback_reason,
    }

    if source in {"skip", "observer"} or answer is None:
        log_line(log_path, record)
        print(f"[{source}] {kind}: {question} ({note})")
        return
    if dry_run:
        record["source"] = "dry_run"
        log_line(log_path, record)
        print(f"[dry-run] {kind}: {question} -> {answer!r}")
        return

    try:
        result = api.answer(gate_id, answer)
    except ApiError as exc:
        record["note"] = f"{note}；答复失败：{exc}".strip("；")
        log_line(log_path, record)
        print(f"[错误] 答复失败：{exc}")
        return
    record["answer_result"] = result
    log_line(log_path, record)
    accepted = bool(result.get("accepted"))
    print(f"[{source}] {kind}: {question} -> {answer!r} "
          f"{'已恢复' if accepted else '未恢复：' + str(result.get('reason'))}")


def run_loop(api: Api, args: argparse.Namespace, bank: dict[str, Any]) -> int:
    handled: set[str] = set()
    while True:
        try:
            if args.task_id:
                task_ids = [args.task_id]
            else:
                task_ids = [str(t.get("task_id") or "") for t in api.list_waiting()]
            for tid in task_ids:
                if not tid:
                    continue
                try:
                    detail = api.get_task(tid)
                except ApiError as exc:
                    print(f"[错误] 读取任务 {tid} 失败：{exc}")
                    continue
                gate = detail.get("gate") or {}
                gid = str(gate.get("gate_id") or "")
                if not gid or gid in handled:
                    continue
                print_task(detail)
                handle_gate(
                    api, detail, bank, args.mode, args.scenario, args.log,
                    dry_run=args.dry_run,
                    allow_submit=args.allow_submit,
                    interactive_fallback=args.interactive_fallback,
                    fallback_reason=args.fallback_reason,
                )
                handled.add(gid)
        except ApiError as exc:
            print(f"[错误] {exc}")
        if args.once:
            return 0
        time.sleep(max(0.5, args.interval))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="测试用确认台")
    sub = parser.add_subparsers(dest="command", required=True)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--base-url", default="http://127.0.0.1:8000")
    common.add_argument("--token", default=os.getenv("ACCEPTANCE_TOKEN", ""))
    common.add_argument("--email", default=os.getenv("ACCEPTANCE_EMAIL", ""))
    common.add_argument("--password", default=os.getenv("ACCEPTANCE_PASSWORD", ""))
    common.add_argument("--scenario", default="spark_skew")
    common.add_argument("--bank", type=Path, default=DEFAULT_BANK)
    common.add_argument("--log", type=Path, default=DEFAULT_LOG)
    common.add_argument("--hang-timeout", type=float, default=1800.0)

    health_p = sub.add_parser("health", parents=[common], help="只读健康检查")
    health_p.add_argument("--task-id", default="")

    run_p = sub.add_parser("run", parents=[common], help="轮询并处理确认项")
    run_p.add_argument("--mode", choices=("observer", "human", "frozen", "rule"),
                       default="observer")
    run_p.add_argument("--task-id", default="")
    run_p.add_argument("--interval", type=float, default=2.0)
    run_p.add_argument("--once", action="store_true")
    run_p.add_argument("--dry-run", action="store_true")
    run_p.add_argument("--allow-submit", action="store_true")
    run_p.add_argument("--interactive-fallback", action="store_true",
                       help="冻结/规则模式查不到答案时问人")
    run_p.add_argument("--fallback-reason", default="",
                       help="前端未刷新/页面后台时填；会记为 console_fallback")
    return parser


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = build_parser()
    args = parser.parse_args(argv)
    api = Api(args.base_url, args.token)
    if not args.token:
        if not args.email or not args.password:
            parser.error("需要 --token，或 --email/--password，"
                         "或 ACCEPTANCE_TOKEN/ACCEPTANCE_EMAIL/ACCEPTANCE_PASSWORD")
        try:
            api.login(args.email, args.password)
        except ApiError as exc:
            print(f"登录失败：{exc}")
            return 2
    if args.command == "health":
        return health(api, args.task_id or None, args.hang_timeout)
    bank = load_bank(args.bank, args.scenario)
    try:
        return run_loop(api, args, bank)
    except KeyboardInterrupt:
        print("\n已退出。")
        return 0


if __name__ == "__main__":
    sys.exit(main())

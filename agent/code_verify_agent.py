"""
代码质检Agent
需要额外编写一个子图
"""
import asyncio
import hashlib
import json
import os
import posixpath
import re
import shlex
import shutil
import tempfile
import threading
import time
import uuid
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import cast, Literal, Any
from urllib.parse import quote, urlparse
from xml.etree import ElementTree as ET

from hdfs import InsecureClient
from sqlalchemy import and_, func
from sqlalchemy.dialects.postgresql import insert as pg_insert
from langchain.agents.middleware import ModelRequest, ModelResponse
from langchain.chat_models import init_chat_model
from langchain_core.messages import HumanMessage, SystemMessage, AIMessage, ToolMessage, RemoveMessage
from langgraph.constants import START
from langgraph.graph import END, StateGraph
from langgraph.prebuilt import ToolNode
from langgraph.runtime import Runtime
from langgraph.types import Command, interrupt

from SPO.main_agent_state_model import CodeVerifyAgentInputState, CodeVerifyAgentMainState, DevelopAgentMainState, \
    MainStateContext
from SPO.postgresql_model import AppFileIndex
from Tasks.background_broker import background_broker
from Tasks.project_registry import admin_id_of, project_registry
from Tasks.work_registry import architecture_enabled
from Tasks.work_submit import (
    get_submit_state, mark_submit_failed, mark_submit_result,
    mark_submit_started,
)
from Tasks.work_submit_record import record_submit
from Tasks.verification_registry import VerificationReporter, verification_registry
from Tasks.build_run_custom_tasks import TaskSupervisor
from Tools import code_commit, node_ssh
from Tools.alarm_sender import send_feishu_text
from Tools.log_settings import LogSetting
from Tools.code_verify_agent_tools import (
    AGENT_NAME as CVA, _parse_command, _parse_spark_command,
    _count_test_cases, _count_spark_test_cases,
)
from Tools.data_analysis_agent_tools import analysis_business_files
from Tools.data_develop_agent_tools import (  # noqa: F401  # 把 jar 签名查询工具注册给 CVA
    get_jar_by_maven, view_java_api_code, view_java_api_roughly_info, view_java_class_by_jar,
)
from Tools.db import AsyncSessionLocal, SessionLocal
from Tools.registry import get_tools, get_priority_tools
from services.cluster_materialize import check_project
from Tools.run_command import arun_mvn_command, arun_python_command, run_mvn_command
from Tools.share_check_tool import redis_con, manager
from Tools.struct_analy import extract_text_content, repair_invalid_tool_calls
from Tools.usage_metrics import merge_raw_usage, usage_ledger_message
from Tools.mermaid_check import check_and_repair_mermaid
import Tools.cluster_env_tools  # noqa: F401
from load_config.config import config, ROOT_BASE_DIR_PATH, get_model_params
from middleware.code_verify_agent_middleware import PerceptionBackground
from middleware.compose import chain_model_call_wrappers, ComposedModelResult, run_before_model, \
    chain_tool_call_wrappers
from middleware.tool_call_guard import repair_missing_tool_messages, ToolCallHistoryGuard
from middleware.tool_trace_middleware import ToolTraceMiddleware

model_config = config.get("model")
_verify_model = init_chat_model(
    model=model_config.get("name"),
    max_tokens=16384,  # 框架默认不传，服务端按 8192 截断工具参数
    **get_model_params(),
)
_hdfs_conf = (config.get("hadoop") or {}).get("hdfs") or {}
_yarn_conf = (config.get("hadoop") or {}).get("yarn") or {}
_hdfs_webhdfs_url = _hdfs_conf.get("webhdfs", {}).get("url", "node1:9870")
if "://" not in _hdfs_webhdfs_url:
    _hdfs_webhdfs_url = f"http://{_hdfs_webhdfs_url}"
_hdfs_webhdfs_user = _hdfs_conf.get("webhdfs", {}).get("user", "hadoop")
STARTUP_CMD_DIR = _yarn_conf.get("startup_cmd_dir", "/app")
_spark_submit_conf = _yarn_conf.get("spark", {}) or {}
SPARK_SUBMIT_BIN = _spark_submit_conf.get("submit_bin") or "/export/server/spark3/bin/spark-submit"
SPARK_PYTHON = _spark_submit_conf.get("python") or "/export/server/miniconda3/envs/spark_study/bin/python3"
SPARK_ARCHIVE = (_spark_submit_conf.get("archive") or "").strip()
SPARK_DIR = f"{STARTUP_CMD_DIR}/spark"
_agent_conf = config.get("agent") or {}
_daa_conf = _agent_conf.get("DAA") or {}
_spark_test_python = _daa_conf.get("test_python")
if not _spark_test_python:
    _lib = _daa_conf.get("python_lib_dir")
    if _lib:
        _spark_test_python = str(
            Path(_lib).resolve().parent.parent / ("python.exe" if os.name == "nt" else "python")
        )
    else:
        _spark_test_python = "python"
SPARK_TEST_PYTHON = _spark_test_python
SPARK_TEST_MASTER = (_daa_conf.get("spark_test_master") or "local[*]").strip()
PYTEST_XML_DIR = ROOT_BASE_DIR_PATH / "tmp" / "pytest"
logger = LogSetting.create(__name__)

with open(Path(__file__).parent / "prompt" / "code_verify_agent.md", "r", encoding="utf-8") as f:
    _verify_system_prompt = f.read()

# 集群开关：false 时禁用 HDFS/ssh 等集群依赖（HDFS 客户端置 None）
CONNECT_TO_CLUSTER = bool((config.get("app") or {}).get("connect_to_cluster", True))
_hdfs_client = None if not CONNECT_TO_CLUSTER else InsecureClient(_hdfs_webhdfs_url, user=_hdfs_webhdfs_user)

code_verify_agent_tools = get_tools(CVA)
verify_agent_middleware = [
    PerceptionBackground(background_broker),
    ToolTraceMiddleware("code_verify"),
    ToolCallHistoryGuard("code_verify"),
]
verify_agent_chain = chain_model_call_wrappers(verify_agent_middleware)


class TextBuffer:
    __slots__ = ("_parts", "_length")

    def __init__(self):
        self._parts: list[str] = []
        self._length: int = 0

    def append(self, text: str):
        self._parts.append(text)
        self._length += len(text)

    def snapshot(self) -> str:
        return "".join(self._parts)

    # 兼容 TaskSupervisor._extract_snapshot 的 fallback 探测
    @property
    def partial(self) -> str:
        return self.snapshot()


# ---------------  utils ---------------


def _emit_progress(on_event: Any, payload: dict[str, Any]) -> None:
    """进度回调不能影响测试执行本身。"""
    if not on_event:
        return
    try:
        on_event(payload)
    except Exception:  # noqa: BLE001
        logger.exception("验证进度回调失败")


async def _run_with_progress(
        supervisor: Any,
        coro: Any,
        reporter: VerificationReporter,
        buffer: Any,
        interval: float = 5.0,
) -> Any:
    """跑 TaskSupervisor，同时每 interval 秒把 buffer 尾部作为心跳推给前端。"""
    task = asyncio.create_task(supervisor.run(coro))

    async def _heartbeat() -> None:
        while True:
            await asyncio.sleep(interval)
            reporter.heartbeat(buffer.snapshot() if buffer else "")

    heartbeat_task = asyncio.create_task(_heartbeat())
    try:
        return await task
    finally:
        heartbeat_task.cancel()
        try:
            await heartbeat_task
        except asyncio.CancelledError:
            pass


def _parse_surefire_xml(xml_path: Path) -> list[dict]:
    """把一个 TEST-*.xml 展开成逐条测试结果（名字/状态/失败信息）"""
    try:
        root = ET.parse(xml_path).getroot()
    except Exception as e:  # noqa: BLE001
        return [{"status": "error", "report": xml_path.name,
                 "message": f"解析 surefire XML 失败: {type(e).__name__}: {e}"}]
    results: list[dict] = []
    for case in root.iter("testcase"):
        status, message = "passed", ""
        for tag, st in (("failure", "failed"), ("error", "error"), ("skipped", "skipped")):
            node = case.find(tag)
            if node is not None:
                status = st
                message = (node.get("message") or node.text or "").strip()[:1000]
                break
        results.append({
            "name": case.get("name"),
            "classname": case.get("classname"),
            "status": status,
            "message": message,
            "time": case.get("time"),
            "report": xml_path.name,
        })
    return results


def _collect_surefire_results(app_path: Path, since: float) -> list[dict]:
    """只取本次命令之后更新的 surefire 报告，避免上一次命令的失败污染结果"""
    report_dir = app_path / "target" / "surefire-reports"
    if not report_dir.is_dir():
        return []
    results: list[dict] = []
    for xml_path in sorted(report_dir.glob("TEST-*.xml")):
        try:
            if xml_path.stat().st_mtime < since - 1.0:
                continue
        except OSError:
            continue
        results.extend(_parse_surefire_xml(xml_path))
    return results


_COMPILE_ERROR_AREA = re.compile(r"[\\/]src[\\/](test|main)[\\/]")


def _compile_error_area(output: str) -> str:
    """从 mvn 编译输出里判断错在 src/test 还是 src/main"""
    areas = {m.group(1) for m in _COMPILE_ERROR_AREA.finditer(output)}
    if "test" in areas and "main" not in areas:
        return "test"
    if "main" in areas and "test" not in areas:
        return "business"
    if areas == {"test", "main"}:
        return "test_and_business"
    return "unknown"


async def _flink_test_compile_gate(
        app_path: Path, buffer: Any, on_event: Any = None
) -> dict | None:
    """跑 mvn test 前先 test-compile：编译不过就别进测试，把错误直接交给 CVA"""
    command = "mvn -q test-compile"
    gate_buf = TextBuffer()
    res = await arun_mvn_command(command, buffer=gate_buf, path=str(app_path))
    output = gate_buf.snapshot()
    if buffer:
        buffer.append(output)
    returncode = res.get("returncode")
    if returncode == 0:
        return None
    area = _compile_error_area(output)
    if area == "business":
        message = "业务代码编译未通过（CVA 不能改业务代码，请把错误证据交给开发者/人工）"
    elif area == "test":
        message = "测试代码编译未通过（请修改测试代码后重跑）"
    else:
        message = "编译未通过（未能判断是 src/test 还是 src/main）"
    _emit_progress(on_event, {
        "name": command, "test_file": "mvn", "status": "failed",
        "message": f"{message}\n{output[-1000:]}",
    })
    return {
        "command": command,
        "stage": "test-compile",
        "returncode": res.get("returncode"),
        "compile_error_area": area,
        "message": message,
        "output": output[-3000:],
    }


async def _run_flink_test_command(
        commands: list[str], path: str, buffer: Any, on_event: Any = None
) -> list[dict]:
    """先做测试编译闸门，再逐条跑 mvn 命令；返回返回码、输出尾部和 surefire 逐条结果"""
    app_path = Path(path)
    results: list[dict] = []
    gate = await _flink_test_compile_gate(app_path, buffer, on_event)
    if gate is not None:
        return [gate]
    for command in commands:
        cmd_buf = TextBuffer()
        started = time.time()
        res = await arun_mvn_command(command, buffer=cmd_buf, path=path)
        output = cmd_buf.snapshot()
        if buffer:
            buffer.append(output)
        tests = _collect_surefire_results(app_path, started)
        returncode = res.get("returncode")
        failed = [t for t in tests if t.get("status") in ("failed", "error")]
        if tests:
            # 平铺成“一条测试一个结果”：VerificationReporter/build_stage_metrics 按条计数，
            # CVA 也能直接看到 class#method 的失败原文。
            for test in tests:
                test.setdefault("test_file", "mvn")
                test["command"] = command
                test["returncode"] = returncode
            results.extend(tests)
            summary = (f"{len(tests)} 个测试："
                       f"{len(tests) - len(failed)} 通过，{len(failed)} 失败/错误")
        else:
            results.append({
                "name": command,
                "test_file": "mvn",
                "command": command,
                "status": "passed" if returncode == 0 else "error",
                "returncode": returncode,
                "message": ("没有解析到 surefire 报告：检查 -Dtest 的类名/方法名是否真的存在"
                            if returncode == 0 else output[-2000:]),
                "output": output[-2000:],
            })
            summary = output[-1000:]
        detail = ""
        if failed:
            first = failed[0]
            detail = (f"{first.get('classname')}#{first.get('name')}: "
                      f"{(first.get('message') or '')[:300]}")
        _emit_progress(on_event, {
            "name": command,
            "test_file": "mvn",
            "status": "passed" if returncode == 0 and not failed else "failed",
            "message": detail or summary,
        })
    return results


def _pytest_xml_path(project_name: str, test_file: str) -> Path:
    out_dir = PYTEST_XML_DIR / project_name
    out_dir.mkdir(parents=True, exist_ok=True)
    return out_dir / f"{Path(test_file).stem}-{uuid.uuid4().hex}.xml"


def _parse_pytest_xml(xml_path: Path) -> list[dict]:
    try:
        root = ET.parse(xml_path).getroot()
    except Exception as e:
        return [{"status": "error", "message": f"解析 pytest XML 失败: {type(e).__name__}: {e}"}]
    results: list[dict] = []
    for case in root.iter("testcase"):
        status, message = "passed", ""
        for tag, st in (("failure", "failed"), ("error", "error"), ("skipped", "skipped")):
            node = case.find(tag)
            if node is not None:
                status = st
                message = (node.get("message") or node.text or "").strip()[:1000]
                break
        results.append({
            "name": case.get("name"),
            "classname": case.get("classname"),
            "status": status,
            "message": message,
            "time": case.get("time"),
        })
    return results


def _spark_syntax_error(target: Path) -> str:
    """pytest 之前先做纯语法检查，错误位置比 pytest 的收集堆栈更直观"""
    try:
        source = target.read_text(encoding="utf-8")
    except Exception as e:  # noqa: BLE001
        return f"读取测试文件失败: {type(e).__name__}: {e}"
    try:
        compile(source, str(target), "exec")
    except SyntaxError as e:
        line_text = (e.text or "").rstrip()
        return f"第 {e.lineno} 行：{e.msg}\n{' ' * 4}{line_text}"
    except (ValueError, MemoryError, RecursionError) as e:
        return f"编译失败{type(e).__name__}: {e}"
    return ""


async def _spark_collect_gate(
        target: Path, project_path: Path, env: dict[str, str],
        buffer: Any, on_event: Any = None, test_file: str = "",
) -> dict | None:
    """pytest --collect-only：没有 test_* 或者 import 失败时，不要进入真正的测试执行"""
    command = [SPARK_TEST_PYTHON, "-m", "pytest", str(target), "--collect-only", "-q"]
    gate_buf = TextBuffer()
    try:
        res = await arun_python_command(
            command, path=str(project_path), env=env, buffer=gate_buf)
    except asyncio.CancelledError:
        raise
    except Exception as e:  # noqa: BLE001
        msg = f"启动 pytest --collect-only 失败: {type(e).__name__}: {e}"
        buffer.append(f"[spark-test] {msg}\n")
        return {"test_file": test_file, "status": "error", "stage": "collect", "message": msg}
    output = gate_buf.snapshot()
    if buffer:
        buffer.append(output)
    returncode = res.get("returncode")
    if returncode == 0:
        return None
    if returncode == 5:
        message = "测试文件里没有可收集的 test_* 用例（禁止占位/空测试）"
        status = "no_tests"
    else:
        message = f"pytest 收集失败(rc={returncode})：{output.strip()[-2000:]}"
        status = "error"
    _emit_progress(on_event, {
        "name": test_file, "test_file": test_file,
        "status": status, "message": message,
    })
    return {"test_file": test_file, "status": status, "stage": "collect",
            "returncode": returncode, "message": message}


async def _run_spark_test_command(
        commands: list[dict], path: str | Path, buffer: Any, on_event: Any = None
) -> list[dict]:
    """本机 pytest 执行器；返回按 testcase 展开的结果列表"""
    project_path = Path(path).resolve()
    project_name = project_path.name
    python_dir = (project_path / "src" / "main" / "python").resolve()
    tests_dir = (project_path / "src" / "tests").resolve()
    results: list[dict] = []

    for command in commands:
        test_file = (command.get("test_file") or "").strip()
        target = (project_path / test_file).resolve()
        if (not test_file or not target.is_relative_to(tests_dir)
                or not target.is_file() or target.suffix.lower() != ".py"):
            msg = f"非法测试文件（必须在 src/tests 下且是 .py）: {test_file}"
            buffer.append(f"[spark-test] {msg}\n")
            results.append({"test_file": test_file, "status": "error", "message": msg})
            _emit_progress(on_event, {
                "name": test_file, "test_file": test_file,
                "status": "error", "message": msg,
            })
            continue

        test_name = command.get("test_name")
        node = f"{target}::{test_name}" if test_name else str(target)
        xml_path = _pytest_xml_path(project_name, test_file)
        cmd = [SPARK_TEST_PYTHON, "-m", "pytest", node, "-q", "--junitxml", str(xml_path)]
        env = os.environ.copy()
        # 只保留业务代码目录：主环境的 PYTHONPATH 是 3.12 的包，不能混进 3.8 的 pytest
        env["PYTHONPATH"] = str(python_dir)
        env["PYSPARK_PYTHON"] = SPARK_TEST_PYTHON
        env["PYSPARK_DRIVER_PYTHON"] = SPARK_TEST_PYTHON
        env["SPARK_TEST_MASTER"] = command.get("master") or SPARK_TEST_MASTER

        syntax_error = _spark_syntax_error(target)
        if syntax_error:
            msg = f"测试代码语法错误：{syntax_error}"
            buffer.append(f"[spark-test] {msg}\n")
            results.append({"test_file": test_file, "status": "error",
                            "stage": "syntax", "message": msg})
            _emit_progress(on_event, {
                "name": test_name or test_file, "test_file": test_file,
                "status": "error", "message": msg,
            })
            continue
        gate = await _spark_collect_gate(
            target, project_path, env, buffer, on_event, test_file)
        if gate is not None:
            results.append(gate)
            continue
        buffer.append(f"[spark-test] 运行: {' '.join(cmd)}\n")

        try:
            proc_res = await arun_python_command(cmd, path=str(project_path), env=env, buffer=buffer)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            msg = f"启动 pytest 失败: {type(e).__name__}: {e}"
            buffer.append(f"[spark-test] {msg}\n")
            results.append({"test_file": test_file, "status": "error", "message": msg})
            _emit_progress(on_event, {
                "name": test_name or test_file, "test_file": test_file,
                "status": "error", "message": msg,
            })
            continue

        parsed = _parse_pytest_xml(xml_path)
        if not parsed:
            rc = proc_res.get("returncode")
            msg = ((proc_res.get("output") or "").strip()[-1000:]
                   or f"pytest 返回码 {rc}，没有生成 JUnit XML")
            parsed = [{"test_file": test_file,
                       "status": "no_tests" if rc == 5 else "error",
                       "message": msg}]
        for item in parsed:
            item.setdefault("test_file", test_file)
        results.extend(parsed)
        failed = sum(1 for item in parsed if item.get("status") in ("failed", "error"))
        _emit_progress(on_event, {
            "name": test_name or test_file,
            "test_file": test_file,
            "status": "failed" if failed else "passed",
            "message": f"{failed}/{len(parsed)} 个用例失败" if failed else "",
        })
        buffer.append(f"[spark-test] 完成 {test_file}: {len(parsed)} 条结果\n")

    return results


_CODE_COMMIT_CONF = ((config.get("code") or {}).get("commit") or {})
_COMMIT_TASKS: set[asyncio.Task] = set()


def _commit_source_conf() -> tuple[str, str]:
    """读取 code.commit，返回 (source_type, root)；缺配置时抛错"""
    source_type = str(_CODE_COMMIT_CONF.get("type") or "").strip().lower()
    if source_type not in ("hdfs", "local", "ssh", "git"):
        raise ValueError(f"code.commit.type 只能是 hdfs/local/ssh/git，当前是 {source_type!r}")
    root = str(_CODE_COMMIT_CONF.get("path") or "").strip()
    if not root:
        raise ValueError("code.commit.path 未配置")
    if source_type in ("local", "ssh") and "://" in root:
        raise ValueError(f"code.commit.type={source_type} 时 path 必须是目录，不能是 URI: {root!r}")
    if source_type == "hdfs" and "://" in root and not root.startswith("hdfs://"):
        raise ValueError(f"code.commit.type=hdfs 时 path 必须是 HDFS 路径: {root!r}")
    if source_type == "ssh" and not str((_CODE_COMMIT_CONF.get("ssh") or {}).get("ip") or "").strip():
        raise ValueError("code.commit.ssh.ip 未配置")
    if source_type == "git":
        if not str((_CODE_COMMIT_CONF.get("git") or {}).get("git_repo") or "").strip():
            raise ValueError("code.commit.git.git_repo 未配置")
        if not os.getenv("GIT_API", "").strip():
            raise ValueError("GIT_API 未配置")
    return source_type, root


def _commit_rel_dir(app_type: str, date: str, app_name: str) -> str:
    return f"{app_type}/{date}/{app_name}"


def _commit_public_dir(source_type: str, root: str, rel: str) -> str:
    """落库用的目录：hdfs 保留 URI，local 转绝对路径，ssh 保留远端路径"""
    if source_type == "hdfs":
        return f"{root.rstrip('/')}/{rel}"
    if source_type == "local":
        root_path = Path(root).expanduser()
        if not root_path.is_absolute():
            root_path = ROOT_BASE_DIR_PATH / root_path
        return str(root_path / Path(rel))
    if source_type == "ssh":
        return posixpath.join(root.rstrip("/"), rel)
    return f"/{rel.lstrip('/')}"


def _upload_commit_hdfs(root: str, rel: str, files: list[tuple[Path, str]]) -> str:
    if _hdfs_client is None:
        raise RuntimeError("CONNECT_TO_CLUSTER=false，HDFS 提交存储不可用")
    root_path = urlparse(root).path if "://" in root else root
    if not root_path:
        raise ValueError(f"无法从 code.commit.path 解析出 HDFS 路径: {root!r}")
    remote_dir = posixpath.join(root_path.rstrip("/"), rel)
    _hdfs_ensure_dir(remote_dir)
    for local, sub in files:
        dest = posixpath.join(remote_dir, sub)
        parent = posixpath.dirname(dest)
        if parent:
            _hdfs_ensure_dir(parent)
        _hdfs_client.upload(dest, str(local), overwrite=True)
    return f"{root.rstrip('/')}/{rel}"


def _upload_commit_local(root: str, rel: str, files: list[tuple[Path, str]]) -> str:
    root_path = Path(root).expanduser()
    if not root_path.is_absolute():
        root_path = ROOT_BASE_DIR_PATH / root_path
    target = root_path / Path(rel)
    target.mkdir(parents=True, exist_ok=True)
    for local, sub in files:
        dest = target / Path(sub)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(local, dest)
    return str(target)


def _upload_commit_ssh(root: str, rel: str, files: list[tuple[Path, str]]) -> str:
    host, user, port, password = code_commit.ssh_endpoint()
    remote_dir = posixpath.join(root.rstrip("/"), rel)
    # 复用 node_ssh 的连接池：SFTP 通道用完就关，ssh 连接一直留着
    with node_ssh.sftp(host, user=user, port=port, password=password) as sftp:
        node_ssh.ensure_remote_dirs(sftp, remote_dir)
        for local, sub in files:
            dest = posixpath.join(remote_dir, sub)
            node_ssh.ensure_remote_dirs(sftp, posixpath.dirname(dest))
            sftp.put(str(local), dest)
    return remote_dir


def _upload_commit_git(root: str, rel: str, files: list[tuple[Path, str]]) -> str:
    return code_commit.upload(f"/{rel.lstrip('/')}", files, f"submit {rel}")


def _save_app_file_idx_sync(
        *, app_name: str, app_type: Literal["spark", "flink"],
        source_type: str, source_dir: str, commit_cmd: str,
        project_id: str | None = None, idx_type: str = "tmp",
) -> bool:
    """upsert code.app_file_idx；用同步 Session，避免后台线程跨事件循环用 asyncpg。"""
    now = datetime.now(timezone.utc)
    try:
        base = pg_insert(AppFileIndex).values(
            project_id=project_id,
            app_type=app_type.upper(),
            app_name=app_name,
            source_type=source_type,
            source_dir=source_dir,
            commit_cmd=commit_cmd,
            idx_type=idx_type,
            create_time=now,
            update_time=now,
        )
        stmt = base.on_conflict_do_update(
            index_elements=["app_type", "app_name"],
            set_={
                # 本次没有带 project_id 时保留原绑定
                "project_id": func.coalesce(base.excluded.project_id, AppFileIndex.project_id),
                "source_type": source_type,
                "source_dir": source_dir,
                "commit_cmd": commit_cmd,
                "idx_type": idx_type,
                "update_time": now,
            },
        )
        with SessionLocal() as session:
            session.execute(stmt)
            session.commit()
        return True
    except Exception as exc:  # noqa: BLE001
        logger.error(f"写入 code.app_file_idx 失败: {type(exc).__name__}: {exc}")
        return False


async def _save_app_file_idx(
        *, app_name: str, app_type: Literal["spark", "flink"],
        source_type: str, source_dir: str, commit_cmd: str,
        project_id: str | None = None, idx_type: str = "tmp",
) -> bool:
    """异步调用方走线程执行同步 DB，兼容主循环和后台线程的新 loop。"""
    return await asyncio.to_thread(
        _save_app_file_idx_sync,
        app_name=app_name, app_type=app_type,
        source_type=source_type, source_dir=source_dir,
        commit_cmd=commit_cmd, project_id=project_id, idx_type=idx_type,
    )


# 源码目录不传打包/编译产物：运维侧读的、改的都是源码
_SOURCE_SKIP_DIRS = {"target", "__pycache__", ".git", ".idea", ".venv", "venv",
                     "node_modules", "logs"}
_SOURCE_SKIP_SUFFIX = {".class", ".jar", ".pyc", ".pyo", ".log", ".bak", ".cmd"}


def _source_manifest(project_dir: Path) -> list[tuple[Path, str]]:
    """项目目录 -> [(本地文件, 项目内相对路径)]，跳过 target/__pycache__ 等产物"""
    root = Path(project_dir)
    files: list[tuple[Path, str]] = []
    for f in sorted(root.rglob("*")):
        if not f.is_file():
            continue
        rel = f.relative_to(root)
        if any(p in _SOURCE_SKIP_DIRS or p.startswith(".") for p in rel.parts[:-1]):
            continue
        if f.name.startswith(".") or f.name == "TIME":
            continue
        if f.suffix.lower() in _SOURCE_SKIP_SUFFIX:
            continue
        files.append((f, rel.as_posix()))
    return files


async def _submit_target_code(
        app_name: str, app_type: Literal["spark", "flink"],
        commit_cmd: str, project_dir: Path,
        *, project_id: str | None = None, redis_key: str | None = None,
) -> None:
    """
    将项目源码传到 code.commit.path/{app_type}/{date}/{app_name}，
    并把定位信息 upsert 到 code.app_file_idx（idx_type='brief'）。

    先落命令再传源码：上传失败也保留命令；集群关闭时也登记。
    """
    create_time = datetime.now(timezone.utc)
    date = create_time.date().isoformat()
    try:
        source_type, root = _commit_source_conf()
    except Exception as exc:
        logger.error(f"读取 code.commit 配置失败，跳过代码提交登记: {exc}")
        return

    rel = _commit_rel_dir(app_type, date, app_name)
    source_dir = _commit_public_dir(source_type, root, rel)

    saved = await _save_app_file_idx(
        app_name=app_name, app_type=app_type, commit_cmd=commit_cmd,
        source_type=source_type, source_dir=source_dir,
        project_id=project_id, idx_type="brief",
    )
    if not saved:
        logger.error("写入 code.app_file_idx 失败（不影响后续上传）")
    else:
        # 登记到 Postgres 之后立即删掉 Redis 注册信息；后续提交从
        # code.app_file_idx.commit_cmd 回退，不再依赖 Redis。
        try:
            key = redis_key or (
                f"{'DDA' if app_type == 'flink' else 'DAA'}:{Path(project_dir).name}")
            redis_con.delete(key)
        except Exception as exc:  # noqa: BLE001
            logger.warning("删除 Redis 提交注册信息失败: %s: %s",
                           type(exc).__name__, exc)

    try:
        manifest = _source_manifest(Path(project_dir))
        if not manifest:
            logger.error(f"{project_dir} 里没有可上传的源码文件，跳过代码提交")
            return
        if source_type == "hdfs":
            await asyncio.to_thread(_upload_commit_hdfs, root, rel, manifest)
        elif source_type == "local":
            await asyncio.to_thread(_upload_commit_local, root, rel, manifest)
        elif source_type == "ssh":
            await asyncio.to_thread(_upload_commit_ssh, root, rel, manifest)
        else:
            await asyncio.to_thread(_upload_commit_git, root, rel, manifest)
    except Exception as exc:
        logger.error(f"提交源码到 {source_type} 失败（不影响落库）: {type(exc).__name__}: {exc}")


def _schedule_submit_target_code(*args, **kwargs) -> None:
    """从同步打包函数里调度异步提交任务；没有事件循环时退到后台线程"""
    coro = _submit_target_code(*args, **kwargs)
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None

    if loop is None:
        def _runner():
            try:
                asyncio.run(coro)
            except Exception as exc:
                logger.error(f"后台提交代码任务失败: {type(exc).__name__}: {exc}")

        threading.Thread(target=_runner, daemon=True).start()
        return

    task = loop.create_task(coro)
    _COMMIT_TASKS.add(task)

    def _done(t: asyncio.Task):
        _COMMIT_TASKS.discard(t)
        if not t.cancelled() and t.exception() is not None:
            logger.error(f"后台提交代码任务失败: {t.exception()}")

    task.add_done_callback(_done)


_SHADE_PLUGIN_XML = """
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-shade-plugin</artifactId>
                <version>3.5.1</version>
                <executions>
                    <execution>
                        <phase>package</phase>
                        <goals><goal>shade</goal></goals>
                        <configuration>
                            <createDependencyReducedPom>false</createDependencyReducedPom>
                            <!-- Flink/Hadoop/log 由集群提供，不打进 jar；只带项目真正缺的依赖 -->
                            <artifactSet>
                                <excludes>
                                    <exclude>org.apache.flink:flink-clients</exclude>
                                    <exclude>org.apache.flink:flink-core</exclude>
                                    <exclude>org.apache.flink:flink-java</exclude>
                                    <exclude>org.apache.flink:flink-runtime</exclude>
                                    <exclude>org.apache.flink:flink-streaming-java</exclude>
                                    <exclude>org.apache.flink:flink-optimizer</exclude>
                                    <exclude>org.apache.flink:flink-annotations</exclude>
                                    <exclude>org.apache.flink:flink-metrics-core</exclude>
                                    <exclude>org.apache.flink:flink-json</exclude>
                                    <exclude>org.apache.flink:flink-runtime-web</exclude>
                                    <exclude>org.apache.flink:flink-connector-files</exclude>
                                    <exclude>org.apache.flink:flink-table-*</exclude>
                                    <exclude>org.apache.flink:flink-dist</exclude>
                                    <exclude>org.apache.flink:flink-scala*</exclude>
                                    <exclude>org.apache.flink:flink-rpc-*</exclude>
                                    <exclude>org.apache.flink:flink-shaded-*</exclude>
                                    <exclude>org.apache.hadoop:*</exclude>
                                    <exclude>org.apache.hadoop.thirdparty:*</exclude>
                                    <exclude>log4j:*</exclude>
                                    <exclude>org.slf4j:*</exclude>
                                </excludes>
                            </artifactSet>
                            <filters>
                                <!-- 只保留集群实际平台（Linux x86_64）的原生库，避免把 win/mac/arm 全打进去 -->
                                <filter>
                                    <artifact>com.ververica:frocksdbjni</artifact>
                                    <includes>
                                        <include>org/rocksdb/**</include>
                                        <include>librocksdbjni-linux64.so</include>
                                        <include>META-INF/**</include>
                                    </includes>
                                </filter>
                                <filter>
                                    <artifact>com.github.luben:zstd-jni</artifact>
                                    <includes>
                                        <include>com/github/luben/zstd/**</include>
                                        <include>linux/amd64/**</include>
                                        <include>META-INF/**</include>
                                    </includes>
                                </filter>
                                <filter>
                                    <artifact>org.xerial.snappy:snappy-java</artifact>
                                    <includes>
                                        <include>org/xerial/snappy/*.class</include>
                                        <include>org/xerial/snappy/**/*.class</include>
                                        <include>org/xerial/snappy/native/Linux/x86_64/**</include>
                                        <include>META-INF/**</include>
                                    </includes>
                                </filter>
                                <filter>
                                    <artifact>*:*</artifact>
                                    <excludes>
                                        <exclude>META-INF/*.SF</exclude>
                                        <exclude>META-INF/*.DSA</exclude>
                                        <exclude>META-INF/*.RSA</exclude>
                                    </excludes>
                                </filter>
                            </filters>
                            <transformers>
                                <transformer implementation="org.apache.maven.plugins.shade.resource.ServicesResourceTransformer"/>
                            </transformers>
                        </configuration>
                    </execution>
                </executions>
            </plugin>
"""


def _ensure_flink_shade_plugin(app_path: str | Path) -> None:
    """老项目 POM 没有 shade 时补上：提交只上传一个 fat jar。"""
    pom = Path(app_path) / "pom.xml"
    if not pom.is_file():
        raise ValueError(f"pom.xml 不存在: {pom}")
    text = pom.read_text(encoding="utf-8")
    if "maven-shade-plugin" in text:
        return
    if "</plugins>" in text:
        text = text.replace("</plugins>", _SHADE_PLUGIN_XML + "        </plugins>", 1)
    elif "</build>" in text:
        text = text.replace(
            "</build>",
            "        <plugins>" + _SHADE_PLUGIN_XML + "        </plugins>\n    </build>",
            1,
        )
    else:
        raise ValueError(f"pom.xml 没有 build/plugins，无法注入 shade: {pom}")
    tmp = pom.with_name(".pom.xml.tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(pom)


def _handler_redis_key(app_type: Literal["flink", "spark"], project_name: str) -> str:
    prefix = "DDA" if app_type == "flink" else "DAA"
    return f"{prefix}:{project_name}"


def _pick_flink_jar(target_path: Path) -> Path | None:
    """排除 original-/sources/javadoc，多个时取最大的主 jar"""
    candidates = [
        f for f in target_path.glob("*.jar")
        if f.is_file()
           and not f.name.startswith("original-")
           and not re.search(r"-(sources|javadoc|tests?|shaded-classes)\.jar$", f.name,
                             re.IGNORECASE)
    ]
    return max(candidates, key=lambda p: p.stat().st_size) if candidates else None


def _flink_jar_hint(app_path: str | Path) -> str:
    """中断前还没打包：先用 target 里已有的 jar，再按 pom 坐标预测，最后给占位符"""
    jar = _pick_flink_jar(Path(app_path) / "target")
    if jar is not None:
        return jar.name
    pom = Path(app_path) / "pom.xml"
    try:
        root = ET.parse(pom).getroot()
    except Exception:  # noqa: BLE001
        return "<jar>"

    def child(parent, name: str):
        if parent is None:
            return None
        for item in parent:
            if item.tag.rsplit("}", 1)[-1] == name:
                return item
        return None

    def child_text(parent, name: str) -> str:
        node = child(parent, name)
        return (node.text or "").strip() if node is not None else ""

    artifact_id = child_text(root, "artifactId")
    version = child_text(root, "version") or child_text(child(root, "parent"), "version")
    final_name = child_text(child(root, "build"), "finalName")
    name = final_name or (f"{artifact_id}-{version}" if artifact_id and version else "")
    if not name or "${" in name:
        return "<jar>"
    return name if name.endswith(".jar") else f"{name}.jar"


def _yarn_dir_name_error(name: str) -> str | None:
    if name in (".", "..") or "/" in name or "\\" in name:
        return f"应用名不能作为目录名: {name!r}"
    return None


def _compose_flink_command(
        submit_command: dict, yarn_app_name: str, jar_name: str,
        app_type: str = "flink",
) -> str:
    """Flink 1.18 run-application 只认 generic 选项 + -D；-yjm/-ytm/-yn/-ys 等短选项不适用"""
    command_list: list[str] = ["flink", "run-application", "-t", "yarn-application", "-d"]
    app_args: list[str] = []
    for k, v in submit_command.items():
        if k == "c":
            command_list += ["-c", str(v)]
        elif k == "p":
            command_list += ["-p", str(v)]
        elif k == "yjm":
            command_list += ["-D", f"jobmanager.memory.process.size={v}m"]
        elif k == "ytm":
            command_list += ["-D", f"taskmanager.memory.process.size={v}m"]
        elif k == "ys":
            command_list += ["-D", f"taskmanager.numberOfTaskSlots={v}"]
        elif k == "ynm":
            command_list += ["-D", f"yarn.application.name={v}"]
        elif k == "yn":
            # Application Mode 下 TM 数量由 slots/并行度决定，忽略
            continue
        elif k == "app_params":
            for p_k, p_v in (v or {}).items():
                app_args += [str(p_k), str(p_v)]
        else:
            command_list += ["-D", f"{k}={v}"]
    if not submit_command.get("ynm"):
        # 固定 YARN 应用名，保证 code.app_file_idx 的 app_name 与 RM 里的 name 一致
        command_list += ["-D", f"yarn.application.name={yarn_app_name}"]
    command_list.append(f"hdfs:///app/{app_type}/jar/{jar_name}")
    command_list += app_args
    return shlex.join(command_list)


def _package_submit_f_command(
        app_path: str | Path, submit_command_str: str, app_name: str,
        app_type: str = "flink", project_id: str | None = None,
) -> dict:
    if project_id:
        from sqlalchemy import select as _select
        from SPO.cluster_env_model import ConfigDrift
        from Tools.db import SessionLocal as _SessionLocal
        with _SessionLocal() as session:
            drift = session.execute(_select(ConfigDrift).where(
                and_(
                    ConfigDrift.project_id == project_id,
                    ConfigDrift.status == "pending",
                )
            )).scalar_one_or_none()
        if drift is not None:
            return {"type": "error",
                    "msg": f"项目配置存在待处理的 drift（config_drift id={drift.id}）。"
                           f"请先在页面选择保留或回滚后再提交。",
                    "app_type": app_type}
    # 打包：CVA 已经跑过测试；提交阶段跳过测试，避免测试代码问题阻塞应用打包
    if app_type == "flink":
        try:
            _ensure_flink_shade_plugin(app_path)
        except Exception as exc:  # noqa: BLE001
            return {"type": "error", "msg": f"注入 shade 插件失败：{exc}",
                    "app_type": app_type}
    rc, out = run_mvn_command("mvn clean package -Dmaven.test.skip=true", path=app_path)
    if rc != 0:
        return {"type": "error", "msg": f"mvn clean package 失败(rc={rc})：{out[:2000]}",
                "app_type": app_type}
    # 查找关于 jar 包的位置：排除 original-/sources/javadoc，多个时取最大的主 jar
    target_path = Path(app_path) / "target"
    jar_file = _pick_flink_jar(target_path)
    if not jar_file:
        return {"type": "error", "msg": f"未找到 {target_path} 下的 jar 包", "app_type": app_type}

    # 只上传一个 fat jar；Flink 依赖已在 jar 内，不再走 usrlib 的多文件上传
    target_dir = f"/app/{app_type}/jar"
    cmd_dir = f"/app/{app_type}/cmd"
    # 处理注册表信息
    submit_command = json.loads(submit_command_str)
    # ynm 会覆盖 YARN 应用名；表、cmd 文件名和 job__restart 都按 YARN 名对齐
    yarn_app_name = str(submit_command.get("ynm") or app_name)
    name_error = _yarn_dir_name_error(yarn_app_name)
    if name_error:
        return {"type": "error", "msg": name_error, "app_type": app_type}
    complete_command = _compose_flink_command(
        submit_command, yarn_app_name, jar_file.name, app_type)
    # 本地留一份 cmd，再按集群开关决定是否上传
    cmd_local = Path(app_path) / f"{yarn_app_name}.cmd"
    cmd_local.write_text(complete_command, encoding="utf-8")

    # 源码登记到 code.commit + code.app_file_idx（与集群提交互不影响）
    _schedule_submit_target_code(
        app_name=yarn_app_name, app_type="flink", commit_cmd=complete_command,
        project_dir=Path(app_path), project_id=project_id,
        redis_key=f"DDA:{Path(app_path).name}",
    )

    # 运行
    if not CONNECT_TO_CLUSTER:
        return {"type": "info",
                "msg": (f"集群被明令禁止启用，请手动将对应文件上传到集群并运行，可参考命令：{complete_command}"
                        f"\n项目在于：{app_path}"),
                "app_type": app_type, "command": complete_command}

    _hdfs_ensure_dir(target_dir)
    _hdfs_ensure_dir(cmd_dir)
    _hdfs_client.upload(target_dir, jar_file, overwrite=True)
    _hdfs_client.upload(cmd_dir, cmd_local, overwrite=True)

    host = urlparse(manager).hostname or ""
    res = node_ssh.run(host, complete_command, timeout=120)
    if not res.ok or (getattr(res, "rc", 0) or 0) != 0:
        return {"type": "error", "msg": f"执行命令 {complete_command} 失败, 错误信息{res.stderr or res.stdout or ""}",
                "app_type": app_type, "command": complete_command}
    return {"type": "info", "msg": f"执行命令 {complete_command} 成功, 输出信息{res.stdout or res.stderr or ""}",
            "app_type": app_type, "command": complete_command}


def _hdfs_uri(path: str) -> str:
    """HDFS 绝对路径 -> spark-submit 认识的形式（走默认 FS，不写 authority）"""
    return f"hdfs://{path}" if path.startswith("/") else f"hdfs:///{path}"


def _hdfs_ensure_dir(path: str) -> None:
    if _hdfs_client is None:  # 集群禁用：不触碰 HDFS
        return
    # status 存在时返回 dict（可能是空 dict），不存在时返回 None —— 不能用真假判断
    if _hdfs_client.status(path, strict=False) is None:
        _hdfs_client.makedirs(path)


def _hdfs_upload_file(target: str, local: str | Path) -> str:
    """上传单个文件到 HDFS 的完整目标路径，已存在时覆盖"""
    if _hdfs_client is None:  # 集群禁用：只返回约定路径，不真上传
        return target
    parent = target.rsplit("/", 1)[0]
    if parent:
        _hdfs_ensure_dir(parent)
    _hdfs_client.upload(target, str(local), overwrite=True)
    return target


def _spark_archive_conf() -> str | None:
    """预上传的 spark jars 归档；HDFS 上不存在就不加，免得 spark-submit 起不来"""
    if _hdfs_client is None or not SPARK_ARCHIVE:  # 集群禁用：不加载归档
        return None
    archive_path = urlparse(SPARK_ARCHIVE).path if "://" in SPARK_ARCHIVE else SPARK_ARCHIVE
    if not archive_path:
        return None
    try:
        if _hdfs_client.status(archive_path, strict=False) is not None:
            return f"spark.yarn.archive={SPARK_ARCHIVE}"
    except Exception as e:
        logger.warning(f"检查 spark.yarn.archive 失败，本次不加载: {type(e).__name__}: {e}")
    return None


def _package_submit_s_command(
        app_path: str | Path, submit_command_str: str,
        *,
        app_name: str, app_type: str = "spark",
        project_id: str | None = None, build_only: bool = False,
) -> dict:
    """
    打包并提交 python spark 应用

    - 资源目录：/app/spark/{app_name}（按应用名，运维 Agent 能直接对应 YARN 应用）
    - 命令目录：/app/spark/cmd/{app_name}.cmd
    - 辅助 .py：1 个直接传，多个打成 aux.zip，统一走 --py-files
    - 非 .py：上传后走 --files
    """
    try:
        submit_command = json.loads(submit_command_str)

        main_file = submit_command.get("main_file")
        if not main_file:
            return {"type": "error", "msg": "提交信息里缺少 main_file", "app_type": app_type}
        # 统一成 resolved 路径：Windows 下临时目录可能是 8.3 短名，
        # 而 analysis_business_files 返回的是传入前缀拼出来的路径，两边不统一会 relative_to 失败
        app_path = Path(app_path).resolve()
        python_dir = app_path / "src" / "main" / "python"
        main_path = (app_path / main_file).resolve()
        if not main_path.is_relative_to(python_dir) or not main_path.is_file():
            return {"type": "error", "msg": f"主文件不存在或不在 src/main/python 下: {main_file}",
                    "app_type": app_type}
        if main_path.suffix.lower() != ".py":
            return {"type": "error", "msg": f"主文件必须是 .py: {main_file}", "app_type": app_type}

        py_files, other_files = analysis_business_files(app_path)
        aux_py = [f for f in py_files if f.resolve() != main_path]

        resource_dir = f"{SPARK_DIR}/{app_name}"
        cmd_dir = f"{SPARK_DIR}/cmd"
        if not build_only:
            _hdfs_ensure_dir(resource_dir)
            _hdfs_ensure_dir(cmd_dir)

        # 主文件
        main_hdfs = f"{resource_dir}/{main_path.name}"
        if not build_only:
            main_hdfs = _hdfs_upload_file(main_hdfs, main_path)

        # 辅助 .py：1 个直接传，多个打成一个 zip
        py_files_arg: list[str] = []
        if len(aux_py) == 1:
            rel = aux_py[0].relative_to(python_dir).as_posix()
            aux_hdfs = f"{resource_dir}/{rel}"
            if not build_only:
                aux_hdfs = _hdfs_upload_file(aux_hdfs, aux_py[0])
            py_files_arg.append(_hdfs_uri(aux_hdfs))
        elif len(aux_py) > 1:
            aux_hdfs = f"{resource_dir}/aux.zip"
            if not build_only:
                with tempfile.TemporaryDirectory() as tmp:
                    zip_path = Path(tmp) / "aux.zip"
                    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
                        for f in aux_py:
                            zf.write(f, f.relative_to(python_dir).as_posix())
                    aux_hdfs = _hdfs_upload_file(aux_hdfs, zip_path)
            py_files_arg.append(_hdfs_uri(aux_hdfs))

        # 非 .py：业务目录里发现的 + 注册时额外指定的 files
        files_arg: list[str] = []
        uploaded: set[Path] = set()
        for f in other_files:
            rel = f.relative_to(python_dir).as_posix()
            hdfs_path = f"{resource_dir}/files/{rel}"
            if not build_only:
                hdfs_path = _hdfs_upload_file(hdfs_path, f)
            files_arg.append(_hdfs_uri(hdfs_path))
            uploaded.add(f.resolve())
        for rel in submit_command.get("files") or []:
            extra = (app_path / rel).resolve()
            if not extra.is_relative_to(app_path.resolve()) or not extra.is_file():
                return {"type": "error", "msg": f"files 里的文件不存在或在项目外: {rel}",
                        "app_type": app_type}
            if extra.suffix.lower() == ".py":
                return {"type": "error", "msg": f"files 只用于非代码资源，.py 请放到 src/main/python: {rel}",
                        "app_type": app_type}
            if extra in uploaded:
                continue
            hdfs_path = f"{resource_dir}/files/extra/{rel}"
            if not build_only:
                hdfs_path = _hdfs_upload_file(hdfs_path, extra)
            files_arg.append(_hdfs_uri(hdfs_path))
            uploaded.add(extra)

        # 拼 spark-submit 命令
        cmd: list[str] = [
            SPARK_SUBMIT_BIN,
            "--master", "yarn",
            "--deploy-mode", "cluster",
            "--name", app_name,
            "--conf", "spark.yarn.submit.waitAppCompletion=false",
            "--conf", f"spark.yarn.appMasterEnv.PYSPARK_PYTHON={SPARK_PYTHON}",
            "--conf", f"spark.yarn.appMasterEnv.PYSPARK_DRIVER_PYTHON={SPARK_PYTHON}",
            "--conf", f"spark.executorEnv.PYSPARK_PYTHON={SPARK_PYTHON}",
        ]
        if archive_conf := _spark_archive_conf():
            cmd += ["--conf", archive_conf]
        for k, v in (submit_command.get("conf") or {}).items():
            cmd += ["--conf", f"{k}={v}"]
        if submit_command.get("driver_memory"):
            cmd += ["--driver-memory", str(submit_command["driver_memory"])]
        if submit_command.get("executor_memory"):
            cmd += ["--executor-memory", str(submit_command["executor_memory"])]
        if submit_command.get("num_executors") is not None:
            cmd += ["--num-executors", str(submit_command["num_executors"])]
        if submit_command.get("executor_cores") is not None:
            cmd += ["--executor-cores", str(submit_command["executor_cores"])]
        if py_files_arg:
            cmd += ["--py-files", ",".join(py_files_arg)]
        if files_arg:
            cmd += ["--files", ",".join(files_arg)]
        cmd.append(_hdfs_uri(main_hdfs))
        for k, v in (submit_command.get("app_params") or {}).items():
            cmd += [str(k), str(v)]
        complete_command = shlex.join(cmd)

        if build_only:
            return {"type": "info", "command": complete_command, "app_type": app_type}

        # 本地留一份 cmd，再上传到 /app/spark/cmd
        cmd_local = app_path / f"{app_name}.cmd"
        cmd_local.write_text(complete_command, encoding="utf-8")
        cmd_hdfs = _hdfs_upload_file(f"{cmd_dir}/{app_name}.cmd", cmd_local)

        # 源码登记到 code.commit + code.app_file_idx（与集群提交互不影响）
        _schedule_submit_target_code(
            app_name=app_name, app_type="spark", commit_cmd=complete_command,
            project_dir=app_path, project_id=project_id,
            redis_key=f"DAA:{Path(app_path).name}",
        )

        if not CONNECT_TO_CLUSTER:
            return {"type": "info",
                    "msg": (f"集群被明令禁止启用，请手动将对应文件上传到集群，并运行，可参考命令：{complete_command}"
                            f"\n项目在于：{app_path}"),
                    "app_type": app_type, "command": complete_command}
        host = urlparse(manager).hostname or ""
        res = node_ssh.run(host, complete_command, timeout=60)
        # node_ssh 的 ok 只代表 ssh 执行完了；命令本身失败要看 rc
        if not res.ok or res.rc != 0:
            detail = res.message or (res.stderr or res.stdout or "").strip()
            return {"type": "error",
                    "msg": (f"执行 spark-submit 失败(ok={res.ok}, rc={res.rc}, {res.error_kind}): "
                            f"{detail}\n命令：{complete_command}"),
                    "app_type": app_type, "command": complete_command}
        return {"type": "info",
                "msg": (f"spark 应用已提交：app_name={app_name}\n"
                        f"资源目录：hdfs://{resource_dir}\n"
                        f"命令文件：hdfs://{cmd_hdfs}\n"
                        f"输出：{res.stdout or res.stderr}"),
                "app_type": app_type, "command": complete_command}
    except Exception as e:
        logger.error(f"提交 spark 应用失败{type(e).__name__}: {e}")
        return {"type": "error", "msg": f"提交 spark 应用失败{type(e).__name__}: {e}", "app_type": app_type}


async def _register_reference_command(
        *, project_id: str | None, app_name: str,
        app_type: Literal["spark", "flink"],
        submit_command_str: str, app_path: Path,
) -> tuple[bool, bool, str]:
    """
    中断前生成参考命令并写 code.app_file_idx（idx_type='tmp'）。
    返回 (registered, fatal, message)：fatal=True 表示命令本身构建不出来。
    """
    if not Path(app_path).is_dir():
        return False, True, f"项目目录不存在: {app_path}"
    try:
        submit_command = json.loads(submit_command_str)
        if app_type == "flink":
            row_name = str(submit_command.get("ynm") or app_name)
            name_error = _yarn_dir_name_error(row_name)
            if name_error:
                return False, True, name_error
            command = _compose_flink_command(
                submit_command, row_name, _flink_jar_hint(app_path))
        elif app_type == "spark":
            row_name = app_name
            plan = _package_submit_s_command(
                app_path, submit_command_str, app_name=app_name,
                app_type=app_type, build_only=True)
            if plan.get("type") != "info" or not plan.get("command"):
                return False, True, plan.get("msg") or "无法构建参考命令"
            command = plan["command"]
        else:
            return False, True, f"不支持的应用类型: {app_type}"
    except Exception as exc:  # noqa: BLE001
        logger.exception("构建参考命令失败")
        return False, True, f"构建参考命令失败: {type(exc).__name__}: {exc}"

    try:
        source_type, root = _commit_source_conf()
        source_dir = _commit_public_dir(
            source_type, root,
            _commit_rel_dir(app_type, datetime.now(timezone.utc).date().isoformat(), row_name),
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"读取 code.commit 配置失败，跳过参考命令登记: {exc}")
        return False, False, f"读取 code.commit 配置失败: {exc}"

    ok = await _save_app_file_idx(
        app_name=row_name, app_type=app_type, commit_cmd=command,
        source_type=source_type, source_dir=source_dir,
        project_id=project_id, idx_type="tmp",
    )
    return ok, False, "" if ok else "写入 code.app_file_idx 失败"


def _splicing_doc(doc_info: dict) -> dict:
    # 主要为 CodeSummary
    doc_type = doc_info.get("type")
    app_type = doc_info.get("app_type")
    if doc_type is None or doc_type != "info":
        return {"type": "error", "msg": f"_splicing_doc函数传入了不该传入的类型：doc_type: {doc_type}，应为 info",
                "app_type": app_type}
    res_lines = []
    data_result = doc_info.get("data_result")
    raw_mermaid = doc_info.get("mermaid_flowgraph") or ""
    mermaid_flowgraph, mermaid_error = check_and_repair_mermaid(raw_mermaid)
    snippets = doc_info.get("snippets", [])

    # 代码片段里的 file_path 是项目相对路径；IDE 链接要补上真实项目根目录
    date = doc_info.get("date")
    project_name = doc_info.get("project_name")
    project_dir = None
    if date and project_name:
        project_dir = (
                ROOT_BASE_DIR_PATH / "tmp_code" / str(app_type) / str(date) / str(project_name)
        ).resolve()

    res_lines.append("## 数据结果\n")
    res_lines.append(data_result or "无" + "\n")
    res_lines.append("## 流程图\n")
    if mermaid_flowgraph:
        res_lines.append(f"```mermaid\n{mermaid_flowgraph}\n```\n")
    elif raw_mermaid:
        res_lines.append("流程图生成失败（已省略）\n")
    else:
        res_lines.append("无结果\n")
    if snippets:
        res_lines.append("## 核心代码片段（按优先级）\n")
        for snippet in snippets:
            file_path = (snippet.get("file_path") or "").strip()
            start_line = snippet.get("start_line")
            end_line = snippet.get("end_line")
            snippet_text = (snippet.get("snippet") or "").strip()

            if file_path:
                res_lines.append(f"### {file_path} : {start_line}-{end_line}\n")
            res_lines.append(f"**优先级**：{snippet.get('priority')}")
            # 模型没给片段内容（或只有空白）时不输出空 ``` 围栏
            if snippet_text:
                lang = "java" if app_type == "flink" else "python"
                res_lines.append(f"```{lang}\n{snippet_text}\n```\n")
            if note := snippet.get("note"):
                res_lines.append(f"> {note}\n")
            if file_path:
                if project_dir:
                    target = (project_dir / file_path).resolve()
                    target_url = quote(target.as_posix(), safe="/:")
                else:
                    # 缺 date/project_name 时保持相对路径，交给前端用 projectDir 拼
                    target_url = quote(file_path, safe="/:")
                # 路径里有空格（如 “pycharm study”），必须编码；# 只留给行号锚点
                res_lines.append(
                    f"[在 IDE 中查看](IDE://{target_url}"
                    f"#L{start_line}-L{end_line})\n")
    return {
        "type": "info",
        "msg": "\n".join(res_lines),
        "app_type": app_type,
        "mermaid_error": mermaid_error,
    }


# --------------- nodes ---------------
def _verify_input_handler(state: CodeVerifyAgentInputState) -> CodeVerifyAgentMainState | dict[str, Any]:
    if state.get("is_consult"):
        question = str(state.get("consult_question") or "").strip()
        return {
            "messages": [HumanMessage(content=question)],
            "is_consult": True,
        }
    logger.debug("埋点：正在进行验证")
    task_list = state.get("original_task_list") or []
    app_type = state.get("app_type")
    code_source = state.get("source")
    date = state.get("date")
    p_name = state.get("project_name")
    tasks_str = "\n".join(task_list)
    background_msg = state.get("background_msg")
    retry_hint = str(state.get("retry_hint") or "").strip()
    if background_msg:
        # 后台回流必须以调度 Agent 身份出现，否则 CVA 会把它当成自己上一轮的话去续写
        msg = f"[调度Agent → 验证Agent] 后台深层任务已回传。\n{background_msg}"
        if retry_hint:
            msg = f"{msg}\n\n[系统自动重试提示]\n{retry_hint}"
    elif code_source == "system_retry":
        # supervisor 的 CVA-only 重试：同工作区、只验证，不允许改代码/提交
        msg = (
            "这是对现有项目的自动重试验证：上一次验证因系统/模型异常中断，"
            "代码没有改动。不要要求重写代码，不要提交；"
            "先用 get_project_list 核对现有文件，再继续验证。\n"
            f"原始任务列表：\n{tasks_str}\n"
            f"上次失败信息：\n{retry_hint or '（无）'}"
        )
    else:
        msg = f"""
        代码编写者：{code_source}，已经完成了对应的{app_type}任务，原始的任务列表如下：
        {tasks_str}
        他最后的回复为：{state.get("source_msg")}
        """
        if retry_hint:
            msg = f"{msg}\n\n[系统自动重试提示]\n{retry_hint}"
    code_verify_agent_main_state = CodeVerifyAgentMainState(
        messages=[HumanMessage(content=msg)],
        date=date,
        project_name=p_name,
        app_type=app_type,
        source="dispatcher" if background_msg else code_source,
        original_task_list=state.get("original_task_list") or [],
        mermaid_retry_num=0,  # 每次质检只允许重修一次流程图
        is_submit=state.get("is_submit", False),
        is_ops=state.get("is_ops", False),
        is_worker=state.get("is_worker", False),
        status=state.get("status", "preliminary"),
        project_id=state.get("project_id"),
        task_id=state.get("task_id"),
        run_id=state.get("run_id"),
        attempt_no=state.get("attempt_no"),
        # 每次质检重新累计；channel 会跨 invoke 保留，必须显式清空
        usage_metadata=None,
        response_metadata=None,
    )
    if background_msg:
        # 后台回流是一次全新判断：清掉上一轮 handed_off 留下的结果和失败计数
        code_verify_agent_main_state.pop("deep_result", None)
        code_verify_agent_main_state.pop("shallow_result", None)
        code_verify_agent_main_state["fail_num"] = 0
        # 上一轮工具网关的临时调用/临时消息不能带进来
        code_verify_agent_main_state["remaining_tool_calls"] = []
        code_verify_agent_main_state["temp_ai_ids"] = []
        code_verify_agent_main_state["processed_action_tool_ids"] = []
        code_verify_agent_main_state["pending_deep_call"] = {}
        code_verify_agent_main_state["pending_deep_tool_call_id"] = ""
        code_verify_agent_main_state["code_summary"] = {}
    if repair_num := state.get("repair_num"):
        code_verify_agent_main_state["repair_num"] = repair_num
    if is_repair := state.get("is_repair"):
        code_verify_agent_main_state["is_repair"] = is_repair
    if deep_task_id := state.get("deep_task_id"):
        code_verify_agent_main_state["deep_task_id"] = deep_task_id
    return code_verify_agent_main_state


async def _verify_agent_chat(state: CodeVerifyAgentMainState, runtime: Runtime) -> list[Command]:
    verify_agent_update = await run_before_model(verify_agent_middleware, state, runtime)
    # 本轮（含中间件重试）所有模型调用的用量；节点返回时并入 state 持久化
    round_usages: list[dict[str, Any]] = []

    verify_request = ModelRequest(
        model=_verify_model,
        messages=state.get("messages"),
        system_message=SystemMessage(content=_verify_system_prompt),
        tools=code_verify_agent_tools,
        state=state,  # type: ignore[arg-type]
        runtime=runtime,
    )

    async def verify_execute(ver_request: ModelRequest) -> ModelResponse:
        project_id = state.get("project_id")
        admin_id = admin_id_of(runtime.context.user_id)
        if project_id and admin_id:
            try:
                drift = await asyncio.to_thread(check_project, admin_id, project_id)
            except Exception:
                drift = {"clean": True}
            if not drift.get("clean"):
                if drift.get("public_drift") and not drift.get("drift_id"):
                    content = ("cluster_resources 与项目记录的公有快照不一致。"
                               "请先让管理员处理 public drift（保留/回滚），决策前不继续验证。")
                else:
                    content = (f"项目资源配置与记录不一致"
                               f"（config_drift id={drift.get('drift_id')}）。"
                               "请先让用户选择保留修改或回滚；决策前不继续验证。")
                return ModelResponse(result=[AIMessage(content=content)])
        logger.debug("埋点：CVA 本轮可用工具：%s",
                     [getattr(tool, "name", str(tool)) for tool in (ver_request.tools or [])])
        mags = ([ver_request.system_message]
                if ver_request.system_message else []) + ver_request.messages
        # 工具被取消/异常时，历史里会留下没有 ToolMessage 的 tool_call；下一次模型调用会 400
        mags = [*mags, *repair_missing_tool_messages(mags)]
        # 业务工具和动作工具一起绑定；auto 允许模型"不再调工具"作为收尾信号
        model_ = ver_request.model.bind_tools(
            ver_request.tools or [],
            tool_choice=ver_request.tool_choice or "auto",
        )
        raw_msg = await model_.ainvoke(mags, config={"tags": ["agent:code_verify"]})
        if isinstance(raw_msg, AIMessage) and getattr(raw_msg, "usage_metadata", None):
            round_usages.append(raw_msg.usage_metadata)
        logger.debug(f"埋点：CVA 原始输出为:{raw_msg}")
        # 模型偶尔把 true/false/null 写成 Python 字面量；能修就修，截断的留给网关提示分块
        if isinstance(raw_msg, AIMessage) and getattr(raw_msg, "invalid_tool_calls", None):
            repair_status, repaired = repair_invalid_tool_calls(raw_msg)
            if repair_status == "ok" and repaired:
                raw_msg = repaired
        return ModelResponse(result=[raw_msg])

    if verify_agent_chain is not None:
        verify_result = await verify_agent_chain(verify_request, verify_execute)
    else:
        verify_result = ComposedModelResult(model_response=await verify_execute(verify_request))

    # middleware（ToolCallHistoryGuard）可能补 ToolMessage；这些修复必须排在
    # 本次模型响应之前，且不能被后面的 **update 覆盖掉模型响应。
    middleware_update = dict(verify_agent_update or {})
    middleware_messages = list(middleware_update.pop("messages", []) or [])
    commands: list[Command] = [Command(update={
        "messages": [*middleware_messages, *verify_result.model_response.result],
        **middleware_update,
        # 全程累加：每次 ver_chat 的调用量都并入 state，最终由 ver_end 一次性回传父图
        "usage_metadata": merge_raw_usage(state.get("usage_metadata"), *round_usages),
    })]
    commands.extend(verify_result.commands)
    return commands


def _parent_command(
        state: CodeVerifyAgentMainState, runtime: Runtime, *,
        goto: str, update: dict[str, Any],
) -> Command:
    """worker 模式回到本图的 ver_end；旧链路才回流父图的 dis_chat/work_end。"""
    if state.get("is_worker"):
        return Command(goto="ver_end", update=update)
    return Command(graph=Command.PARENT, goto=goto, update=update)


def _route_error(state: CodeVerifyAgentMainState, runtime: Runtime, desc: str,
                 verify_id: str, usage_metadata: dict, response_metadata: dict,
                 from_: str = "ver_chat") -> Command:
    return _parent_command(
        state, runtime, goto="work_end",
        update={
            "type": "error",
            "desc": desc,
            "from_": from_,
            "thread_id": runtime.context.thread_id,
            "app_type": state.get("app_type"),
            "date": state.get("date"),
            "project_name": state.get("project_name"),
            "id": verify_id,
            "usage_metadata": usage_metadata,
            "response_metadata": response_metadata,
        },
    )


def _deep_test_file_problem(app_type: str, app_path: Path, deep_command: list[dict]) -> str:
    """深层命令必须指向已经写好、确实存在的测试类/文件"""
    if not deep_command:
        return ("深层命令为空：请先写好深层测试文件，再把 target_class/target_method "
                "（Flink）或 test_file（Spark）填进 deep_command。")
    problems: list[str] = []
    if app_type == "flink":
        for command in deep_command:
            target_class = (command.get("target_class") or "").strip()
            if not target_class:
                problems.append("flink_deep_command 里有 target_class 为空")
                continue
            rel = "src/test/java/" + target_class.replace(".", "/") + ".java"
            test_path = app_path / rel
            if not test_path.is_file():
                problems.append(f"找不到深层测试类 {target_class}（期望 {rel}）")
                continue
            if "@Test" not in test_path.read_text(encoding="utf-8", errors="replace"):
                problems.append(f"深层测试类 {target_class} 没有 @Test 方法")
    elif app_type == "spark":
        tests_dir = (app_path / "src" / "tests").resolve()
        for command in deep_command:
            test_file = (command.get("test_file") or "").strip().replace("\\", "/")
            test_path = (app_path / test_file).resolve() if test_file else None
            if (test_path is None or not test_path.is_relative_to(tests_dir)
                    or not test_path.is_file()):
                problems.append(f"找不到深层测试文件 {test_file or '(空)'}")
                continue
            if not re.search(r"^\s*def\s+test_\w+\s*\(",
                             test_path.read_text(encoding="utf-8", errors="replace"),
                             re.MULTILINE):
                problems.append(f"深层测试文件 {test_file} 没有 test_* 函数")
    return "；".join(problems)


def _test_files_signature(app_type: str, app_path: Path) -> str:
    """测试目录内容哈希；用来判断深层失败后测试是否真的改过"""
    if app_type == "flink":
        test_dir = app_path / "src" / "test" / "java"
        pattern = "*.java"
    elif app_type == "spark":
        test_dir = app_path / "src" / "tests"
        pattern = "*.py"
    else:
        return ""
    if not test_dir.is_dir():
        return ""
    digest = hashlib.sha256()
    try:
        files = sorted(test_dir.rglob(pattern))
    except OSError:
        return ""
    for file in files:
        if not file.is_file():
            continue
        try:
            digest.update(file.relative_to(app_path).as_posix().encode("utf-8"))
            digest.update(b"\0")
            digest.update(file.read_bytes())
            digest.update(b"\0")
        except OSError:
            continue
    return digest.hexdigest()


def _deep_has_failures(deep: Any) -> bool:
    """上一次深层是否有失败/异常结论；后台仍在跑时不能重试"""
    if deep is None:
        return False
    if isinstance(deep, dict):
        deep_status = deep.get("status")
        deep_result = deep.get("result")
    else:
        deep_status = getattr(deep, "status", None)
        deep_result = getattr(deep, "result", None)
    if deep_status in ("handed_off", "running"):
        return False
    if deep_status in ("timeout", "background_timeout", "error", "background_error"):
        return True
    if deep_status not in ("completed", "background_completed"):
        return True
    items = deep_result if isinstance(deep_result, list) else []
    if not items:
        return True
    for item in items:
        if not isinstance(item, dict):
            return True
        if item.get("stage") in ("test-compile", "collect", "syntax"):
            return True
        if item.get("status") in ("failed", "error", "no_tests"):
            return True
    return False


def _background_deep_ok(state: CodeVerifyAgentMainState) -> bool | None:
    """后台回流消息只有文本：按完成/超时/异常措辞判断深层是否可提交。"""
    for msg in reversed(state.get("messages") or []):
        if not isinstance(msg, HumanMessage):
            continue
        text = extract_text_content(msg)
        if "后台任务" not in text:
            continue
        if "已完成" in text:
            return True
        if "超时中断" in text or "执行异常" in text:
            return False
        return None
    return None


# --------------- 工具网关 ---------------
_CVA_TOOL_CATEGORIES = {
    name: cat for cat, names in get_priority_tools(CVA).items() for name in names
}
_CVA_ACTION_TOOLS = {"run_shallow", "run_deep"}


def _cva_annotate_and_sort(tool_calls: list[dict]) -> list[dict]:
    """按注册优先级标注并排序；未注册的放最后。"""
    annotated = []
    for tc in tool_calls:
        name = tc.get("name") if isinstance(tc, dict) else getattr(tc, "name", None)
        cat = _CVA_TOOL_CATEGORIES.get(name, -1)
        annotated.append({**tc, "_category": cat})
    annotated.sort(key=lambda tc: float("inf") if tc["_category"] == -1 else tc["_category"])
    return annotated


def _cva_last_ai(state: CodeVerifyAgentMainState) -> AIMessage | None:
    for msg in reversed(state.get("messages") or []):
        if isinstance(msg, AIMessage):
            return msg
    return None


def _cva_temp_cleanup(temp_ids: list[str]) -> dict[str, Any]:
    if not temp_ids:
        return {}
    return {"messages": [RemoveMessage(id=i) for i in temp_ids], "temp_ai_ids": []}


def _cva_action_updates(state: CodeVerifyAgentMainState) -> dict[str, Any]:
    """解析刚执行完的动作工具 ToolMessage，生成 state 更新；每条只应用一次。"""
    processed = set(state.get("processed_action_tool_ids") or [])
    update: dict[str, Any] = {}
    new_processed: list[str] = []
    compact: list[tuple[ToolMessage, str]] = []
    for msg in reversed(state.get("messages") or []):
        if not isinstance(msg, ToolMessage) or msg.name not in _CVA_ACTION_TOOLS:
            continue
        if msg.tool_call_id in processed:
            continue
        try:
            payload = json.loads(extract_text_content(msg))
        except Exception:
            continue
        new_processed.append(msg.tool_call_id)
        if payload.get("parent"):
            update["__parent_update__"] = payload.get("update") or {}
            update["__parent_goto__"] = payload.get("goto") or "work_end"
        else:
            update.update(payload.get("update") or {})
        # update 已经并入 state；模型只需要 content 摘要，不读整包 JSON
        content = str(payload.get("content") or "").strip()
        if content:
            compact.append((msg, content))
    if new_processed:
        update["processed_action_tool_ids"] = sorted(processed | set(new_processed))
    if compact:
        compact.reverse()
        messages: list[Any] = []
        for msg, content in compact:
            messages.append(RemoveMessage(id=msg.id))
            messages.append(ToolMessage(
                content=content,
                name=msg.name,
                tool_call_id=msg.tool_call_id,
                id=f"cva-summary-{msg.tool_call_id}",
            ))
        update["messages"] = messages
    return update


def _cva_reject_reason(state: CodeVerifyAgentMainState, name: str) -> str | None:
    status = state.get("status") or "preliminary"
    if name == "run_shallow":
        if status in ("deep", "done"):
            return "深层已经开始，不能回到浅层。"
        if (state.get("fail_num") or 0) > 2:
            return "浅层连续失败超过系统上限，不能继续重跑。"
        return None
    if name == "run_deep":
        if status != "shallow":
            return f"深层验证必须在浅层完成之后进行；当前状态：{status}。"
        return None
    if name == "check_background_progress":
        if not state.get("deep_task_id"):
            return "当前没有后台任务，无需查询进度。"
        return None
    return None


def _cva_parse_deep_args(state: CodeVerifyAgentMainState, tc: dict) -> tuple[list, float, float] | str:
    args = tc.get("args") or {}
    app_type = state.get("app_type")
    first_timeout = min(float(args.get("first_timeout") or 300), 300.0)
    hard_timeout = min(float(args.get("hard_timeout") or 600), 600.0)
    if hard_timeout < first_timeout:
        first_timeout = hard_timeout / 2
    if app_type == "flink":
        return _parse_command(args.get("flink_deep_command") or []), first_timeout, hard_timeout
    if app_type == "spark":
        return _parse_spark_command(args.get("spark_deep_command") or []), first_timeout, hard_timeout
    return f"不支持的应用类型: {app_type}"


def _cva_build_code_summary(state: CodeVerifyAgentMainState, tc: dict) -> dict[str, Any] | str:
    args = tc.get("args") or {}
    app_type = state.get("app_type")
    date = state.get("date")
    p_name = state.get("project_name")
    try:
        parsed = _cva_parse_deep_args(state, tc)
        if isinstance(parsed, str):
            return parsed
        deep_commands, first_timeout, hard_timeout = parsed
        deep_raw = (args.get("flink_deep_command") if app_type == "flink"
                    else args.get("spark_deep_command")) or []
        app_path = ROOT_BASE_DIR_PATH / "tmp_code" / app_type / date / p_name
        problem = _deep_test_file_problem(app_type, app_path, deep_raw)
        if problem:
            return (f"深层命令未执行：{problem}\n"
                    f"请先写好对应测试，或修正 flink_deep_command/spark_deep_command 后重新调用 run_deep。")
        code_summary = {
            **(args.get("code_summary") or {}),
            "type": "info",
            "app_type": app_type,
            "source": state.get("source"),
            "original_task_list": state.get("original_task_list") or [],
            "deep_commands": deep_commands,
            "shallow_timeout": first_timeout,
            "deep_timeout": hard_timeout,
            "date": date,
            "project_name": p_name,
            "mermaid_retry_num": state.get("mermaid_retry_num") or 0,
            "id": state.get("id"),
            "project_id": state.get("project_id"),
            "usage_metadata": state.get("usage_metadata"),
            "response_metadata": state.get("response_metadata"),
            "pending_deep_tool_call_id": tc.get("id"),
        }
        if repair_num := state.get("repair_num"):
            code_summary["repair_num"] = repair_num
        return code_summary
    except Exception as e:  # noqa: BLE001
        logger.exception("构建深层 code_summary 失败")
        return f"深层参数无法解析：{type(e).__name__}: {e}；请修正 deep_commands 后重试。"


def _cva_deep_retry_reason(state: CodeVerifyAgentMainState) -> str | None:
    retry_num = state.get("deep_retry_num") or 0
    if retry_num >= 1:
        return "深层重试次数已用尽（最多 1 次）。请直接收尾汇报失败原因。"
    if not _deep_has_failures(state.get("deep_result")):
        return "上一次深层没有失败用例（或仍在后台运行），不需要重跑。"
    app_type = state.get("app_type")
    app_path = ROOT_BASE_DIR_PATH / "tmp_code" / app_type / state.get("date") / state.get("project_name")
    current_sig = _test_files_signature(app_type, app_path)
    prev_sig = state.get("deep_test_signature")
    if not prev_sig or not current_sig or current_sig == prev_sig:
        return ("测试文件没有变化，不能原样重跑 deep。"
                "请先根据失败原文修改失败用例，再重新调用 run_deep。")
    return None


def _cva_no_tool_route(state: CodeVerifyAgentMainState, update: dict[str, Any],
                       last_ai: AIMessage, temp_ids: list[str]) -> Command:
    status = state.get("status") or "preliminary"
    clean = _cva_temp_cleanup(temp_ids)

    if (getattr(last_ai, "response_metadata", None) or {}).get("finish_reason") == "length":
        return Command(goto="ver_chat", update={
            **update,
            "messages": [HumanMessage(content=(
                "本次输出被输出上限截断（finish_reason=length）。"
                "请缩短单次输出、分块写文件，重试时只补缺失的部分。"))],
            "remaining_tool_calls": [],
            "temp_ai_ids": [],
        })

    if getattr(last_ai, "invalid_tool_calls", None):
        return Command(goto="ver_chat", update={
            **update,
            "messages": [HumanMessage(content=(
                "工具参数被截断或不是合法 JSON，本轮没有执行任何工具。"
                "不要一次写整个文件：单次写入控制在 200 行以内，"
                "先 write_test_code 写骨架，再用 add_test_code/change_test_code 分块补全；"
                "重试时只补缺失的部分。"))],
            "remaining_tool_calls": [],
            "temp_ai_ids": [],
        })

    text = extract_text_content(last_ai).strip()
    deep = state.get("deep_result")
    deep_status = deep.get("status") if isinstance(deep, dict) else getattr(deep, "status", None)
    submit_info = {
        "verify_end_msg": text or "验证结束。",
        "date": state.get("date"),
        "project_name": state.get("project_name"),
        "app_type": state.get("app_type"),
        "id": state.get("id"),
        "project_id": state.get("project_id"),
        "usage_metadata": state.get("usage_metadata"),
        "response_metadata": state.get("response_metadata"),
    }
    if deep_status == "handed_off":
        return Command(goto="ver_end", update={
            **update, **clean, **submit_info,
            "verify_end_msg": text or "深层已转后台，等待后台结果。",
        })
    if status == "preliminary":
        return Command(goto="ver_chat", update={
            **update,
            "messages": [HumanMessage(content=(
                "当前还没有执行浅层。请先调用 run_shallow（Flink 填 flink_shallow_command，"
                "Spark 填 spark_shallow_command），浅层完成后再考虑深层。"))],
            "remaining_tool_calls": [],
            "temp_ai_ids": [],
        })
    if status == "shallow":
        return Command(goto="ver_chat", update={
            **update,
            "messages": [HumanMessage(content=(
                "浅层阶段还不能直接收尾：如果浅层还没有结果或需要重跑，请调用 run_shallow；"
                "如果浅层已有结果，请调用 run_deep 进入深层（必须先经过人工确认）。"))],
            "remaining_tool_calls": [],
            "temp_ai_ids": [],
        })
    if status == "deep" and not state.get("deep_result"):
        return Command(goto="ver_chat", update={
            **update,
            "messages": [HumanMessage(content=(
                "深层还没有结果。请调用 check_background_progress(sleep_time) 查询后台进度，"
                "或等待后台结果回流；不能在深层没有结论时收尾。"))],
            "remaining_tool_calls": [],
            "temp_ai_ids": [],
        })

    if state.get("is_submit") and status in ("deep", "done"):
        shallow = state.get("shallow_result")
        deep = state.get("deep_result")
        # run_deep 会保留 shallow_result；后台回流的新一轮可能没有它，
        # 此时以已通过的人工 shallow 闸门为准，不把 None 当失败。
        shallow_failed = shallow is not None and _deep_has_failures(shallow)
        deep_failed = deep is None or _deep_has_failures(deep)
        if deep is None and state.get("deep_task_id"):
            bg_ok = _background_deep_ok(state)
            if bg_ok is not None:
                deep_failed = not bg_ok
        logger.info("CVA 提交闸门: shallow=%s deep=%s shallow_failed=%s deep_failed=%s",
                    shallow is not None, deep is not None, shallow_failed, deep_failed)
        if shallow_failed or deep_failed:
            return Command(goto="ver_end", update={
                **update, **clean, **submit_info,
                "type": "error",
                "verify_end_msg": ("验证未全部通过，系统禁止提交。"
                                   "请先修复失败用例并重新运行 shallow/deep 验证。"),
            })
        return Command(goto="ver_submit", update={**update, **clean, **submit_info})
    submit_info["from_"] = "ver_dispatch"
    return Command(goto="ver_end", update={**update, **clean, **submit_info})


def _verify_tool_gateway(state: CodeVerifyAgentMainState, runtime: Runtime) -> Command:
    """CVA 工具网关：状态校验、按优先级分批执行、run_deep 人工审批。"""
    update = _cva_action_updates(state)
    parent_update = update.pop("__parent_update__", None)
    if parent_update is not None:
        parent_goto = update.pop("__parent_goto__", "work_end")
        return _parent_command(state, runtime, goto=parent_goto, update=parent_update)
    update.pop("__parent_goto__", None)

    remaining = list(state.get("remaining_tool_calls") or [])
    temp_ids = list(state.get("temp_ai_ids") or [])
    if not remaining:
        # 本批临时调用已经全部执行完：只清理临时 AIMessage，回模型
        if temp_ids:
            return Command(goto="ver_chat", update={
                **update, **_cva_temp_cleanup(temp_ids),
                "remaining_tool_calls": [], "temp_ai_ids": [],
            })
        last_ai = _cva_last_ai(state)
        if last_ai is None:
            return Command(goto="ver_end", update={**update, "verify_end_msg": "无法处理结果返回的消息"})
        if not last_ai.tool_calls:
            return _cva_no_tool_route(state, update, last_ai, temp_ids)
        remaining = _cva_annotate_and_sort(last_ai.tool_calls)
    if not remaining:
        return Command(goto="ver_chat", update={**update, "remaining_tool_calls": [], "temp_ai_ids": []})

    next_cat = remaining[0]["_category"]
    calls_this_round = [tc for tc in remaining if tc["_category"] == next_cat]

    if any(tc["name"] == "run_deep" for tc in calls_this_round):
        tc = next(tc for tc in calls_this_round if tc["name"] == "run_deep")
        rest = [x for x in remaining if x is not tc]
        clean = _cva_temp_cleanup(temp_ids)
        status = state.get("status") or "preliminary"

        if status == "deep":
            reason = _cva_deep_retry_reason(state)
            if reason:
                return Command(goto="ver_chat", update={
                    **update, **clean,
                    "messages": [*(clean.get("messages") or []),
                                 ToolMessage(content=reason, name=tc["name"],
                                             tool_call_id=tc.get("id") or "",
                                             id=f"rejected-{uuid.uuid4()}")],
                    "remaining_tool_calls": rest,
                    "temp_ai_ids": [],
                })
            parsed = _cva_parse_deep_args(state, tc)
            if isinstance(parsed, str):
                return Command(goto="ver_chat", update={
                    **update, **clean,
                    "messages": [ToolMessage(content=parsed, name=tc["name"],
                                             tool_call_id=tc.get("id") or "",
                                             id=f"rejected-{uuid.uuid4()}")],
                    "remaining_tool_calls": rest,
                    "temp_ai_ids": [],
                })
            deep_commands, first_timeout, hard_timeout = parsed
            app_path = ROOT_BASE_DIR_PATH / "tmp_code" / state.get("app_type") / state.get("date") / state.get(
                "project_name")
            current_sig = _test_files_signature(state.get("app_type"), app_path)
            temp_ai = AIMessage(content="", tool_calls=[{
                "name": tc["name"], "args": tc.get("args") or {}, "id": tc.get("id") or "",
            }], id=f"temp-{uuid.uuid4()}")
            return Command(goto="tools", update={
                **update, **clean,
                "messages": [*(clean.get("messages") or []), temp_ai],
                "deep_commands": deep_commands,
                "deep_timeout": hard_timeout,
                "shallow_timeout": first_timeout,
                "deep_retry_num": (state.get("deep_retry_num") or 0) + 1,
                "deep_test_signature": current_sig,
                "shallow_result": None,
                "deep_result": None,
                "remaining_tool_calls": rest,
                "temp_ai_ids": [temp_ai.id],
            })

        if status != "shallow":
            return Command(goto="ver_chat", update={
                **update, **clean,
                "messages": [ToolMessage(content=f"深层验证必须在浅层完成之后进行；当前状态：{status}。",
                                         name=tc["name"], tool_call_id=tc.get("id") or "",
                                         id=f"rejected-{uuid.uuid4()}")],
                "remaining_tool_calls": rest,
                "temp_ai_ids": [],
            })
        code_summary = _cva_build_code_summary(state, tc)
        if isinstance(code_summary, str):
            return Command(goto="ver_chat", update={
                **update, **clean,
                "messages": [ToolMessage(content=code_summary, name=tc["name"],
                                         tool_call_id=tc.get("id") or "",
                                         id=f"rejected-{uuid.uuid4()}")],
                "remaining_tool_calls": rest,
                "temp_ai_ids": [],
            })
        return Command(goto="ver_manual", update={
            **update, **clean,
            "code_summary": code_summary,
            "pending_deep_tool_call_id": tc.get("id"),
            "pending_deep_call": {k: tc.get(k) for k in ("name", "args", "id")},
            "remaining_tool_calls": rest,
            "temp_ai_ids": [],
        })

    clean_calls: list[dict] = []
    rejected: list[ToolMessage] = []
    for tc in calls_this_round:
        reason = _cva_reject_reason(state, tc["name"])
        if reason:
            rejected.append(ToolMessage(content=reason, name=tc["name"],
                                        tool_call_id=tc.get("id") or "",
                                        id=f"rejected-{uuid.uuid4()}"))
        else:
            clean_calls.append({k: v for k, v in tc.items() if not k.startswith("_")})
    rest = [tc for tc in remaining if tc["_category"] != next_cat]
    if not clean_calls:
        return Command(goto="ver_chat", update={
            **update,
            "messages": rejected,
            "remaining_tool_calls": rest,
            "temp_ai_ids": temp_ids,
        })
    temp_ai = AIMessage(content="", tool_calls=clean_calls, id=f"temp-{uuid.uuid4()}")
    return Command(goto="tools", update={
        **update,
        "messages": [temp_ai, *rejected],
        "remaining_tool_calls": rest,
        "temp_ai_ids": temp_ids + [temp_ai.id],
    })


async def _verify_shallow_execute(state: CodeVerifyAgentMainState, runtime: Runtime) -> Command:
    """命令执行"""
    date = state.get("date")
    p_name = state.get("project_name")
    app_type = state.get("app_type")
    verify_id = state.get("id")
    usage_metadata = state.get("usage_metadata")
    response_metadata = state.get("response_metadata") or {}
    buf = TextBuffer()
    shallow_timeout = state.get("shallow_timeout") or 300
    if shallow_timeout > 300:
        shallow_timeout = 300

    if app_type == "flink":
        flink_shallow_test_commands = state.get("shallow_commands", [])

        app_path = ROOT_BASE_DIR_PATH / "tmp_code" / app_type / date / p_name
        supervisor = TaskSupervisor(
            task_id=f"shallow-{uuid.uuid4()}",
            origin={"graph": "_verify", "node": "run_shallow",
                    "goto_node": "ver_chat", "thread_id": runtime.context.thread_id},
            first_timeout=shallow_timeout,
            action="cancel",
            context={"buffer": buf}
        )
        reporter = VerificationReporter(
            thread_id=runtime.context.thread_id,
            stage="shallow",
            total=_count_test_cases(flink_shallow_test_commands),
            project_name=p_name or "",
            app_type=app_type,
        )
        reporter.start()
        final_result = await _run_with_progress(
            supervisor,
            _run_flink_test_command(
                flink_shallow_test_commands,
                path=app_path,
                buffer=buf,
                on_event=reporter.result,
            ),
            reporter,
            buf,
        )
        shallow_metrics = reporter.finish(final_result)
        update_state = {
            "shallow_result": final_result,
            "shallow_metrics": shallow_metrics,
            "status": "shallow",
        }
        if final_result.status != "completed":
            if fail_num := state.get("fail_num"):
                update_state["fail_num"] = fail_num + 1
            else:
                update_state["fail_num"] = 1
        return Command(
            goto="ver_chat",
            update=update_state
        )

    elif app_type == "spark":
        spark_commands = state.get("shallow_commands", [])
        app_path = ROOT_BASE_DIR_PATH / "tmp_code" / "spark" / date / p_name
        supervisor = TaskSupervisor(
            task_id=f"shallow-{uuid.uuid4()}",
            origin={"graph": "_verify", "node": "run_shallow",
                    "goto_node": "ver_chat", "thread_id": runtime.context.thread_id},
            first_timeout=shallow_timeout,
            action="cancel",
            context={"buffer": buf}
        )
        reporter = VerificationReporter(
            thread_id=runtime.context.thread_id,
            stage="shallow",
            total=_count_spark_test_cases(app_path, spark_commands),
            project_name=p_name or "",
            app_type=app_type,
        )
        reporter.start()
        final_result = await _run_with_progress(
            supervisor,
            _run_spark_test_command(
                spark_commands,
                path=app_path,
                buffer=buf,
                on_event=reporter.result,
            ),
            reporter,
            buf,
        )
        shallow_metrics = reporter.finish(final_result)
        update_state = {
            "shallow_result": final_result,
            "shallow_metrics": shallow_metrics,
            "status": "shallow",
        }
        if final_result.status != "completed":
            update_state["fail_num"] = (state.get("fail_num") or 0) + 1
        return Command(
            goto="ver_chat",
            update=update_state
        )

    return _route_error(state, runtime, f"不支持的应用类型: {app_type}", from_="run_shallow", verify_id=verify_id,
                        usage_metadata=usage_metadata, response_metadata=response_metadata)


def _verify_manual(state: dict, runtime: Runtime) -> Command:
    code_summary = state.get("code_summary") or {}
    to_manual_dict = _splicing_doc(code_summary)
    mermaid_error = to_manual_dict.pop("mermaid_error", "")
    retry_num = code_summary.get("mermaid_retry_num") or 0
    if mermaid_error and retry_num < 1:
        # 流程图修不好时先回模型重修一次；错误信息必须一并带给模型
        logger.warning(f"Mermaid 校验失败，回退重修一次：{mermaid_error}")
        return Command(
            goto="ver_chat",
            update={
                "messages": [HumanMessage(content=(
                    "上一次输出的 mermaid_flowgraph 未通过 Mermaid 语法校验，请修正后重新调用 "
                    "run_deep，其它字段保持不变。\n"
                    f"校验错误：{mermaid_error}\n"
                    f"原始流程图：\n{code_summary.get('mermaid_flowgraph') or ''}"
                ))],
                "mermaid_retry_num": retry_num + 1,
                "code_summary": {},
                "pending_deep_call": {},
                "pending_deep_tool_call_id": "",
                "remaining_tool_calls": [],
            },
        )
    date = code_summary.get("date")
    p_name = code_summary.get("project_name")
    app_type = code_summary.get("app_type")
    # 人工必须回传：{"pass": true/false, "msg": 人工建议，当pass为false时，填写", "force_terminate": true/false}
    manual_answer = interrupt(to_manual_dict)
    verify_id = code_summary.get("id")
    usage_metadata = code_summary.get("usage_metadata")
    response_metadata = code_summary.get("response_metadata") or {}
    if not isinstance(manual_answer, dict):
        return _parent_command(
            state, runtime, goto="work_end",
            update={
                "type": "error",
                "desc": "人工回复格式错误，传入的必须是字典格式",
                "from_": "ver_manual",
                "thread_id": runtime.context.thread_id,
                "date": date,
                "project_name": p_name,
                "app_type": app_type,
                "id": verify_id,
                "usage_metadata": usage_metadata,
                "response_metadata": response_metadata,
            },
        )
    if manual_answer.get("force_terminate"):
        return _parent_command(
            state, runtime, goto="work_end",
            update={
                "type": "info",
                "desc": "人工强制终止任务",
                "from_": "ver_manual",
                "thread_id": runtime.context.thread_id,
                "date": date,
                "project_name": p_name,
                "app_type": app_type,
                "id": verify_id,
                "usage_metadata": usage_metadata,
                "response_metadata": response_metadata,
            },
        )
    is_pass = manual_answer.get("pass")
    if not isinstance(is_pass, bool):
        return _parent_command(
            state, runtime, goto="work_end",
            update={
                "type": "error",
                "desc": "pass 必须是布尔值 true/false",
                "from_": "ver_manual",
                "thread_id": runtime.context.thread_id,
                "date": date,
                "project_name": p_name,
                "app_type": app_type,
                "id": verify_id,
                "usage_metadata": usage_metadata,
                "response_metadata": response_metadata,
            },
        )
    if is_pass:
        deep_commands = code_summary.get("deep_commands", [])
        deep_timeout = code_summary.get("deep_timeout", 600)
        shallow_timeout = code_summary.get("shallow_timeout", 300)
        pending = state.get("pending_deep_call") or {}
        temp_ai = AIMessage(content="", tool_calls=[{
            "name": pending.get("name") or "run_deep",
            "args": pending.get("args") or {},
            "id": pending.get("id") or state.get("pending_deep_tool_call_id") or "",
        }], id=f"temp-{uuid.uuid4()}")
        return Command(
            goto="tools",
            update={
                "messages": [temp_ai],
                "deep_commands": deep_commands,
                "deep_timeout": deep_timeout,
                "shallow_timeout": shallow_timeout,
                "status": "deep",
                "fail_num": 0,  # 由于到达了这，说明浅层已经完成或者失败，并涉及人工，则重置失败次数
                "code_summary": {},
                "pending_deep_call": {},
                "pending_deep_tool_call_id": "",
                "remaining_tool_calls": [],
                "temp_ai_ids": [temp_ai.id],
            }
        )
    if not is_pass and manual_answer.get("msg"):
        # 谁写的谁改：数据分析的产物不能打回数据开发 Agent
        goto = "data_analysis" if code_summary.get("source") == "data_analysis_agent" else "data_develop"
        original_task_list = code_summary.get("original_task_list") or []
        ledger = usage_ledger_message("code_verify", usage_metadata, response_metadata)
        update = {
            "human_suggestion": manual_answer.get("msg"),
            "date": date,
            "project_name": p_name,
            "app_type": app_type,
            "original_task_list": original_task_list,
            "task_list": original_task_list,
            "task_num": len(original_task_list),
            "repair_num": 1 if not code_summary.get("repair_num") else code_summary.get("repair_num") + 1,
            "is_repair": True,
            # 打回开发时这轮质检的消耗也要记账，否则下一轮 ver_handler 清零后就丢了
            **({"messages": [ledger]} if ledger else {}),
        }
        if state.get("is_worker"):
            # worker 图没有 data_develop 父节点；交给 ver_end 回 summary/dev
            update["worker_repair"] = True
            return Command(goto="ver_end", update=update)
        return Command(graph=Command.PARENT, goto=goto, update=update)
    else:
        return _parent_command(
            state, runtime, goto="work_end",
            update={
                "type": "error",
                "desc": "填写错误，或者当pass为false时，没有填写建议",
                "from_": "ver_manual",
                "thread_id": runtime.context.thread_id,
                "date": date,
                "project_name": p_name,
                "app_type": app_type,
                "id": verify_id,
                "usage_metadata": usage_metadata,
                "response_metadata": response_metadata,
            },
        )


async def _verify_submit(state: dict, runtime: Runtime) -> Command:
    project_id = state.get("project_id")
    verify_end_msg = state.get("verify_end_msg")
    date = state.get("date")
    verify_id = state.get("id")
    usage_metadata = state.get("usage_metadata")
    response_metadata = state.get("response_metadata") or {}
    # 上游 Send 里两种写法都兼容：老版本叫 p_name，新版本叫 project_name
    p_name = state.get("project_name") or state.get("p_name")
    app_type = state.get("app_type")
    task_id = str(state.get("task_id") or "")
    run_id = str(state.get("run_id") or "")
    attempt_no = int(state.get("attempt_no") or 0)
    if not date or not p_name or not app_type:
        return _parent_command(
            state, runtime, goto="work_end",
            update={
                "type": "error",
                "desc": f"提交信息不完整: date={date!r}, project_name={p_name!r}, app_type={app_type!r}",
                "from_": "ver_submit",
                "thread_id": runtime.context.thread_id,
                "date": date,
                "project_name": p_name,
                "app_type": app_type,
                "id": verify_id,
                "usage_metadata": usage_metadata,
                "response_metadata": response_metadata,
            },
        )
    # 在这里提前读取 redis 注册信息，用于中断前登记参考命令
    redis_key = _handler_redis_key(app_type, p_name)
    submit_command_str = redis_con.hget(redis_key, "submit_command")
    app_name = redis_con.hget(redis_key, "app_name")
    if isinstance(app_name, bytes):
        app_name = app_name.decode("utf-8")
    if not submit_command_str or not app_name:
        return Command(
            goto="ver_end",
            update={
                "type": "error",
                "submit_desc": f"{p_name} 未注册提交命令或应用名",
                "from_": "ver_submit",
                "thread_id": runtime.context.thread_id,
                "date": date,
                "project_name": p_name,
                "app_type": app_type,
                "verify_end_msg": verify_end_msg,
                "id": verify_id,
                "project_id": project_id,
                "usage_metadata": usage_metadata,
                "response_metadata": response_metadata,
            }
        )
    if isinstance(submit_command_str, bytes):
        submit_command_str = submit_command_str.decode("utf-8")
    app_path = ROOT_BASE_DIR_PATH / "tmp_code" / app_type / date / p_name
    # 中断前生成参考命令并落库；人工确认后再用打包后的真实命令覆盖
    registered, fatal, reg_msg = await _register_reference_command(
        project_id=project_id, app_name=app_name, app_type=app_type,
        submit_command_str=submit_command_str, app_path=app_path,
    )
    if fatal:
        return Command(
            goto="ver_end",
            update={
                "type": "error",
                "submit_desc": f"无法生成提交命令：{reg_msg}",
                "from_": "ver_submit",
                "thread_id": runtime.context.thread_id,
                "date": date,
                "project_name": p_name,
                "app_type": app_type,
                "verify_end_msg": verify_end_msg,
                "id": verify_id,
                "project_id": project_id,
                "usage_metadata": usage_metadata,
                "response_metadata": response_metadata,
            }
        )
    if not registered:
        logger.warning(f"登记提交命令失败：{reg_msg}")
        ok, msg = send_feishu_text(f"{p_name} 转移命令失败，请进行手动提交，本次任务不因此而终止")
        if not ok:
            logger.error(f"发送飞书消息失败，错误：{msg}")
            return Command(
                goto="ver_end",
                update={
                    "type": "error",
                    "submit_desc": f"在尝试进行提交时，引发了错误：{msg}",
                    "from_": "ver_submit",
                    "thread_id": runtime.context.thread_id,
                    "date": date,
                    "project_name": p_name,
                    "app_type": app_type,
                    "verify_end_msg": verify_end_msg,
                    "id": verify_id,
                    "project_id": project_id,
                    "usage_metadata": usage_metadata,
                    "response_metadata": response_metadata,
                }
            )

    answer = interrupt({
        "gate_kind": "submit",
        "question": "请再次确认是否需要自动提交应用到真实环境",
        "app_type": app_type,
        "app_name": app_name,
    })  # 人工回传 "yes"/"no" "yes" -> 自动提交 "no" -> 手动提交
    answer_norm = answer.strip().lower() if isinstance(answer, str) else ""
    try:
        # 恢复时 LangGraph 会从头重跑本节点，删除必须放在 interrupt 之后
        redis_con.delete(redis_key)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"移除 Redis 注册信息失败: {type(exc).__name__}: {exc}")
    if answer_norm in {"no", "n"}:
        return Command(
            goto="ver_end",
            update={
                "type": "info",
                "submit_desc": "当再次确认时，人工表示拒绝自动提交，采用手动提交任务",
                "from_": "ver_submit",
                "thread_id": runtime.context.thread_id,
                "date": date,
                "project_name": p_name,
                "app_type": app_type,
                "verify_end_msg": verify_end_msg,
                "id": verify_id,
                "project_id": project_id,
                "usage_metadata": usage_metadata,
                "response_metadata": response_metadata,
            }
        )
    if answer_norm not in {"yes", "y"}:
        return _parent_command(
            state, runtime, goto="work_end",
            update={
                "type": "error",
                "desc": f"提交确认只能回传 yes 或 no，收到的是 {answer!r}",
                "from_": "ver_submit",
                "thread_id": runtime.context.thread_id,
                "date": date,
                "project_name": p_name,
                "app_type": app_type,
                "id": verify_id,
                "usage_metadata": usage_metadata,
                "response_metadata": response_metadata,
            },
        )
    op_key = (f"{task_id}:{attempt_no}:submit"
              if task_id and run_id and attempt_no else "")
    if op_key:
        existing = await get_submit_state(run_id, op_key)
        if existing and existing.get("state") == "done":
            return Command(goto="ver_end", update={
                "type": "info",
                "submit_desc": "已提交（operation_key 幂等命中，未重复提交）",
                "from_": "ver_submit",
                "thread_id": runtime.context.thread_id,
                "date": date,
                "project_name": p_name,
                "app_type": app_type,
                "verify_end_msg": verify_end_msg,
                "id": verify_id,
                "project_id": project_id,
                "usage_metadata": usage_metadata,
                "response_metadata": response_metadata,
            })
        if existing and existing.get("state") == "started":
            return Command(goto="ver_end", update={
                "type": "error",
                "submit_desc": ("上次提交在未知状态中断，请人工确认是否已提交；"
                                "系统不会自动重试，避免重复提交"),
                "from_": "ver_submit",
                "thread_id": runtime.context.thread_id,
                "date": date,
                "project_name": p_name,
                "app_type": app_type,
                "verify_end_msg": verify_end_msg,
                "id": verify_id,
                "project_id": project_id,
                "usage_metadata": usage_metadata,
                "response_metadata": response_metadata,
            })
        await mark_submit_started(run_id, op_key)

    try:
        if app_type == "flink":
            # 当前 flink 为 java代码进行编写，因此上传 jar 包到对应的集群即可
            # 当前未对 flink 进行打包，因此需要先打包
            # 打包完后，通过redis注册表注册的命令参数上传jar包，并运行对应的命令
            res = _package_submit_f_command(
                app_path, submit_command_str, app_name,
                app_type, project_id=project_id
            )
        elif app_type == "spark":
            # spark 侧代码在 src/main/python，辅助文件由提交端自动发现/打包
            res = _package_submit_s_command(
                app_path, submit_command_str,
                app_name=app_name, app_type=app_type, project_id=project_id,
            )
        else:
            res = {"type": "error", "msg": f"不支持类型：{app_type}", "app_type": app_type}
    except Exception as e:
        logger.error(f"提交应用失败{type(e).__name__}: {e}")
        res = {"type": "error", "msg": f"提交应用失败{type(e).__name__}: {e}", "app_type": app_type}
    if op_key:
        if isinstance(res, dict) and res.get("type") == "error":
            await mark_submit_failed(run_id, op_key, res)
        else:
            await mark_submit_result(run_id, op_key, res)
    if task_id and run_id and project_id:
        await record_submit(
            task_id=task_id,
            workspace_id=str(project_id),
            run_id=run_id,
            admin_id=admin_id_of(runtime.context.user_id),
            submit_mode="run",
            app_type=str(app_type),
            app_name=str(app_name),
            operation_key=op_key or None,
            command=str(res.get("command") or "") if isinstance(res, dict) else "",
            verified=True,
            warned=False,
            gate_id=None,
            submitted_by=None,
            result=res,
        )
    return Command(
        goto="ver_end",
        update={
            "type": res.get("type"),
            "submit_desc": res.get("msg"),
            "from_": "ver_submit",
            "thread_id": runtime.context.thread_id,
            "date": date,
            "project_name": p_name,
            "app_type": app_type,
            "verify_end_msg": verify_end_msg,
            "id": verify_id,
            "project_id": project_id,
            "usage_metadata": usage_metadata,
            "response_metadata": response_metadata,
        }
    )


async def _verify_consult(state: dict, runtime: Runtime) -> dict[str, Any]:
    """同一 verify thread 上的只读追问：只读消息，不跑验证/提交。"""
    messages = [SystemMessage(content=_verify_system_prompt),
                *(state.get("messages") or [])]
    answer = ""
    try:
        result = await _verify_model.ainvoke(messages)
        answer = extract_text_content(result).strip()
    except Exception as exc:  # noqa: BLE001
        logger.warning("verify consult 失败：%s: %s",
                       type(exc).__name__, exc)
    return {
        "desc": answer,
        "type": "info",
        "is_consult": True,
        "messages": [AIMessage(content=answer, name="ver:consult")],
    }


async def _verify_end(state: dict, runtime: Runtime) -> Command | dict[str, Any]:
    """这里结束验证；worker 模式返回 state 给私图的 summary，不回流 dis_chat。"""
    verify_end_msg = state.get("verify_end_msg", "")
    submit_desc = state.get("submit_desc")
    date = state.get("date")
    p_name = state.get("project_name")
    app_type = state.get("app_type")
    from_ = state.get("from_")
    submit_type = state.get("type")
    verify_id = state.get("id")
    project_id = state.get("project_id")
    usage_metadata = state.get("usage_metadata")
    response_metadata = state.get("response_metadata") or {}
    if submit_desc:
        submit_msg = f"对于提交返回的结果：提交后返回的类型为{submit_type}, 该类型的详细描述为：{submit_desc}"
    else:
        submit_msg = "作业没有进行提交"
    out_msg = (f"验证完毕，该项目的目录落于{ROOT_BASE_DIR_PATH / 'tmp_code' / app_type / date / p_name} 中。"
               f"\n对于验证Agent它表示：{verify_end_msg}"
               f"\n{submit_msg}")

    verification = verification_registry.get_report(runtime.context.thread_id)
    if verification is None:
        shallow = state.get("shallow_metrics")
        deep = state.get("deep_metrics")
        if shallow or deep:
            verification = {
                "thread_id": runtime.context.thread_id,
                "status": "completed" if deep and deep.get("status") in (
                    "completed", "background_completed") else "running",
                "passed": all(
                    stage.get("failed", 0) == 0
                    for stage in (shallow, deep) if isinstance(stage, dict)
                ),
                "shallow": shallow,
                "deep": deep,
            }

    # CVA 结束就更新项目验证状态：后台深层验证完成时也能立即刷新，不等下一轮
    admin_id = admin_id_of(runtime.context.user_id)
    if project_id and admin_id:
        verify_status = "unknown"
        project_status = None
        if isinstance(verification, dict):
            passed = verification.get("passed")
            v_status = verification.get("status")
            if v_status in ("running", "handed_off"):
                project_status = "active"
            elif passed is True:
                verify_status, project_status = "passed", "completed"
            elif passed is False:
                verify_status, project_status = "failed", "failed"
            elif v_status in ("failed", "error"):
                verify_status, project_status = "error", "failed"
        elif submit_type == "error":
            verify_status, project_status = "error", "failed"
        await project_registry.update_verification(
            str(project_id), admin_id=admin_id,
            verify_status=verify_status, status=project_status,
            # worker 私图里 task.status 只归 supervisor；旧链路才允许写
            write_task_status=not (architecture_enabled() or state.get("is_worker")),
        )

    if state.get("is_worker"):
        # 私图出口：worker 的 ver_end 直接进 summary；外层没有 dis_chat/work_end
        worker_msg = state.get("desc") or out_msg
        return {
            "messages": [AIMessage(content=worker_msg, name=f"ver:{from_}",
                                   id=verify_id,
                                   usage_metadata=usage_metadata,
                                   response_metadata=response_metadata)],
            **({"verification": verification} if verification else {}),
            "type": submit_type or "info",
            "desc": worker_msg,
            "from_": from_ or "ver_end",
            "thread_id": runtime.context.thread_id,
            "app_type": app_type,
            "date": date,
            "project_name": p_name,
            "id": verify_id,
            "usage_metadata": usage_metadata,
            "response_metadata": response_metadata,
            **({"worker_repair": True} if state.get("worker_repair") else {}),
        }
    if state.get("is_ops"):
        # 运维转交：结果直接交父图 work_end，由 dev_handover 写回 AgentRun
        return Command(
            graph=Command.PARENT,
            goto="work_end",
            update={
                "type": "error" if submit_desc and submit_type == "error" else "info",
                "desc": out_msg,
                "from_": from_ or "ver_end",
                "thread_id": runtime.context.thread_id,
                "app_type": app_type,
                "date": date,
                "project_name": p_name,
                **({"verification": verification} if verification else {}),
                "id": verify_id,
                "usage_metadata": usage_metadata,
                "response_metadata": response_metadata,
            },
        )
    return Command(
        graph=Command.PARENT,
        goto="dis_chat",
        update={
            "messages": [AIMessage(content=out_msg, name=f"ver:{from_}", id=verify_id,
                                   usage_metadata=usage_metadata, response_metadata=response_metadata)],
            **({"verification": verification} if verification else {}),
        }
    )


# --------------- build graph ---------------
_verify_builder = StateGraph(
    cast("StateT", CodeVerifyAgentMainState),
    context_schema=cast("ContextT", MainStateContext),
    input_schema=cast("InputT", CodeVerifyAgentInputState),
    output_schema=cast("OutputT", DevelopAgentMainState),
)
_verify_builder.add_node("ver_handler", cast("StateNode", _verify_input_handler))
_verify_builder.add_node("ver_chat", cast("StateNode", _verify_agent_chat))
_verify_builder.add_node("ver_tool_gateway", cast("StateNode", _verify_tool_gateway))
_verify_builder.add_node("ver_manual", cast("StateNode", _verify_manual))
_verify_builder.add_node("ver_submit", cast("StateNode", _verify_submit))
_verify_builder.add_node("ver_consult", cast("StateNode", _verify_consult))
_verify_builder.add_node("tools", ToolNode(
    tools=code_verify_agent_tools,
    awrap_tool_call=chain_tool_call_wrappers(verify_agent_middleware)
))
_verify_builder.add_node("ver_end", cast("StateNode", _verify_end))


def _route_after_verify_input(state: CodeVerifyAgentMainState) -> str:
    return "ver_consult" if state.get("is_consult") else "ver_chat"


_verify_builder.add_edge(START, "ver_handler")
_verify_builder.add_conditional_edges(
    "ver_handler", _route_after_verify_input,
    {"ver_chat": "ver_chat", "ver_consult": "ver_consult"})
_verify_builder.add_edge("ver_chat", "ver_tool_gateway")
_verify_builder.add_edge("tools", "ver_tool_gateway")
_verify_builder.add_edge("ver_consult", END)
verify_agent = _verify_builder.compile()
work_verify_agent = None


def compile_work_verify_agent(checkpointer=None):
    """worker 用：CVA 作为 root graph，带自己的 checkpointer/thread。"""
    global work_verify_agent
    work_verify_agent = _verify_builder.compile(checkpointer=checkpointer)
    return work_verify_agent

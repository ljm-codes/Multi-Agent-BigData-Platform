"""
项目主文件
用于fastapi的路由定义、中间件配置以及LangGraph图的初始化等操作
"""
import asyncio
import os
from contextlib import asynccontextmanager, nullcontext
from typing import Any, cast, Optional

import jwt
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse
from langchain_core.stores import BaseStore
from langgraph.cache.sqlite import SqliteCache
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import StateGraph
from langgraph.store.memory import InMemoryStore
from langgraph.store.postgres import AsyncPostgresStore
from langgraph.types import Checkpointer
from pydantic import BaseModel, Field
from sqlalchemy import select, and_, false, true, func
from starlette.concurrency import run_in_threadpool
from starlette.middleware.cors import CORSMiddleware
from starlette.datastructures import State
from starlette.responses import JSONResponse
from starlette.staticfiles import StaticFiles

from SPO.main_agent_state_model import MainStateContext
from SPO.postgresql_model import AdminInfo
from Tasks.background_handler import start_perceptron
from Tasks.jwt_key_manage import KeyManage
from Tools.log_settings import LogSetting
from Tools.db import SessionLocal
from Tools.share_check_tool import redis_con
from agent.develop_main_agent import builder
from load_config.config import ROOT_BASE_DIR_PATH, config
from routers.ai_chat import route as ai_chat_route
from routers.manager import route as login_route
from routers.open_app import route as open_app_route
from routers.start_file import route as start_file_route
from routers.cluster_env import route as cluster_env_route
from routers.cluster_profile_edit import route as cluster_profile_edit_route
from routers.cluster_profile_upload import route as cluster_profile_upload_route
from routers.cluster_public import route as cluster_public_route
from routers.cluster_archive import route as cluster_archive_route
from routers.cluster_project import route as cluster_project_route
from routers.summary_project import route as summary_project_route
from routers.task_board import route as task_board_route


main_graph = None
checker_task = None
ops_task = None
perception_task = None
_postgres_conf = (config.get('databases') or {}).get('postgres') or {}
_postgres_url = f"postgresql://{_postgres_conf.get('user')}:{_postgres_conf.get('password')}@{_postgres_conf.get('host')}:{_postgres_conf.get('port')}/{_postgres_conf.get('db')}?sslmode=disable"
# enabled: false 时退回 InMemorySaver/InMemoryStore（仅适合本地调试）
_pg_enabled = bool(_postgres_conf.get('enabled', True)) if _postgres_conf else False
_is_conn_cluster = bool(config.get("app", {}).get("connect_to_cluster", False))

logger = LogSetting.create(__name__)
token_prefix = "Bearer token "
whitelist = {"/auth/admin/recommend/register", "/auth/admin/login", "/open/app/get_ides", "/",
             "/favicon.ico"}
# 只保护这三组接口；其余路径（静态资源、/admin 这种 SPA 路由）一律放行 ——
# 浏览器直接访问页面时不会带 Authorization 头，拦了就打不开
_PROTECTED_PREFIXES = ("/ai/", "/auth/admin/", "/open/app/", "/ops/", "/cluster/",
                       "/project/", "/task/")

if not os.path.isdir(ROOT_BASE_DIR_PATH / 'cache'):
    os.makedirs(ROOT_BASE_DIR_PATH / 'cache')


class ParsedTokenData(BaseModel):
    id: str = Field(default='', description="管理员ID")
    username: str = Field(default='', description="管理员用户名")
    permission: Optional[int] = Field(default=None, description="管理员权限")
    disabled: bool = Field(default=False, description="是否禁用")
    is_old: bool = Field(default=False, description="是否为旧密钥")


async def create_graph(
        graph_build: StateGraph,
        store: Optional[BaseStore] = None,
        check: Optional[Checkpointer] = None
):
    """
    当 store 与 check 均为None时，默认使用InMemoryStore和InMemorySaver
    """
    global main_graph
    if store is None:
        store = InMemoryStore()
    if check is None:
        check = InMemorySaver()
    if hasattr(check, 'setup'):
        await check.setup()
    if hasattr(store, 'setup'):
        await store.setup()
    main_graph = graph_build.compile(
        checkpointer=check,
        store=store,
        cache=SqliteCache(path=ROOT_BASE_DIR_PATH / 'cache/agent_cache.db')
    )


@asynccontextmanager
async def _graph_scope():
    """Postgres 持久化；配置 enabled=false 时退回内存"""
    if _pg_enabled:
        async with AsyncPostgresSaver.from_conn_string(_postgres_url) as check, \
                AsyncPostgresStore.from_conn_string(_postgres_url) as store:
            await create_graph(builder, store=store, check=check)
            yield
    else:
        await create_graph(builder)
        yield


async def _background_runner(thread_id: str, user_id: str, input_state: dict):
    """perceptron 拉起后台续跑：和用户入口共用同一张主图、同一个 thread_id"""
    if main_graph is None:
        raise RuntimeError("main_graph 尚未初始化")
    if thread_id.startswith("ops:"):
        # 运维转交的开发线程：深层测试转后台后用感知层续跑，收尾/解锁交给 dev_handover
        from Tasks.dev_handover import run_ops_reflow
        return await run_ops_reflow(thread_id, input_state)
    if isinstance(input_state, dict):
        # 防御：别让上一轮遗留的系统事件顶掉这次后台续跑
        input_state = {**input_state, "system_event": ""}
    return await main_graph.ainvoke(
        input_state,
        config={"configurable": {"thread_id": thread_id}},
        context=MainStateContext(thread_id=thread_id, user_id=user_id),
    )


async def _dev_handover_runner(thread_id: str, payload: Any):
    """运维转交开发：线程 id 固定为 ops:{运维session_id}，payload 可以是输入或 Command(resume=...)"""
    if main_graph is None:
        raise RuntimeError("main_graph 尚未初始化")
    return await main_graph.ainvoke(
        payload,
        config={"configurable": {"thread_id": thread_id}},
        context=MainStateContext(thread_id=thread_id, user_id="ops"),
    )


async def _dev_handover_state(thread_id: str) -> dict:
    """给 dev_handover 判断流程是否真的跑到了 work_end"""
    if main_graph is None:
        return {}
    snapshot = await main_graph.aget_state({"configurable": {"thread_id": thread_id}})
    return dict(snapshot.values or {})


def _normalize_id(raw_id) -> str:
    """token 里的 id 可能是数字或字符串，统一转成字符串（ParsedTokenData.id 是 str 类型，
    pydantic v2 不会把 int 隐式转 str，数字 id 会抛 ValidationError 导致 401）"""
    return '' if raw_id is None else str(raw_id)


def _verify_token_paylod_db(payload: dict) -> tuple[bool, str]:
    admin_id = payload.get('id')
    username = payload.get('username')
    permission = payload.get('permission')
    disabled = payload.get('disabled')
    if not admin_id or not username or permission is None or disabled is None:
        return False, "token错误"
    try:
        stmt = select(func.count(AdminInfo.id)).where(
            and_(
                AdminInfo.id == int(admin_id),
                AdminInfo.username == username,
                AdminInfo.permission == permission,
                AdminInfo.disabled == (false() if not disabled else true()),
            )
        )
        with SessionLocal() as session:
            count = session.scalar(stmt) or 0
    except ValueError:
        return False, "token错误"
    except Exception as e:
        logger.error(f"查询数据库失败：{e}")
        return False, "token错误"
    if count <= 0:
        return False, "token错误"
    return True, "token验证通过"


def _verify_authorization_header(token: str) -> tuple[ParsedTokenData | None, str]:
    """
    验证token是否有效
    :param token: token字符串
    :return: 解析后的token数据或False
    """
    if not token.startswith(token_prefix):
        return None, "token错误"
    token = token[len(token_prefix):]
    if not token:
        return None, "token错误"
    old_key = redis_con.hget('jwt_key', 'old')
    new_key = redis_con.hget('jwt_key', 'new')
    # 捕获 Exception：PyJWT 的 ExpiredSignatureError 不是 DecodeError 的子类，
    # 只捕获 DecodeError 会让过期 token 抛未捕获异常导致 500；key 为 None 时还会抛 TypeError
    try:
        payload = jwt.decode(jwt=token, key=new_key, algorithms=['HS256'])
        # 顺便进行库查询
        is_valid, msg = _verify_token_paylod_db(payload)
        if not is_valid:
            return None, msg
        # 验证通过，返回解析后的token数据
        return ParsedTokenData(
            id=_normalize_id(payload.get('id')),
            username=payload.get('username', ''),
            permission=payload.get('permission', None),
            disabled=payload.get('disabled', False),
            is_old=False,
        ), msg
    except Exception:
        try:
            payload = jwt.decode(jwt=token, key=old_key, algorithms=['HS256'])
            # 顺便进行库查询
            is_valid, msg = _verify_token_paylod_db(payload)
            if not is_valid:
                return None, msg
            # 验证通过，返回解析后的token数据
            return ParsedTokenData(
                id=_normalize_id(payload.get('id')),
                is_old=True,
                permission=payload.get('permission', None),
                disabled=payload.get('disabled', False),
                username=payload.get('username', ''),
            ), msg
        except Exception:
            return None, "token错误"


@asynccontextmanager
async def lifespan(api: FastAPI):
    global main_graph
    global checker_task
    global ops_task
    global perception_task
    work_supervisor_ready = False
    if _is_conn_cluster:
        from agent._operations_agent import get_ops_agent, ops_graph_scope
        ops_scope = ops_graph_scope()
    else:
        get_ops_agent = None
        ops_scope = nullcontext()
    async with _graph_scope(), ops_scope:
        api.state.main_graph = main_graph
        api.state.operations_agent = get_ops_agent() if _is_conn_cluster else None
        if _is_conn_cluster:
            # checker 行由 operations_main -> app_handover -> work.task 负责，
            # supervisor 不再直接抢建 checker task。
            from Tasks.work_registry import set_ops_checker_owner
            set_ops_checker_owner(True)
        api.state.perceptron = start_perceptron(_background_runner)
        if _is_conn_cluster:
            from Tasks.dev_handover import set_dev_runner, set_dev_state_getter
            set_dev_runner(_dev_handover_runner)
            set_dev_state_getter(_dev_handover_state)
        # 启动时校验 cluster_resources；DB 为空才初始导入，不覆盖已有公有快照
        try:
            from services.cluster_materialize import bootstrap_cluster_env
            bootstrap = await asyncio.to_thread(bootstrap_cluster_env)
            if bootstrap.get("ok"):
                logger.info("cluster_resources 启动校验通过：%s", bootstrap)
            else:
                logger.error("cluster_resources 启动校验失败：%s", bootstrap)
        except Exception as exc:  # noqa: BLE001
            logger.error("cluster_resources 启动校验异常：%s: %s", type(exc).__name__, exc)
        key_manage = KeyManage()
        key_manage.start()
        # 启动整个运维流程
        if _is_conn_cluster:
            from Tools.main_check_tool import main_check
            from agent.operations_agent_run import operations_main
            from routers.ops_control import perception_broadcast
            try:
                checker_task = asyncio.create_task(main_check(), name="CheckTask")
                ops_task = asyncio.create_task(operations_main(), name="OpsTask")
                perception_task = asyncio.create_task(
                    perception_broadcast(), name="PerceptionBroadcast")
            except Exception as e:
                logger.error(f"启动运维流程失败：{e}, 但你仍能使用，但是对应的运维功能将无法使用")
        # 新 supervisor 默认关闭；只开 flag 时才加载 worker 图
        try:
            from Tasks.work_registry import architecture_enabled
            if architecture_enabled():
                from Tasks.work_supervisor import work_supervisor
                from agent.work_worker_graph import compile_worker_graph, run_worker
                # 通道开才编译私图并共用 main_graph 的 checkpointer
                compile_worker_graph(
                    checkpointer=getattr(main_graph, "checkpointer", None))
                work_supervisor.set_runner(run_worker)
                work_supervisor_ready = await work_supervisor.start()
                logger.info("WorkSupervisor %s", "已启动" if work_supervisor_ready else "未启动")
            else:
                # flag 是启动期配置：运行中改 YAML 不会热停 supervisor，必须重启
                logger.info("task_architecture.enabled=false：跳过 WorkSupervisor 与 worker 图")
        except Exception as exc:  # noqa: BLE001
            logger.error("WorkSupervisor 启动失败：%s: %s", type(exc).__name__, exc)
        logger.info("=" * 60)
        logger.info("FastAPI 应用已【完全启动成功】！")
        logger.info("主页: http://127.0.0.1:8000")
        logger.info("=" * 60)
        try:
            yield
            if checker_task is not None:
                checker_task.cancel()
            if ops_task is not None:
                ops_task.cancel()
            if perception_task is not None:
                perception_task.cancel()
        finally:
            if work_supervisor_ready:
                try:
                    from Tasks.work_supervisor import work_supervisor
                    await work_supervisor.stop()
                except Exception as exc:  # noqa: BLE001
                    logger.error("WorkSupervisor 关闭失败：%s: %s",
                                 type(exc).__name__, exc)
            perceptron = getattr(api.state, "perceptron", None)
            if perceptron is not None:
                await perceptron.stop()
            key_manage.shutdown()
            if _is_conn_cluster:
                from Tasks.dev_handover import set_dev_runner, set_dev_state_getter
                set_dev_runner(None)
                set_dev_state_getter(None)
            api.state.main_graph = None
            api.state.operations_agent = None
            main_graph = None
            # 逐个 await：一个任务的 CancelledError 不能挡住另一个任务收尾
            for task in (checker_task, ops_task, perception_task):
                if task is None:
                    continue
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                except Exception as e:
                    logger.error(f"关闭运维流程失败：{e}[!!!应用无法正常关闭!!!]")
                    raise e
            checker_task = None
            ops_task = None
            perception_task = None
            logger.info("应用已关闭")


def start_app():
    app = FastAPI(lifespan=lifespan)

    @app.middleware("http")
    async def add_process_time_header(request: Request, call_next):
        """
        请求中间件，用于进行验证身份等操作
        """
        url = request.url.path
        # 匹配前端静态资源
        if url in whitelist or not url.startswith(_PROTECTED_PREFIXES):
            return await call_next(request)
        authorization = request.headers.get("Authorization")
        if not authorization:
            return JSONResponse(
                {"type": "error", "msg": "Authorization 请求头缺失"},
                status_code=401
            )
        # 解析 Authorization 请求头
        token_data, msg = await run_in_threadpool(_verify_authorization_header, authorization)
        if not token_data:
            return JSONResponse(
                {"type": "error", "msg": msg},
                status_code=401
            )
        request.state.info = token_data.model_dump()
        response = await call_next(request)
        response.headers["replace_jwt"] = str(token_data.is_old)
        return response

    # test 用，允许所有来源的请求
    app.add_middleware(
        cast("_MiddlewareFactory", CORSMiddleware),
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
        expose_headers=["replace_jwt"],
    )
    app.state = State()
    app.include_router(ai_chat_route, prefix="/ai", tags=["Agent对话聊天等操作"])
    if _is_conn_cluster:
        # 这里动态注册运维相关路由
        from routers.ops_control import route as ops_control_route
        app.include_router(ops_control_route, prefix="/ops", tags=["运维操作"])
    app.include_router(login_route, prefix="/auth/admin", tags=["账号管理"])
    app.include_router(open_app_route, prefix="/open/app", tags=["打开应用操作"])
    app.include_router(cluster_env_route, prefix="/cluster", tags=["集群环境"])
    app.include_router(cluster_profile_upload_route, prefix="/cluster", tags=["集群环境-上传"])
    app.include_router(cluster_profile_edit_route, prefix="/cluster", tags=["集群环境-编辑"])
    app.include_router(cluster_public_route, prefix="/cluster", tags=["集群环境-公有资源"])
    app.include_router(cluster_archive_route, prefix="/cluster", tags=["集群环境-归档"])
    app.include_router(cluster_project_route, prefix="/cluster", tags=["集群环境-项目资源"])
    app.include_router(summary_project_route, prefix="/project", tags=["项目情况"])
    app.include_router(task_board_route, prefix="/task", tags=["任务板"])

    @app.get("/ops", include_in_schema=False)
    async def ops_page():
        # 前端是 history 路由；直接刷新 /ops 不能落到 StaticFiles（它不认识这个路径）
        return FileResponse(ROOT_BASE_DIR_PATH / "static" / "dist" / "index.html")

    @app.get("/cluster", include_in_schema=False)
    async def cluster_page():
        # 同上：/cluster 是前端页面，/cluster/... 才是 API
        return FileResponse(ROOT_BASE_DIR_PATH / "static" / "dist" / "index.html")

    # 这个 router 是 SPA 兜底（/{full_path:path}），必须放在所有 API/页面路由之后，
    # 否则 /cluster/profiles 这类后注册的接口会被它当成前端路由返回 index.html。
    app.include_router(start_file_route, tags=["启动文件"])
    app.mount("/", StaticFiles(directory=ROOT_BASE_DIR_PATH / "static" / "dist"), name="static")
    return app

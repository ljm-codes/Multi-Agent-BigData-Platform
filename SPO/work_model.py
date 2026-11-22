"""work schema ORM 模型（表结构由 sql/work.sql 维护）。

约定：
    - 表名、约束、索引以 sql/work.sql 为准；
    - 配置属于 workspace；task 不持有配置；
    - run 在 supervisor 领任务时创建，attempt_no 与 task.attempt 同事务更新。
"""
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import (
    BIGINT, INTEGER, Boolean, ForeignKey, String, TEXT, TIMESTAMP,
    UniqueConstraint, text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from SPO.postgresql_model import Base

_SCHEMA = {"schema": "work"}
_NOW = text("now()")
_JSON = text("'{}'::jsonb")
_JSON_LIST = text("'[]'::jsonb")


class WorkWorkspace(Base):
    __tablename__ = "workspace"
    __table_args__ = (
        UniqueConstraint("admin_id", "app_type", "project_date", "project_name",
                         name="uk_workspace_coords"),
        _SCHEMA,
    )

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    workspace_id: Mapped[str] = mapped_column(String(36), nullable=False, unique=True)
    admin_id: Mapped[int] = mapped_column(BIGINT, nullable=False)
    app_type: Mapped[str] = mapped_column(String(16), nullable=False)
    project_date: Mapped[Optional[str]] = mapped_column(String(10), nullable=True)
    project_name: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    title: Mapped[str] = mapped_column(String(128), nullable=False, server_default=text("''"))
    description: Mapped[str] = mapped_column(TEXT, nullable=False, server_default=text("''"))
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'active'"))
    verify_status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'unknown'"))
    summary: Mapped[str] = mapped_column(TEXT, nullable=False, server_default=text("''"))
    settings: Mapped[dict] = mapped_column(JSONB, nullable=False, server_default=_JSON)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)
    updated_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)
    archived_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)


class WorkTask(Base):
    __tablename__ = "task"
    __table_args__ = (_SCHEMA,)

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    task_id: Mapped[str] = mapped_column(String(36), nullable=False, unique=True)
    workspace_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("work.workspace.workspace_id", ondelete="CASCADE"), nullable=False
    )
    admin_id: Mapped[int] = mapped_column(BIGINT, nullable=False)
    title: Mapped[str] = mapped_column(String(128), nullable=False, server_default=text("''"))
    goal: Mapped[str] = mapped_column(TEXT, nullable=False, server_default=text("''"))
    constraints: Mapped[str] = mapped_column(TEXT, nullable=False, server_default=text("''"))
    acceptance: Mapped[str] = mapped_column(TEXT, nullable=False, server_default=text("''"))
    status: Mapped[str] = mapped_column(String(20), nullable=False, server_default=text("'proposed'"))
    status_reason: Mapped[str] = mapped_column(TEXT, nullable=False, server_default=text("''"))
    headline: Mapped[str] = mapped_column(TEXT, nullable=False, server_default=text("''"))
    attempt: Mapped[int] = mapped_column(INTEGER, nullable=False, server_default=text("0"))
    max_attempts: Mapped[int] = mapped_column(INTEGER, nullable=False, server_default=text("3"))
    priority: Mapped[int] = mapped_column(INTEGER, nullable=False, server_default=text("0"))
    pin_next: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))
    source: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'human'"))
    source_ref: Mapped[dict] = mapped_column(JSONB, nullable=False, server_default=_JSON)
    origin_thread_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    current_run_id: Mapped[Optional[str]] = mapped_column(String(36), nullable=True)
    enqueued_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)
    started_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    finished_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    archived_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    legacy_key: Mapped[Optional[str]] = mapped_column(String(128), nullable=True, unique=True)
    legacy: Mapped[dict] = mapped_column(JSONB, nullable=False, server_default=_JSON)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)
    updated_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)


class WorkRun(Base):
    __tablename__ = "run"
    __table_args__ = (
        UniqueConstraint("task_id", "attempt_no", name="uk_run_attempt"),
        _SCHEMA,
    )

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(String(36), nullable=False, unique=True)
    task_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("work.task.task_id", ondelete="CASCADE"), nullable=False
    )
    attempt_no: Mapped[int] = mapped_column(INTEGER, nullable=False)
    thread_id: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'running'"))
    outcome: Mapped[Optional[str]] = mapped_column(String(16), nullable=True)
    started_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    ended_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    heartbeat_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    last_step_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    progress: Mapped[dict] = mapped_column(JSONB, nullable=False, server_default=_JSON)
    gate_id: Mapped[Optional[str]] = mapped_column(String(36), nullable=True)
    error: Mapped[Optional[dict]] = mapped_column(JSONB, nullable=True)
    usage: Mapped[dict] = mapped_column(JSONB, nullable=False, server_default=_JSON)
    env: Mapped[dict] = mapped_column(JSONB, nullable=False, server_default=_JSON)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)


class WorkSubmit(Base):
    __tablename__ = "submit"
    __table_args__ = (
        UniqueConstraint("operation_key", name="uk_submit_operation"),
        _SCHEMA,
    )

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    submit_id: Mapped[str] = mapped_column(String(36), nullable=False, unique=True)
    task_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("work.task.task_id", ondelete="CASCADE"), nullable=False
    )
    workspace_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("work.workspace.workspace_id", ondelete="CASCADE"),
        nullable=False,
    )
    run_id: Mapped[Optional[str]] = mapped_column(
        String(36), ForeignKey("work.run.run_id", ondelete="SET NULL"), nullable=True
    )
    admin_id: Mapped[int] = mapped_column(BIGINT, nullable=False)
    app_type: Mapped[str] = mapped_column(String(16), nullable=False)
    app_name: Mapped[str] = mapped_column(String(255), nullable=False, server_default=text("''"))
    submit_mode: Mapped[str] = mapped_column(String(24), nullable=False)
    operation_key: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    command: Mapped[str] = mapped_column(TEXT, nullable=False, server_default=text("''"))
    verified: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))
    warned: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))
    gate_id: Mapped[Optional[str]] = mapped_column(String(36), nullable=True)
    submitted_by: Mapped[Optional[int]] = mapped_column(BIGINT, nullable=True)
    result: Mapped[dict] = mapped_column(JSONB, nullable=False, server_default=_JSON)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)


class WorkGate(Base):
    __tablename__ = "gate"
    __table_args__ = (_SCHEMA,)

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    gate_id: Mapped[str] = mapped_column(String(36), nullable=False, unique=True)
    task_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("work.task.task_id", ondelete="CASCADE"), nullable=False
    )
    run_id: Mapped[Optional[str]] = mapped_column(
        String(36), ForeignKey("work.run.run_id", ondelete="SET NULL"), nullable=True
    )
    kind: Mapped[str] = mapped_column(String(24), nullable=False)
    question: Mapped[str] = mapped_column(TEXT, nullable=False)
    # interrupt() 的原始 payload；前端/任务板原样展示，router 只读 question/短摘要
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False, server_default=_JSON)
    options: Mapped[list] = mapped_column(JSONB, nullable=False, server_default=_JSON_LIST)
    answer: Mapped[Optional[Any]] = mapped_column(JSONB, nullable=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'open'"))
    priority: Mapped[int] = mapped_column(INTEGER, nullable=False, server_default=text("0"))
    remind_policy: Mapped[dict] = mapped_column(JSONB, nullable=False, server_default=_JSON)
    remind_count: Mapped[int] = mapped_column(INTEGER, nullable=False, server_default=text("0"))
    next_remind_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)
    answered_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    answered_by: Mapped[Optional[int]] = mapped_column(BIGINT, nullable=True)


class WorkReport(Base):
    __tablename__ = "report"
    __table_args__ = (_SCHEMA,)

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    report_id: Mapped[str] = mapped_column(String(36), nullable=False, unique=True)
    task_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("work.task.task_id", ondelete="CASCADE"), nullable=False
    )
    run_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("work.run.run_id", ondelete="CASCADE"), nullable=False
    )
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    content_md: Mapped[str] = mapped_column(TEXT, nullable=False)
    meta: Mapped[dict] = mapped_column(JSONB, nullable=False, server_default=_JSON)
    viewed_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    viewed_by: Mapped[Optional[int]] = mapped_column(BIGINT, nullable=True)
    viewed_via: Mapped[Optional[str]] = mapped_column(String(16), nullable=True)
    read_ms: Mapped[Optional[int]] = mapped_column(INTEGER, nullable=True)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)


class WorkDigest(Base):
    __tablename__ = "digest"
    __table_args__ = (
        UniqueConstraint("task_id", "version", name="uk_digest_version"),
        _SCHEMA,
    )

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    task_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("work.task.task_id", ondelete="CASCADE"), nullable=False
    )
    version: Mapped[int] = mapped_column(INTEGER, nullable=False)
    input_reports: Mapped[list] = mapped_column(JSONB, nullable=False, server_default=_JSON_LIST)
    headline: Mapped[str] = mapped_column(TEXT, nullable=False, server_default=text("''"))
    content_md: Mapped[str] = mapped_column(TEXT, nullable=False, server_default=text("''"))
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)


class WorkNotice(Base):
    __tablename__ = "notice"
    __table_args__ = (_SCHEMA,)

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    notice_id: Mapped[str] = mapped_column(String(36), nullable=False, unique=True)
    task_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("work.task.task_id", ondelete="CASCADE"), nullable=False
    )
    admin_id: Mapped[int] = mapped_column(BIGINT, nullable=False)
    event_thread_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    headline: Mapped[str] = mapped_column(TEXT, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default=text("'pending'"))
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)
    presented_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    read_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)


class WorkTurn(Base):
    __tablename__ = "turn"
    __table_args__ = (
        UniqueConstraint("thread_id", "human_message_id", name="uk_turn_msg"),
        _SCHEMA,
    )

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    admin_id: Mapped[int] = mapped_column(BIGINT, nullable=False)
    thread_id: Mapped[str] = mapped_column(String(255), nullable=False)
    human_message_id: Mapped[str] = mapped_column(String(64), nullable=False)
    task_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("work.task.task_id", ondelete="CASCADE"), nullable=False
    )
    assigned_by: Mapped[str] = mapped_column(String(16), nullable=False)
    meta: Mapped[dict] = mapped_column(JSONB, nullable=False, server_default=_JSON)
    consumed_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    consumed_run_id: Mapped[Optional[str]] = mapped_column(String(36), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)


class WorkLease(Base):
    __tablename__ = "lease"
    __table_args__ = (_SCHEMA,)

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    lease_key: Mapped[str] = mapped_column(String(128), nullable=False)
    owner_run_id: Mapped[str] = mapped_column(String(36), nullable=False)
    task_id: Mapped[str] = mapped_column(String(36), nullable=False)
    acquired_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)
    heartbeat_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)
    expires_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False)
    released_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)


class WorkMemory(Base):
    __tablename__ = "memory"
    __table_args__ = (_SCHEMA,)

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    memory_id: Mapped[str] = mapped_column(String(36), nullable=False, unique=True)
    workspace_id: Mapped[Optional[str]] = mapped_column(String(36), nullable=True)
    app_type: Mapped[Optional[str]] = mapped_column(String(16), nullable=True)
    env_fingerprint: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    task_id: Mapped[Optional[str]] = mapped_column(String(36), nullable=True)
    type: Mapped[str] = mapped_column(String(24), nullable=False)
    content: Mapped[str] = mapped_column(TEXT, nullable=False)
    evidence: Mapped[dict] = mapped_column(JSONB, nullable=False, server_default=_JSON)
    strength: Mapped[int] = mapped_column(INTEGER, nullable=False, server_default=text("1"))
    superseded_by: Mapped[Optional[str]] = mapped_column(String(36), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False, server_default=_NOW)
    last_used_at: Mapped[Optional[datetime]] = mapped_column(TIMESTAMP(timezone=True), nullable=True)

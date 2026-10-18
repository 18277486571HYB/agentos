"""Session 配置更新（with_config）的领域规则测试。"""

from __future__ import annotations

import uuid

import pytest

from agentos.domain.session import (
    Session,
    SessionConfigLockedError,
    SessionStatus,
)


def _make_session(status: SessionStatus = SessionStatus.IDLE) -> Session:
    return Session(
        id=uuid.uuid4(),
        tenant_id="t1",
        config={
            "instructions": "You are a concise assistant.",
            "model_config": {"provider": "new-api", "model": "old-model"},
            "tool_names": [],
            "runtime_policy": {},
        },
        user_id="u1",
        title="旧会话",
        status=status,
        metadata={},
        created_at=__import__("datetime").datetime.now(__import__("datetime").UTC),
        updated_at=__import__("datetime").datetime.now(__import__("datetime").UTC),
    )


def test_with_config_replaces_tools_and_keeps_identity():
    session = _make_session()
    new_config = {
        "instructions": "你是文档助手。",
        "model_config": {"provider": "new-api", "model": "gpt-5.6-sol"},
        "tool_names": ["document.write_text", "document.write_docx"],
        "runtime_policy": {"max_steps": 20},
    }
    updated = session.with_config(new_config)
    assert updated.id == session.id
    assert updated.tenant_id == session.tenant_id
    assert updated.config["tool_names"] == ["document.write_text", "document.write_docx"]
    assert updated.status == SessionStatus.IDLE


def test_with_config_rejects_running_session():
    session = _make_session(status=SessionStatus.RUNNING)
    with pytest.raises(SessionConfigLockedError):
        session.with_config({"tool_names": ["document.write_text"]})


def test_with_config_rejects_waiting_session():
    session = _make_session(status=SessionStatus.WAITING)
    with pytest.raises(SessionConfigLockedError):
        session.with_config({"tool_names": ["document.write_text"]})

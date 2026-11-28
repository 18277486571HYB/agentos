from __future__ import annotations

from importlib import resources

import pytest

from agentos.prompts import load_base_agent_prompt


def test_load_base_agent_prompt_reads_packaged_resource() -> None:
    prompt = load_base_agent_prompt()
    assert prompt
    assert prompt.startswith("你是 AgentOS 通用 Agent。")
    assert prompt == prompt.strip()


def test_base_prompt_is_a_separate_resource() -> None:
    resource = resources.files("agentos.prompts").joinpath("base_agent.txt")
    assert resource.is_file()
    assert "load_base_agent_prompt" not in resource.read_text(encoding="utf-8")


def test_loader_rejects_empty_prompt(monkeypatch: pytest.MonkeyPatch) -> None:
    from agentos.prompts import loader

    class _EmptyResource:
        def joinpath(self, name: str) -> _EmptyResource:
            del name
            return self

        def read_text(self, *, encoding: str) -> str:
            del encoding
            return "  "

    monkeypatch.setattr(loader, "files", lambda package: _EmptyResource())
    with pytest.raises(RuntimeError, match="资源为空"):
        loader.load_base_agent_prompt()

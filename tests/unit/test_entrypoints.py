from __future__ import annotations

import json

from agentos.api_main import main as api_main
from agentos.worker_main import main as worker_main


def test_api_health_check_is_json(capsys) -> None:
    assert api_main(["--health-check"]) == 0

    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "ok"
    assert "process_role" not in payload


def test_worker_health_check_identifies_process_role(capsys) -> None:
    assert worker_main(["--health-check"]) == 0

    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "ok"
    assert payload["process_role"] == "worker"

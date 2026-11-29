#!/usr/bin/env python3
"""将 PostgreSQL 事件幂等回填到 Elasticsearch。

示例：
    uv run python scripts/backfill_event_index.py --dry-run
    uv run python scripts/backfill_event_index.py --batch-size 200 \
        --checkpoint-file .agentos-event-index.checkpoint.json

脚本只把 PostgreSQL 作为事实源；每批成功后才推进 checkpoint。ES 使用
`{session_id}_{sequence}` 作为文档 ID，因此重复执行不会产生重复文档。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import asyncpg  # type: ignore[import-untyped]

from agentos.bootstrap.config import AppConfig
from agentos.domain.event import EventType
from agentos.infrastructure.postgres.event_store import _row_to_event

LOGGER = logging.getLogger("agentos.backfill_event_index")
_SQL_PATH = (
    Path(__file__).resolve().parent.parent
    / "src"
    / "agentos"
    / "infrastructure"
    / "postgres"
    / "sql"
    / "event_list_indexable_for_backfill.sql"
)
_SQL = _SQL_PATH.read_text(encoding="utf-8")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="回填 AgentOS 事件搜索索引")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="只读取并统计，不调用 ES 或写 checkpoint",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=100,
        help="每批读取和索引的事件数量",
    )
    parser.add_argument(
        "--checkpoint-file",
        type=Path,
        default=Path(".agentos-event-index.checkpoint.json"),
        help="断点文件路径",
    )
    parser.add_argument("--database-url", default=None, help="覆盖 AGENTOS_DATABASE_URL")
    parser.add_argument("--es-url", default=None, help="覆盖 AGENTOS_ES_URL")
    parser.add_argument("--es-api-key", default=None, help="覆盖 AGENTOS_ES_API_KEY")
    return parser


def _load_checkpoint(path: Path) -> tuple[datetime | None, uuid.UUID]:
    if not path.exists():
        return None, uuid.UUID(int=0)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        occurred_at_raw = raw.get("occurred_at")
        occurred_at = datetime.fromisoformat(occurred_at_raw) if occurred_at_raw else None
        event_id = uuid.UUID(str(raw.get("id", uuid.UUID(int=0))))
        return occurred_at, event_id
    except (OSError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"checkpoint 文件无效：{path}") from exc


def _save_checkpoint(path: Path, occurred_at: datetime, event_id: uuid.UUID) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(
            {"occurred_at": occurred_at.astimezone(UTC).isoformat(), "id": str(event_id)},
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    temporary.replace(path)


def _legacy_compatible_event(event: Any) -> Any:
    """把旧 TASK_CREATED.input_message 解释成兼容的 USER_MESSAGE。"""
    return replace(
        event,
        event_type=EventType.USER_MESSAGE,
        payload={"content": str(event.payload.get("input_message", ""))},
    )


def _prepare_events(rows: list[Any]) -> list[Any]:
    events = [_row_to_event(row) for row in rows]
    return [
        _legacy_compatible_event(event) if event.event_type.value == "task_created" else event
        for event in events
    ]


async def _run(args: argparse.Namespace) -> int:
    if args.batch_size < 1:
        raise ValueError("--batch-size 必须大于 0")

    config = AppConfig.from_env()
    overrides: dict[str, Any] = {}
    if args.database_url is not None:
        overrides["database_url"] = args.database_url
    if args.es_url is not None:
        overrides["es_url"] = args.es_url
    if args.es_api_key is not None:
        overrides["es_api_key"] = args.es_api_key
    if overrides:
        config = replace(config, **overrides)
    if not config.database_url:
        raise RuntimeError("回填需要配置 AGENTOS_DATABASE_URL")

    pool = await asyncpg.create_pool(
        config.database_url,
        min_size=config.database_pool_min,
        max_size=config.database_pool_max,
        command_timeout=30,
    )
    es_client: Any = None
    http_client: Any = None
    try:
        cursor_time, cursor_id = _load_checkpoint(args.checkpoint_file)
        total = 0
        while True:
            async with pool.acquire() as conn:
                rows = await conn.fetch(
                    _SQL,
                    cursor_time,
                    cursor_id,
                    args.batch_size,
                )
            if not rows:
                break

            events = _prepare_events(rows)
            if not args.dry_run:
                if es_client is None:
                    if not config.es_url:
                        raise RuntimeError("回填需要配置 AGENTOS_ES_URL")
                    try:
                        from elasticsearch import AsyncElasticsearch
                    except ImportError as exc:
                        raise RuntimeError("回填需要安装 elasticsearch[async]") from exc
                    import httpx

                    from agentos.application.ports.event_indexer import (
                        EventIndexerUnavailableError,
                    )
                    from agentos.application.usage_ledger import UoWFactory, UsageLedger
                    from agentos.infrastructure.ai.factory import build_ai_adapter
                    from agentos.infrastructure.elasticsearch.event_indexer import (
                        ElasticsearchEventIndexer,
                    )
                    from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

                    http_client = httpx.AsyncClient()
                    ai_adapter = build_ai_adapter(config, http_client=http_client)
                    embedding = ai_adapter.embedding
                    es_client = AsyncElasticsearch(
                        hosts=[config.es_url],
                        api_key=config.es_api_key or None,
                    )
                    indexer = ElasticsearchEventIndexer(
                        es_client=es_client,
                        embedding_port=embedding,
                        index_name=config.es_write_index_name,
                        embedding_dims=config.embedding_dims,
                        usage_recorder=UsageLedger(
                            cast(UoWFactory, lambda: PostgresUnitOfWork(pool))
                        ),
                        embedding_model=config.embedding_model,
                        content_analyzer=config.es_content_analyzer,
                    )
                    await indexer.ensure_index(
                        read_alias=config.es_index_name,
                        write_index=config.es_write_index_name,
                    )
                    try:
                        await indexer.validate_embedding_dimensions()
                    except EventIndexerUnavailableError as exc:
                        LOGGER.warning(
                            "Embedding 不可用，回填将使用 content-only 文档保留 BM25：%s",
                            exc,
                        )
                await indexer.index_batch(events)

            total += len(events)
            last_row = rows[-1]
            cursor_time = last_row["occurred_at"]
            cursor_id = uuid.UUID(str(last_row["id"]))
            if not args.dry_run:
                _save_checkpoint(args.checkpoint_file, cursor_time, cursor_id)
            LOGGER.info(
                "回填批次完成：batch=%d，total=%d，dry_run=%s",
                len(events),
                total,
                args.dry_run,
            )
            if len(rows) < args.batch_size:
                break

        LOGGER.info("事件索引回填完成：total=%d，dry_run=%s", total, args.dry_run)
        return 0
    finally:
        if es_client is not None:
            await es_client.close()
        if http_client is not None:
            await http_client.aclose()
        await pool.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = _parser().parse_args()
    raise SystemExit(asyncio.run(_run(args)))


if __name__ == "__main__":
    main()

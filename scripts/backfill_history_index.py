#!/usr/bin/env python3
"""从 PostgreSQL 重建历史 Chunk 检索索引（版本化索引的全量/增量回填）。

示例：
    uv run python scripts/backfill_history_index.py --dry-run
    uv run python scripts/backfill_history_index.py --rebuild \
        --batch-size 200 --checkpoint-file .agentos-history-index.checkpoint.json

设计：
- PostgreSQL 是事实源：逐批读取可索引事件，按 ChunkingConfig 现场切分，
  再写 ES（chunk / event / summary 三类文档），不依赖已有 Chunk 表。
- 版本化重建：`--rebuild` 先清空写索引再回填；切别名由 ensure_index 完成，
  可在新版本索引回填完成后切换发布。
- 幂等：文档 ID 由 chunk_id / event_id 决定；每批成功后才推进 checkpoint。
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
from agentos.domain.chunking import ChunkingConfig, chunk_event
from agentos.domain.event_content import CHUNKABLE_EVENT_TYPES
from agentos.infrastructure.postgres.event_store import _row_to_event

LOGGER = logging.getLogger("agentos.backfill_history_index")
_SQL_PATH = (
    Path(__file__).resolve().parent.parent
    / "src"
    / "agentos"
    / "infrastructure"
    / "postgres"
    / "sql"
    / "event_list_history_backfill.sql"
)
_SQL = _SQL_PATH.read_text(encoding="utf-8")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="回填 AgentOS 历史 Chunk 检索索引")
    parser.add_argument("--dry-run", action="store_true", help="只读取并统计，不调用 ES")
    parser.add_argument("--rebuild", action="store_true", help="先清空写索引再回填")
    parser.add_argument("--batch-size", type=int, default=100, help="每批事件数量")
    parser.add_argument(
        "--checkpoint-file",
        type=Path,
        default=Path(".agentos-history-index.checkpoint.json"),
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

    chunking = ChunkingConfig(
        threshold_tokens=config.chunk_threshold_tokens,
        size_tokens=config.chunk_size_tokens,
        overlap_tokens=config.chunk_overlap_tokens,
        max_tokens=config.chunk_max_tokens,
    )

    pool = await asyncpg.create_pool(
        config.database_url,
        min_size=config.database_pool_min,
        max_size=config.database_pool_max,
        command_timeout=30,
    )
    es_client: Any = None
    http_client: Any = None
    try:
        cursor_time, cursor_id = None, uuid.UUID(int=0)
        if not args.rebuild:
            cursor_time, cursor_id = _load_checkpoint(args.checkpoint_file)

        indexer: Any = None
        if not args.dry_run:
            if not config.es_url:
                raise RuntimeError("回填需要配置 AGENTOS_ES_URL")
            try:
                from elasticsearch import AsyncElasticsearch
            except ImportError as exc:
                raise RuntimeError("回填需要安装 elasticsearch[async]") from exc
            import httpx

            from agentos.application.usage_ledger import UoWFactory, UsageLedger
            from agentos.infrastructure.ai.factory import build_ai_adapter
            from agentos.infrastructure.elasticsearch.history_chunk_index import (
                HistoryChunkIndexer,
            )
            from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

            http_client = httpx.AsyncClient()
            ai_adapter = build_ai_adapter(config, http_client=http_client)
            es_client = AsyncElasticsearch(
                hosts=[config.es_url],
                api_key=config.es_api_key or None,
            )
            indexer = HistoryChunkIndexer(
                es_client=es_client,
                embedding_port=ai_adapter.embedding,
                write_index=config.history_es_write_index_name,
                embedding_dims=config.embedding_dims,
                content_analyzer=config.es_content_analyzer,
                usage_recorder=UsageLedger(cast(UoWFactory, lambda: PostgresUnitOfWork(pool))),
                embedding_model=config.embedding_model,
            )
            await indexer.ensure_index(
                read_alias=config.history_es_index_name,
                write_index=config.history_es_write_index_name,
            )
            if args.rebuild:
                await indexer.clear()
                LOGGER.info("历史索引已清空，开始全量回填")

        total = 0
        while True:
            async with pool.acquire() as conn:
                rows = await conn.fetch(_SQL, cursor_time, cursor_id, args.batch_size)
            if not rows:
                break

            for row in rows:
                event = _row_to_event(row)
                if args.dry_run:
                    continue
                chunks = (
                    chunk_event(event, chunking)
                    if event.event_type.value in CHUNKABLE_EVENT_TYPES
                    else []
                )
                await indexer.index_event(
                    event,
                    chunks=chunks or None,
                    prev_event_id=row["prev_event_id"],
                    next_event_id=row["next_event_id"],
                    delete_existing=not args.rebuild,
                )

            total += len(rows)
            last_row = rows[-1]
            cursor_time = last_row["occurred_at"]
            cursor_id = uuid.UUID(str(last_row["id"]))
            if not args.dry_run:
                _save_checkpoint(args.checkpoint_file, cursor_time, cursor_id)
            LOGGER.info(
                "回填批次完成：batch=%d，total=%d，dry_run=%s",
                len(rows),
                total,
                args.dry_run,
            )
            if len(rows) < args.batch_size:
                break

        LOGGER.info("历史索引回填完成：total=%d，dry_run=%s", total, args.dry_run)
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

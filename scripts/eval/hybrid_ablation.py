"""混合检索消融实验：BM25 / kNN / RRF / RRF+Rerank 四组对比。

用法（在仓库根目录，Windows）::

    .venv\\Scripts\\python.exe scripts/eval/hybrid_ablation.py
    .venv\\Scripts\\python.exe scripts/eval/hybrid_ablation.py --k 5 --recall-size 20

度量口径说明（重要）：
生产 ``ElasticsearchContextRetriever.retrieve()`` 在返回前会按 sequence 升序重排，
以便上下文引擎按时间顺序拼接。因此它的输出**不携带相关性顺序**，无法用来算
MRR / nDCG。本脚本因此：
1. 在 ES 层逐组复现召回与融合（复用生产的 ``_rrf_fusion`` 与真实重排器），
   在重排之后、按时间重排之前截取 top-k，得到可度量的相关性顺序；
2. 另做一次"代码路径一致性"校验：生产类返回的文档集合必须与复现结果一致，
   确保评测的不是一份自说自话的改写实现。
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_REPO_ROOT / "src"))
sys.path.insert(0, str(_REPO_ROOT / "scripts" / "eval"))

from eval_data import DOCS, QUERIES, Query, grouped_queries  # noqa: E402
from metrics import summarize  # noqa: E402

from agentos.application.ports.embedding import EmbeddingPort  # noqa: E402
from agentos.application.ports.reranker import (  # noqa: E402
    RankedCandidate,
    RerankerPort,
)
from agentos.bootstrap.config import AppConfig  # noqa: E402
from agentos.domain.event import AgentEvent, EventType  # noqa: E402

TENANT = "__eval__"
SESSION = uuid.uuid5(uuid.NAMESPACE_DNS, "agentos-eval-session")
_ID_NAMESPACE = uuid.UUID("6f1f4c1e-0f5a-4a1e-9a5e-0d9a4f2b7c31")


def _event_uuid(doc_id: str) -> uuid.UUID:
    return uuid.uuid5(_ID_NAMESPACE, doc_id)


_UUID_TO_DOC = {_event_uuid(doc.id): doc.id for doc in DOCS}


class _CachingEmbedding:
    """缓存 query 向量：同一个 query 在多个实验组里只算一次。"""

    def __init__(self, inner: EmbeddingPort) -> None:
        self._inner = inner
        self._cache: dict[str, list[float]] = {}
        self.calls = 0

    async def embed(self, text: str) -> list[float]:
        if text not in self._cache:
            self._cache[text] = await self._inner.embed(text)
            self.calls += 1
        return self._cache[text]


class _NoOpReranker:
    """保持召回顺序，用于把 RRF 与 RRF+Rerank 拆开对比。"""

    async def rerank(
        self,
        query: str,
        candidates: list[str],
        *,
        top_k: int,
    ) -> list[RankedCandidate]:
        del query
        return [
            RankedCandidate(index=i, score=float(len(candidates) - i))
            for i in range(min(top_k, len(candidates)))
        ]


class _EmptyPgStore:
    async def load_session_events(self, *args: object, **kwargs: object) -> list[AgentEvent]:
        return []


async def _build_index(
    es: object,
    index_name: str,
    embedding: EmbeddingPort,
    dims: int,
    content_analyzer: str | None = None,
) -> None:
    from agentos.infrastructure.elasticsearch.event_indexer import (
        ElasticsearchEventIndexer,
    )

    indexer = ElasticsearchEventIndexer(
        es_client=es,
        embedding_port=embedding,
        index_name=index_name,
        embedding_dims=dims,
        content_analyzer=content_analyzer,
    )
    await indexer.ensure_index(read_alias=index_name + "_alias", write_index=index_name)

    base = datetime.now(UTC) - timedelta(hours=2)
    for seq, doc in enumerate(DOCS, start=1):
        event = AgentEvent(
            id=_event_uuid(doc.id),
            tenant_id=TENANT,
            session_id=SESSION,
            task_id=None,
            event_type=EventType.USER_MESSAGE,
            payload={"content": doc.text},
            schema_version=1,
            sequence=seq,
            step_index=None,
            correlation_id=None,
            occurred_at=base + timedelta(seconds=seq),
        )
        await indexer.index(event)
    await es.indices.refresh(index=index_name)


def _filters() -> list[dict[str, object]]:
    return [
        {"term": {"session_id": str(SESSION)}},
        {"term": {"tenant_id": TENANT}},
    ]


async def _bm25_hits(es: object, index_name: str, query: str, size: int) -> list[dict]:
    resp = await es.search(
        index=index_name,
        body={
            "query": {
                "bool": {
                    "must": {"match": {"content": query}},
                    "filter": _filters(),
                }
            },
            "size": size,
        },
    )
    return resp["hits"]["hits"]


async def _knn_hits(
    es: object, index_name: str, vector: list[float], k: int, recall_size: int
) -> list[dict]:
    resp = await es.search(
        index=index_name,
        body={
            "knn": {
                "field": "content_vector",
                "query_vector": vector,
                "k": k,
                "num_candidates": max(recall_size * 4, 100),
                "filter": _filters(),
            },
            "size": k,
        },
    )
    return resp["hits"]["hits"]


def _hit_doc_ids(hits: list[dict]) -> list[str]:
    out: list[str] = []
    for hit in hits:
        try:
            doc_id = _UUID_TO_DOC.get(uuid.UUID(hit["_source"]["event_id"]))
        except (KeyError, ValueError):
            continue
        if doc_id is not None:
            out.append(doc_id)
    return out


async def _rerank_order(
    reranker: RerankerPort,
    query: str,
    hits: list[dict],
    top_k: int,
) -> list[str]:
    if not hits:
        return []
    texts = [hit["_source"].get("content", "") for hit in hits]
    ranked = await reranker.rerank(query, texts, top_k=top_k)
    out: list[str] = []
    seen: set[int] = set()
    for item in ranked:
        idx = item.index
        if not isinstance(idx, int) or idx < 0 or idx >= len(hits) or idx in seen:
            continue
        seen.add(idx)
        doc_id = _UUID_TO_DOC.get(uuid.UUID(hits[idx]["_source"]["event_id"]))
        if doc_id is not None:
            out.append(doc_id)
    return out[:top_k]


async def _run_arms(
    *,
    es: object,
    index_name: str,
    retriever: object,
    embedding: _CachingEmbedding,
    reranker: RerankerPort,
    noop_reranker: RerankerPort,
    recall_size: int,
    top_k: int,
) -> dict[str, list[tuple[list[str], set[str], Query]]]:
    arms: dict[str, list[tuple[list[str], set[str], Query]]] = {
        "A. BM25 only": [],
        "B. kNN only": [],
        "C. RRF (no rerank)": [],
        "D. RRF + Rerank": [],
        "E. kNN + Rerank": [],
    }
    for query in QUERIES:
        relevant = set(query.relevant)

        bm25 = await _bm25_hits(es, index_name, query.text, recall_size)
        vector = await embedding.embed(query.text)
        knn = await _knn_hits(es, index_name, vector, recall_size, recall_size)

        arms["A. BM25 only"].append((_hit_doc_ids(bm25)[:top_k], relevant, query))
        arms["B. kNN only"].append((_hit_doc_ids(knn)[:top_k], relevant, query))

        fused = retriever._rrf_fusion(bm25_hits=bm25, knn_hits=knn)[:recall_size]  # noqa: SLF001
        fused_ids = _hit_doc_ids(fused)
        arms["C. RRF (no rerank)"].append((fused_ids[:top_k], relevant, query))

        reranked = await _rerank_order(reranker, query.text, fused, top_k)
        arms["D. RRF + Rerank"].append((reranked, relevant, query))

        # 只对 kNN 候选重排：用于判断 RRF 本身是否必要。
        knn_reranked = await _rerank_order(reranker, query.text, knn, top_k)
        arms["E. kNN + Rerank"].append((knn_reranked, relevant, query))
    return arms


async def _verify_code_path(
    *,
    retriever: object,
    reranker: RerankerPort,
    noop_reranker: RerankerPort,
    top_k: int,
    expected: dict[str, list[tuple[list[str], set[str], Query]]],
) -> list[str]:
    """确认生产类选中的文档集合与复现结果一致（顺序不计，按其最终按时间重排）。"""
    problems: list[str] = []
    for arm_name, arm_reranker in (
        ("C. RRF (no rerank)", noop_reranker),
        ("D. RRF + Rerank", reranker),
    ):
        retriever._reranker = arm_reranker  # noqa: SLF001
        expected_by_query = {query.id: set(row) for row, _rel, query in expected[arm_name]}
        for query in QUERIES:
            events = await retriever.retrieve(
                query=query.text,
                session_id=SESSION,
                tenant_id=TENANT,
                max_sequence=10**9,
                top_k=top_k,
            )
            produced = {_UUID_TO_DOC[e.id] for e in events if e.id in _UUID_TO_DOC}
            wanted = expected_by_query[query.id]
            if produced != wanted:
                problems.append(
                    f"{arm_name} / {query.id}: 生产={sorted(produced)} 复现={sorted(wanted)}"
                )
    return problems


def _print_arm(
    name: str,
    rows: list[tuple[list[str], set[str], Query]],
    k: int,
) -> dict[str, dict[str, float]]:
    overall = summarize([(r, rel) for r, rel, _ in rows], k=k)
    print(
        f"{name:<22} recall@{k}={overall['recall']:.3f}  "
        f"mrr={overall['mrr']:.3f}  ndcg@{k}={overall['ndcg']:.3f}  "
        f"hit={overall['hit_rate']:.3f}"
    )
    per_kind: dict[str, dict[str, float]] = {}
    for kind in grouped_queries():
        subset = [(r, rel) for r, rel, q in rows if q.kind == kind]
        per_kind[kind] = summarize(subset, k=k)
    parts = "  ".join(
        f"{kind}: recall={m['recall']:.2f} mrr={m['mrr']:.2f}" for kind, m in per_kind.items()
    )
    print(f"{'':<22} 分类 → {parts}")
    return {"overall": overall, "by_kind": per_kind}


async def main() -> None:
    parser = argparse.ArgumentParser(description="混合检索消融实验")
    parser.add_argument("--k", type=int, default=10, help="评估截断位置")
    parser.add_argument("--recall-size", type=int, default=20, help="单路召回条数")
    parser.add_argument("--keep-index", action="store_true", help="保留临时索引便于排查")
    parser.add_argument("--skip-parity", action="store_true", help="跳过代码路径一致性校验")
    args = parser.parse_args()

    config = AppConfig.from_env()
    if not config.es_url:
        raise SystemExit("未配置 AGENTOS_ES_URL")

    import httpx
    from elasticsearch import AsyncElasticsearch

    from agentos.infrastructure.ai.factory import build_ai_adapter
    from agentos.infrastructure.elasticsearch.context_retriever import (
        ElasticsearchContextRetriever,
    )

    index_name = f"agentos_eval_{int(time.time())}"
    print(
        f"语料 {len(DOCS)} 条，query {len(QUERIES)} 条，k={args.k}，recall_size={args.recall_size}"
    )
    print(f"临时索引 {index_name}，tenant={TENANT}\n")

    async with httpx.AsyncClient() as http:
        bundle = build_ai_adapter(config, http_client=http)
        es = AsyncElasticsearch(hosts=[config.es_url])
        try:
            t = time.perf_counter()
            await _build_index(
                es,
                index_name,
                bundle.embedding,
                config.embedding_dims,
                content_analyzer=config.es_content_analyzer,
            )
            print(f"索引构建完成（{time.perf_counter() - t:.1f} s）\n")

            cached = _CachingEmbedding(bundle.embedding)
            noop = _NoOpReranker()
            retriever = ElasticsearchContextRetriever(
                es_client=es,
                embedding_port=cached,
                reranker_port=noop,
                pg_event_store=_EmptyPgStore(),
                index_name=index_name,
                recall_size=args.recall_size,
            )

            t = time.perf_counter()
            arms = await _run_arms(
                es=es,
                index_name=index_name,
                retriever=retriever,
                embedding=cached,
                reranker=bundle.reranker,
                noop_reranker=noop,
                recall_size=args.recall_size,
                top_k=args.k,
            )
            elapsed = (time.perf_counter() - t) * 1000
            print(f"四组共 15 次 query 的检索耗时合计 {elapsed:.0f} ms（不含建索引）\n")

            results = {}
            for name, rows in arms.items():
                results[name] = _print_arm(name, rows, args.k)

            print("\n== 判定 ==")
            a = results["A. BM25 only"]["overall"]
            b = results["B. kNN only"]["overall"]
            c = results["C. RRF (no rerank)"]["overall"]
            d = results["D. RRF + Rerank"]["overall"]
            e = results["E. kNN + Rerank"]["overall"]
            print(
                f"  RRF vs BM25-only : recall {c['recall']:.3f} vs {a['recall']:.3f}   "
                f"mrr {c['mrr']:.3f} vs {a['mrr']:.3f}"
            )
            print(
                f"  RRF vs kNN-only  : recall {c['recall']:.3f} vs {b['recall']:.3f}   "
                f"mrr {c['mrr']:.3f} vs {b['mrr']:.3f}"
            )
            print(
                f"  Rerank vs RRF    : recall {d['recall']:.3f} vs {c['recall']:.3f}   "
                f"mrr {d['mrr']:.3f} vs {c['mrr']:.3f}"
            )
            rrf_helps = d["recall"] >= e["recall"] and d["mrr"] >= e["mrr"]
            print(
                f"  RRF 是否必要（D vs E）: recall {d['recall']:.3f} vs {e['recall']:.3f}   "
                f"mrr {d['mrr']:.3f} vs {e['mrr']:.3f}"
                f"  → {'RRF 有增益' if rrf_helps else 'RRF 无增益'}"
            )
            print(f"  query 向量请求次数 = {cached.calls}")

            if not args.skip_parity:
                print("\n== 代码路径一致性校验 ==")
                problems = await _verify_code_path(
                    retriever=retriever,
                    reranker=bundle.reranker,
                    noop_reranker=noop,
                    top_k=args.k,
                    expected=arms,
                )
                if problems:
                    print(f"  发现 {len(problems)} 处不一致：")
                    for line in problems[:10]:
                        print("   -", line)
                else:
                    print("  通过：生产类与复现结果选中的文档集合完全一致")
        finally:
            if args.keep_index:
                print(f"\n保留临时索引 {index_name}")
            else:
                try:
                    await es.indices.delete(index=index_name, ignore_unavailable=True)
                    print(f"\n已删除临时索引 {index_name}")
                except Exception as exc:  # noqa: BLE001 - 清理失败不应掩盖评测结果
                    print(f"\n清理临时索引失败：{exc}")
            await es.close()


if __name__ == "__main__":
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")
    asyncio.run(main())

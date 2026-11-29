"""检索评测指标：Recall@k、MRR、nDCG@k（二值相关性）。

只依赖标准库，纯函数，便于在脚本与后续评测中复用。
"""

from __future__ import annotations

import math


def recall_at_k(retrieved: list[str], relevant: set[str], k: int) -> float:
    """前 k 个结果覆盖了多少比例的相关文档。"""
    if not relevant:
        return 0.0
    hit = sum(1 for doc_id in retrieved[:k] if doc_id in relevant)
    return hit / len(relevant)


def reciprocal_rank(retrieved: list[str], relevant: set[str]) -> float:
    """第一个相关结果排名的倒数；没有命中返回 0。"""
    for rank, doc_id in enumerate(retrieved, start=1):
        if doc_id in relevant:
            return 1.0 / rank
    return 0.0


def ndcg_at_k(retrieved: list[str], relevant: set[str], k: int) -> float:
    """二值相关性下的归一化折损累计增益。"""
    if not relevant:
        return 0.0
    dcg = 0.0
    for rank, doc_id in enumerate(retrieved[:k], start=1):
        if doc_id in relevant:
            dcg += 1.0 / math.log2(rank + 1)
    ideal = sum(1.0 / math.log2(i + 1) for i in range(1, min(len(relevant), k) + 1))
    return dcg / ideal if ideal > 0 else 0.0


def summarize(
    per_query: list[tuple[list[str], set[str]]],
    k: int = 10,
) -> dict[str, float]:
    """把逐查询结果聚合成均值指标。"""
    if not per_query:
        return {"recall": 0.0, "mrr": 0.0, "ndcg": 0.0, "hit_rate": 0.0}
    n = len(per_query)
    recall = sum(recall_at_k(r, rel, k) for r, rel in per_query) / n
    mrr = sum(reciprocal_rank(r, rel) for r, rel in per_query) / n
    ndcg = sum(ndcg_at_k(r, rel, k) for r, rel in per_query) / n
    hit = sum(1 for r, rel in per_query if any(d in rel for d in r[:k])) / n
    return {"recall": recall, "mrr": mrr, "ndcg": ndcg, "hit_rate": hit}

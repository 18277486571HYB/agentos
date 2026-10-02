"""NoopContextCompressor: stub for local dev and tests.

Returns a fixed summary string without calling any LLM.
Suitable for local development where compression behaviour is not under test.
"""

from __future__ import annotations

from agentos.domain.loop import ModelMessage

_ALLOWED_ENVIRONMENTS = {"local", "test"}


class NoopContextCompressor:
    """Stub ContextCompressor that returns a fixed placeholder summary.

    Never calls an external model; safe to use in local dev and unit tests.
    Raises RuntimeError if instantiated outside local/test environments.
    """

    def __init__(self, environment: str = "local") -> None:
        if environment not in _ALLOWED_ENVIRONMENTS:
            raise RuntimeError(
                f"NoopContextCompressor is not allowed in {environment!r} environment"
            )

    async def compress(
        self,
        messages: list[ModelMessage],
        *,
        tenant_id: str,
    ) -> str:
        return f"[context compacted: {len(messages)} messages omitted]"

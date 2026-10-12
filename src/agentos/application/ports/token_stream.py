from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from typing import Literal, NotRequired, Protocol, TypedDict

from agentos.domain.loop import DeltaKind

StreamEvent = Literal["stream_start", "delta", "delta_reset", "stream_end"]


class TokenStreamFrame(TypedDict):
    event: StreamEvent
    tenant_id: str
    session_id: str
    task_id: str
    run_id: str
    step_index: int
    stream_id: str
    delta_sequence: int
    kind: NotRequired[DeltaKind]
    text: NotRequired[str]


class TokenStreamPublisher(Protocol):
    async def publish(self, frame: TokenStreamFrame) -> None: ...


class TokenStreamSubscriber(Protocol):
    def subscribe(
        self, *, tenant_id: str, session_id: uuid.UUID
    ) -> AsyncIterator[TokenStreamFrame]: ...

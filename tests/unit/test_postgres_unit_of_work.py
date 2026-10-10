from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork


class _Connection:
    def __init__(self) -> None:
        self.in_transaction = False
        self.execute = AsyncMock(side_effect=self._execute)

    async def _execute(self, statement: str) -> None:
        if statement == "BEGIN":
            self.in_transaction = True
        elif statement in {"COMMIT", "ROLLBACK"}:
            self.in_transaction = False

    def is_in_transaction(self) -> bool:
        return self.in_transaction


class _Pool:
    def __init__(self, connection: _Connection) -> None:
        self.connection = connection
        self.release = AsyncMock()

    async def acquire(self) -> _Connection:
        return self.connection


@pytest.mark.asyncio
async def test_uow_rolls_back_open_transaction_before_pool_release() -> None:
    connection = _Connection()
    pool = _Pool(connection)

    async with PostgresUnitOfWork(pool):
        pass

    assert connection.execute.await_args_list[0].args == ("BEGIN",)
    assert connection.execute.await_args_list[-1].args == ("ROLLBACK",)
    pool.release.assert_awaited_once_with(connection)


@pytest.mark.asyncio
async def test_uow_does_not_issue_second_rollback_after_commit() -> None:
    connection = _Connection()
    pool = _Pool(connection)

    async with PostgresUnitOfWork(pool) as uow:
        await uow.commit()

    statements = [call.args[0] for call in connection.execute.await_args_list]
    assert statements == ["BEGIN", "COMMIT"]
    pool.release.assert_awaited_once_with(connection)

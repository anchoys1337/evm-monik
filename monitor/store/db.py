"""Соединение с БД. Сейчас aiosqlite; Postgres подключается за тем же интерфейсом (плейсхолдеры и DDL общие).

Правило: любая запись идёт внутри `async with db.transaction()`. Транзакции сериализуются asyncio.Lock'ом,
вложенный transaction() в той же задаче — no-op (contextvar), поэтому репозитории могут оборачивать себя сами.
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator, Iterable, Sequence

import aiosqlite

log = logging.getLogger("monitor.store")

SCHEMA_PATH = Path(__file__).with_name("schema.sql")
_in_transaction: contextvars.ContextVar[bool] = contextvars.ContextVar("monitor_db_in_tx", default=False)


def schema_statements(sql: str) -> list[str]:
    """DDL → список statement'ов: строки-комментарии выбрасываются до разбиения по ';'."""
    body = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
    return [s.strip() for s in body.split(";") if s.strip()]


def sqlite_path_from_url(db_url: str) -> str:
    """sqlite:///./monitor.db -> ./monitor.db; sqlite:///:memory: -> :memory:; sqlite:///C:/x.db -> C:/x.db."""
    rest = db_url[len("sqlite://"):]
    if rest.startswith("/"):
        rest = rest[1:]
    return rest or ":memory:"


class Database:
    def __init__(self, conn: aiosqlite.Connection):
        self._conn = conn
        self._lock = asyncio.Lock()

    @classmethod
    async def open(cls, db_url: str) -> "Database":
        if not db_url.startswith("sqlite://"):
            raise ValueError(f"DB_URL={db_url!r}: пока поддерживается только sqlite:///path; Postgres — за тем же интерфейсом позже")
        path = sqlite_path_from_url(db_url)
        conn = await aiosqlite.connect(path, isolation_level=None)  # autocommit; транзакции — явные BEGIN/COMMIT
        conn.row_factory = aiosqlite.Row
        await conn.execute("PRAGMA busy_timeout=5000")
        if path != ":memory:":
            await conn.execute("PRAGMA journal_mode=WAL")
            await conn.execute("PRAGMA synchronous=NORMAL")
        return cls(conn)

    @classmethod
    async def open_readonly(cls, db_url: str) -> "Database":
        """Второе соединение только на чтение — для страницы. Её выборки не встают в очередь за транзакциями
        ingest (WAL: читатель не ждёт писателя) и не могут ничего записать даже по ошибке."""
        if not db_url.startswith("sqlite://"):
            raise ValueError(f"DB_URL={db_url!r}: соединение только на чтение есть только у sqlite")
        path = sqlite_path_from_url(db_url)
        if path == ":memory:":
            raise ValueError("база в памяти не видна второму соединению")
        # as_uri кодирует пробелы и букву диска Windows: file:///C:/Users/.../my%20monitor/monitor.db
        conn = await aiosqlite.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, isolation_level=None)
        conn.row_factory = aiosqlite.Row
        await conn.execute("PRAGMA busy_timeout=5000")
        return cls(conn)

    async def close(self) -> None:
        await self._conn.close()

    async def migrate(self) -> None:
        for statement in schema_statements(SCHEMA_PATH.read_text(encoding="utf-8")):
            await self._conn.execute(statement)

    async def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        cursor = await self._conn.execute(sql, params)
        rowcount = cursor.rowcount
        await cursor.close()
        return rowcount

    async def executemany(self, sql: str, seq: Iterable[Sequence[Any]]) -> None:
        cursor = await self._conn.executemany(sql, seq)
        await cursor.close()

    async def fetchall(self, sql: str, params: Sequence[Any] = ()) -> list[aiosqlite.Row]:
        cursor = await self._conn.execute(sql, params)
        rows = await cursor.fetchall()
        await cursor.close()
        return list(rows)

    async def fetchone(self, sql: str, params: Sequence[Any] = ()) -> aiosqlite.Row | None:
        cursor = await self._conn.execute(sql, params)
        row = await cursor.fetchone()
        await cursor.close()
        return row

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        """Соединение одно на процесс, поэтому ни один сбой не должен оставлять на нём открытую транзакцию: иначе
        каждый следующий BEGIN падает, а записи копятся в транзакции, которая не закоммитится никогда."""
        if _in_transaction.get():
            yield
            return
        async with self._lock:
            token = _in_transaction.set(True)
            try:
                if self._conn.in_transaction:
                    # Под замком чужой транзакции быть не может: её бросила задача, отменённая во время BEGIN.
                    log.warning("БД: откатываю брошенную транзакцию")
                    await self._rollback()
                await self._conn.execute("BEGIN")
                try:
                    yield
                except BaseException:
                    await self._rollback()
                    raise
                try:
                    await self._conn.execute("COMMIT")
                except Exception:
                    # Неудачный COMMIT (отложенный ключ, занятая база, диск) оставляет транзакцию открытой.
                    # Отмену задачи сюда не пускаем: COMMIT всё равно выполнится в потоке aiosqlite.
                    await self._rollback()
                    raise
            finally:
                _in_transaction.reset(token)

    async def _rollback(self) -> None:
        """Откат, который не прячет исходную ошибку: на части ошибок SQLite уже откатил транзакцию сам."""
        if not self._conn.in_transaction:
            return
        try:
            await self._conn.execute("ROLLBACK")
        except Exception:  # noqa: BLE001 — причина, из-за которой откатываемся, важнее
            log.exception("БД: ROLLBACK не удался")

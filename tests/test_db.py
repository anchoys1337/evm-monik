"""Транзакции БД: сбой COMMIT, BEGIN или отката не должен оставлять соединение в сломанном состоянии.

Соединение одно на весь процесс. Если на нём зависла открытая транзакция, каждый следующий BEGIN падает, а
записи задач, которые считают себя внутри транзакции, копятся в ней без COMMIT: монитор выглядит живым, но после
перезапуска теряет всё, что записал с момента сбоя (события, cooldown, историю watchlist).
"""

from __future__ import annotations

import sqlite3

import pytest

from monitor.store.db import Database


@pytest.fixture
async def db(tmp_path):
    database = await Database.open(f"sqlite:///{(tmp_path / 'tx.db').as_posix()}")
    await database.execute("PRAGMA foreign_keys=ON")
    await database.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
    # Отложенный внешний ключ проверяется только на COMMIT: так COMMIT падает честно, без моков.
    await database.execute("CREATE TABLE child (id INTEGER PRIMARY KEY, "
                           "parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)")
    await database.execute("CREATE TABLE strict (id INTEGER PRIMARY KEY ON CONFLICT ROLLBACK)")
    try:
        yield database
    finally:
        await database.close()


def committed(tmp_path, sql: str) -> list[tuple]:
    """Что видно из другого соединения — то есть что на самом деле закоммичено."""
    other = sqlite3.connect(tmp_path / "tx.db")
    try:
        return other.execute(sql).fetchall()
    finally:
        other.close()


async def test_failed_commit_does_not_leave_the_transaction_open(db, tmp_path):
    with pytest.raises(sqlite3.IntegrityError):
        async with db.transaction():
            await db.execute("INSERT INTO child (id, parent_id) VALUES (1, 42)")

    # Соединение общее: пока транзакция висела, другие задачи читали бы строку, которой нет и не будет.
    assert not db._conn.in_transaction
    assert await db.fetchall("SELECT id FROM child") == []

    async with db.transaction():
        await db.execute("INSERT INTO parent (id) VALUES (7)")

    assert committed(tmp_path, "SELECT id FROM parent") == [(7,)]
    assert committed(tmp_path, "SELECT id FROM child") == []


async def test_rollback_after_sqlite_already_rolled_back_keeps_the_original_error(db, tmp_path):
    """На части ошибок (конфликт ON CONFLICT ROLLBACK, кончился диск) SQLite откатывает транзакцию сам. Наш ROLLBACK
    тогда падал с «no transaction is active» и прятал настоящую причину."""
    with pytest.raises(sqlite3.IntegrityError):
        async with db.transaction():
            await db.execute("INSERT INTO strict (id) VALUES (1)")
            await db.execute("INSERT INTO strict (id) VALUES (1)")

    async with db.transaction():
        await db.execute("INSERT INTO parent (id) VALUES (7)")
    assert committed(tmp_path, "SELECT id FROM parent") == [(7,)]


class FailingBegin:
    """Соединение, у которого один BEGIN падает: так выглядит BEGIN после брошенной транзакции или сбой диска."""

    def __init__(self, conn):
        self._conn = conn
        self.failed = False

    def __getattr__(self, name):
        return getattr(self._conn, name)

    async def execute(self, sql, params=()):
        if sql == "BEGIN" and not self.failed:
            self.failed = True
            raise sqlite3.OperationalError("disk I/O error")
        return await self._conn.execute(sql, params)


async def test_failed_begin_does_not_mark_the_task_as_inside_a_transaction(db):
    """Флаг «уже в транзакции» ставился до BEGIN и не снимался при его сбое. Все следующие transaction() этой задачи
    молча шли без BEGIN, COMMIT и замка — вперемешку с чужими транзакциями."""
    db._conn = FailingBegin(db._conn)
    with pytest.raises(sqlite3.OperationalError):
        async with db.transaction():
            pass

    async with db.transaction():
        assert db._conn.in_transaction


async def test_orphaned_transaction_is_rolled_back_before_the_next_one(db, tmp_path):
    """Под замком чужой открытой транзакции быть не может. Если она есть, её бросил отменённый BEGIN: без отката
    каждый следующий BEGIN падал бы."""
    await db.execute("BEGIN")
    await db.execute("INSERT INTO parent (id) VALUES (1)")

    async with db.transaction():
        await db.execute("INSERT INTO parent (id) VALUES (2)")

    assert committed(tmp_path, "SELECT id FROM parent") == [(2,)]

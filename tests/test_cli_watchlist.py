"""CLI: import-watchlist и clear-watchlist.

Импорт только добавляет и обновляет, поэтому очистка — отдельная команда. Она убирает и кошельки, и их касания за
окно S14: кластеры собираются из watchlist_touches без сверки со списком, и без этого удалённые кошельки ещё час
давали бы алерты. История первых касаний (watchlist_seen) остаётся — как и при повторном импорте.
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path

import pytest

from monitor.cli import main
from monitor.store import Store

ROOT = Path(__file__).resolve().parent.parent
REAL_CONFIG = ROOT / "config.yaml"
W1 = "0x" + "a1" * 20
W2 = "0x" + "a2" * 20
C1 = "0x" + "c1" * 20


@pytest.fixture(autouse=True)
def clean_environ(monkeypatch):
    monkeypatch.setattr(os, "environ", {})


def write_env(tmp_path: Path) -> Path:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join([
            "CHAINS=eth,robinhood",
            "ETH_RPC_HTTP=https://rpc.example",
            "ROBINHOOD_RPC_HTTP=https://rh.example",
            "DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/1/x",
            f"DB_URL=sqlite:///{(tmp_path / 'm.db').as_posix()}",
        ]) + "\n",
        encoding="utf-8",
    )
    return env_file


def run(env: Path, *args: str) -> int:
    return main(["--env", str(env), "--config", str(REAL_CONFIG), *args])


def imported(tmp_path: Path) -> Path:
    """Два кошелька во всех сетях из CHAINS и по касанию у каждого — как после работы монитора."""
    env = write_env(tmp_path)
    csv_path = tmp_path / "wallets.csv"
    csv_path.write_text(f"address,label\n{W1},кит 1\n{W2},кит 2\n", encoding="utf-8")
    assert run(env, "import-watchlist", "--file", str(csv_path)) == 0
    with sqlite3.connect(tmp_path / "m.db") as conn:
        for chain in ("eth", "robinhood"):
            conn.execute("INSERT INTO watchlist_touches (chain, contract, wallet, first_ts, last_ts, touches, tx_hash) "
                         "VALUES (?, ?, ?, 1, 1, 1, '0xaa')", (chain, C1, W1))
            conn.execute("INSERT INTO watchlist_seen (chain, address, contract, first_block, first_ts) "
                         "VALUES (?, ?, ?, 1, 1)", (chain, W1, C1))
    return env


def counts(tmp_path: Path, table: str) -> dict[str, int]:
    with sqlite3.connect(tmp_path / "m.db") as conn:
        return dict(conn.execute(f"SELECT chain, COUNT(*) FROM {table} GROUP BY chain").fetchall())


def test_clear_watchlist_empties_every_chain_and_their_touches(tmp_path, capsys):
    env = imported(tmp_path)

    assert run(env, "clear-watchlist", "--yes") == 0

    assert counts(tmp_path, "watchlist") == {}
    assert counts(tmp_path, "watchlist_touches") == {}
    # История первых касаний не трогается — так же, как при повторном импорте.
    assert counts(tmp_path, "watchlist_seen") == {"eth": 1, "robinhood": 1}
    out = capsys.readouterr().out
    assert "[eth]" in out and "[robinhood]" in out and "удалено 2" in out


def test_clear_watchlist_of_one_chain_keeps_the_others(tmp_path):
    env = imported(tmp_path)

    assert run(env, "clear-watchlist", "--chain", "eth", "--yes") == 0

    assert counts(tmp_path, "watchlist") == {"robinhood": 2}
    assert counts(tmp_path, "watchlist_touches") == {"robinhood": 1}


def test_clear_watchlist_asks_before_deleting(tmp_path, monkeypatch, capsys):
    env = imported(tmp_path)
    monkeypatch.setattr("builtins.input", lambda prompt="": "n")

    assert run(env, "clear-watchlist") == 1

    assert counts(tmp_path, "watchlist") == {"eth": 2, "robinhood": 2}
    assert "Отменено" in capsys.readouterr().out


def test_clear_watchlist_confirmed_interactively(tmp_path, monkeypatch):
    env = imported(tmp_path)
    monkeypatch.setattr("builtins.input", lambda prompt="": "да")

    assert run(env, "clear-watchlist") == 0

    assert counts(tmp_path, "watchlist") == {}


async def test_repo_clear_touches_only_its_chain(tmp_path):
    store = await Store.open(f"sqlite:///{(tmp_path / 'r.db').as_posix()}")
    try:
        from monitor.store import WatchlistEntry
        await store.watchlist.add([WatchlistEntry("eth", W1), WatchlistEntry("arc", W1)])
        await store.watchlist.touch("eth", C1, W1, ts=10, tx_hash="0xaa")
        await store.watchlist.touch("arc", C1, W1, ts=10, tx_hash="0xbb")

        assert await store.watchlist.clear("eth") == 1

        assert await store.watchlist.list("eth") == []
        assert [e.address for e in await store.watchlist.list("arc")] == [W1]
        assert await store.watchlist.clusters("eth", since=0) == []
        assert len(await store.watchlist.clusters("arc", since=0)) == 1
    finally:
        await store.close()

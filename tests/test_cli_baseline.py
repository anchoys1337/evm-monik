"""CLI: import-baseline и backfill-baseline --dry-run."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from monitor.cli import main

ROOT = Path(__file__).resolve().parent.parent
REAL_CONFIG = ROOT / "config.yaml"
C1 = "0x" + "11" * 20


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


def test_import_baseline_command_writes_buckets(tmp_path, capsys):
    import sqlite3

    env = write_env(tmp_path)
    csv_path = tmp_path / "b.csv"
    csv_path.write_text(f"bucket_start,contract,signal,value\n1756814700,{C1},contract_activity,12\n"
                        f"1756815000,{C1},mint_erc20,3\n", encoding="utf-8")

    code = main(["--env", str(env), "--config", str(REAL_CONFIG), "import-baseline", "--chain", "eth", "--file", str(csv_path)])

    assert code == 0
    out = capsys.readouterr().out
    assert "2" in out and "eth" in out
    with sqlite3.connect(tmp_path / "m.db") as conn:
        rows = conn.execute("SELECT signal, value, closed, source FROM buckets ORDER BY bucket_start").fetchall()
    assert rows == [("contract_activity", 12.0, 1, "import"), ("mint_erc20", 3.0, 1, "import")]


def test_import_baseline_unknown_chain_fails(tmp_path, capsys):
    env = write_env(tmp_path)
    csv_path = tmp_path / "b.csv"
    csv_path.write_text("bucket_start,contract,signal,value\n", encoding="utf-8")

    code = main(["--env", str(env), "--config", str(REAL_CONFIG), "import-baseline", "--chain", "base", "--file", str(csv_path)])

    assert code == 2
    assert "base" in capsys.readouterr().err


def test_import_baseline_bad_csv_fails_with_line(tmp_path, capsys):
    env = write_env(tmp_path)
    csv_path = tmp_path / "b.csv"
    csv_path.write_text(f"bucket_start,contract,signal,value\n1756814701,{C1},contract_activity,12\n", encoding="utf-8")

    code = main(["--env", str(env), "--config", str(REAL_CONFIG), "import-baseline", "--chain", "eth", "--file", str(csv_path)])

    assert code == 2
    assert "строка 2" in capsys.readouterr().err


def test_backfill_dry_run_prints_estimate_without_rpc(tmp_path, capsys):
    env = write_env(tmp_path)

    code = main(["--env", str(env), "--config", str(REAL_CONFIG), "backfill-baseline", "--chain", "eth",
                 "--from", "100", "--to", "2099", "--dry-run"])

    assert code == 0
    out = capsys.readouterr().out
    assert "2000" in out and "запрос" in out


def test_backfill_rejects_inverted_range(tmp_path, capsys):
    env = write_env(tmp_path)

    code = main(["--env", str(env), "--config", str(REAL_CONFIG), "backfill-baseline", "--chain", "eth",
                 "--from", "200", "--to", "100", "--dry-run"])

    assert code == 2


def test_import_watchlist_command_loads_wallets(tmp_path, capsys):
    import sqlite3

    env = write_env(tmp_path)
    csv_file = tmp_path / "watchlist.csv"
    csv_file.write_text(f"address,label,source\n{C1},кит,dune\n", encoding="utf-8")

    code = main(["--env", str(env), "--config", str(REAL_CONFIG), "import-watchlist", "--chain", "eth",
                 "--file", str(csv_file)])

    assert code == 0
    assert "всего в списке 1" in capsys.readouterr().out
    with sqlite3.connect(tmp_path / "m.db") as db:
        rows = db.execute("SELECT chain, address, label, source FROM watchlist").fetchall()
    assert rows == [("eth", C1, "кит", "dune")]


def test_import_watchlist_without_chain_loads_every_chain(tmp_path, capsys):
    """Кошелёк следят на всех сетях сразу: адрес один и тот же, а список в базе на каждую сеть свой."""
    import sqlite3

    env = write_env(tmp_path)
    csv_file = tmp_path / "watchlist.csv"
    csv_file.write_text(f"address,label,source\n{C1},кит,dune\n", encoding="utf-8")

    code = main(["--env", str(env), "--config", str(REAL_CONFIG), "import-watchlist", "--file", str(csv_file)])

    assert code == 0
    with sqlite3.connect(tmp_path / "m.db") as db:
        rows = db.execute("SELECT chain FROM watchlist ORDER BY chain").fetchall()
    assert rows == [("eth",), ("robinhood",)]


def test_import_watchlist_rejects_bad_file(tmp_path, capsys):
    env = write_env(tmp_path)
    csv_file = tmp_path / "bad.csv"
    csv_file.write_text("address\nне адрес\n", encoding="utf-8")

    code = main(["--env", str(env), "--config", str(REAL_CONFIG), "import-watchlist", "--chain", "eth",
                 "--file", str(csv_file)])

    assert code == 2
    assert "Ошибка импорта" in capsys.readouterr().err

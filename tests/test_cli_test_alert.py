"""`python -m monitor test-alert`: тестовый алерт во все активные каналы; код возврата отражает доставку."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from monitor.cli import main, run_test_alert
from monitor.settings import load_settings

ROOT = Path(__file__).resolve().parent.parent
REAL_CONFIG = ROOT / "config.yaml"


@pytest.fixture(autouse=True)
def clean_environ(monkeypatch):
    monkeypatch.setattr(os, "environ", {})


def write_env(tmp_path: Path, **values: str) -> Path:
    env_file = tmp_path / ".env"
    env_file.write_text("\n".join(f"{k}={v}" for k, v in values.items()) + "\n", encoding="utf-8")
    return env_file


def both_channels(tmp_path: Path, fake_http):
    env = write_env(
        tmp_path,
        CHAINS="eth",
        ETH_RPC_HTTP="https://rpc.example",
        TELEGRAM_BOT_TOKEN="123:abc",
        TELEGRAM_CHAT_ID="-100777",
        DISCORD_WEBHOOK_URL=fake_http.url("/api/webhooks/1/TOKEN"),
    )
    return load_settings(env, REAL_CONFIG)


async def test_test_alert_reaches_both_channels(fake_http, tmp_path, capsys):
    cfg = both_channels(tmp_path, fake_http)

    code = await run_test_alert(cfg, telegram_api_base=fake_http.url("").rstrip("/"))

    assert code == 0
    assert {r["path"] for r in fake_http.requests} == {"/bot123:abc/sendMessage", "/api/webhooks/1/TOKEN"}
    telegram = next(r for r in fake_http.requests if r["path"].startswith("/bot"))
    assert "[eth] test_alert" in telegram["json"]["text"]
    discord = next(r for r in fake_http.requests if r["path"].startswith("/api"))
    assert discord["json"]["content"].startswith("Проверка канала: ") and discord["json"]["content"].endswith("Ethereum")
    out = capsys.readouterr().out
    assert "telegram" in out and "discord" in out and "sent" in out


def with_mute_links(cfg, on: bool):
    import dataclasses

    web = cfg.root.web.model_copy(update={"mute_links": on})
    return dataclasses.replace(cfg, root=cfg.root.model_copy(update={"web": web}))


def discord_labels(fake_http) -> list[list[str]]:
    return [[b["label"] for row in r["json"].get("components", []) for b in row["components"]]
            for r in fake_http.requests if r["path"].startswith("/api")]


async def test_test_alert_returns_1_when_a_channel_fails(fake_http, tmp_path, capsys):
    cfg = with_mute_links(both_channels(tmp_path, fake_http), True)
    # Трижды: отказ сообщению со ссылкой «Заглушить», повтору без неё и повтору без кнопок.
    for _ in range(3):
        fake_http.queue(400, {"message": "Invalid Form Body"}, prefix="/api/webhooks")

    code = await run_test_alert(cfg, telegram_api_base=fake_http.url("").rstrip("/"))

    assert code == 1
    out = capsys.readouterr().out
    assert "failed" in out and "Invalid Form Body" in out
    assert "discord" not in [line.split()[0] for line in out.splitlines() if "Заглушить" in line]


async def test_test_alert_carries_the_mute_link_like_real_alerts(fake_http, tmp_path, capsys):
    cfg = with_mute_links(both_channels(tmp_path, fake_http), True)
    link = f"http://127.0.0.1:{cfg.root.web.port}/#/c/eth/{cfg.chains[0].cfg.weth}?alert="

    code = await run_test_alert(cfg, telegram_api_base=fake_http.url("").rstrip("/"))

    assert code == 0
    telegram = next(r for r in fake_http.requests if r["path"].startswith("/bot"))
    assert f'href="{link}' in telegram["json"]["text"] and "🔇 Заглушить" in telegram["json"]["text"]
    discord = next(r for r in fake_http.requests if r["path"].startswith("/api"))
    assert discord["json"]["components"][0]["components"][-1]["url"].startswith(link)
    out = capsys.readouterr().out
    assert sum("ссылка «Заглушить» принята" in line for line in out.splitlines()) == 2


async def test_test_alert_reports_a_rejected_mute_link(fake_http, tmp_path, capsys):
    cfg = with_mute_links(both_channels(tmp_path, fake_http), True)
    fake_http.queue(400, {"message": "Invalid Form Body"}, prefix="/api/webhooks")

    code = await run_test_alert(cfg, telegram_api_base=fake_http.url("").rstrip("/"))

    assert code == 0
    assert discord_labels(fake_http) == [["Контракт", "🔇 Заглушить"], ["Контракт"]]
    out = capsys.readouterr().out
    assert any(line.split()[0] == "discord" and "отвергнута" in line for line in out.splitlines())


async def test_real_config_sends_no_mute_links(fake_http, tmp_path, capsys):
    """Ссылка вела на 127.0.0.1 сервера и открывалась только через туннель."""
    cfg = both_channels(tmp_path, fake_http)

    assert await run_test_alert(cfg, telegram_api_base=fake_http.url("").rstrip("/")) == 0

    assert not any("Заглушить" in str(r["json"]) for r in fake_http.requests)
    assert discord_labels(fake_http) == [["Контракт"]]
    assert "Заглушить" not in capsys.readouterr().out


async def test_test_alert_with_only_discord(fake_http, tmp_path):
    env = write_env(
        tmp_path,
        CHAINS="robinhood",
        ROBINHOOD_RPC_HTTP="https://rh.example",
        DISCORD_WEBHOOK_URL=fake_http.url("/api/webhooks/1/TOKEN"),
    )
    cfg = load_settings(env, REAL_CONFIG)

    code = await run_test_alert(cfg)

    assert code == 0
    (req,) = fake_http.requests
    assert req["json"]["content"].startswith("Проверка канала: ") and req["json"]["content"].endswith("Robinhood")


def test_main_reports_config_error_with_exit_code_2(tmp_path, capsys):
    env = write_env(tmp_path, CHAINS="eth", ETH_RPC_HTTP="https://rpc.example")

    code = main(["--env", str(env), "--config", str(REAL_CONFIG), "test-alert"])

    assert code == 2
    assert "канал" in capsys.readouterr().err


def test_main_missing_env_file_still_reports_clearly(tmp_path, capsys):
    code = main(["--env", str(tmp_path / "nope.env"), "--config", str(REAL_CONFIG), "test-alert"])

    assert code == 2
    assert "CHAINS" in capsys.readouterr().err

"""Загрузка .env + config.yaml: какие сети включены, обязательные RPC, каналы алертов."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from monitor.settings import SettingsError, load_settings

ROOT = Path(__file__).resolve().parent.parent
REAL_CONFIG = ROOT / "config.yaml"

BASE_ENV = {
    "CHAINS": "eth",
    "ETH_RPC_HTTP": "https://rpc-a.example,https://rpc-b.example",
    "TELEGRAM_BOT_TOKEN": "123:abc",
    "TELEGRAM_CHAT_ID": "-100123",
}


@pytest.fixture(autouse=True)
def clean_environ(monkeypatch):
    # Реальное окружение пользователя не должно просачиваться в тесты.
    monkeypatch.setattr(os, "environ", {})


def write_env(tmp_path: Path, **overrides: str | None) -> Path:
    values = {**BASE_ENV, **overrides}
    lines = [f"{k}={v}" for k, v in values.items() if v is not None]
    env_file = tmp_path / ".env"
    env_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return env_file


def load(tmp_path: Path, yaml_path: Path = REAL_CONFIG, **overrides: str | None):
    return load_settings(env_file=write_env(tmp_path, **overrides), yaml_path=yaml_path)


def test_only_chains_listed_in_CHAINS_are_enabled(tmp_path):
    cfg = load(tmp_path, CHAINS="eth")

    assert [c.slug for c in cfg.chains] == ["eth"]


def test_chains_keep_order_from_env(tmp_path):
    cfg = load(
        tmp_path,
        CHAINS="robinhood, eth",
        ROBINHOOD_RPC_HTTP="https://rh.example",
    )

    assert [c.slug for c in cfg.chains] == ["robinhood", "eth"]


def test_chain_in_CHAINS_without_yaml_section_fails(tmp_path):
    with pytest.raises(SettingsError, match="base"):
        load(tmp_path, CHAINS="eth,base", BASE_RPC_HTTP="https://x")


def test_empty_CHAINS_fails(tmp_path):
    with pytest.raises(SettingsError, match="CHAINS"):
        load(tmp_path, CHAINS="")


def test_chain_without_rpc_http_fails(tmp_path):
    with pytest.raises(SettingsError, match="ETH_RPC_HTTP"):
        load(tmp_path, ETH_RPC_HTTP=None)


def test_chain_with_blank_rpc_http_fails(tmp_path):
    with pytest.raises(SettingsError, match="ETH_RPC_HTTP"):
        load(tmp_path, ETH_RPC_HTTP=" , ")


def test_rpc_http_pool_is_split_trimmed_and_ordered(tmp_path):
    cfg = load(tmp_path, ETH_RPC_HTTP=" https://rpc-a.example , https://rpc-b.example ,")

    assert cfg.chains[0].rpc_http == ["https://rpc-a.example", "https://rpc-b.example"]


def test_rpc_ws_is_optional_and_empty_by_default(tmp_path):
    cfg = load(tmp_path)

    assert cfg.chains[0].rpc_ws == []


def test_rpc_ws_is_parsed_when_given(tmp_path):
    cfg = load(tmp_path, ETH_RPC_WS="wss://ws-a.example")

    assert cfg.chains[0].rpc_ws == ["wss://ws-a.example"]


def test_ingest_defaults_from_yaml_when_env_missing(tmp_path):
    cfg = load(tmp_path, ETH_INGEST=None)

    assert cfg.chains[0].ingest == frozenset({"block", "logs"})


def test_ingest_from_env_overrides_yaml_default(tmp_path):
    cfg = load(tmp_path, ETH_INGEST="logs")

    assert cfg.chains[0].ingest == frozenset({"logs"})


def test_unknown_ingest_value_fails(tmp_path):
    with pytest.raises(SettingsError, match="ETH_INGEST"):
        load(tmp_path, ETH_INGEST="blocks")


def test_block_ingest_on_sub_second_chain_warns_with_daily_request_estimate(tmp_path):
    cfg = load(
        tmp_path,
        CHAINS="robinhood",
        ROBINHOOD_RPC_HTTP="https://rh.example",
        ROBINHOOD_INGEST="block",
    )

    assert cfg.chains[0].ingest == frozenset({"block"})
    assert any("robinhood" in w and "864000" in w for w in cfg.warnings)


def test_block_ingest_on_slow_chain_does_not_warn(tmp_path):
    cfg = load(tmp_path, ETH_INGEST="block")

    assert cfg.warnings == []


def test_chain_constants_come_from_yaml(tmp_path):
    chain = load(tmp_path).chains[0]

    assert chain.cfg.chain_id == 1
    assert chain.cfg.block_time_sec == 12
    assert chain.cfg.explorer.tx == "https://etherscan.io/tx/{}"
    assert chain.cfg.weth == "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"


def test_telegram_token_without_chat_id_fails(tmp_path):
    with pytest.raises(SettingsError, match="TELEGRAM_CHAT_ID"):
        load(tmp_path, TELEGRAM_CHAT_ID=None)


def test_telegram_chat_id_without_token_fails(tmp_path):
    with pytest.raises(SettingsError, match="TELEGRAM_BOT_TOKEN"):
        load(tmp_path, TELEGRAM_BOT_TOKEN=None)


def test_no_alert_channel_fails(tmp_path):
    with pytest.raises(SettingsError, match="канал"):
        load(tmp_path, TELEGRAM_BOT_TOKEN=None, TELEGRAM_CHAT_ID=None)


def test_discord_only_is_enough(tmp_path):
    cfg = load(
        tmp_path,
        TELEGRAM_BOT_TOKEN=None,
        TELEGRAM_CHAT_ID=None,
        DISCORD_WEBHOOK_URL="https://discord.com/api/webhooks/1/abc",
    )

    assert cfg.channels.telegram is None
    assert cfg.channels.discord is not None
    assert cfg.channels.discord.webhook_url == "https://discord.com/api/webhooks/1/abc"


def test_both_channels_active_when_both_configured(tmp_path):
    cfg = load(tmp_path, DISCORD_WEBHOOK_URL="https://discord.com/api/webhooks/1/abc")

    assert cfg.channels.telegram is not None
    assert cfg.channels.telegram.chat_id == "-100123"
    assert cfg.channels.discord is not None


def test_misc_env_defaults(tmp_path):
    cfg = load(tmp_path)

    assert cfg.log_level == "INFO"
    assert cfg.db_url == "sqlite:///./monitor.db"
    assert cfg.etherscan_api_key is None


def test_real_config_yaml_parses_with_all_chains(tmp_path):
    cfg = load(
        tmp_path,
        CHAINS="eth,robinhood",
        ROBINHOOD_RPC_HTTP="https://rh.example",
    )

    assert {c.slug for c in cfg.chains} == {"eth", "robinhood"}
    # Параметр, а не флаг enabled: включённость детекторов — выбор пользователя, тест его не фиксирует.
    assert (cfg.root.detectors["new_pool"].model_extra or {})["min_liquidity_eth"] == 5
    assert cfg.root.alerts.cooldown_sec == 1800


def test_missing_yaml_fails(tmp_path):
    with pytest.raises(SettingsError, match="config.yaml"):
        load(tmp_path, yaml_path=tmp_path / "config.yaml")


def test_malformed_factory_address_in_yaml_fails(tmp_path):
    bad_yaml = tmp_path / "bad.yaml"
    bad_yaml.write_text(
        REAL_CONFIG.read_text(encoding="utf-8").replace(
            "0x5C69bEe701ef814a2B6a3EDD4B1652CB9cc5aA6f", "0xNOTANADDRESS"
        ),
        encoding="utf-8",
    )

    with pytest.raises(SettingsError, match="uniswap_v2|address"):
        load(tmp_path, yaml_path=bad_yaml)

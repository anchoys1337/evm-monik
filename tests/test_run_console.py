"""Страница в процессе монитора: конфиг, флаг --no-web, решения из базы при старте, сброс журнала, TTL, порт."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import socket

import aiohttp
import pytest
from pydantic import ValidationError

from monitor.config_schema import RootConfig, WebConfig
from monitor.drops import DropLog
from monitor.mutes import Blocklist, MuteService
from monitor.rpc.stats import RpcStats
from monitor.runner import Runner, open_console_state, run_command
from monitor.store import Store
from monitor.store.live_cards import LiveCard, LiveCardsRepo
from tests.test_ingest import FakeChain
from tests.test_runner import ROOT, cfg  # noqa: F401 — фикстура конфига

C1 = "0x" + "11" * 20


class ClosableChain(FakeChain):
    closed = False

    async def close(self) -> None:
        self.closed = True


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def with_web(config, tmp_path, *, port: int, enabled: bool = True):
    web = config.root.web.model_copy(update={"port": port, "open_browser": False, "enabled": enabled})
    return dataclasses.replace(config, root=config.root.model_copy(update={"web": web}),
                               db_url=f"sqlite:///{(tmp_path / 'monitor.db').as_posix()}")


def test_web_config_defaults_and_bounds():
    web = RootConfig.model_validate({"chains": {}}).web
    assert (web.enabled, web.port, web.open_browser, web.mute_links, web.log_lines, web.drops_retention_days) == (
        True, 8766, True, True, 1000, 7)
    for bad in ({"port": 80}, {"port": 70000}, {"log_lines": 10}, {"drops_retention_days": 0}, {"host": "0.0.0.0"}):
        with pytest.raises(ValidationError):
            WebConfig.model_validate(bad)


def test_config_yaml_keeps_the_page_on_its_own_port(cfg):
    assert cfg.root.web.enabled and cfg.root.web.port == 8766


def test_cli_passes_no_web(monkeypatch, tmp_path):
    from monitor import cli

    seen = {}

    async def fake_run_command(config, *, web=True, stop=None):
        seen["web"] = web
        return 0

    monkeypatch.setattr("monitor.runner.run_command", fake_run_command)
    monkeypatch.setenv("CHAINS", "eth")
    monkeypatch.setenv("ETH_RPC_HTTP", "https://rpc.example")
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://discord.example/webhook")
    args = ["--env", str(tmp_path / "missing.env"), "--config", str(ROOT / "config.yaml"), "run"]

    assert cli.main([*args, "--no-web"]) == 0 and seen["web"] is False
    assert cli.main(args) == 0 and seen["web"] is True


async def test_saved_page_decisions_apply_at_start_even_without_the_page(cfg, tmp_path):
    config = with_web(cfg, tmp_path, port=free_port())
    store = await Store.open(config.db_url)
    try:
        service = MuteService(store.mutes, {"eth": Blocklist("eth")})
        await service.mute(chain="eth", contract=C1, duration_sec=None, signals=["mint_erc721"])
        await store.signal_settings.set("mint_erc721", 3600, 0)
        await store.signal_settings.set("retired_signal", 60, 0)          # сигнал, которого больше нет

        state = await open_console_state(config, store)
    finally:
        await store.close()

    assert state.blocklists["eth"].verdict(C1, "mint_erc721").reason == "mute"
    assert state.policy.interval_of("mint_erc721") == (3600, "page")
    assert "retired_signal" not in state.policy.page
    assert state.policy.interval_of("watchlist_cluster") == (0, "config")
    assert isinstance(state.drops, DropLog)


async def test_runner_flushes_the_drop_journal_and_cleans_console_tables(cfg, tmp_path):
    store = await Store.open("sqlite:///:memory:")
    journal = DropLog(store.drops)
    runner = Runner(cfg, store, {"eth": FakeChain(head=1000, head_ts=5000)}, pipeline=None, stats=RpcStats(),
                    drop_log=journal, drops_flush_sec=0.01)
    stop = asyncio.Event()
    journal.add("eth", C1, "mint_erc721", "cooldown", "прошлое 1 мин назад")
    task = asyncio.create_task(runner.run(stop))
    try:
        for _ in range(300):
            row = await store.db.fetchone("SELECT COUNT(*) AS n FROM alert_drops")
            if row["n"]:
                break
            await asyncio.sleep(0.01)
        assert row["n"] == 1
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=5)

    removed = await runner.cleanup_console(now=10**10)
    await store.close()
    assert removed == {"drops": 1}


async def test_runner_forgets_cards_that_can_no_longer_be_updated(cfg):
    store = await Store.open("sqlite:///:memory:")
    try:
        runner = Runner(cfg, store, {}, pipeline=None, stats=RpcStats())
        for subject, seen_at in (("old", 0), ("fresh", 10**6)):
            await store.live_cards.save(("discord", "eth", "mint_erc721", subject), LiveCard("1", 0, seen_at, seen_at))

        removed = await runner.cleanup_live_cards(now=10**6 + cfg.root.alerts.live_cards.revive_after_sec)

        left = await store.db.fetchall("SELECT subject FROM live_cards")
        assert removed == 1 and [r["subject"] for r in left] == ["fresh"]
    finally:
        await store.close()


async def test_run_command_gives_the_card_store_to_the_pipeline(cfg, tmp_path, monkeypatch):
    """Без этой передачи всё работало бы, но каждый повтор снова приходил бы отдельным сообщением."""
    import monitor.runner as runner_module

    fake_rpc(monkeypatch)
    real, seen = runner_module.build_pipeline, []

    def spy(*args, **kwargs):
        seen.append(kwargs.get("live_cards"))
        return real(*args, **kwargs)

    monkeypatch.setattr("monitor.runner.build_pipeline", spy)
    stop = asyncio.Event()
    task = asyncio.create_task(run_command(with_web(cfg, tmp_path, port=free_port()), web=False, stop=stop))
    for _ in range(200):
        if seen:
            break
        await asyncio.sleep(0.02)
    stop.set()

    assert await asyncio.wait_for(task, timeout=10) == 0
    assert isinstance(seen[0], LiveCardsRepo)


async def wait_for_page(port: int) -> dict:
    async with aiohttp.ClientSession() as session:
        for _ in range(500):
            try:
                async with session.get(f"http://127.0.0.1:{port}/api/state") as response:
                    if response.status == 200:
                        return await response.json()
            except aiohttp.ClientError:
                pass
            await asyncio.sleep(0.02)
    raise AssertionError("страница не поднялась")


def fake_rpc(monkeypatch) -> ClosableChain:
    chain = ClosableChain(head=1000, head_ts=5000)

    async def no_verify(*args, **kwargs):
        return None

    monkeypatch.setattr("monitor.runner.build_pools", lambda config, stats: {"eth": chain})
    monkeypatch.setattr("monitor.runner.verify_chain_ids", no_verify)
    return chain


async def test_run_command_serves_the_page_and_stops_cleanly(cfg, tmp_path, monkeypatch):
    chain = fake_rpc(monkeypatch)
    port = free_port()
    config = with_web(cfg, tmp_path, port=port)
    stop = asyncio.Event()
    handlers_before = list(logging.getLogger().handlers)

    task = asyncio.create_task(run_command(config, stop=stop))
    state = await wait_for_page(port)
    async with aiohttp.ClientSession() as session:
        async with session.post(f"http://127.0.0.1:{port}/api/mutes",
                                json={"chain": "eth", "contract": C1, "duration_sec": 3600}) as response:
            assert response.status == 201
    stop.set()
    assert await asyncio.wait_for(task, timeout=10) == 0

    assert [c["slug"] for c in state["chains"]] == ["eth"] and state["port"] == port
    assert chain.closed
    assert logging.getLogger().handlers == handlers_before            # буфер лога страницы снят
    store = await Store.open(config.db_url)
    try:
        assert [m.contract for m in await store.mutes.active(0)] == [C1]
    finally:
        await store.close()


async def test_busy_port_stops_the_start_before_sinks_and_ingest(cfg, tmp_path, monkeypatch, caplog):
    chain = fake_rpc(monkeypatch)
    built = []
    monkeypatch.setattr("monitor.runner.build_pipeline", lambda *args, **kwargs: built.append(kwargs))
    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        config = with_web(cfg, tmp_path, port=busy.getsockname()[1])

        with caplog.at_level(logging.ERROR, logger="monitor.runner"):
            assert await asyncio.wait_for(run_command(config, stop=asyncio.Event()), timeout=10) == 2

    assert built == [] and chain.get_logs_calls == [] and chain.closed
    assert any("занят" in r.getMessage() for r in caplog.records)


async def test_no_web_runs_without_binding_the_port(cfg, tmp_path, monkeypatch):
    fake_rpc(monkeypatch)
    port = free_port()
    config = with_web(cfg, tmp_path, port=port)
    stop = asyncio.Event()

    task = asyncio.create_task(run_command(config, web=False, stop=stop))
    await asyncio.sleep(0.3)
    with pytest.raises(OSError):
        await asyncio.open_connection("127.0.0.1", port)
    stop.set()

    assert await asyncio.wait_for(task, timeout=10) == 0

"""Фасад страницы: лента с курсорами и фильтрами, шумные, глушение и правила файла, повторы, отброшенные, карточка,
лог и состояние. База — файл: страница читает через отдельное соединение только на чтение, как в работе."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from monitor.alerts.pipeline import AlertPipeline, SinkWorker
from monitor.alerts.repeats import RepeatPolicy
from monitor.config_schema import IgnoreRule
from monitor.drops import DropLog
from monitor.models import Alert
from monitor.mutes import Blocklist, MuteService
from monitor.rpc.stats import RpcStats
from monitor.store import Store
from monitor.store.db import Database
from monitor.web.console import Console, ConsoleError
from monitor.web.logbuffer import LogBuffer
from monitor.web.queries import parse_cursor
from tests.test_alert_pipeline import RecordingSink
from tests.test_runner import cfg  # noqa: F401 — фикстура конфига

NOW = 1_800_000_000
WETH = "0x" + "c0" * 20
# С hex-буквами: фильтр по адресу в верхнем регистре иначе ничего не проверял бы.
C1 = "0x" + "a1" * 20
C2 = "0x" + "b2" * 20
TX = "0x" + "ab" * 32


class Clock:
    def __init__(self, now: float = NOW):
        self.now = now

    def __call__(self) -> float:
        return self.now


def with_rules(config):
    chain = config.chains[0]
    rules = [IgnoreRule.model_validate({"address": WETH, "label": "WETH", "note": "обёртка",
                                        "signals": ["contract_activity", "mint_erc20"]})]
    config.chains[0] = type(chain)(slug=chain.slug, cfg=chain.cfg.model_copy(update={"ignore": rules}),
                                   rpc_http=chain.rpc_http, rpc_ws=chain.rpc_ws, ingest=chain.ingest)
    return config


@pytest.fixture
async def env(tmp_path, cfg):
    config = with_rules(cfg)
    url = f"sqlite:///{(tmp_path / 'monitor.db').as_posix()}"
    store = await Store.open(url)
    reader = await Database.open_readonly(url)
    clock = Clock()
    blocklists = {c.slug: Blocklist(c.slug, c.cfg.ignore, clock=clock) for c in config.chains}
    mutes = MuteService(store.mutes, blocklists, clock=clock)
    drops = DropLog(store.drops, clock=clock)
    logs = LogBuffer(secrets=["https://d"])
    console = Console(cfg=config, reader=reader, mutes=mutes,
                      policy=RepeatPolicy(cooldown_sec=1800, repeat_cooldown_sec=300,
                                          config_overrides={"watchlist_cluster": 0}),
                      settings=store.signal_settings, drops=drops, logs=logs, stats=RpcStats(clock=clock), port=8766,
                      clock=clock)
    try:
        yield SimpleNamespace(store=store, console=console, clock=clock, drops=drops, logs=logs,
                              blocklist=blocklists["eth"])
    finally:
        await reader.close()
        await store.close()


async def record(store: Store, *, id: str, created: int, contract: str = C1, signal: str = "mint_erc721",
                 label: str | None = "Pudgy", headline: str | None = None, **extra) -> Alert:
    alert = Alert(chain="eth", signal=signal, contract=contract, bucket_start=created, metric="unique_minters",
                  value=40, id=id, created_at=created, contract_label=label, headline=headline, **extra)
    await store.alerts.record(alert)
    return alert


async def raises(status: int, coro):
    with pytest.raises(ConsoleError) as info:
        await coro
    assert info.value.status == status, info.value.message
    return info.value.message


# --- лента --------------------------------------------------------------------------------------------------------

async def test_feed_pages_newest_first_with_a_cursor(env):
    for i, created in enumerate((NOW - 300, NOW - 200, NOW - 100)):
        await record(env.store, id=f"{i}" * 32, created=created)

    first = await env.console.alerts(limit="2")
    rest = await env.console.alerts(limit="2", before=first["cursor"])

    assert [a["created_at"] for a in first["alerts"]] == [NOW - 100, NOW - 200] and first["more"] is True
    assert [a["created_at"] for a in rest["alerts"]] == [NOW - 300] and rest["more"] is False


async def test_same_second_alerts_are_not_lost_between_pages(env):
    for alert_id in ("a" * 32, "b" * 32, "c" * 32):
        await record(env.store, id=alert_id, created=NOW)

    first = await env.console.alerts(limit="2")
    rest = await env.console.alerts(limit="2", before=first["cursor"])

    assert [a["id"] for a in first["alerts"] + rest["alerts"]] == ["c" * 32, "b" * 32, "a" * 32]


async def test_since_returns_new_rows_with_an_overlap_for_late_records(env):
    await record(env.store, id="1" * 32, created=NOW - 1000)
    await record(env.store, id="2" * 32, created=NOW - 500)
    await record(env.store, id="3" * 32, created=NOW - 100)

    got = await env.console.alerts(since=str(NOW - 100))

    assert [a["id"] for a in got["alerts"]] == ["3" * 32, "2" * 32]


async def test_filters_and_search(env):
    await record(env.store, id="1" * 32, created=NOW - 3, contract=C1, label="Pudgy Penguins")
    await record(env.store, id="2" * 32, created=NOW - 2, contract=C2, label="Azuki", signal="contract_activity")
    await record(env.store, id="3" * 32, created=NOW - 1, contract=C2, label=None, headline="платный минт")

    async def ids(**query):
        return [a["id"][0] for a in (await env.console.alerts(**query))["alerts"]]

    assert await ids(contract=C2.upper().replace("0X", "0x")) == ["3", "2"]
    assert await ids(signal="contract_activity") == ["2"]
    assert await ids(chain="eth") == ["3", "2", "1"]
    assert await ids(q="Penguins") == ["1"]
    assert await ids(q="платный") == ["3"]
    assert await ids(q=C2[:10]) == ["3", "2"]
    assert await ids(q="100%_") == []


async def test_row_shape_title_links_tx_and_delivery(env):
    alert = await record(env.store, id="1" * 32, created=NOW, headline="платный минт", repeat=2,
                         details={"Минт": "0.01 ETH"}, flags={"verified": "yes"},
                         links={"OpenSea": "https://opensea.io/collection/x", "bad": "javascript:alert(1)"},
                         tx_hashes=[TX, "0xnot-a-hash"])
    await env.store.alerts.set_delivery(alert.id, {"discord": {"status": "sent", "attempts": 1, "at": NOW}})

    (row,) = (await env.console.alerts())["alerts"]

    assert row["title"] == "[eth] mint_erc721 · платный минт · повтор ×2"
    assert row["label"] == "Pudgy" and row["metric"] == "unique_minters = 40" and row["repeat"] == 2
    assert row["details"] == {"Минт": "0.01 ETH"} and row["flags"] == {"verified": "yes"}
    assert row["links"] == {"OpenSea": "https://opensea.io/collection/x"}
    assert row["tx_hashes"] == [TX]
    assert row["delivery"] == {"discord": {"status": "sent", "attempts": 1, "at": NOW}}


async def test_old_rows_without_title_fall_back_to_chain_and_signal(env):
    payload = json.dumps({"metric": "m", "details": {}})
    async with env.store.transaction():
        await env.store.db.execute(
            "INSERT INTO alerts (id, chain, contract, signal, bucket_start, value, payload, created_at) "
            "VALUES (?, 'eth', ?, 'contract_activity', 0, 1, ?, ?)", ("9" * 32, C1, payload, NOW))

    (row,) = (await env.console.alerts())["alerts"]

    assert row["title"] == "[eth] contract_activity" and row["delivery"] == {}


@pytest.mark.parametrize("query", [{"limit": "0"}, {"limit": "201"}, {"limit": "x"}, {"chain": "bsc"},
                                   {"contract": "0x12"}, {"before": "123"}, {"before": f"1:{'Z' * 32}"},
                                   {"since": "-5"}, {"signal": "nope"}, {"q": "x" * 101}])
async def test_bad_feed_query_is_400(env, query):
    await raises(400, env.console.alerts(**query))


def test_parse_cursor():
    assert parse_cursor(f"{NOW}:{'a' * 32}") == (NOW, "a" * 32)
    assert parse_cursor("garbage") is None


# --- шумные --------------------------------------------------------------------------------------------------------

async def test_noisy_counts_messages_repeats_and_signals(env):
    for i in range(3):
        await record(env.store, id=f"a{i}".ljust(32, "0"), created=NOW - 100 * i, contract=C1)
    await record(env.store, id="b".ljust(32, "0"), created=NOW - 50, contract=C1, signal="contract_activity")
    await record(env.store, id="c".ljust(32, "0"), created=NOW - 10, contract=C2, label="Azuki")
    await record(env.store, id="d".ljust(32, "0"), created=NOW - 90000, contract=C2)          # старше суток

    got = (await env.console.noisy(hours="24"))["contracts"]

    assert [(c["contract"], c["messages"], c["repeats"]) for c in got] == [(C1, 4, 2), (C2, 1, 0)]
    assert got[0]["signals"] == {"mint_erc721": 3, "contract_activity": 1}
    assert got[0]["label"] == "Pudgy" and got[1]["label"] == "Azuki"
    assert got[0]["mute"] is None and got[0]["rule"] is None


async def test_noisy_shows_mute_status(env):
    await record(env.store, id="a" * 32, created=NOW - 10, contract=C1)
    await env.console.mute({"chain": "eth", "contract": C1, "duration_sec": 3600})

    (row,) = (await env.console.noisy())["contracts"]

    assert row["mute"]["until_ts"] == NOW + 3600


# --- глушение -------------------------------------------------------------------------------------------------------

async def test_mute_update_unmute_and_restore_flow(env):
    await record(env.store, id="a" * 32, created=NOW - 10, contract=C1)

    muted = (await env.console.mute({"chain": "eth", "contract": C1, "duration_sec": 3600, "note": "минт",
                                     "alert_id": "a" * 32}))["mute"]
    assert muted["label"] == "Pudgy" and "watchlist_cluster" not in muted["signals"]

    changed = (await env.console.update_mute(muted["id"], {"duration_sec": None}))["mute"]
    assert changed["until_ts"] is None and changed["note"] == "минт"

    env.clock.now += 60
    removed = (await env.console.unmute(muted["id"]))["mute"]
    assert removed["removed_at"] == NOW + 60

    view = await env.console.mutes_view()
    assert view["active"] == [] and [m["id"] for m in view["history"]] == [muted["id"]]
    restored = (await env.console.mute({"chain": "eth", "contract": C1, "duration_sec": 86400,
                                        "signals": view["history"][0]["signals"],
                                        "note": view["history"][0]["note"]}))["mute"]
    assert restored["signals"] == muted["signals"] and restored["note"] == "минт"


@pytest.mark.parametrize("body, status", [
    ({"chain": "eth", "contract": C1}, 400),                                   # без срока
    ({"chain": "eth", "contract": C1, "duration_sec": 3600, "extra": 1}, 400),
    ({"chain": "eth", "contract": C1, "duration_sec": 3600, "signals": ["flash_loan"]}, 400),
    ([1, 2], 400),
])
async def test_bad_mute_body(env, body, status):
    await raises(status, env.console.mute(body))


async def test_update_and_unmute_errors(env):
    await raises(404, env.console.unmute("f" * 32))
    await raises(404, env.console.update_mute("../x", {"duration_sec": 3600}))
    muted = (await env.console.mute({"chain": "eth", "contract": C1, "duration_sec": 3600}))["mute"]
    await raises(400, env.console.update_mute(muted["id"], {}))
    await raises(400, env.console.update_mute(muted["id"], {"until": 5}))


async def test_rules_from_the_file_with_24h_drops_and_toggle(env):
    for _ in range(5):
        env.drops.add("eth", WETH, "contract_activity", "ignore", "WETH", now=NOW - 3600)
    env.drops.add("eth", C1, "mint_erc721", "cooldown", now=NOW - 2 * 86400)
    await env.drops.flush()

    (rule,) = (await env.console.mutes_view())["rules"]
    assert rule == {"chain": "eth", "contract": WETH, "label": "WETH", "note": "обёртка",
                    "signals": ["contract_activity", "mint_erc20"], "disabled": False, "drops_24h": 5}
    assert (await env.console.mutes_view())["drops_24h_complete"] is True

    await env.console.disable_rule("eth", WETH, {"note": "проверить"})
    assert (await env.console.mutes_view())["rules"][0]["disabled"] is True
    assert env.blocklist.verdict(WETH, "contract_activity") is None

    await env.console.enable_rule("eth", WETH)
    assert env.blocklist.verdict(WETH, "contract_activity").reason == "ignore"
    await raises(404, env.console.disable_rule("eth", C1, {}))
    await raises(400, env.console.disable_rule("eth", WETH, {"bad": 1}))


async def test_drops_journal_younger_than_a_day_is_marked_incomplete(env):
    env.drops.add("eth", WETH, "contract_activity", "ignore", "WETH", now=NOW - 600)
    await env.drops.flush()

    assert (await env.console.mutes_view())["drops_24h_complete"] is False


async def test_stale_override_is_listed_and_removable(env):
    await env.store.mutes.disable_rule("eth", C2, "старое", NOW)

    view = await env.console.mutes_view()
    assert [(o["contract"], o["note"]) for o in view["stale_overrides"]] == [(C2, "старое")]

    await env.console.enable_rule("eth", C2)
    assert (await env.console.mutes_view())["stale_overrides"] == []


# --- повторы -------------------------------------------------------------------------------------------------------

async def test_repeats_show_counts_interval_and_source(env):
    for i in range(4):
        await record(env.store, id=f"{i}" * 32, created=NOW - 60 * i, contract=C1)
    await record(env.store, id="9" * 32, created=NOW - 30, contract=C2)

    rows = {r["signal"]: r for r in (await env.console.repeats())["signals"]}

    assert (rows["mint_erc721"]["messages_24h"], rows["mint_erc721"]["repeats_24h"]) == (5, 3)
    assert (rows["mint_erc721"]["interval_sec"], rows["mint_erc721"]["source"]) == (300, "default")
    assert (rows["watchlist_cluster"]["interval_sec"], rows["watchlist_cluster"]["source"]) == (0, "config")
    assert list(rows)[0] == "mint_erc721"


async def test_estimate_set_and_clear_repeat(env):
    for minute in (0, 5, 10, 15, 20, 60):
        await record(env.store, id=f"{minute:02d}".ljust(32, "0"), created=NOW - 3600 + minute * 60, contract=C1)

    est = await env.console.estimate("mint_erc721", "1800")
    assert (est["sent_24h"], est["estimate"], est["current_sec"]) == (6, 2, 300)
    fewer = await env.console.estimate("mint_erc721", "60")
    assert fewer["estimate"] is None and "больше" in fewer["note"]

    row = await env.console.set_repeat("mint_erc721", {"interval_sec": 3600})
    assert (row["interval_sec"], row["source"]) == (3600, "page")
    assert await env.store.signal_settings.all() == {"mint_erc721": 3600}
    assert env.console.policy.cooldown_for("mint_erc721", True) == 3600

    cleared = await env.console.clear_repeat("mint_erc721")
    assert (cleared["interval_sec"], cleared["source"]) == (300, "default")
    assert await env.store.signal_settings.all() == {}


@pytest.mark.parametrize("signal, body", [("mint_erc721", {"interval_sec": -1}), ("mint_erc721", {}),
                                          ("mint_erc721", {"interval_sec": 604801}), ("nope", {"interval_sec": 60})])
async def test_bad_repeat_input(env, signal, body):
    await raises(400, env.console.set_repeat(signal, body))


# --- отброшенные, карточка, лог, состояние ---------------------------------------------------------------------------

async def test_drops_view_groups_with_latest_detail_and_totals(env):
    env.drops.add("eth", C1, "mint_erc721", "cooldown", "прошлое 1 мин назад", now=NOW - 7200)
    env.drops.add("eth", C1, "mint_erc721", "cooldown", "прошлое 2 мин назад", now=NOW - 60)
    env.drops.add("eth", WETH, "contract_activity", "ignore", "WETH", now=NOW - 60)
    env.drops.add("eth", C2, "mint_erc721", "mute", "навсегда", now=NOW - 30 * 3600)
    await env.drops.flush()

    got = await env.console.drops_view(hours="24")

    assert [(g["contract"], g["reason"], g["count"], g["detail"]) for g in got["groups"]] == [
        (C1, "cooldown", 2, "прошлое 2 мин назад"), (WETH, "ignore", 1, "WETH")]
    assert got["totals"] == {"cooldown": 2, "ignore": 1}
    assert got["groups"][1]["label"] == "WETH"
    assert [g["reason"] for g in (await env.console.drops_view(hours="48", reason="mute"))["groups"]] == ["mute"]
    await raises(400, env.console.drops_view(hours="169"))
    await raises(400, env.console.drops_view(reason="nope"))


async def test_contract_card(env):
    await record(env.store, id="a" * 32, created=NOW - 10, contract=C1,
                 links={"OpenSea": "https://opensea.io/collection/x"})
    await env.console.mute({"chain": "eth", "contract": C1, "duration_sec": 3600})
    env.drops.add("eth", C1, "mint_erc721", "mute", "до …", now=NOW - 5)
    await env.drops.flush()

    card = await env.console.contract("eth", C1)

    assert card["label"] == "Pudgy" and card["explorer_url"] == f"https://e/address/{C1}"
    assert card["links"] == {"OpenSea": "https://opensea.io/collection/x"}
    assert card["mute"]["until_ts"] == NOW + 3600 and card["rule"] is None
    assert [a["id"] for a in card["alerts"]] == ["a" * 32]
    assert [(d["signal"], d["reason"]) for d in card["drops"]] == [("mint_erc721", "mute")]

    weth = await env.console.contract("eth", WETH)
    assert weth["label"] == "WETH" and weth["rule"]["signals"] == ["contract_activity", "mint_erc20"]
    await raises(400, env.console.contract("eth", "network"))
    await raises(400, env.console.contract("bsc", C1))


async def test_logs_view(env):
    import logging

    env.logs.handle(logging.LogRecord("monitor.x", logging.WARNING, __file__, 1, "post https://d", (), None))
    env.logs.handle(logging.LogRecord("monitor.x", logging.INFO, __file__, 1, "ok", (), None))

    got = env.console.logs_view(after="0", level="WARNING")

    assert [line["text"] for line in got["lines"]] == ["post ***"] and got["last_seq"] == 2
    with pytest.raises(ConsoleError):
        env.console.logs_view(limit="1001")


async def test_state(env):
    await env.store.chain_state.set("eth", last_processed_block=100, last_processed_ts=NOW - 30, head_block=110,
                                    head_ts=NOW - 10, now=NOW - 5)
    await record(env.store, id="a" * 32, created=NOW - 100)
    await env.console.mute({"chain": "eth", "contract": C1, "duration_sec": 3600})
    await env.console.disable_rule("eth", WETH, {})
    env.drops.add("eth", C1, "mint_erc721", "cooldown", now=NOW - 60)
    env.console.stats.record("eth", "rpc.example", "eth_getLogs", ok=False)
    pipeline = AlertPipeline([SinkWorker(RecordingSink("discord"))], cooldown_sec=1800)
    env.console.pipeline = pipeline

    state = await env.console.state()

    (chain,) = state["chains"]
    assert (chain["lag_blocks"], chain["lag_sec"], chain["updated_ago_sec"], chain["status"]) == (10, 20, 5, "ok")
    assert chain["rpc"]["window_errors"] == {"rpc.example": 1}
    assert state["sinks"] == [{"name": "discord", "queue": 0, "sent": 0, "failed": 0, "last_status": None,
                               "last_at": None, "last_error": None}]
    assert state["mutes"] == {"active": 1, "disabled_rules": 1}
    assert state["drops"]["last_hour"] == {"cooldown": 1} and state["drops"]["lost"] == 0
    assert state["alerts_last_hour"] == 1


async def test_state_marks_a_stalled_chain(env):
    await env.store.chain_state.set("eth", last_processed_block=100, last_processed_ts=NOW - 900, head_block=100,
                                    head_ts=NOW - 900, now=NOW - 900)

    (chain,) = (await env.console.state())["chains"]

    assert chain["status"] == "bad"


async def test_meta(env):
    meta = env.console.meta()

    assert meta["chains"] == [{"slug": "eth", "name": "Test",
                               "explorer": {"tx": "https://e/tx/{}", "address": "https://e/address/{}"}}]
    assert meta["durations"] == [3600, 86400, 604800, None]
    assert "watchlist_cluster" in meta["signals"]["mutable"] and "watchlist_cluster" not in meta["signals"]["default"]
    assert "flash_loan" in meta["signals"]["never"]

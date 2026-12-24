"""Глушение со страницы: причина ignore/mute, срок, объединение со списком файла, ввод, порядок «база, затем память»."""

from __future__ import annotations

import sqlite3

import pytest

from monitor.config_schema import IgnoreRule
from monitor.mutes import (DEFAULT_MUTE_SIGNALS, KEEP, MUTABLE_SIGNALS, NEVER_MUTED, Blocklist, MuteError,
                           MuteNotFound, MuteService, term_text)
from monitor.store import Store
from monitor.store.mutes import Mute

# С hex-буквами: иначе upper() ничего не меняет и проверка регистра адреса пустая.
C1 = "0x" + "ab" * 20
C2 = "0x" + "cd" * 20
NOW = 1_800_000_000


class Clock:
    def __init__(self, now: float = NOW):
        self.now = now

    def __call__(self) -> float:
        return self.now


def rule(address: str = C1, signals=("contract_activity",), label: str = "Uniswap V3 Positions", note: str = ""):
    return IgnoreRule.model_validate({"address": address, "signals": list(signals), "label": label, "note": note})


def active_mute(contract: str = C1, signals=("mint_erc721",), until: int | None = NOW + 3600, note: str | None = None):
    return Mute(id="a" * 32, chain="eth", contract=contract, signals=tuple(signals), until_ts=until, note=note,
                alert_id=None, created_at=NOW, updated_at=NOW)


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def service(store: Store, clock: Clock, rules=()) -> tuple[MuteService, Blocklist]:
    blocklist = Blocklist("eth", rules, clock=clock)
    return MuteService(store.mutes, {"eth": blocklist}, clock=clock), blocklist


# --- сигналы ----------------------------------------------------------------------------------------------------

def test_signal_groups_match_the_spec():
    assert "watchlist_cluster" in MUTABLE_SIGNALS and "watchlist_cluster" not in DEFAULT_MUTE_SIGNALS
    assert set(DEFAULT_MUTE_SIGNALS) == {"contract_activity", "mint_erc20", "mint_erc721", "approval_spike",
                                         "identical_deposits", "new_pool", "fresh_wallet_cluster",
                                         "watchlist_first_touch", "dormant_wallet"}
    # gas_spike и inscriptions — без адреса контракта (сеть целиком, «протокол:тикер»): глушить на странице нечего.
    assert NEVER_MUTED == {"admin_upgraded", "admin_ownership", "admin_paused", "flash_loan", "liquidations",
                           "liquidity_removal", "gas_spike", "inscriptions"}


def test_term_text():
    assert term_text(None) == "навсегда"
    assert term_text(NOW).startswith("до ")


# --- Blocklist --------------------------------------------------------------------------------------------------

def test_config_rule_gives_ignore_with_its_label():
    blocklist = Blocklist("eth", [rule()], clock=Clock())

    verdict = blocklist.verdict(C1.upper().replace("0X", "0x"), "contract_activity")

    assert verdict is not None and verdict.reason == "ignore" and verdict.detail == "Uniswap V3 Positions"
    assert blocklist.verdict(C1, "admin_upgraded") is None


def test_rule_without_label_is_explained_by_its_note():
    blocklist = Blocklist("eth", [rule(label="", note="минт LP-токена")], clock=Clock())

    assert blocklist.verdict(C1, "contract_activity").detail == "минт LP-токена"


def test_active_mute_gives_mute_only_for_its_signals():
    clock = Clock()
    blocklist = Blocklist("eth", clock=clock)
    blocklist.put(active_mute(signals=("mint_erc721",), note="горячий минт"))

    verdict = blocklist.verdict(C1, "mint_erc721")

    assert verdict.reason == "mute" and verdict.detail == term_text(NOW + 3600) + " · горячий минт"
    assert blocklist.verdict(C1, "contract_activity") is None
    assert blocklist.verdict(C2, "mint_erc721") is None


def test_expired_mute_lets_alerts_through_without_a_timer():
    clock = Clock()
    blocklist = Blocklist("eth", clock=clock)
    blocklist.put(active_mute(until=NOW + 60))

    assert blocklist.verdict(C1, "mint_erc721") is not None
    clock.now = NOW + 60
    assert blocklist.verdict(C1, "mint_erc721") is None


def test_forever_mute_detail():
    blocklist = Blocklist("eth", clock=Clock())
    blocklist.put(active_mute(until=None))

    assert blocklist.verdict(C1, "mint_erc721").detail == "навсегда"


def test_rule_and_mute_block_the_union_of_signals():
    blocklist = Blocklist("eth", [rule(signals=("contract_activity",))], clock=Clock())
    blocklist.put(active_mute(signals=("mint_erc721",)))

    assert blocklist.verdict(C1, "contract_activity").reason == "ignore"
    assert blocklist.verdict(C1, "mint_erc721").reason == "mute"
    assert blocklist.verdict(C1, "mint_erc20") is None


def test_disabled_rule_stops_ignoring_but_mute_still_works():
    blocklist = Blocklist("eth", [rule(signals=("contract_activity", "mint_erc721"))], clock=Clock())
    blocklist.put(active_mute(signals=("mint_erc721",)))

    blocklist.disable(C1)

    assert blocklist.verdict(C1, "contract_activity") is None
    assert blocklist.verdict(C1, "mint_erc721").reason == "mute"
    assert not blocklist.ignored_by_rule(C1, "contract_activity")
    blocklist.enable(C1)
    assert blocklist.ignored_by_rule(C1, "contract_activity")


def test_stale_override_for_an_address_without_rule_changes_nothing():
    blocklist = Blocklist("eth", [rule(address=C1)], clock=Clock())

    blocklist.set_disabled([C2])

    assert blocklist.verdict(C1, "contract_activity").reason == "ignore"
    assert blocklist.rule_for(C2) is None and blocklist.is_disabled(C2)


def test_never_muted_signal_passes_even_if_stored_in_a_mute():
    blocklist = Blocklist("eth", clock=Clock())
    blocklist.put(active_mute(signals=("admin_upgraded", "mint_erc721")))

    assert blocklist.verdict(C1, "admin_upgraded") is None


def test_remove_only_drops_the_named_mute():
    blocklist = Blocklist("eth", clock=Clock())
    blocklist.put(active_mute())

    blocklist.remove(C1, mute_id="b" * 32)
    assert blocklist.mute_of(C1) is not None
    blocklist.remove(C1, mute_id="a" * 32)
    assert blocklist.mute_of(C1) is None


# --- MuteService ------------------------------------------------------------------------------------------------

async def test_mute_with_default_signals_blocks_noise_but_not_s14(store):
    svc, blocklist = service(store, Clock())

    mute = await svc.mute(chain="eth", contract=C1.upper().replace("0X", "0x"), duration_sec=3600)

    assert mute.contract == C1 and mute.signals == DEFAULT_MUTE_SIGNALS and mute.until_ts == NOW + 3600
    assert blocklist.verdict(C1, "mint_erc721").reason == "mute"
    assert blocklist.verdict(C1, "watchlist_cluster") is None
    assert [m.id for m in await store.mutes.active(NOW)] == [mute.id]


async def test_s14_is_muted_only_when_chosen(store):
    svc, blocklist = service(store, Clock())

    await svc.mute(chain="eth", contract=C1, duration_sec=None, signals=["watchlist_cluster", "mint_erc721"])

    assert blocklist.verdict(C1, "watchlist_cluster").reason == "mute"
    assert blocklist.mute_of(C1).signals == ("mint_erc721", "watchlist_cluster")   # порядок канонический


async def test_second_mute_replaces_the_first(store):
    clock = Clock()
    svc, blocklist = service(store, clock)
    first = await svc.mute(chain="eth", contract=C1, duration_sec=3600, signals=["mint_erc721"])
    clock.now += 10

    second = await svc.mute(chain="eth", contract=C1, duration_sec=86400, signals=["contract_activity"])

    assert blocklist.mute_of(C1).id == second.id
    assert blocklist.verdict(C1, "mint_erc721") is None
    assert (await store.mutes.get(first.id)).removed_at == NOW + 10


async def test_update_changes_term_from_now_and_keeps_the_rest(store):
    clock = Clock()
    svc, blocklist = service(store, clock)
    mute = await svc.mute(chain="eth", contract=C1, duration_sec=3600, note="минт")
    clock.now += 100

    changed = await svc.update(mute.id, duration_sec=604800)

    assert changed.until_ts == NOW + 100 + 604800 and changed.note == "минт" and changed.signals == mute.signals
    assert blocklist.mute_of(C1).until_ts == NOW + 100 + 604800
    assert (await store.mutes.get(mute.id)).until_ts == NOW + 100 + 604800


async def test_update_signals_and_note_without_touching_term(store):
    svc, blocklist = service(store, Clock())
    mute = await svc.mute(chain="eth", contract=C1, duration_sec=3600, note="минт")

    changed = await svc.update(mute.id, signals=["contract_activity"], note=None)

    assert changed.until_ts == mute.until_ts and changed.note is None
    assert blocklist.verdict(C1, "mint_erc721") is None
    assert blocklist.verdict(C1, "contract_activity").reason == "mute"


async def test_update_with_keep_changes_nothing_but_updated_at(store):
    clock = Clock()
    svc, _ = service(store, clock)
    mute = await svc.mute(chain="eth", contract=C1, duration_sec=3600, note="минт")
    clock.now += 5

    changed = await svc.update(mute.id, duration_sec=KEEP, note=KEEP)

    assert (changed.until_ts, changed.note, changed.updated_at) == (mute.until_ts, "минт", NOW + 5)


async def test_unmute_frees_the_contract_at_once_and_lands_in_history(store):
    clock = Clock()
    svc, blocklist = service(store, clock)
    mute = await svc.mute(chain="eth", contract=C1, duration_sec=None)
    clock.now += 30

    removed = await svc.unmute(mute.id)

    assert removed.removed_at == NOW + 30
    assert blocklist.verdict(C1, "mint_erc721") is None
    assert await svc.active() == []
    assert [m.id for m in await svc.history()] == [mute.id]


async def test_unknown_or_inactive_mute_is_reported(store):
    clock = Clock()
    svc, _ = service(store, clock)
    with pytest.raises(MuteNotFound):
        await svc.unmute("f" * 32)
    mute = await svc.mute(chain="eth", contract=C1, duration_sec=60)
    clock.now += 61
    with pytest.raises(MuteError):
        await svc.unmute(mute.id)
    with pytest.raises(MuteError):
        await svc.update(mute.id, duration_sec=3600)


@pytest.mark.parametrize("kwargs, text", [
    ({"chain": "bsc"}, "сеть"),
    ({"contract": "0x123"}, "адрес"),
    ({"contract": 42}, "адрес"),
    ({"duration_sec": 59}, "срок"),
    ({"duration_sec": 31_536_001}, "срок"),
    ({"duration_sec": 3600.5}, "срок"),
    ({"duration_sec": True}, "срок"),
    ({"signals": []}, "хотя бы один"),
    ({"signals": ["flash_loan"]}, "не глушатся"),
    ({"signals": ["gas_spike"]}, "не глушатся"),
    ({"signals": ["nonsense"]}, "неизвестн"),
    ({"signals": "mint_erc721"}, "список"),
    ({"note": "x" * 201}, "200"),
    ({"note": 5}, "текст"),
    ({"alert_id": "../../etc"}, "алерт"),
])
async def test_bad_input_is_rejected_and_nothing_is_written(store, kwargs, text):
    svc, blocklist = service(store, Clock())
    args = {"chain": "eth", "contract": C1, "duration_sec": 3600, **kwargs}

    with pytest.raises(MuteError, match=text):
        await svc.mute(**args)

    assert await store.mutes.active(NOW) == [] and blocklist.mute_of(C1) is None


async def test_duration_bounds_and_presets_are_accepted(store):
    svc, _ = service(store, Clock())
    for duration in (60, 3600, 86400, 604800, 31_536_000, None):
        await svc.mute(chain="eth", contract=C1, duration_sec=duration)


async def test_database_failure_leaves_memory_untouched(store):
    class BrokenRepo(type(store.mutes)):
        async def replace(self, mute):
            raise sqlite3.OperationalError("disk I/O error")

    blocklist = Blocklist("eth", clock=Clock())
    svc = MuteService(BrokenRepo(store.db), {"eth": blocklist}, clock=Clock())

    with pytest.raises(sqlite3.OperationalError):
        await svc.mute(chain="eth", contract=C1, duration_sec=3600)

    assert blocklist.mute_of(C1) is None


async def test_load_restores_active_mutes_and_disabled_rules(store):
    clock = Clock()
    first, _ = service(store, clock, rules=[rule()])
    await first.mute(chain="eth", contract=C2, duration_sec=3600, signals=["mint_erc721"])
    await first.disable_rule("eth", C1, note="проверить")

    svc, blocklist = service(store, clock, rules=[rule()])
    await svc.load()

    assert blocklist.verdict(C2, "mint_erc721").reason == "mute"
    assert blocklist.verdict(C1, "contract_activity") is None and blocklist.is_disabled(C1)


async def test_load_skips_expired_mutes(store):
    clock = Clock()
    first, _ = service(store, clock)
    await first.mute(chain="eth", contract=C1, duration_sec=60)
    clock.now += 120

    svc, blocklist = service(store, clock)
    await svc.load()

    assert blocklist.mute_of(C1) is None


async def test_rule_can_be_disabled_only_if_the_file_has_it(store):
    svc, blocklist = service(store, Clock(), rules=[rule()])

    with pytest.raises(MuteNotFound):
        await svc.disable_rule("eth", C2)
    await svc.disable_rule("eth", C1, note="проверить")
    assert blocklist.verdict(C1, "contract_activity") is None

    await svc.enable_rule("eth", C1)
    assert blocklist.verdict(C1, "contract_activity").reason == "ignore"
    with pytest.raises(MuteNotFound):
        await svc.enable_rule("eth", C1)


async def test_stale_override_can_be_deleted(store):
    await store.mutes.disable_rule("eth", C2, None, NOW)
    svc, _ = service(store, Clock(), rules=[rule(address=C1)])
    await svc.load()

    await svc.enable_rule("eth", C2)

    assert await svc.overrides() == []


async def test_cleanup_removes_history_older_than_a_week(store):
    clock = Clock()
    svc, _ = service(store, clock)
    old = await svc.mute(chain="eth", contract=C1, duration_sec=60)
    clock.now += 8 * 86400
    kept = await svc.mute(chain="eth", contract=C2, duration_sec=60)
    clock.now += 120

    assert await svc.cleanup() == 1
    assert await store.mutes.get(old.id) is None and await store.mutes.get(kept.id) is not None

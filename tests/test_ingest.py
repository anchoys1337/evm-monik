"""Ингестер: голова → диапазон до head-confirmations → события → одна транзакция с chain_state. Блоки не пропускаются."""

from __future__ import annotations

import logging
from typing import Any

import pytest

from monitor.config_schema import ChainConfig, RpcConfig
from monitor.ingest.chain import ChainIngester
from monitor.rpc.endpoint import Endpoint
from monitor.rpc.errors import RpcUnavailable
from monitor.rpc.pool import RpcPool
from monitor.rpc.stats import RpcStats
from monitor.settings import ChainRuntime
from monitor.store import Store
from tests.test_rpc_pool import Clock, FakeTransport

TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"


def make_chain(slug: str = "eth", ingest: set[str] = frozenset({"logs"}), block_time: float = 12, confirmations: int = 2,
               max_lag: int = 100, chunk: int = 50) -> ChainRuntime:
    cfg = ChainConfig(
        chain_id=1, name="Test", block_time_sec=block_time, poll_interval_sec=12, confirmations=confirmations,
        default_ingest=["logs"], getlogs_max_blocks=2000, max_lag_blocks=max_lag, catchup_chunk_blocks=chunk,
        explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"},
    )
    return ChainRuntime(slug=slug, cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset(ingest))


def block_hash(n: int, fork: str = "") -> str:
    return "0x" + f"{n}{fork}".encode().hex().ljust(64, "0")


class FakeChain:
    """Цепочка блоков с логами и транзакциями; отвечает как RpcPool (call / get_logs)."""

    def __init__(self, head: int, head_ts: int, block_time: int = 12):
        self.head = head
        self.head_ts = head_ts
        self.block_time = block_time
        self.logs: dict[int, list[dict]] = {}
        self.txs: dict[int, list[dict]] = {}
        self.forks: dict[int, str] = {}
        self.calls: list[tuple[str, list]] = []
        self.get_logs_calls: list[tuple[int, int]] = []
        self.fail_get_logs_at: int | None = None
        self.fail_head = False
        self.header_shift = 0

    def ts(self, n: int) -> int:
        return self.head_ts - (self.head - n) * self.block_time

    def add_log(self, n: int, tx: str, address: str = "0x" + "aa" * 20, log_index: int = 0) -> None:
        self.logs.setdefault(n, []).append({
            "address": address, "topics": [TRANSFER], "data": "0x", "blockNumber": hex(n),
            "transactionHash": tx, "logIndex": hex(log_index), "removed": False,
        })

    def add_tx(self, n: int, tx: str, to: str | None = "0x" + "bb" * 20, sender: str = "0x" + "cc" * 20,
               selector: str = "0xa9059cbb") -> None:
        input_data = "0x" if selector == "0x" else selector + "00" * 32
        self.txs.setdefault(n, []).append({"hash": tx, "from": sender, "to": to, "input": input_data,
                                           "value": "0x0", "blockNumber": hex(n)})

    def block(self, n: int, full: bool) -> dict:
        fork = self.forks.get(n, "")
        parent_fork = self.forks.get(n - 1, "")
        return {
            "number": hex(n), "hash": block_hash(n, fork), "parentHash": block_hash(n - 1, parent_fork),
            "timestamp": hex(self.ts(n)),
            "transactions": list(self.txs.get(n, [])) if full else [t["hash"] for t in self.txs.get(n, [])],
        }

    async def call(self, method: str, params: list[Any]) -> Any:
        self.calls.append((method, params))
        if method == "eth_getBlockByNumber":
            tag, full = params
            if tag == "latest":
                if self.fail_head:
                    raise RpcUnavailable("[eth] head: нет endpoint'ов")
                return self.block(self.head, full)
            block = self.block(int(tag, 16), full)
            if not full and self.header_shift:
                block["timestamp"] = hex(self.ts(int(tag, 16)) + self.header_shift)
            return block
        raise AssertionError(f"unexpected {method}")

    async def get_logs(self, from_block: int, to_block: int, topics=None, address=None) -> list[dict]:
        self.get_logs_calls.append((from_block, to_block))
        if self.fail_get_logs_at is not None and len(self.get_logs_calls) >= self.fail_get_logs_at:
            raise RpcUnavailable("[eth] eth_getLogs: нет endpoint'ов")
        out: list[dict] = []
        for n in range(from_block, to_block + 1):
            out.extend(self.logs.get(n, []))
        return out


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def ingester(chain: ChainRuntime, rpc: FakeChain, store: Store) -> ChainIngester:
    return ChainIngester(chain, rpc, store, topics=[TRANSFER])


async def blocks_in_store(store: Store, chain: str = "eth") -> list[int]:
    return await store.events.block_numbers(chain)


async def test_first_tick_starts_at_head_minus_confirmations(store):
    rpc = FakeChain(head=1000, head_ts=5000)
    for n in (997, 998, 999, 1000):
        rpc.add_log(n, f"0x{n:064x}")

    processed = await ingester(make_chain(confirmations=2), rpc, store).tick()

    assert processed == 1
    assert await blocks_in_store(store) == [998]
    state = await store.chain_state.get("eth")
    assert state.last_processed_block == 998
    assert state.head_block == 1000 and state.head_ts == 5000


async def test_next_tick_processes_new_range_without_gaps(store):
    rpc = FakeChain(head=1000, head_ts=5000)
    for n in range(995, 1010):
        rpc.add_log(n, f"0x{n:064x}")
    ing = ingester(make_chain(confirmations=2), rpc, store)
    await ing.tick()

    rpc.head, rpc.head_ts = 1003, 5036
    processed = await ing.tick()

    assert processed == 3
    assert await blocks_in_store(store) == [998, 999, 1000, 1001]
    assert rpc.get_logs_calls[-1] == (999, 1001)


async def test_tick_without_new_blocks_does_nothing(store):
    rpc = FakeChain(head=1000, head_ts=5000)
    ing = ingester(make_chain(), rpc, store)
    await ing.tick()
    calls_before = len(rpc.get_logs_calls)

    assert await ing.tick() == 0
    assert len(rpc.get_logs_calls) == calls_before


async def test_logs_path_interpolates_timestamps_from_head(store):
    rpc = FakeChain(head=1000, head_ts=5000, block_time=12)
    rpc.add_log(998, "0x01")

    await ingester(make_chain(confirmations=2, block_time=12), rpc, store).tick()

    row = await store.db.fetchone("SELECT block_ts FROM events")
    assert row["block_ts"] == 5000 - 2 * 12


async def test_large_lag_warns_and_catches_up_in_chunks(store, caplog):
    rpc = FakeChain(head=1000, head_ts=50000)
    await store.chain_state.set("eth", last_processed_block=100, last_processed_ts=1, head_block=100, head_ts=1)
    ing = ingester(make_chain(confirmations=0, max_lag=100, chunk=300), rpc, store)

    with caplog.at_level(logging.WARNING):
        processed = await ing.tick()

    assert processed == 900
    assert any("900" in r.getMessage() and "eth" in r.getMessage() for r in caplog.records)
    assert rpc.get_logs_calls == [(101, 400), (401, 700), (701, 1000)]
    assert (await store.chain_state.get("eth")).last_processed_block == 1000


async def test_failure_mid_catchup_keeps_completed_chunks(store):
    rpc = FakeChain(head=1000, head_ts=50000)
    rpc.fail_get_logs_at = 3
    await store.chain_state.set("eth", last_processed_block=100, last_processed_ts=1, head_block=100, head_ts=1)
    ing = ingester(make_chain(confirmations=0, chunk=300), rpc, store)

    processed = await ing.tick()

    assert processed == 600
    assert (await store.chain_state.get("eth")).last_processed_block == 700


async def test_head_failure_is_logged_not_raised(store, caplog):
    rpc = FakeChain(head=1000, head_ts=5000)
    rpc.fail_head = True

    with caplog.at_level(logging.WARNING):
        processed = await ingester(make_chain(), rpc, store).tick()

    assert processed == 0
    assert await store.chain_state.get("eth") is None
    assert any("endpoint" in r.getMessage() for r in caplog.records)


async def test_restart_resumes_from_stored_state(store):
    rpc = FakeChain(head=1000, head_ts=5000)
    for n in range(990, 1010):
        rpc.add_log(n, f"0x{n:064x}")
    await ingester(make_chain(confirmations=0), rpc, store).tick()

    rpc.head, rpc.head_ts = 1005, 5060
    fresh = ingester(make_chain(confirmations=0), rpc, store)
    await fresh.tick()

    assert await blocks_in_store(store) == list(range(1000, 1006))


async def test_block_path_stores_tx_events_with_exact_timestamps(store):
    rpc = FakeChain(head=1000, head_ts=5000)
    rpc.add_tx(1000, "0x01")
    rpc.add_tx(1000, "0x02", to=None)  # деплой контракта — пропускается
    rpc.add_tx(1000, "0x03", to="0x" + "dd" * 20, selector="0x")

    await ingester(make_chain(ingest={"block"}, confirmations=0), rpc, store).tick()

    rows = await store.db.fetchall("SELECT tx_hash, address, topic0, tx_from, kind, block_ts FROM events ORDER BY tx_hash")
    assert [r["tx_hash"] for r in rows] == ["0x01", "0x03"]
    assert rows[0]["kind"] == 1 and rows[0]["topic0"] == "0xa9059cbb" and rows[0]["tx_from"] == "0x" + "cc" * 20
    assert rows[0]["block_ts"] == 5000
    assert rows[1]["topic0"] == "0x" and rows[1]["address"] == "0x" + "dd" * 20


async def test_block_path_uses_latest_full_block_as_head_and_buffers_it(store):
    rpc = FakeChain(head=1000, head_ts=5000)
    rpc.add_tx(1000, "0x01")
    ing = ingester(make_chain(ingest={"block"}, confirmations=1), rpc, store)

    await ing.tick()                      # head=1000 → target 999 (буфер: 1000)
    rpc.head, rpc.head_ts = 1001, 5012
    rpc.add_tx(1001, "0x02")
    await ing.tick()                      # head=1001 → target 1000: блок 1000 берётся из буфера

    fetched = [p[0] for m, p in rpc.calls if m == "eth_getBlockByNumber" and p[1] is True]
    assert fetched.count("latest") == 2
    assert hex(1000) not in fetched      # без повторного запроса блока 1000
    assert await blocks_in_store(store) == [1000]


async def test_block_and_logs_path_gives_logs_exact_timestamps(store):
    rpc = FakeChain(head=1000, head_ts=5000)
    rpc.add_log(1000, "0x01")
    rpc.add_tx(1000, "0x01")

    await ingester(make_chain(ingest={"block", "logs"}, confirmations=0), rpc, store).tick()

    rows = await store.db.fetchall("SELECT kind, block_ts FROM events ORDER BY kind")
    assert [(r["kind"], r["block_ts"]) for r in rows] == [(0, 5000), (1, 5000)]


async def test_block_path_detects_reorg_and_reprocesses(store, caplog):
    rpc = FakeChain(head=1000, head_ts=5000)
    rpc.add_tx(1000, "0x0a")
    ing = ingester(make_chain(ingest={"block"}, confirmations=0), rpc, store)
    await ing.tick()
    assert await blocks_in_store(store) == [1000]

    # Блок 1000 заменён: другой хэш, другая транзакция; 1001 строится на новом 1000.
    rpc.forks[1000] = "b"
    rpc.txs[1000] = []
    rpc.add_tx(1000, "0x0b")
    rpc.add_tx(1001, "0x0c")
    rpc.head, rpc.head_ts = 1001, 5012

    with caplog.at_level(logging.WARNING):
        await ing.tick()

    assert any("reorg" in r.getMessage().lower() for r in caplog.records)
    hashes = {r["tx_hash"] for r in await store.db.fetchall("SELECT tx_hash FROM events")}
    assert hashes == {"0x0b", "0x0c"}
    assert (await store.chain_state.get("eth")).last_processed_block == 1001


async def test_on_events_callback_receives_committed_batch(store):
    rpc = FakeChain(head=1000, head_ts=5000)
    rpc.add_log(1000, "0x01")
    rpc.add_log(1000, "0x02")
    received: list[list] = []

    async def on_events(events):
        received.append(events)

    ing = ChainIngester(make_chain(confirmations=0), rpc, store, topics=[TRANSFER], on_events=on_events)
    await ing.tick()

    assert len(received) == 1 and {e.tx_hash for e in received[0]} == {"0x01", "0x02"}


async def test_persist_state_false_inserts_events_but_leaves_chain_state_untouched(store):
    rpc = FakeChain(head=1000, head_ts=5000)
    rpc.add_log(999, "0x01")
    ing = ChainIngester(make_chain(confirmations=0), rpc, store, topics=[TRANSFER], persist_state=False)

    processed = await ing.process_range(998, 1000, head_number=1000, head_ts=5000)

    assert processed == 1
    assert await blocks_in_store(store) == [999]
    assert await store.chain_state.get("eth") is None


async def test_far_catchup_anchors_timestamps_on_chunk_end_header(store):
    rpc = FakeChain(head=1000, head_ts=50000)
    rpc.header_shift = 100  # заголовки по номеру отдают ts на 100 с больше интерполяции от головы
    rpc.add_log(101, "0x01")
    await store.chain_state.set("eth", last_processed_block=100, last_processed_ts=1, head_block=100, head_ts=1)
    ing = ingester(make_chain(confirmations=0, chunk=300), rpc, store)

    await ing.tick()

    headers = [p[0] for m, p in rpc.calls if m == "eth_getBlockByNumber" and p[1] is False and p[0] != "latest"]
    assert hex(400) in headers  # якорь конца первого батча
    row = await store.db.fetchone("SELECT block_ts FROM events WHERE tx_hash = '0x01'")
    assert row["block_ts"] == rpc.ts(400) + 100 - (400 - 101) * 12


class BrokenLogs:
    """Голова отвечает, а eth_getLogs всегда отказывает: ровно так вёл себя endpoint с лимитом 10 блоков."""

    def __init__(self, inner: "FakeChain", limit: int = 10):
        self.inner = inner
        self.limit = limit

    def getlogs_limit(self) -> int:
        return self.limit

    async def call(self, method: str, params: list):
        return await self.inner.call(method, params)

    async def get_logs(self, from_block: int, to_block: int, topics=None, address=None):
        from monitor.rpc.errors import RpcError, RpcErrorKind

        raise RpcError(RpcErrorKind.TRANSIENT, "eth_getLogs", "provider", "HTTP 503")


async def test_stalled_ingest_explains_the_reason(caplog):
    chain = make_chain(block_time=0.1, max_lag=50, chunk=50)
    inner = FakeChain(head=100_000, head_ts=1_000_000, block_time=1)
    rpc = BrokenLogs(inner, limit=10)
    store = await Store.open("sqlite:///:memory:")
    ing = ChainIngester(chain, rpc, store, topics=[TRANSFER])
    try:
        with caplog.at_level(logging.WARNING, logger="monitor.ingest"):
            for i in range(4):
                inner.head += 600
                inner.head_ts += 60
                await ing.tick()
    finally:
        await store.close()

    text = " ".join(r.getMessage() for r in caplog.records)
    assert "не догоняет" in text
    assert "10" in text          # лимит getLogs назван в объяснении
    assert "запрос" in text      # и во что он превращается по количеству запросов


async def test_healthy_ingest_says_nothing_about_stalling(caplog):
    chain = make_chain(block_time=12, chunk=50)
    rpc = FakeChain(head=1000, head_ts=5000)
    store = await Store.open("sqlite:///:memory:")
    ing = ChainIngester(chain, rpc, store, topics=[TRANSFER])
    try:
        with caplog.at_level(logging.WARNING, logger="monitor.ingest"):
            await ing.tick()
            await ing.tick()
    finally:
        await store.close()

    assert "не догоняет" not in " ".join(r.message for r in caplog.records)


class LimitedLogs:
    """Endpoint с узким лимитом getLogs, который отказывает начиная с определённого блока."""

    def __init__(self, inner: "FakeChain", limit: int, fail_from: int):
        self.inner = inner
        self.limit = limit
        self.fail_from = fail_from
        self.ranges: list[tuple[int, int]] = []

    def getlogs_limit(self) -> int:
        return self.limit

    async def call(self, method: str, params: list):
        return await self.inner.call(method, params)

    async def get_logs(self, from_block: int, to_block: int, topics=None, address=None):
        from monitor.rpc.errors import RpcError, RpcErrorKind

        self.ranges.append((from_block, to_block))
        if to_block >= self.fail_from:
            raise RpcError(RpcErrorKind.TRANSIENT, "eth_getLogs", "provider", "HTTP 503")
        return await self.inner.get_logs(from_block, to_block, topics, address)


async def test_batch_size_follows_endpoint_limit_so_progress_is_not_lost():
    """Один отказ не должен обнулять весь батч: иначе при узком лимите ingest не двигается вовсе."""
    chain = make_chain(block_time=0.1, chunk=500)
    inner = FakeChain(head=10_000, head_ts=1_000_000, block_time=1)
    rpc = LimitedLogs(inner, limit=10, fail_from=9_800)
    store = await Store.open("sqlite:///:memory:")
    # Состояние с отставанием: без него ingest стартует от головы и догонять нечего.
    await store.chain_state.set("eth", last_processed_block=9_500, last_processed_ts=1_000_000 - 500,
                                head_block=9_500, head_ts=1_000_000 - 500)
    ing = ChainIngester(chain, rpc, store, topics=[TRANSFER])
    try:
        await ing.tick()
        state = await store.chain_state.get("eth")
    finally:
        await store.close()

    assert max(hi - lo + 1 for lo, hi in rpc.ranges) <= 50      # батч соразмерен лимиту endpoint'а
    assert state is not None and state.last_processed_block >= 9_700   # успевшее до отказа — сохранено


def pool_over(rpc: FakeChain, *limits: int) -> tuple[RpcPool, list[FakeTransport]]:
    """Настоящий RpcPool над FakeChain: endpoint'ы в порядке приоритета с заданными лимитами eth_getLogs."""

    def handler(method: str, params: list) -> dict:
        if method == "eth_getBlockByNumber":
            tag, full = params
            return {"jsonrpc": "2.0", "id": 1, "result": rpc.block(rpc.head if tag == "latest" else int(tag, 16), full)}
        if method == "eth_getLogs":
            lo, hi = int(params[0]["fromBlock"], 16), int(params[0]["toBlock"], 16)
            return {"jsonrpc": "2.0", "id": 1, "result": [e for n in range(lo, hi + 1) for e in rpc.logs.get(n, [])]}
        raise AssertionError(f"unexpected {method}")

    transports = [FakeTransport(handler) for _ in limits]
    endpoints = [Endpoint(url=f"https://rpc-{i}.example", transport=t, getlogs_max_blocks=limit)
                 for i, (t, limit) in enumerate(zip(transports, limits))]
    clock = Clock()
    return RpcPool(chain="eth", endpoints=endpoints, cfg=RpcConfig(retries=0), stats=RpcStats(clock=clock),
                   clock=clock), transports


async def test_narrow_fallback_endpoint_does_not_double_requests_per_tick(store):
    """Robinhood 2026-12: основной узел отдаёт eth_getLogs на 500 блоков, запасной бесплатный Alchemy однажды ответил
    «только 10 блоков». Пачку резали по самому узкому узлу пула — 50 блоков, и каждый 10-секундный тик (~90 блоков)
    шёл двумя eth_getLogs и заголовком-якорем: ~36k запросов в сутки вместо ~17k при живом основном узле."""
    rpc = FakeChain(head=10_000, head_ts=1_000_000, block_time=1)
    pool, (primary, fallback) = pool_over(rpc, 500, 500)
    pool.endpoints[1].set_getlogs_range(10)
    await store.chain_state.set("eth", last_processed_block=9_890, last_processed_ts=1_000_000 - 110,
                                head_block=9_890, head_ts=1_000_000 - 110)
    ing = ChainIngester(make_chain(block_time=0.1, confirmations=20, chunk=500), pool, store, topics=[TRANSFER])

    assert await ing.tick() == 90
    assert [m for m, _ in primary.calls] == ["eth_getBlockByNumber", "eth_getLogs"]   # голова и один getLogs
    assert fallback.calls == []


async def test_block_path_batch_stays_within_catchup_chunk(store):
    """На block path каждый блок пачки — свой eth_getBlockByNumber в той же транзакции БД, поэтому широкий лимит
    getLogs (2000 блоков у основного узла eth) не раздувает пачку сверх catchup_chunk_blocks."""
    rpc = FakeChain(head=1_000, head_ts=50_000)
    pool, (primary,) = pool_over(rpc, 2000)
    await store.chain_state.set("eth", last_processed_block=500, last_processed_ts=50_000 - 500 * 12,
                                head_block=500, head_ts=50_000 - 500 * 12)
    ing = ChainIngester(make_chain(ingest={"block", "logs"}, confirmations=0, max_lag=10_000, chunk=200), pool, store,
                        topics=[TRANSFER])

    assert await ing.tick() == 500
    spans = [int(p[0]["toBlock"], 16) - int(p[0]["fromBlock"], 16) + 1 for m, p in primary.calls if m == "eth_getLogs"]
    assert spans == [200, 200, 100]


# --- режим реального времени: только то, что происходит при работающем скрипте -------------------------

def realtime_chain(**kwargs) -> ChainRuntime:
    chain = make_chain(**kwargs)
    cfg = chain.cfg.model_copy(update={"realtime_only": True})
    return ChainRuntime(slug=chain.slug, cfg=cfg, rpc_http=chain.rpc_http, rpc_ws=[], ingest=chain.ingest)


async def test_realtime_start_ignores_blocks_missed_while_stopped(store):
    """Простой между запусками не догоняется: старые блоки не читаются вовсе."""
    await store.chain_state.set("eth", last_processed_block=900, last_processed_ts=4000, head_block=900, head_ts=4000)
    rpc = FakeChain(head=1000, head_ts=5000)
    ing = ChainIngester(realtime_chain(), rpc, store, topics=[TRANSFER])

    processed = await ing.tick()

    assert processed == 0
    assert rpc.get_logs_calls == []                       # ни одного запроса за пропущенные блоки
    state = await store.chain_state.get("eth")
    assert state.last_processed_block == 998              # head - confirmations


async def test_realtime_keeps_following_new_blocks(store):
    await store.chain_state.set("eth", last_processed_block=900, last_processed_ts=4000, head_block=900, head_ts=4000)
    rpc = FakeChain(head=1000, head_ts=5000)
    ing = ChainIngester(realtime_chain(), rpc, store, topics=[TRANSFER])
    await ing.tick()

    rpc.head, rpc.head_ts = 1004, 5048
    processed = await ing.tick()

    assert processed == 4                                  # 999..1002
    assert rpc.get_logs_calls == [(999, 1002)]


async def test_realtime_skips_ahead_when_lag_exceeds_limit(store, caplog):
    """Отставание внутри сессии сверх max_lag_blocks — прыжок к голове: свежесть важнее полноты."""
    rpc = FakeChain(head=1000, head_ts=5000)
    ing = ChainIngester(realtime_chain(max_lag=50), rpc, store, topics=[TRANSFER])
    await ing.tick()

    rpc.head, rpc.head_ts = 1500, 11_000                   # пропали на 500 блоков
    with caplog.at_level(logging.WARNING, logger="monitor.ingest"):
        processed = await ing.tick()

    assert processed == 0
    assert (await store.chain_state.get("eth")).last_processed_block == 1498
    assert "пропущено" in " ".join(r.getMessage() for r in caplog.records)


async def test_realtime_jump_takes_block_time_from_the_new_position(store):
    """На logs path буфера блоков нет, и прыжок записывал время последнего блока ДО прыжка. По нему S13 и S14
    считают окно («последние 15 минут»): до следующего тика ingest они смотрели в прошлое."""
    rpc = FakeChain(head=1000, head_ts=5000)
    ing = ChainIngester(realtime_chain(max_lag=50), rpc, store, topics=[TRANSFER])
    await ing.tick()

    rpc.head, rpc.head_ts = 1500, 11_000
    await ing.tick()

    state = await store.chain_state.get("eth")
    assert state.last_processed_ts == rpc.ts(1498)
    assert (state.head_block, state.head_ts) == (1500, 11_000)


async def test_realtime_start_takes_block_time_from_the_head(store):
    await store.chain_state.set("eth", last_processed_block=900, last_processed_ts=4000, head_block=900, head_ts=4000)
    rpc = FakeChain(head=1000, head_ts=5000)
    ing = ChainIngester(realtime_chain(), rpc, store, topics=[TRANSFER])

    await ing.tick()

    assert (await store.chain_state.get("eth")).last_processed_ts == rpc.ts(998)


async def test_realtime_still_catches_small_gaps(store):
    rpc = FakeChain(head=1000, head_ts=5000)
    ing = ChainIngester(realtime_chain(max_lag=50), rpc, store, topics=[TRANSFER])
    await ing.tick()

    rpc.head, rpc.head_ts = 1030, 5360                     # 30 блоков — в пределах max_lag, догоняем
    processed = await ing.tick()

    assert processed == 30


async def test_default_mode_still_catches_up(store):
    await store.chain_state.set("eth", last_processed_block=900, last_processed_ts=4000, head_block=900, head_ts=4000)
    rpc = FakeChain(head=1000, head_ts=5000)
    ing = ChainIngester(make_chain(), rpc, store, topics=[TRANSFER])

    processed = await ing.tick()

    assert processed == 98                                 # 901..998

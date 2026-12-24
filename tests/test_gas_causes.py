"""Разбор спайка газа: кто съел газ (по чекам, а не по числу транзакций), что эти транзакции делали, что минтилось."""

from __future__ import annotations

import pytest

from monitor.gas_causes import analyze_receipts, plan_blocks
from monitor.topics import topic0

TRANSFER = topic0("Transfer")
APPROVAL = topic0("Approval")
SWAP_V2 = topic0("Swap_v2")
TRANSFER_SINGLE = topic0("TransferSingle")
ZERO = "0x" + "00" * 32
LAUNCHPAD = "0x" + "65" * 20
ROUTER = "0x" + "96" * 20
NFT = "0x" + "ca" * 20
WETH = "0x" + "0b" * 20
TOKEN = "0x" + "70" * 20
GWEI = 10 ** 9


def pad(address: str) -> str:
    return "0x" + address[2:].rjust(64, "0")


def addr(i: int) -> str:
    return "0x" + f"{i:040x}"


def receipt(tx: str, sender: str, to: str | None, gas: int, logs: list[dict] | None = None,
            price: int = 0, created: str | None = None) -> dict:
    return {"transactionHash": tx, "from": sender, "to": to, "gasUsed": hex(gas), "effectiveGasPrice": hex(price),
            "contractAddress": created, "status": "0x1", "logs": logs or []}


def log(address: str, *topics: str, data: str = "0x") -> dict:
    return {"address": address, "topics": list(topics), "data": data}


def nft_mint(collection: str, to: str, token_id: int) -> dict:
    return log(collection, TRANSFER, ZERO, pad(to), "0x" + f"{token_id:064x}")


def no_wrappers(_: str) -> bool:
    return False


# --- кто съел газ ----------------------------------------------------------------------------------

def test_gas_is_attributed_to_the_called_contract_not_to_tx_count():
    """Десять лёгких свопов меньше одного тяжёлого минта: ранжирование по газу, а не по числу транзакций."""
    swaps = [receipt(f"0xs{i}", addr(i), ROUTER, 30_000, [log(TOKEN, SWAP_V2)]) for i in range(10)]
    heavy = [receipt("0xm1", addr(100), LAUNCHPAD, 900_000)]

    result = analyze_receipts({1: swaps + heavy}, base_fees={}, is_wrapper=no_wrappers)

    assert result.total_gas == 1_200_000
    first, second = result.entries[:2]
    assert first.address == LAUNCHPAD and first.share(result.total_gas) == pytest.approx(0.75)
    assert second.address == ROUTER and second.txs == 10 and len(second.senders) == 10


def test_blocks_are_merged_into_one_picture():
    result = analyze_receipts({
        1: [receipt("0xa", addr(1), ROUTER, 100)],
        2: [receipt("0xb", addr(2), ROUTER, 300)],
    }, base_fees={}, is_wrapper=no_wrappers)

    (entry,) = result.entries
    assert entry.gas == 400 and entry.txs == 2
    assert result.sampled == 2


def test_senders_are_unique():
    result = analyze_receipts({1: [receipt("0xa", addr(1), ROUTER, 1), receipt("0xb", addr(1), ROUTER, 1)]},
                              base_fees={}, is_wrapper=no_wrappers)

    assert len(result.entries[0].senders) == 1


# --- что минтится ----------------------------------------------------------------------------------

def test_mint_is_attributed_to_the_log_emitter_not_to_the_launchpad():
    """Транзакция идёт в лаунчпад, а Transfer из 0x0 эмитит сама коллекция: минтится она, а не лаунчпад."""
    r = receipt("0xm", addr(7), LAUNCHPAD, 200_000, [nft_mint(NFT, addr(7), 1), nft_mint(NFT, addr(7), 2)])

    result = analyze_receipts({1: [r]}, base_fees={}, is_wrapper=no_wrappers)

    coll = result.collections[NFT]
    assert coll.nft is True and coll.count == 2
    assert coll.minters == {addr(7)}
    assert coll.per_tx == {"0xm": 2}
    assert coll.via[LAUNCHPAD] == 1
    assert result.entries[0].kinds["минт NFT"] == 1          # одна транзакция, минтившая NFT
    assert result.entries[0].mints[NFT] == 2


def test_erc20_mint_is_not_an_nft():
    r = receipt("0xm", addr(7), TOKEN, 50_000, [log(TOKEN, TRANSFER, ZERO, pad(addr(7)), data="0x01")])

    result = analyze_receipts({1: [r]}, base_fees={}, is_wrapper=no_wrappers)

    assert result.collections[TOKEN].nft is False
    assert result.entries[0].kinds["минт токена"] == 1


def test_wrapper_mint_is_wrapping_not_a_mint():
    """WETH на Robinhood эмитит Transfer из 0x0 при оборачивании: в реальном спайке x66 это выглядело как минт."""
    r = receipt("0xw", addr(7), LAUNCHPAD, 80_000, [log(WETH, TRANSFER, ZERO, pad(LAUNCHPAD), data="0x05")])

    result = analyze_receipts({1: [r]}, base_fees={}, is_wrapper=lambda a: a == WETH)

    assert WETH not in result.collections
    assert result.entries[0].kinds["wrap"] == 1


def test_erc1155_transfer_single_from_zero_is_an_nft_mint():
    single = log(NFT, TRANSFER_SINGLE, pad(LAUNCHPAD), ZERO, pad(addr(9)),
                 data="0x" + "00" * 31 + "01" + "00" * 31 + "03")        # id = 1, value = 3
    result = analyze_receipts({1: [receipt("0x1155", addr(9), LAUNCHPAD, 90_000, [single])]},
                              base_fees={}, is_wrapper=no_wrappers)

    coll = result.collections[NFT]
    assert coll.nft is True and coll.minters == {addr(9)}
    assert coll.count == 3 and coll.per_tx == {"0x1155": 3}   # у ERC-1155 количество в data, а не в числе логов


def test_activity_kinds_are_counted_once_per_transaction():
    r = receipt("0xa", addr(1), ROUTER, 100, [
        log(TOKEN, SWAP_V2), log(TOKEN, SWAP_V2),                        # мультихоп: всё равно один своп-tx
        log(TOKEN, TRANSFER, pad(addr(1)), pad(addr(2)), data="0x01"),
        log(TOKEN, APPROVAL, pad(addr(1)), pad(addr(2)), data="0x01"),
    ])

    kinds = analyze_receipts({1: [r]}, base_fees={}, is_wrapper=no_wrappers).entries[0].kinds

    assert (kinds["свопы"], kinds["переводы"], kinds["approve"]) == (1, 1, 1)


def test_transaction_without_logs_is_counted_as_plain_call():
    kinds = analyze_receipts({1: [receipt("0xa", addr(1), ROUTER, 21_000)]},
                             base_fees={}, is_wrapper=no_wrappers).entries[0].kinds

    assert kinds["без событий"] == 1


# --- деплои и чаевые -------------------------------------------------------------------------------

def test_deploys_are_counted_separately():
    """Волна деплоев — отдельный признак (фабрика токенов, запуск): у такой транзакции нет tx.to."""
    result = analyze_receipts({1: [
        receipt("0xd1", addr(1), None, 500_000, created=addr(1001)),
        receipt("0xd2", addr(2), None, 400_000, created=addr(1002)),
        receipt("0xa", addr(3), ROUTER, 100_000),
    ]}, base_fees={}, is_wrapper=no_wrappers)

    assert result.deploys == 2 and result.deploy_gas == 900_000
    assert result.deployers == {addr(1), addr(2)}
    assert [e.address for e in result.entries] == [ROUTER]


def test_tips_are_effective_price_minus_base_fee_where_base_fee_is_known():
    result = analyze_receipts({
        1: [receipt("0xa", addr(1), ROUTER, 1, price=12 * GWEI), receipt("0xb", addr(2), ROUTER, 1, price=14 * GWEI)],
        2: [receipt("0xc", addr(3), ROUTER, 1, price=99 * GWEI)],          # baseFee блока 2 неизвестен
    }, base_fees={1: 10 * GWEI}, is_wrapper=no_wrappers)

    assert sorted(result.entries[0].tips_wei) == [2 * GWEI, 4 * GWEI]


def test_failed_receipt_still_burns_gas_but_does_not_mint():
    r = receipt("0xf", addr(1), LAUNCHPAD, 300_000, [nft_mint(NFT, addr(1), 1)])
    r["status"] = "0x0"

    result = analyze_receipts({1: [r]}, base_fees={}, is_wrapper=no_wrappers)

    assert result.entries[0].gas == 300_000 and result.entries[0].failed == 1
    assert NFT not in result.collections


# --- план выборки ----------------------------------------------------------------------------------

def test_plan_spreads_blocks_evenly_and_ends_at_the_spike():
    blocks = plan_blocks(spike_block=61_184_090, lookback_sec=300, block_time_sec=0.1, sample_blocks=15)

    assert len(blocks) == 15
    assert blocks[-1] == 61_184_090
    assert blocks[0] >= 61_184_090 - 3000
    steps = {b - a for a, b in zip(blocks, blocks[1:])}
    assert max(steps) - min(steps) <= 1


def test_plan_on_slow_chain_takes_every_block_when_window_is_short():
    blocks = plan_blocks(spike_block=1000, lookback_sec=60, block_time_sec=12, sample_blocks=15)

    assert blocks == [996, 997, 998, 999, 1000]


# --- выборка по сети: паузы, обрыв, суточный бюджет ------------------------------------------------

from monitor.gas_causes import ContractAgeProbe, GasSampler, OLDER_THAN_HORIZON, RequestBudget
from monitor.rpc.errors import RpcError, RpcErrorKind
from monitor.store import Store


class FakeSleep:
    def __init__(self):
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


class FakePool:
    def __init__(self, receipts: dict[int, list[dict]] | None = None, fail_on_call: int | None = None,
                 created_block: int | None = None, block_ts: dict[int, int] | None = None):
        self.receipts = receipts or {}
        self.fail_on_call = fail_on_call
        self.created_block = created_block
        self.block_ts = block_ts or {}
        self.calls: list[tuple[str, list]] = []

    async def call(self, method: str, params: list):
        self.calls.append((method, params))
        if self.fail_on_call is not None and len(self.calls) == self.fail_on_call:
            raise RpcError(RpcErrorKind.RATE_LIMIT, method, "fake", "compute units per second exceeded")
        if method == "eth_getBlockReceipts":
            return self.receipts.get(int(params[0], 16), [])
        if method == "eth_getCode":
            block = int(params[1], 16)
            return "0x6001" if self.created_block is not None and block >= self.created_block else "0x"
        if method == "eth_getBlockByNumber":
            block = int(params[0], 16)
            return {"number": params[0], "timestamp": hex(self.block_ts.get(block, 1_800_000_000))}
        raise AssertionError(method)


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def sampler(store, pool, *, budget: RequestBudget | None = None, sleep=None, sample_blocks: int = 3,
            lookback_sec: float = 3, block_time_sec: float = 1) -> GasSampler:
    return GasSampler("eth", pool, store, block_time_sec=block_time_sec, sample_blocks=sample_blocks,
                      lookback_sec=lookback_sec, pause_sec=0.5, budget=budget or RequestBudget(1000),
                      is_wrapper=no_wrappers, sleep=sleep or FakeSleep())


async def test_sampler_reads_receipts_of_planned_blocks_with_pauses(store):
    pool = FakePool({98: [receipt("0xa", addr(1), ROUTER, 10)], 99: [], 100: [receipt("0xb", addr(2), ROUTER, 20)]})
    sleep = FakeSleep()

    result = await sampler(store, pool, sleep=sleep).breakdown(spike_block=100)

    assert [m for m, _ in pool.calls] == ["eth_getBlockReceipts"] * 3
    assert result.total_gas == 30 and result.complete
    assert sleep.calls == [0.5, 0.5]                      # пауза между запросами, а не перед первым


async def test_sampler_stops_on_rate_limit_and_keeps_what_it_has(store):
    """Пул общий с ingest: три отказа подряд пометили бы endpoint нерабочим на пять минут. Обрыв, а не долбёж."""
    pool = FakePool({98: [receipt("0xa", addr(1), ROUTER, 10)]}, fail_on_call=2)

    result = await sampler(store, pool).breakdown(spike_block=100)

    assert len(pool.calls) == 2
    assert result.complete is False and result.total_gas == 10


async def test_sampler_uses_known_base_fees_for_tips(store):
    await store.block_gas.add("eth", 100, 1_800_000_000, 10 * GWEI)
    pool = FakePool({100: [receipt("0xa", addr(1), ROUTER, 10, price=13 * GWEI)]})

    result = await sampler(store, pool, sample_blocks=1, lookback_sec=1).breakdown(spike_block=100)

    assert result.entries[0].tips_wei == [3 * GWEI]


async def test_budget_caps_requests_per_day():
    now = [0.0]
    budget = RequestBudget(max_per_day=2, clock=lambda: now[0])

    assert budget.take() and budget.take()
    assert budget.take() is False

    now[0] += 86_400
    assert budget.take()                                  # новые сутки — новый бюджет


async def test_sampler_without_budget_does_not_touch_the_network(store):
    pool = FakePool({100: [receipt("0xa", addr(1), ROUTER, 10)]})

    result = await sampler(store, pool, budget=RequestBudget(0)).breakdown(spike_block=100)

    assert result is None and pool.calls == []


# --- возраст контракта -----------------------------------------------------------------------------

def probe(store, pool, budget: RequestBudget | None = None) -> ContractAgeProbe:
    return ContractAgeProbe("eth", pool, store, block_time_sec=12, horizon_sec=7 * 86400, resolution_sec=300,
                            budget=budget or RequestBudget(1000), sleep=FakeSleep())


async def test_old_contract_costs_one_call_and_is_cached(store):
    head = 1_000_000
    pool = FakePool(created_block=1)

    first = await probe(store, pool).created(ROUTER, head_block=head)
    second = await probe(store, pool).created(ROUTER, head_block=head)

    assert first == (OLDER_THAN_HORIZON, None) and second == first
    assert [m for m, _ in pool.calls] == ["eth_getCode"]  # второй раз — из contracts_meta


async def test_fresh_contract_is_found_by_binary_search_within_resolution(store):
    head = 1_000_000
    created = head - 1_234                                 # ~4 часа назад при 12 с на блок
    pool = FakePool(created_block=created, block_ts={})

    block, ts = await probe(store, pool).created(LAUNCHPAD, head_block=head)

    assert created <= block <= created + 25               # точность — 300 с, это 25 блоков по 12 с
    getcode = sum(1 for m, _ in pool.calls if m == "eth_getCode")
    assert getcode <= 13
    assert ts == 1_800_000_000
    cached = await store.contracts_meta.get("eth", LAUNCHPAD)
    assert cached.created_block == block


async def test_address_without_code_is_not_reported_as_a_fresh_contract(store):
    """Кода нет ни на горизонте, ни на голове — это кошелёк (или ещё не задеплоенный CREATE2-адрес). Бинарный поиск
    считал код на голове данностью и «находил» деплой кошелька в последние минуты: в разборе газа он получал
    «возраст 4 мин», как свежий контракт."""
    pool = FakePool(created_block=None)

    assert await probe(store, pool).created(addr(7), head_block=1_000_000) is None
    cached = await store.contracts_meta.get("eth", addr(7))
    assert cached is None or cached.created_block is None
    assert sum(1 for m, _ in pool.calls if m == "eth_getCode") == 2       # горизонт и голова, без поиска


async def test_age_probe_respects_budget(store):
    pool = FakePool(created_block=999_000)

    assert await probe(store, pool, budget=RequestBudget(0)).created(LAUNCHPAD, head_block=1_000_000) is None
    assert pool.calls == []

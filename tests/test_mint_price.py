"""Цена минта в алерте mint_erc721: платный — цена за штуку, бесплатный — FREE.

Живые данные того дня: у Frog Riders (eth) транзакция минта стоила 0.00004 ETH за 4 NFT, то есть 0.00001 ETH за штуку,
а строка «платный (10 из 10 с оплатой в ETH)» этого не показывала. За 48 ч в 9 299 транзакциях минтили по 5 NFT
сразу, поэтому value делится на число заминченных. У Hashbits Monster (robinhood) value = 0, но минтер в той же
транзакции сжигает 320 000 токенов — такой минт не FREE.
"""

from __future__ import annotations

import pytest

from monitor.baseline.service import BaselineService
from monitor.config_schema import BaselineConfig, ChainBaselineConfig, ChainConfig, DetectorConfig
from monitor.detectors.enrich import Enricher
from monitor.detectors.token_mint import TokenMintDetector
from monitor.models import Alert, Event
from monitor.settings import ChainRuntime
from monitor.store import Store
from tests.test_enrich import TRANSFER, WALLET, ZERO, FakePool, ctx

NFT = "0x" + "c1" * 20
TOKEN = "0x" + "e3" * 20
DEAD = "0x000000000000000000000000000000000000dead"
STRANGER = "0x" + "b7" * 20
GWEI = 10 ** 9


def word(address: str) -> str:
    return "0x" + address[2:].rjust(64, "0")


def tx(n: int) -> str:
    return f"0x{n:064x}"


class PricedPool(FakePool):
    """value транзакций задаётся явно; None — RPC транзакцию не вернул. decimals, name, symbol — как у FakePool."""

    def __init__(self, values: dict[str, int | None], decimals: int | None = 18):
        super().__init__(decimals=decimals)
        self.values = values

    async def call(self, method, params):
        if method == "eth_getTransactionByHash":
            self.calls.append((method, params))
            value = self.values.get(params[0])
            return None if value is None else {"hash": params[0], "from": WALLET, "value": hex(value)}
        return await super().call(method, params)


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


async def seed_mint(store: Store, n: int, minted: int = 1, contract: str = NFT) -> str:
    """Транзакция n минтит `minted` NFT на WALLET."""
    await store.events.insert([
        Event("eth", 1, 1000, tx(n), i, contract, TRANSFER, ZERO, word(WALLET), "0x" + f"{n * 100 + i:064x}", "0x",
              None, 0)
        for i in range(minted)
    ])
    return tx(n)


async def seed_token_transfer(store: Store, n: int, amount: int, sender: str = WALLET, to: str = DEAD) -> None:
    await store.events.insert([
        Event("eth", 1, 1000, tx(n), 90, TOKEN, TRANSFER, word(sender), word(to), None, "0x" + f"{amount:064x}", None, 0)
    ])


def native_usdc_chain() -> ChainRuntime:
    """Сеть, где нативная монета не ETH (как Arc: и газ, и оплата минта — USDC).

    Слаг оставлен eth: события выборки засеяны для него, а проверяется подпись монеты.
    """
    cfg = ChainConfig(chain_id=5042, name="Arc", block_time_sec=0.5, poll_interval_sec=10, default_ingest=["logs"],
                      explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"}, native_symbol="USDC")
    return ChainRuntime(slug="eth", cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset({"logs"}))


async def mint_line(store: Store, pool: PricedPool, chain: ChainRuntime | None = None) -> str | None:
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False),
                            BaselineService(store, BaselineConfig(), 300, {"eth": ChainBaselineConfig()}), 300)
    alert = Alert(chain="eth", signal="mint_erc721", contract=NFT, bucket_start=900, metric="unique_minters", value=10)
    await det.enrich(alert, ctx(store, pool, chain=chain))
    return alert.details.get("Минт")


async def test_free_mint_says_free(store):
    values = {await seed_mint(store, n): 0 for n in (1, 2, 3)}

    assert await mint_line(store, PricedPool(values)) == "FREE"


async def test_paid_mint_shows_the_price_of_one_nft(store):
    """Frog Riders: 0.00004 ETH за транзакцию, в которой 4 NFT."""
    values = {await seed_mint(store, 1, minted=4): 40_000 * GWEI}

    assert await mint_line(store, PricedPool(values)) == "0.00001 ETH"


async def test_one_price_in_every_transaction_is_written_once(store):
    values = {await seed_mint(store, 1, minted=4): 40_000 * GWEI, await seed_mint(store, 2): 10_000 * GWEI}

    assert await mint_line(store, PricedPool(values)) == "0.00001 ETH"


async def test_different_prices_are_written_as_a_range(store):
    values = {await seed_mint(store, 1, minted=4): 40_000 * GWEI, await seed_mint(store, 2): 100_000 * GWEI}

    assert await mint_line(store, PricedPool(values)) == "0.00001–0.0001 ETH"


async def test_mixed_mint_shows_the_price_and_the_free_share(store):
    values = {await seed_mint(store, n): 8_800_000 * GWEI for n in (1, 2, 3)}
    values[await seed_mint(store, 4)] = 0

    assert await mint_line(store, PricedPool(values)) == "0.0088 ETH, FREE у 1 из 4"


async def test_mint_paid_by_burning_a_token_is_not_free(store):
    """Hashbits Monster: value = 0, минтер сжигает 320 000 токенов на 0x…dead в той же транзакции."""
    values = {await seed_mint(store, 1): 0}
    await seed_token_transfer(store, 1, 320_000 * 10 ** 18)

    assert await mint_line(store, PricedPool(values)) == "320K PEPE"


async def test_token_payment_is_split_between_the_minted_nfts(store):
    values = {await seed_mint(store, 1, minted=2): 0}
    await seed_token_transfer(store, 1, 10 * 10 ** 18, to=STRANGER)

    assert await mint_line(store, PricedPool(values)) == "5 PEPE"


async def test_eth_and_token_paid_together_are_both_shown(store):
    values = {await seed_mint(store, 1): 8_800_000 * GWEI}
    await seed_token_transfer(store, 1, 5 * 10 ** 18)

    assert await mint_line(store, PricedPool(values)) == "0.0088 ETH · 5 PEPE"


async def test_token_sent_by_someone_else_is_not_a_price(store):
    values = {await seed_mint(store, 1): 0}
    await seed_token_transfer(store, 1, 320_000 * 10 ** 18, sender=STRANGER)

    assert await mint_line(store, PricedPool(values)) == "FREE"


async def test_token_payment_belongs_to_its_own_transaction(store):
    values = {await seed_mint(store, 1): 0, await seed_mint(store, 2): 0}
    await seed_token_transfer(store, 1, 320_000 * 10 ** 18)

    assert await mint_line(store, PricedPool(values)) == "320K PEPE, FREE у 1 из 2"


async def test_several_transfers_of_one_token_add_up(store):
    """Цена и комиссия площадки одним токеном в одной транзакции — это одна цена."""
    values = {await seed_mint(store, 1): 0}
    await seed_token_transfer(store, 1, 300_000 * 10 ** 18)
    await store.events.insert([Event("eth", 1, 1000, tx(1), 91, TOKEN, TRANSFER, word(WALLET), word(STRANGER), None,
                                     "0x" + f"{20_000 * 10 ** 18:064x}", None, 0)])

    assert await mint_line(store, PricedPool(values)) == "320K PEPE"


async def test_zero_token_transfer_is_not_a_price(store):
    values = {await seed_mint(store, 1): 0}
    await seed_token_transfer(store, 1, 0)

    assert await mint_line(store, PricedPool(values)) == "FREE"


async def test_token_without_symbol_is_named_by_address(store):
    values = {await seed_mint(store, 1): 0}
    await seed_token_transfer(store, 1, 320_000 * 10 ** 18)
    pool = PricedPool(values)
    pool.symbol = ""

    assert await mint_line(store, pool) == "320K 0xe3e3…e3e3"


async def test_transaction_without_mints_of_the_collection_is_ignored(store):
    await seed_mint(store, 1, contract="0x" + "d4" * 20)

    assert await Enricher(ctx(store, PricedPool({tx(1): 10 ** 15}))).mint_payments(NFT, [tx(1)]) == []


async def test_token_without_decimals_does_not_make_the_mint_free(store):
    """Сумму в токене без decimals() не оценить — транзакция пропускается, а не записывается в бесплатные."""
    values = {await seed_mint(store, 1): 0}
    await seed_token_transfer(store, 1, 320_000 * 10 ** 18)

    assert await mint_line(store, PricedPool(values, decimals=None)) is None


async def test_transaction_the_rpc_did_not_return_is_skipped(store):
    values = {await seed_mint(store, 1): None, await seed_mint(store, 2): 10_000 * GWEI}

    assert await mint_line(store, PricedPool(values)) == "0.00001 ETH"


async def test_price_check_costs_one_request_per_transaction(store):
    values = {await seed_mint(store, n, minted=3): 30_000 * GWEI for n in (1, 2)}
    pool = PricedPool(values)

    await mint_line(store, pool)

    assert [method for method, _ in pool.calls].count("eth_getTransactionByHash") == 2


async def test_price_is_labelled_with_the_chain_native_coin(store):
    """На Arc платят нативным USDC (18 знаков, как у ETH), и «0.00001 ETH» в строке «Минт» назвало бы чужую монету."""
    values = {await seed_mint(store, 1, minted=4): 40_000 * GWEI}

    assert await mint_line(store, PricedPool(values), chain=native_usdc_chain()) == "0.00001 USDC"

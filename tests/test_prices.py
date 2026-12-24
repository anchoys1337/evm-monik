"""Оценка сумм в долларах: стейблы 1:1, остальное — по агрегатору Chainlink с кэшем на время."""

from __future__ import annotations

from typing import Any

import pytest

from monitor.config_schema import AssetConfig
from monitor.prices import PriceOracle

USDC = "0x" + "11" * 20
WETH = "0x" + "22" * 20
FEED = "0x" + "33" * 20
UNKNOWN = "0x" + "99" * 20


def word(value: int) -> str:
    return f"{value & (2**256 - 1):064x}"


class FakePool:
    """eth_call: decimals() у фида и latestRoundData() с заданной ценой."""

    def __init__(self, answer: int = 3000 * 10**8, feed_decimals: int = 8, fail: bool = False):
        self.answer = answer
        self.feed_decimals = feed_decimals
        self.fail = fail
        self.calls: list[str] = []

    async def call(self, method: str, params: list[Any]) -> Any:
        assert method == "eth_call"
        selector = params[0]["data"][:10]
        self.calls.append(selector)
        if self.fail:
            return None
        if selector == "0x313ce567":                       # decimals()
            return "0x" + word(self.feed_decimals)
        if selector == "0xfeaf968c":                       # latestRoundData()
            return "0x" + word(1) + word(self.answer) + word(0) + word(0) + word(1)
        raise AssertionError(selector)


def assets() -> list[AssetConfig]:
    return [
        AssetConfig(symbol="USDC", address=USDC, decimals=6, stable=True),
        AssetConfig(symbol="WETH", address=WETH, decimals=18, feed=FEED),
    ]


def oracle(pool: FakePool | None = None, ttl_sec: float = 300, now: float = 1000.0) -> PriceOracle:
    clock = {"now": now}
    o = PriceOracle(assets(), pool, ttl_sec=ttl_sec, clock=lambda: clock["now"])
    o._test_clock = clock  # type: ignore[attr-defined]
    return o


async def test_stablecoin_needs_no_rpc():
    pool = FakePool()

    assert await oracle(pool).usd(USDC, 1_500_000) == pytest.approx(1.5)
    assert pool.calls == []


async def test_feed_price_is_applied_with_decimals():
    pool = FakePool(answer=3000 * 10**8)

    assert await oracle(pool).usd(WETH, 2 * 10**18) == pytest.approx(6000.0)


async def test_feed_with_non_standard_decimals():
    pool = FakePool(answer=3000 * 10**18, feed_decimals=18)

    assert await oracle(pool).usd(WETH, 10**18) == pytest.approx(3000.0)


async def test_price_is_cached_within_ttl():
    pool = FakePool()
    o = oracle(pool)

    await o.usd(WETH, 10**18)
    await o.usd(WETH, 10**18)

    assert pool.calls.count("0xfeaf968c") == 1
    assert pool.calls.count("0x313ce567") == 1     # decimals фида не меняются, спрашиваются один раз


async def test_price_is_refreshed_after_ttl():
    pool = FakePool()
    o = oracle(pool, ttl_sec=60)

    await o.usd(WETH, 10**18)
    o._test_clock["now"] += 61
    await o.usd(WETH, 10**18)

    assert pool.calls.count("0xfeaf968c") == 2


async def test_unknown_asset_gives_none():
    assert await oracle(FakePool()).usd(UNKNOWN, 10**18) is None


async def test_negative_or_zero_price_gives_none():
    assert await oracle(FakePool(answer=0)).usd(WETH, 10**18) is None
    assert await oracle(FakePool(answer=-1)).usd(WETH, 10**18) is None


async def test_rpc_failure_gives_none_and_is_not_cached():
    pool = FakePool(fail=True)
    o = oracle(pool)

    assert await o.usd(WETH, 10**18) is None
    assert await o.usd(WETH, 10**18) is None

    assert pool.calls.count("0xfeaf968c") == 2


async def test_oracle_without_pool_still_prices_stablecoins():
    o = PriceOracle(assets(), None)

    assert await o.usd(USDC, 2_000_000) == pytest.approx(2.0)
    assert await o.usd(WETH, 10**18) is None


def test_asset_lookup_is_case_insensitive():
    o = oracle(FakePool())

    assert o.asset(USDC.upper()).symbol == "USDC"
    assert o.asset(UNKNOWN) is None

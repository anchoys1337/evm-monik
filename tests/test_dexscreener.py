"""DexScreener: рынок токена по адресу — капитализация, объём за сутки и ссылка на самую ликвидную пару."""

from __future__ import annotations

import aiohttp
import pytest

from monitor.dexscreener import DexScreenerClient

TOKEN = "0x038f31900fcde52884456a47bbd2bb308bda8064"          # EMBERCAT на Robinhood (живой алерт S14)
TOKEN_CHECKSUM = "0x038F31900FCDE52884456A47bbd2bb308Bda8064"  # так адрес приходит от DexScreener
WETH = "0x0Bd7D308f8E1639FAb988df18A8011f41EAcAD73"
USDG = "0x5fc5360d0400a0fd4f2af552add042d716f1d168"
SIRIUS = "0x3b4A0048a00787A644932cD648Faa043410C163e"
CHAINS = {"robinhood": "robinhood", "eth": "ethereum"}


def pair(base: str, quote: str, *, url: str, liquidity: float | None = 1000.0, volume: float | None = 10.0,
         market_cap: float | None = 472181, fdv: float | None = 472181, symbol: str = "EMBERCAT") -> dict:
    """Пара в форме ответа /token-pairs/v1 (поля сверены с живым ответом 2026-09-13)."""
    return {
        "chainId": "robinhood", "dexId": "uniswap", "url": url, "pairAddress": url.rsplit("/", 1)[-1],
        "baseToken": {"address": base, "name": symbol, "symbol": symbol},
        "quoteToken": {"address": quote, "name": "WETH", "symbol": "WETH"},
        "priceUsd": "0.0004721", "volume": {"h24": volume, "h6": 1.0}, "liquidity": {"usd": liquidity},
        "fdv": fdv, "marketCap": market_cap, "pairCreatedAt": 1789211367000,
    }


@pytest.fixture
async def session():
    async with aiohttp.ClientSession() as s:
        yield s


def client(fake_http, session, *, ttl_sec: float = 600, clock=None) -> DexScreenerClient:
    return DexScreenerClient(session=session, chains=CHAINS, base_url=fake_http.url(""), ttl_sec=ttl_sec,
                             clock=clock or (lambda: 1000.0))


async def test_market_comes_from_the_most_liquid_pair_where_token_is_base(fake_http, session):
    fake_http.queue(200, [
        pair(TOKEN_CHECKSUM, WETH, url="https://dexscreener.com/robinhood/0xsmall", liquidity=900.0, volume=100.0),
        pair(TOKEN_CHECKSUM, WETH, url="https://dexscreener.com/robinhood/0xbig", liquidity=49035.04,
             volume=23313.12),
        # Пара, где токен котируемый: её сделки — тоже оборот токена, но капитализация в ней чужая.
        pair(SIRIUS, TOKEN_CHECKSUM, url="https://dexscreener.com/robinhood/0xquote", liquidity=90000.0,
             volume=500.0, market_cap=1_296_286, symbol="SIRIUS"),
    ], prefix="/token-pairs/v1/")

    market = await client(fake_http, session).token("robinhood", TOKEN)

    assert market is not None
    assert market.url == "https://dexscreener.com/robinhood/0xbig"
    assert market.symbol == "EMBERCAT"
    assert market.market_cap == 472181
    assert market.volume_24h == pytest.approx(100.0 + 23313.12 + 500.0)
    assert fake_http.requests[0]["path"] == f"/token-pairs/v1/robinhood/{TOKEN}"
    assert fake_http.requests[0]["headers"].get("User-Agent")


async def test_token_seen_only_as_quote_has_no_market(fake_http, session):
    """USDG живьём: единственные пары — SIRIUS/USDG и т.п., капитализация в них у SIRIUS ($1.3M). Выдать её за
    капитализацию USDG значило бы соврать, поэтому такой токен считается токеном без своей пары."""
    fake_http.queue(200, [pair(SIRIUS, USDG, url="https://dexscreener.com/robinhood/0xsirius", market_cap=1_296_286,
                               symbol="SIRIUS")], prefix="/token-pairs/v1/")

    assert await client(fake_http, session).token("robinhood", USDG) is None


async def test_nft_without_pairs_is_remembered_for_ttl(fake_http, session):
    now = [1000.0]
    c = client(fake_http, session, ttl_sec=600, clock=lambda: now[0])
    fake_http.queue(200, [], prefix="/token-pairs/v1/")

    assert await c.token("robinhood", TOKEN) is None
    assert await c.token("robinhood", TOKEN) is None
    assert len(fake_http.requests) == 1

    now[0] += 601
    fake_http.queue(200, [], prefix="/token-pairs/v1/")
    await c.token("robinhood", TOKEN)
    assert len(fake_http.requests) == 2                  # пара могла появиться: через TTL спрашиваем снова


async def test_market_is_cached_for_ttl(fake_http, session):
    now = [1000.0]
    c = client(fake_http, session, ttl_sec=600, clock=lambda: now[0])
    fake_http.queue(200, [pair(TOKEN_CHECKSUM, WETH, url="https://dexscreener.com/robinhood/0xbig")],
                    prefix="/token-pairs/v1/")

    first = await c.token("robinhood", TOKEN)
    second = await c.token("robinhood", TOKEN.upper().replace("0X", "0x"))

    assert first == second and first is not None
    assert len(fake_http.requests) == 1


async def test_rate_limit_pauses_requests_and_is_not_remembered(fake_http, session):
    now = [1000.0]
    c = client(fake_http, session, clock=lambda: now[0])
    fake_http.queue(429, {"message": "Too Many Requests"}, prefix="/token-pairs/v1/")

    assert await c.token("robinhood", TOKEN) is None
    assert await c.token("robinhood", USDG) is None
    assert len(fake_http.requests) == 1                  # пауза, а не долбёж

    now[0] += 61
    fake_http.queue(200, [pair(TOKEN_CHECKSUM, WETH, url="https://dexscreener.com/robinhood/0xbig")],
                    prefix="/token-pairs/v1/")
    assert await c.token("robinhood", TOKEN) is not None  # отказ не закэширован как «пар нет»


async def test_server_error_is_not_remembered_as_no_pairs(fake_http, session):
    c = client(fake_http, session)
    fake_http.queue(503, {"message": "unavailable"}, prefix="/token-pairs/v1/")
    fake_http.queue(200, [pair(TOKEN_CHECKSUM, WETH, url="https://dexscreener.com/robinhood/0xbig")],
                    prefix="/token-pairs/v1/")

    assert await c.token("robinhood", TOKEN) is None
    assert await c.token("robinhood", TOKEN) is not None


async def test_chain_without_mapping_costs_nothing(fake_http, session):
    c = DexScreenerClient(session=session, chains={}, base_url=fake_http.url(""))

    assert await c.token("robinhood", TOKEN) is None
    assert fake_http.requests == []


async def test_market_cap_may_be_absent(fake_http, session):
    fake_http.queue(200, [pair(TOKEN_CHECKSUM, WETH, url="https://dexscreener.com/robinhood/0xbig", market_cap=None,
                               fdv=1500.0, volume=None)], prefix="/token-pairs/v1/")

    market = await client(fake_http, session).token("robinhood", TOKEN)

    assert market is not None and market.market_cap is None and market.fdv == 1500.0
    assert market.volume_24h is None


@pytest.mark.parametrize("body", [
    {"pairs": []},
    [1, "x", None],
    [{"baseToken": "not-a-dict", "url": "https://dexscreener.com/robinhood/0x1"}],
    [pair(TOKEN_CHECKSUM, WETH, url="javascript:alert(1)")],
    [dict(pair(TOKEN_CHECKSUM, WETH, url="https://dexscreener.com/robinhood/0x1"), liquidity="много", volume=[1])],
])
async def test_broken_payload_does_not_raise(fake_http, session, body):
    fake_http.queue(200, body, prefix="/token-pairs/v1/")

    market = await client(fake_http, session).token("robinhood", TOKEN)

    assert market is None or market.url.startswith("https://")

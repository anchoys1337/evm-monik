"""OpenSea API v2: коллекция по адресу контракта, floor, картинка. Ключ живёт в заголовке и не попадает в url."""

from __future__ import annotations

import aiohttp
import pytest

from monitor.opensea import Drop, OpenSeaClient

KEY = "test-key-not-a-real-one"
ADDR = "0xca75df55cc9c476db27a7375d1fc8e794cf80721"
CHAINS = {"robinhood": "robinhood", "eth": "ethereum"}

CONTRACT_BODY = {"address": ADDR, "chain": "robinhood", "collection": "hash-cats", "contract_standard": "erc721",
                 "name": "Hashcats"}
COLLECTION_BODY = {"collection": "hash-cats", "name": "Hashcats", "image_url": "https://img/hashcats.png",
                   "opensea_url": "https://opensea.io/collection/hash-cats", "twitter_username": "hashcats_rh",
                   "total_supply": 3468, "project_url": "https://hashcats.xyz/"}
# Форма ответа stats — живая (2026-09-13, 12 коллекций): объём за всё время в total, за сутки — в intervals под
# именем one_day, у каждого свой volume_symbol. sales у OpenSea включает минты, поэтому в алерты не идёт.
STATS_BODY = {"total": {"volume": 705.9, "volume_symbol": "ETH", "sales": 5834, "num_owners": 960,
                        "floor_price": 0.0859, "floor_price_symbol": "ETH"},
              "intervals": [{"interval": "one_day", "volume": 12.5, "volume_symbol": "ETH", "sales": 90},
                            {"interval": "seven_day", "volume": 80.1, "volume_symbol": "ETH", "sales": 610},
                            {"interval": "thirty_day", "volume": 300.2, "volume_symbol": "ETH", "sales": 2400}]}


@pytest.fixture
async def session():
    async with aiohttp.ClientSession() as s:
        yield s


def client(fake_http, session, *, ttl_sec: float = 600, clock=None) -> OpenSeaClient:
    return OpenSeaClient(session=session, api_key=KEY, chains=CHAINS, base_url=fake_http.url("/api/v2"),
                         floor_ttl_sec=ttl_sec, clock=clock or (lambda: 1000.0))


def queue_full(fake_http) -> None:
    fake_http.queue(200, CONTRACT_BODY, prefix="/api/v2/chain/")
    fake_http.queue(200, STATS_BODY, prefix="/api/v2/collections/hash-cats/stats")
    fake_http.queue(200, COLLECTION_BODY, prefix="/api/v2/collections/hash-cats")


async def test_collection_combines_meta_and_floor(fake_http, session):
    queue_full(fake_http)

    info = await client(fake_http, session).collection("robinhood", ADDR)

    assert info is not None
    assert (info.slug, info.name) == ("hash-cats", "Hashcats")
    assert info.image_url == "https://img/hashcats.png"
    assert info.opensea_url == "https://opensea.io/collection/hash-cats"
    assert info.twitter_url == "https://x.com/hashcats_rh"
    assert info.total_supply == 3468
    assert info.project_url == "https://hashcats.xyz/"
    assert (info.floor_price, info.floor_symbol) == (0.0859, "ETH")
    assert info.standard == "erc721"                     # по нему S14 решает, считать ли прогресс минта


async def test_collection_carries_24h_and_total_volume(fake_http, session):
    queue_full(fake_http)

    info = await client(fake_http, session).collection("robinhood", ADDR)

    assert (info.volume_24h, info.volume_total, info.volume_symbol) == (12.5, 705.9, "ETH")


def stats_only(fake_http, stats: dict) -> None:
    fake_http.queue(200, CONTRACT_BODY, prefix="/api/v2/chain/")
    fake_http.queue(200, stats, prefix="/api/v2/collections/hash-cats/stats")
    fake_http.queue(200, COLLECTION_BODY, prefix="/api/v2/collections/hash-cats")


async def test_24h_volume_is_found_by_interval_name_not_position(fake_http, session):
    """Порядок интервалов — не контракт API: по позиции легко взять объём за 30 дней вместо суток."""
    intervals = list(reversed(STATS_BODY["intervals"]))
    stats_only(fake_http, {"total": STATS_BODY["total"], "intervals": intervals})

    info = await client(fake_http, session).collection("robinhood", ADDR)

    assert info.volume_24h == 12.5


async def test_zero_volume_is_data_not_missing(fake_http, session):
    """Живой ducc (eth, 2026-09-13): свежий минт, продаж на вторичке нет — 0 ETH, и это знание, а не пропуск."""
    stats_only(fake_http, {"total": {"volume": 0.0, "volume_symbol": "ETH", "floor_price": 0.6,
                                     "floor_price_symbol": "ETH"},
                           "intervals": [{"interval": "one_day", "volume": 0.0, "volume_symbol": "ETH"}]})

    info = await client(fake_http, session).collection("robinhood", ADDR)

    assert (info.volume_24h, info.volume_total) == (0.0, 0.0)


async def test_stats_without_intervals_keep_total_volume(fake_http, session):
    stats_only(fake_http, {"total": {"volume": 705.9, "volume_symbol": "ETH", "floor_price": 0.0859}})

    info = await client(fake_http, session).collection("robinhood", ADDR)

    assert (info.volume_24h, info.volume_total) == (None, 705.9)


async def test_broken_volume_is_unknown(fake_http, session):
    stats_only(fake_http, {"total": {"volume": "много", "floor_price": 0.0859},
                           "intervals": [{"interval": "one_day", "volume": None}, "мусор"]})

    info = await client(fake_http, session).collection("robinhood", ADDR)

    assert (info.volume_24h, info.volume_total) == (None, None)
    assert info.floor_price == 0.0859


async def test_api_key_goes_in_header_not_in_url(fake_http, session):
    """Ключ — секрет: в query он попал бы в логи прокси и в историю запросов."""
    queue_full(fake_http)

    await client(fake_http, session).collection("robinhood", ADDR)

    for req in fake_http.requests:
        assert KEY not in req["path"] and KEY not in str(req["query"])
        assert req["headers"].get("x-api-key") == KEY


async def test_meta_is_cached_and_stats_are_refetched_after_ttl(fake_http, session):
    now = [1000.0]
    c = client(fake_http, session, ttl_sec=600, clock=lambda: now[0])
    queue_full(fake_http)
    await c.collection("robinhood", ADDR)
    calls = len(fake_http.requests)

    await c.collection("robinhood", ADDR)
    assert len(fake_http.requests) == calls              # всё из кэша

    now[0] += 601
    fake_http.queue(200, {"total": {"floor_price": 0.2, "floor_price_symbol": "ETH", "volume": 710.0},
                          "intervals": [{"interval": "one_day", "volume": 16.6}]},
                    prefix="/api/v2/collections/hash-cats/stats")
    info = await c.collection("robinhood", ADDR)

    assert len(fake_http.requests) == calls + 1          # только stats: объём приходит тем же запросом, что floor
    assert info.floor_price == 0.2
    assert (info.volume_24h, info.volume_total) == (16.6, 710.0)


async def test_chain_without_mapping_costs_nothing(fake_http, session):
    c = OpenSeaClient(session=session, api_key=KEY, chains={}, base_url=fake_http.url("/api/v2"))

    assert await c.collection("robinhood", ADDR) is None
    assert fake_http.requests == []


# Живые ответы 2026-12-24: неизвестный контракт и несуществующий адрес API — оба 404, разница только в коде.
UNKNOWN_CONTRACT = {"errors": [f"Contract with address {ADDR} not found on chain"], "codes": ["NOT_FOUND"]}
NO_SUCH_PATH = {"errors": ["Path does not exist"], "codes": ["PATH_NOT_FOUND"]}


async def test_contract_unknown_to_opensea_is_asked_again_in_ten_minutes(fake_http, session):
    """Карантин отвергнутого алерта — 15 минут: к перепроверке ответ «не знаю» обязан устареть."""
    now = [1000.0]
    fake_http.queue(404, UNKNOWN_CONTRACT, prefix="/api/v2/chain/")
    c = client(fake_http, session, clock=lambda: now[0])

    assert await c.collection("robinhood", ADDR) is None
    now[0] += 599
    assert await c.collection("robinhood", ADDR) is None
    assert c.unknown("robinhood", ADDR) and len(fake_http.requests) == 1

    now[0] += 1
    queue_full(fake_http)
    assert (await c.collection("robinhood", ADDR)).slug == "hash-cats"
    assert not c.unknown("robinhood", ADDR)


@pytest.mark.parametrize(("status", "body"), [
    (500, None), (503, {"errors": ["down"]}), (401, {"errors": ["bad key"]}), (403, None), (404, NO_SUCH_PATH), (404, None)])
async def test_failure_is_not_an_unknown_contract(fake_http, session, caplog, status, body):
    """Иначе сбой OpenSea, мёртвый ключ или переезд API молча съели бы все минты."""
    fake_http.queue(status, body, prefix="/api/v2/chain/")
    c = client(fake_http, session)

    assert await c.collection("robinhood", ADDR) is None
    assert not c.unknown("robinhood", ADDR)
    assert status == 404 or f"HTTP {status}" in caplog.text

    queue_full(fake_http)
    assert await c.collection("robinhood", ADDR) is not None        # отказ не запомнен: спросили снова


async def test_old_unknown_answer_does_not_outlive_a_failure(fake_http, session):
    now = [1000.0]
    fake_http.queue(404, UNKNOWN_CONTRACT, prefix="/api/v2/chain/")
    fake_http.queue(503, None, prefix="/api/v2/chain/")
    c = client(fake_http, session, clock=lambda: now[0])
    await c.collection("robinhood", ADDR)

    now[0] += 600
    assert await c.collection("robinhood", ADDR) is None
    assert not c.unknown("robinhood", ADDR)


async def test_profile_is_read_again_in_an_hour(fake_http, session):
    """Автор вписывает X и сайт уже после минта: из 72 коллекций декабря у 34 последний алерт ушёл без X, у 7 он потом
    появился."""
    now = [1000.0]
    fake_http.queue(200, CONTRACT_BODY, prefix="/api/v2/chain/")
    fake_http.queue(200, STATS_BODY, prefix="/api/v2/collections/hash-cats/stats")
    fake_http.queue(200, {**COLLECTION_BODY, "twitter_username": None}, prefix="/api/v2/collections/hash-cats")
    fake_http.queue(200, COLLECTION_BODY, prefix="/api/v2/collections/hash-cats")
    c = client(fake_http, session, ttl_sec=10 ** 6, clock=lambda: now[0])

    assert (await c.collection("robinhood", ADDR)).twitter_url is None
    now[0] += 3599
    assert (await c.collection("robinhood", ADDR)).twitter_url is None
    now[0] += 1
    assert (await c.collection("robinhood", ADDR)).twitter_url == "https://x.com/hashcats_rh"


async def test_old_profile_stays_while_opensea_is_silent(fake_http, session):
    now = [1000.0]
    queue_full(fake_http)
    fake_http.queue(503, {"errors": ["down"]}, prefix="/api/v2/collections/hash-cats")
    c = client(fake_http, session, ttl_sec=10 ** 6, clock=lambda: now[0])
    await c.collection("robinhood", ADDR)

    now[0] += 3600
    assert (await c.collection("robinhood", ADDR)).name == "Hashcats"


# --- топ сети по объёму за сутки (форма ответа живая, 2026-12-24) ------------------------------------------------

async def test_top_lists_collections_with_their_contracts_on_the_chain(fake_http, session):
    fake_http.queue(200, {"collections": [
        {"collection": "primalsrh", "name": "Primals", "contracts": [{"address": ADDR.upper().replace("X", "x"), "chain": "robinhood"}]},
        {"collection": "both", "contracts": [{"address": "0x" + "11" * 20, "chain": "ethereum"},
                                             {"address": "0x" + "22" * 20, "chain": "robinhood"}]},
        {"collection": "empty", "contracts": None}], "next": "abc"})

    top = await client(fake_http, session).top("robinhood")

    assert top == [("primalsrh", [ADDR]), ("both", ["0x" + "22" * 20]), ("empty", [])]
    (request,) = fake_http.requests
    assert request["path"] == "/api/v2/collections/top"
    assert request["query"] == {"sort_by": "one_day_volume", "chains": "robinhood", "limit": "100"}


async def test_top_is_empty_when_opensea_is_silent_or_has_no_such_chain(fake_http, session):
    fake_http.queue(503, {"errors": ["down"]})
    c = client(fake_http, session)

    assert await c.top("robinhood") == []
    assert await c.top("arc") == []
    assert len(fake_http.requests) == 1


async def test_rate_limit_pauses_further_requests(fake_http, session):
    now = [1000.0]
    fake_http.queue(429, {"detail": "Request was throttled."}, prefix="/api/v2/chain/")
    c = client(fake_http, session, clock=lambda: now[0])

    assert await c.collection("robinhood", ADDR) is None
    assert await c.collection("robinhood", "0x" + "11" * 20) is None
    assert len(fake_http.requests) == 1                  # пауза, а не долбёж

    now[0] += 61
    queue_full(fake_http)
    assert await c.collection("robinhood", ADDR) is not None


async def test_broken_payload_does_not_raise(fake_http, session):
    fake_http.queue(200, {"collection": None}, prefix="/api/v2/chain/")

    assert await client(fake_http, session).collection("robinhood", ADDR) is None


# --- минт на самой OpenSea (GET /drops/{slug}, форма ответа живая, 2026-12-22) -------------------------------

PUBLIC = {"stage_type": "public_sale", "label": "War Time", "start_time": "2026-12-16T21:30:53Z",
          "end_time": "2026-12-31T21:28:53Z"}
PRESALE = {**PUBLIC, "stage_type": "signed_presale", "label": "WL"}


def drop_body(**overrides) -> dict:
    return {"collection_slug": "thug-of-war", "drop_type": "seadrop_v1_erc721", "is_minting": True, "active_stage": PUBLIC,
            "next_stage": None, "stages": [PUBLIC], "total_supply": "322", "max_supply": "564", **overrides}


@pytest.mark.parametrize(("body", "expected"), [
    (drop_body(), Drop(minting=True, allowlist=False, upcoming=False, sold_out=False)),
    (drop_body(active_stage=PRESALE, next_stage=None), Drop(minting=True, allowlist=True, upcoming=False, sold_out=False)),
    (drop_body(is_minting=False, active_stage=None, next_stage=PUBLIC),
     Drop(minting=False, allowlist=False, upcoming=True, sold_out=False)),
    # Primals: разобрана, а стадия в ответе всё ещё «идёт».
    (drop_body(is_minting=False, active_stage=PRESALE, total_supply="6666", max_supply="6666"),
     Drop(minting=False, allowlist=False, upcoming=False, sold_out=True)),
    (drop_body(active_stage=None, total_supply=None, max_supply=None),
     Drop(minting=True, allowlist=False, upcoming=False, sold_out=False)),
    (drop_body(total_supply="12", max_supply="0"), Drop(minting=True, allowlist=False, upcoming=False, sold_out=False)),
    (drop_body(active_stage="мусор", next_stage="мусор", total_supply="много", max_supply=[]),
     Drop(minting=True, allowlist=False, upcoming=False, sold_out=False)),
])
async def test_drop_says_whether_and_for_whom_the_mint_is_open(fake_http, session, body, expected):
    fake_http.queue(200, body)

    assert await client(fake_http, session).drop("thug-of-war") == expected
    assert fake_http.requests[0]["path"] == "/api/v2/drops/thug-of-war"


@pytest.mark.parametrize(("status", "body", "found"), [
    (200, drop_body(), True), (404, {"errors": ["Drop not found"], "code": "DROP_NOT_FOUND"}, False)])
async def test_drop_answer_lives_as_long_as_the_floor(fake_http, session, status, body, found):
    """Стадии сменяются по ходу минта, а дроп у новой коллекции появляется позже неё самой."""
    now = [1000.0]
    fake_http.queue(status, body)
    fake_http.queue(200, drop_body(active_stage=PRESALE))
    c = client(fake_http, session, ttl_sec=600, clock=lambda: now[0])

    first = await c.drop("thug-of-war")
    now[0] += 599
    assert await c.drop("thug-of-war") == first and (first is not None) == found
    assert len(fake_http.requests) == 1
    now[0] += 1
    assert (await c.drop("thug-of-war")).allowlist


async def test_silent_opensea_is_not_an_absent_drop(fake_http, session):
    now = [1000.0]
    fake_http.queue(503, None)
    fake_http.queue(200, drop_body())
    fake_http.queue(503, None)
    c = client(fake_http, session, ttl_sec=600, clock=lambda: now[0])

    assert await c.drop("thug-of-war") is None
    known = await c.drop("thug-of-war")                 # отказ не запомнен: спросили снова
    now[0] += 601
    assert known is not None and await c.drop("thug-of-war") == known

"""HTTP страницы: маршруты, коды ошибок, защита Host/Origin/Content-Type, заголовки, секреты, журнал доступа, порт."""

from __future__ import annotations

import logging

import aiohttp
import pytest
from aiohttp.test_utils import TestClient, TestServer

from monitor.logging_setup import redactor
from monitor.web.server import WebServer, build_app
from tests.test_runner import cfg  # noqa: F401 — фикстура конфига
from tests.test_web_console import C1, NOW, TX, WETH, env, record  # noqa: F401 — env: Console на файловой базе

SECRET = "SECRET-TOKEN-123"


@pytest.fixture
async def client(env, tmp_path, monkeypatch):
    for name, text in (("index.html", "<!doctype html><title>t</title>"), ("app.js", "'use strict';"),
                       ("style.css", "body{}")):
        (tmp_path / name).write_text(text, encoding="utf-8")
    monkeypatch.setattr("monitor.web.server.STATIC_DIR", tmp_path)
    async with TestClient(TestServer(build_app(env.console, redactor(["https://d", SECRET])))) as c:
        yield c


def own_origin(client: TestClient) -> str:
    return f"http://{client.host}:{client.port}"


async def json_of(response) -> dict:
    assert response.content_type == "application/json"
    return await response.json()


async def test_page_files_are_served_with_security_headers(client):
    for path, ctype in (("/", "text/html"), ("/app.js", "application/javascript"), ("/style.css", "text/css")):
        response = await client.get(path)
        assert response.status == 200 and response.content_type == ctype
        assert response.headers["Content-Security-Policy"] == (
            "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
        assert response.headers["X-Frame-Options"] == "DENY"
        assert response.headers["X-Content-Type-Options"] == "nosniff"
        assert response.headers["Referrer-Policy"] == "no-referrer"
        assert response.headers["Cache-Control"] == "no-store"


@pytest.mark.parametrize("host", ["evil.example", "evil.example:8766", "127.0.0.1.nip.io:8766", "localhost.evil:1"])
async def test_foreign_host_is_403_everywhere(client, host):
    for path in ("/", "/api/state"):
        response = await client.get(path, headers={"Host": host})
        assert response.status == 403
        assert (await json_of(response))["error"] == "чужой Host"
        assert "Content-Security-Policy" in response.headers


@pytest.mark.parametrize("host", ["localhost:8766", "[::1]:8766", "127.0.0.1"])
async def test_local_host_names_are_allowed(client, host):
    assert (await client.get("/api/meta", headers={"Host": host})).status == 200


BODY = {"chain": "eth", "contract": C1, "duration_sec": 3600}


@pytest.mark.parametrize("headers", [
    {"Origin": "http://evil.example"},
    {"Origin": "null"},
    {"Origin": "http://127.0.0.1:9"},            # тот же хост, чужой порт — другая локальная страница
    {"Sec-Fetch-Site": "same-site"},
    {"Sec-Fetch-Site": "cross-site"},
])
async def test_mutation_from_another_origin_is_403_and_changes_nothing(client, env, headers):
    response = await client.post("/api/mutes", json=BODY, headers=headers)

    assert response.status == 403
    assert env.blocklist.mute_of(C1) is None


@pytest.mark.parametrize("method, path", [
    ("DELETE", "/api/mutes/" + "f" * 32),
    ("PATCH", "/api/mutes/" + "f" * 32),
    ("PUT", f"/api/ignore-overrides/eth/{WETH}"),
    ("DELETE", "/api/repeats/mint_erc721"),
])
async def test_every_mutating_method_checks_the_origin(client, env, method, path):
    await env.store.signal_settings.set("mint_erc721", 900, NOW)

    response = await client.request(method, path, json={}, headers={"Origin": "http://evil.example"})

    assert response.status == 403
    assert not env.blocklist.is_disabled(WETH)
    assert await env.store.signal_settings.all() == {"mint_erc721": 900}


async def test_same_origin_browser_and_curl_may_mutate(client, env):
    browser = await client.post("/api/mutes", json=BODY,
                                headers={"Origin": own_origin(client), "Sec-Fetch-Site": "same-origin"})
    assert browser.status == 201
    curl = await client.post("/api/mutes", json={**BODY, "contract": "0x" + "33" * 20})
    assert curl.status == 201
    assert env.blocklist.mute_of(C1) is not None


async def test_body_must_be_declared_json(client, env):
    form = await client.post("/api/mutes", data={"chain": "eth"})
    text = await client.post("/api/mutes", data='{"chain": "eth"}', headers={"Content-Type": "text/plain"})

    assert form.status == 415 and text.status == 415
    assert env.blocklist.mute_of(C1) is None


async def test_bad_json_and_huge_body(client):
    bad = await client.post("/api/mutes", data="{nope", headers={"Content-Type": "application/json"})
    huge = await client.post("/api/mutes", data="[" + "1," * 40000 + "1]", headers={"Content-Type": "application/json"})

    assert bad.status == 400 and "JSON" in (await json_of(bad))["error"]
    assert huge.status == 413


async def test_errors_are_json_with_status(client):
    assert (await client.get("/api/alerts", params={"limit": "500"})).status == 400
    assert (await client.delete("/api/mutes/" + "f" * 32)).status == 404
    missing = await client.get("/api/nope")
    assert missing.status == 404 and (await json_of(missing))["error"] == "не найдено"
    wrong = await client.post("/api/state", json={})
    assert wrong.status == 405 and (await json_of(wrong))["error"] == "метод не поддерживается"


async def test_handler_crash_is_a_plain_500(client, env, caplog):
    async def boom():
        raise RuntimeError("деталь-исключения-42")

    env.console.state = boom
    with caplog.at_level(logging.ERROR, logger="monitor.web"):
        response = await client.get("/api/state")

    assert response.status == 500
    assert "деталь-исключения-42" not in (await json_of(response))["error"]
    assert any("/api/state" in r.getMessage() for r in caplog.records)


async def test_every_route_answers(client, env):
    await record(env.store, id="a" * 32, created=NOW - 10, contract=C1)

    for path in ("/api/meta", "/api/alerts", "/api/noisy?hours=24", "/api/mutes", "/api/repeats",
                 "/api/repeats/estimate?signal=mint_erc721&interval_sec=3600", "/api/drops?hours=24",
                 f"/api/contract/eth/{C1}", "/api/logs?after=0", "/api/state"):
        response = await client.get(path)
        assert response.status == 200, (path, await response.text())

    created = await json_of(await client.post("/api/mutes", json=BODY))
    mute_id = created["mute"]["id"]
    patched = await client.patch(f"/api/mutes/{mute_id}", json={"duration_sec": None})
    assert patched.status == 200 and (await json_of(patched))["mute"]["until_ts"] is None
    assert (await client.delete(f"/api/mutes/{mute_id}")).status == 200

    assert (await client.put(f"/api/ignore-overrides/eth/{WETH}", json={"note": "проверить"})).status == 200
    assert env.blocklist.is_disabled(WETH)
    assert (await client.delete(f"/api/ignore-overrides/eth/{WETH}")).status == 200
    assert not env.blocklist.is_disabled(WETH)

    assert (await json_of(await client.put("/api/repeats/mint_erc721", json={"interval_sec": 900})))["source"] == "page"
    assert (await json_of(await client.delete("/api/repeats/mint_erc721")))["source"] == "default"
    assert (await client.put("/api/repeats/estimate", json={"interval_sec": 60})).status == 400


async def test_no_get_response_leaks_a_secret(client, env):
    alert = await record(env.store, id="a" * 32, created=NOW - 10, contract=C1, details={"url": f"x {SECRET} y"},
                         tx_hashes=[TX])
    await env.store.alerts.set_delivery(alert.id, {"discord": {"status": "failed", "attempts": 1,
                                                               "error": f"post https://d/{SECRET}", "at": NOW}})
    env.logs.handle(logging.LogRecord("monitor.x", logging.ERROR, __file__, 1, f"boom {SECRET}", (), None))

    for path in ("/api/meta", "/api/alerts", "/api/noisy", "/api/mutes", "/api/repeats", "/api/drops",
                 f"/api/contract/eth/{C1}", "/api/logs", "/api/state"):
        text = await (await client.get(path)).text()
        assert SECRET not in text and "https://d" not in text, path


async def test_real_server_binds_localhost_logs_no_access_and_refuses_a_busy_port(env, caplog):
    first = WebServer(env.console, port=0)
    await first.start()
    try:
        assert first.url == f"http://127.0.0.1:{first.port}/"
        # Уровень ставится на сам логгер доступа: setup_logging из других тестов поднимает «aiohttp» до WARNING,
        # и без этого проверка молча проходила бы при любом access_log.
        with caplog.at_level(logging.INFO, logger="aiohttp.access"):
            async with aiohttp.ClientSession() as session:
                async with session.get(f"http://127.0.0.1:{first.port}/api/meta") as response:
                    assert response.status == 200
        assert not [r for r in caplog.records if r.name.startswith("aiohttp.access")]

        second = WebServer(env.console, port=first.port)
        with pytest.raises(OSError):
            await second.start()
    finally:
        await first.stop()

from __future__ import annotations

import json

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer


class FakeHttp:
    """Локальный HTTP-сервер: записывает запросы, отдаёт заданные ответы (status, json).

    Ответы берутся сначала из очереди по префиксу пути (by_prefix), затем из общей очереди,
    иначе — 200 {"ok": true}.
    """

    def __init__(self, server: TestServer):
        self.server = server
        self.requests: list[dict] = []
        self.responses: list[tuple[int, dict | None]] = []
        self.by_prefix: dict[str, list[tuple[int, dict | None]]] = {}

    def url(self, path: str = "/") -> str:
        return str(self.server.make_url(path))

    def queue(self, status: int, payload: dict | None = None, prefix: str | None = None) -> None:
        if prefix is None:
            self.responses.append((status, payload))
        else:
            self.by_prefix.setdefault(prefix, []).append((status, payload))

    def next_response(self, path: str) -> tuple[int, dict | None]:
        for prefix, queue in self.by_prefix.items():
            if path.startswith(prefix) and queue:
                return queue.pop(0)
        if self.responses:
            return self.responses.pop(0)
        return 200, {"ok": True}


@pytest.fixture
async def fake_http():
    app = web.Application()
    holder: dict[str, FakeHttp] = {}

    async def handler(request: web.Request) -> web.StreamResponse:
        fake = holder["fake"]
        body = await request.text()
        fake.requests.append({
            "method": request.method,
            "path": request.path,
            "query": dict(request.query),
            "json": json.loads(body) if body else None,
            "headers": dict(request.headers),
        })
        status, payload = fake.next_response(request.path)
        if payload is None:
            return web.Response(status=status)
        return web.json_response(payload, status=status)

    app.router.add_route("*", "/{tail:.*}", handler)
    server = TestServer(app)
    await server.start_server()
    fake = FakeHttp(server)
    holder["fake"] = fake
    try:
        yield fake
    finally:
        await server.close()


@pytest.fixture(autouse=True)
def _drop_monitor_log_handler():
    # setup_logging вешает handler на root; после теста снимаем, чтобы не писать в закрытый capsys-поток.
    yield
    import logging

    root = logging.getLogger()
    for handler in list(root.handlers):
        if getattr(handler, "name", None) == "monitor-stderr":
            root.removeHandler(handler)

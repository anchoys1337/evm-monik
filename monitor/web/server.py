"""HTTP страницы: aiohttp.web в том же event loop, что и монитор. Слушает только 127.0.0.1, пароля нет.

Страница без пароля, значит её адрес доступен любой вкладке браузера. Чужой сайт не прочитает ответ, но отправить
запрос может. Поэтому:
- Host — только локальный: иначе DNS-rebinding (чужой домен резолвится в 127.0.0.1, браузер считает страницу своей);
- меняющие запросы: Origin, если есть, — ровно этот сервер, иначе Sec-Fetch-Site — same-origin/none или его нет
  (curl не шлёт ни того, ни другого); same-site отвергается: это другой порт того же 127.0.0.1;
- у POST/PUT/PATCH — только application/json: обычная форма чужого сайта так не отправит, а JSON с чужого источника
  браузер без предварительного CORS-запроса не пошлёт.
Ответы целиком проходят редакцию секретов: одна точка вместо проверки каждого поля.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any, Callable

from aiohttp import web

from monitor.web.console import Console, ConsoleError

log = logging.getLogger("monitor.web")

HOST = "127.0.0.1"
LOCAL_HOSTS = frozenset({"127.0.0.1", "localhost", "[::1]"})
STATIC_DIR = Path(__file__).with_name("static")
STATIC_FILES = {"/": ("index.html", "text/html"), "/app.js": ("app.js", "application/javascript"),
                "/style.css": ("style.css", "text/css")}
MUTATING = frozenset({"POST", "PUT", "PATCH", "DELETE"})
WITH_BODY = frozenset({"POST", "PUT", "PATCH"})
MAX_BODY = 64 * 1024
SECURITY_HEADERS = {
    "Content-Security-Policy": "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; "
                               "form-action 'none'",
    "X-Frame-Options": "DENY",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store",
}
HTTP_ERRORS = {404: "не найдено", 405: "метод не поддерживается", 413: "тело запроса слишком большое"}


def _host_name(value: str) -> str:
    value = value.strip().lower()
    if value.startswith("["):
        end = value.find("]")
        return value[:end + 1] if end != -1 else value
    return value.split(":", 1)[0]


def _same_origin(request: web.Request) -> bool:
    origin = request.headers.get("Origin")
    if origin is not None:
        return origin.lower() == f"http://{request.host.lower()}"
    return request.headers.get("Sec-Fetch-Site") in (None, "same-origin", "none")


async def _security_headers(request: web.Request, response: web.StreamResponse) -> None:
    for name, value in SECURITY_HEADERS.items():
        response.headers[name] = value


def build_app(console: Console, redact: Callable[[str], str] = lambda text: text) -> web.Application:
    def reply(payload: Any, status: int = 200) -> web.Response:
        text = redact(json.dumps(payload, ensure_ascii=False, default=str))
        return web.Response(text=text, status=status, content_type="application/json", charset="utf-8")

    def error(status: int, message: str) -> web.Response:
        return reply({"error": message}, status)

    @web.middleware
    async def errors(request: web.Request, handler) -> web.StreamResponse:
        try:
            return await handler(request)
        except ConsoleError as exc:
            return error(exc.status, exc.message)
        except web.HTTPException as exc:
            if exc.status < 400:
                raise
            return error(exc.status, HTTP_ERRORS.get(exc.status, exc.reason))
        except Exception:  # noqa: BLE001 — страница не роняет монитор; подробности только в логе
            log.exception("web: %s %s упал", request.method, request.path)
            return error(500, "внутренняя ошибка, подробности в логе монитора")

    @web.middleware
    async def guard(request: web.Request, handler) -> web.StreamResponse:
        host = request.headers.get("Host", "")
        if _host_name(host) not in LOCAL_HOSTS:
            log.warning("web: запрос с чужим Host %r отклонён", host[:100])
            return error(403, "чужой Host")
        if request.method in MUTATING:
            if not _same_origin(request):
                log.warning("web: %s %s не с этой страницы (Origin=%r, Sec-Fetch-Site=%r) отклонён", request.method,
                            request.path, (request.headers.get("Origin") or "")[:100],
                            (request.headers.get("Sec-Fetch-Site") or "")[:40])
                return error(403, "запрос не с этой страницы")
            if request.method in WITH_BODY and request.content_type != "application/json":
                return error(415, "нужен Content-Type: application/json")
        return await handler(request)

    async def body(request: web.Request) -> Any:
        try:
            return json.loads(await request.text())
        except ValueError:
            raise ConsoleError(400, "тело запроса — не JSON") from None

    def query(request: web.Request, *names: str) -> dict[str, str | None]:
        return {name: request.query.get(name) for name in names}

    async def static(request: web.Request) -> web.Response:
        name, content_type = STATIC_FILES[request.path]
        path = STATIC_DIR / name
        if not path.is_file():
            return error(404, "нет файла страницы")
        return web.Response(body=path.read_bytes(), content_type=content_type, charset="utf-8")

    async def meta(request):
        return reply(console.meta())

    async def alerts(request):
        return reply(await console.alerts(**query(request, "chain", "signal", "contract", "q", "before", "since",
                                                  "limit")))

    async def noisy(request):
        return reply(await console.noisy(**query(request, "hours", "limit")))

    async def mutes(request):
        return reply(await console.mutes_view())

    async def mute(request):
        return reply(await console.mute(await body(request)), 201)

    async def update_mute(request):
        return reply(await console.update_mute(request.match_info["id"], await body(request)))

    async def unmute(request):
        return reply(await console.unmute(request.match_info["id"]))

    async def disable_rule(request):
        return reply(await console.disable_rule(request.match_info["chain"], request.match_info["contract"],
                                                await body(request)))

    async def enable_rule(request):
        return reply(await console.enable_rule(request.match_info["chain"], request.match_info["contract"]))

    async def repeats(request):
        return reply(await console.repeats())

    async def estimate(request):
        return reply(await console.estimate(request.query.get("signal"), request.query.get("interval_sec")))

    async def set_repeat(request):
        return reply(await console.set_repeat(request.match_info["signal"], await body(request)))

    async def clear_repeat(request):
        return reply(await console.clear_repeat(request.match_info["signal"]))

    async def drops(request):
        return reply(await console.drops_view(**query(request, "hours", "chain", "contract", "signal", "reason",
                                                      "limit")))

    async def contract(request):
        return reply(await console.contract(request.match_info["chain"], request.match_info["contract"]))

    async def logs(request):
        return reply(console.logs_view(**query(request, "after", "level", "limit")))

    async def state(request):
        return reply(await console.state())

    app = web.Application(middlewares=[errors, guard], client_max_size=MAX_BODY)
    app.on_response_prepare.append(_security_headers)
    router = app.router
    for path in STATIC_FILES:
        router.add_get(path, static)
    router.add_get("/api/meta", meta)
    router.add_get("/api/alerts", alerts)
    router.add_get("/api/noisy", noisy)
    router.add_get("/api/mutes", mutes)
    router.add_post("/api/mutes", mute)
    router.add_patch("/api/mutes/{id}", update_mute)
    router.add_delete("/api/mutes/{id}", unmute)
    router.add_put("/api/ignore-overrides/{chain}/{contract}", disable_rule)
    router.add_delete("/api/ignore-overrides/{chain}/{contract}", enable_rule)
    router.add_get("/api/repeats", repeats)
    router.add_get("/api/repeats/estimate", estimate)
    router.add_put("/api/repeats/{signal}", set_repeat)
    router.add_delete("/api/repeats/{signal}", clear_repeat)
    router.add_get("/api/drops", drops)
    router.add_get("/api/contract/{chain}/{contract}", contract)
    router.add_get("/api/logs", logs)
    router.add_get("/api/state", state)
    return app


class WebServer:
    def __init__(self, console: Console, port: int, *, redact: Callable[[str], str] | None = None):
        self._app = build_app(console, redact or (lambda text: text))
        self._runner: web.AppRunner | None = None
        self.port = port

    @property
    def url(self) -> str:
        return f"http://{HOST}:{self.port}/"

    async def start(self) -> None:
        """Занятый порт — OSError: почти всегда это второй экземпляр монитора, который слал бы дубли."""
        # Журнал доступа выключен: страница опрашивает сервер раз в 5 секунд и залила бы лог.
        runner = web.AppRunner(self._app, access_log=None)
        await runner.setup()
        try:
            await web.TCPSite(runner, HOST, self.port).start()
        except BaseException:
            await runner.cleanup()
            raise
        self._runner = runner
        if self.port == 0:
            self.port = runner.addresses[0][1]
        log.info("страница монитора: %s", self.url)

    async def stop(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None

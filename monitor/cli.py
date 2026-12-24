"""CLI: python -m monitor <command>.

Команды: test-alert, run, import-baseline, backfill-baseline, replay.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import aiohttp

from monitor.alerts.factory import build_pipeline, secrets_of
from monitor.alerts.sinks.telegram import DEFAULT_API_BASE
from monitor.logging_setup import setup_logging
from monitor.models import Alert
from monitor.settings import AppConfig, ChainRuntime, SettingsError, load_settings

log = logging.getLogger("monitor")

ZERO_ADDRESS = "0x" + "00" * 20


def _utc(ts: int | None) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M") if ts is not None else "—"


def find_chain(cfg: AppConfig, slug: str) -> ChainRuntime:
    for chain in cfg.chains:
        if chain.slug == slug:
            return chain
    raise SettingsError(f"сеть '{slug}' не включена: CHAINS={','.join(c.slug for c in cfg.chains)}")


# --- test-alert -----------------------------------------------------------------------------------

def make_test_alert(cfg: AppConfig) -> Alert:
    chain = cfg.chains[0]
    now = int(time.time())
    bucket_seconds = cfg.root.storage.bucket_seconds
    fake_tx = [f"0x{hashlib.sha256(f'test-alert-{i}'.encode()).hexdigest()}" for i in range(2)]
    return Alert(
        chain=chain.slug,
        signal="test_alert",
        contract=chain.cfg.weth or ZERO_ADDRESS,
        bucket_start=now - now % bucket_seconds,
        bucket_seconds=bucket_seconds,
        metric="test_metric",
        value=42,
        mean=10,
        std=5,
        z=6.4,
        tx_hashes=fake_tx,
        flags={"source": "test-alert"},
        details={"Проверка": "каналы доставки работают; tx-ссылки фиктивные"},
        contract_label="WETH" if chain.cfg.weth else None,
    )


def mute_base_for(cfg: AppConfig) -> str | None:
    """Ссылка «Заглушить» как в сообщениях `run`: test-alert заодно показывает, примет ли её канал."""
    web = cfg.root.web
    return f"http://127.0.0.1:{web.port}" if web.enabled and web.mute_links else None


async def run_test_alert(cfg: AppConfig, *, telegram_api_base: str = DEFAULT_API_BASE, timeout_sec: float = 90.0) -> int:
    """Тестовый алерт во все активные каналы. 0 — все доставили, 1 — есть отказы."""
    async with aiohttp.ClientSession() as session:
        pipeline = build_pipeline(cfg, session, telegram_api_base=telegram_api_base, mute_base=mute_base_for(cfg))
        await pipeline.start()
        try:
            deliveries = await pipeline.submit(make_test_alert(cfg))
            assert deliveries is not None  # cooldown не может сработать на первом алерте
            results = await asyncio.wait_for(asyncio.gather(*deliveries.values()), timeout=timeout_sec)
        finally:
            await pipeline.stop()

    print("Тестовый алерт:")
    for result in results:
        line = f"  {result.sink:<10} {result.status:<7} попыток={result.attempts}"
        if result.error:
            line += f"  {result.error}"
        print(line)
    sent = {r.sink for r in results if r.status == "sent"}
    for worker in pipeline.workers:
        mute = worker.sink.mute
        if mute is None or mute.base is None or worker.name not in sent:
            continue
        if mute.enabled:
            print(f"  {worker.name:<10} ссылка «Заглушить» принята — проверьте в канале, что она открывает страницу")
        else:
            print(f"  {worker.name:<10} ссылка «Заглушить» отвергнута — сообщение ушло без неё; в работе монитор "
                  f"до перезапуска шлёт в этот канал без ссылки")
    ok = all(r.status == "sent" for r in results)
    print("Все каналы доставили." if ok else "Есть недоставленные каналы, см. ошибки выше.")
    return 0 if ok else 1


# --- import-baseline ------------------------------------------------------------------------------

async def run_import(cfg: AppConfig, chain_slug: str, file: str) -> int:
    from monitor.baseline.csv_import import ImportError_, import_buckets
    from monitor.runner import KNOWN_SIGNALS
    from monitor.store import Store

    chain = find_chain(cfg, chain_slug)
    store = await Store.open(cfg.db_url)
    try:
        report = await import_buckets(store, chain.slug, Path(file), cfg.root.storage.bucket_seconds, KNOWN_SIGNALS)
    except ImportError_ as exc:
        print(f"Ошибка импорта: {exc}", file=sys.stderr)
        return 2
    finally:
        await store.close()
    print(f"Импорт [{chain.slug}] из {file}: строк={report.rows} контрактов={report.contracts} "
          f"диапазон {_utc(report.first_ts)} – {_utc(report.last_ts)} UTC")
    return 0


# --- import-watchlist -----------------------------------------------------------------------------

async def run_import_watchlist(cfg: AppConfig, chain_slug: str | None, file: str) -> int:
    from monitor.store import Store
    from monitor.watchlist_import import ImportError_, import_watchlist

    # Кошелёк один и тот же во всех EVM-сетях, поэтому по умолчанию список грузится на каждую сеть из CHAINS.
    # Хранится он всё равно по сетям: история касаний у кошелька своя в каждой из них.
    slugs = [find_chain(cfg, chain_slug).slug] if chain_slug else [c.slug for c in cfg.chains]
    store = await Store.open(cfg.db_url)
    try:
        for slug in slugs:
            report = await import_watchlist(store, slug, Path(file))
            total = len(await store.watchlist.list(slug))
            print(f"Watchlist [{slug}] из {file}: загружено {report.rows}, всего в списке {total}")
    except ImportError_ as exc:
        print(f"Ошибка импорта: {exc}", file=sys.stderr)
        return 2
    finally:
        await store.close()
    return 0


# --- clear-watchlist ------------------------------------------------------------------------------

async def run_clear_watchlist(cfg: AppConfig, chain_slug: str | None, *, yes: bool) -> int:
    """Импорт только добавляет и обновляет, поэтому список очищается отдельно.
    Работающий монитор увидит пустой список за минуту: S14 перечитывает его по TTL, перезапуск не нужен."""
    from monitor.store import Store

    # Как и импорт: без --chain — все сети из CHAINS.
    slugs = [find_chain(cfg, chain_slug).slug] if chain_slug else [c.slug for c in cfg.chains]
    store = await Store.open(cfg.db_url)
    try:
        sizes = {slug: len(await store.watchlist.list(slug)) for slug in slugs}
        print("Watchlist сейчас: " + ", ".join(f"[{slug}] {n}" for slug, n in sizes.items()))
        if not yes:
            answer = input("Удалить эти кошельки и их касания за окно S14? [y/N] ").strip().lower()
            if answer not in ("y", "yes", "д", "да"):
                print("Отменено, ничего не удалено.")
                return 1
        for slug in slugs:
            removed = await store.watchlist.clear(slug)
            print(f"Watchlist [{slug}]: удалено {removed}")
    finally:
        await store.close()
    return 0


# --- backfill-baseline ----------------------------------------------------------------------------

async def run_backfill(cfg: AppConfig, chain_slug: str, from_block: int, to_block: int, *, yes: bool, dry_run: bool) -> int:
    from monitor.baseline.backfill import backfill, estimate_backfill
    from monitor.rpc import RpcStats
    from monitor.rpc.errors import RpcError, RpcUnavailable
    from monitor.runner import activity_mode_for, build_pools, mint_enabled, verify_chain_ids
    from monitor.store import Store
    from monitor.topics import ingest_topics, topic0

    chain = find_chain(cfg, chain_slug)
    if to_block < from_block:
        raise SettingsError(f"--to ({to_block}) меньше --from ({from_block})")
    estimate = estimate_backfill(chain, from_block, to_block)
    print(f"Backfill [{chain.slug}] блоки {from_block}–{to_block}: {estimate.blocks} блоков, ~{estimate.total} запросов "
          f"(eth_getLogs={estimate.getlogs_calls}, eth_getBlockByNumber={estimate.getblock_calls})")
    if dry_run:
        return 0
    if not yes:
        answer = input("Продолжить? [y/N] ").strip().lower()
        if answer not in ("y", "yes", "д", "да"):
            print("Отменено.")
            return 1

    stats = RpcStats()
    pools = build_pools(cfg, stats)
    store = await Store.open(cfg.db_url)
    try:
        await verify_chain_ids([chain], pools, stats)

        def progress(done: int, total: int) -> None:
            print(f"  {done}/{total} блоков", flush=True)

        try:
            report = await backfill(
                chain, pools[chain.slug], store, ingest_topics(cfg.root, chain.cfg), from_block, to_block,
                bucket_seconds=cfg.root.storage.bucket_seconds, activity_mode=activity_mode_for(cfg, chain),
                mint=mint_enabled(cfg), transfer_topic0=topic0("Transfer"), on_progress=progress,
            )
        except (RpcUnavailable, RpcError) as exc:
            print(f"Прервано: {exc}", file=sys.stderr)
            print("  " + stats.report(chain.slug), file=sys.stderr)
            return 1
    finally:
        await store.close()
        for pool in pools.values():
            await pool.close()
    print(f"Готово: блоков={report.blocks} событий={report.events} бакетов={report.buckets} "
          f"диапазон {_utc(report.first_ts)} – {_utc(report.last_ts)} UTC")
    print("  " + stats.report(chain.slug))
    return 0


# --- парсер ----------------------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m monitor", description="EVM Activity Monitor")
    parser.add_argument("--env", default=".env", help="путь к .env (по умолчанию ./.env)")
    parser.add_argument("--config", default="config.yaml", help="путь к config.yaml")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("test-alert", help="отправить тестовый алерт во все активные каналы")
    run = sub.add_parser("run", help="мониторинг сетей из CHAINS: ingest, агрегация, детекторы, алерты, страница")
    run.add_argument("--no-web", action="store_true", help="не поднимать страницу монитора на этот запуск")

    imp = sub.add_parser("import-baseline", help="загрузить готовые бакеты из CSV (bucket_start,contract,signal,value)")
    imp.add_argument("--chain", required=True)
    imp.add_argument("--file", required=True)

    iw = sub.add_parser("import-watchlist", help="загрузить отслеживаемые кошельки из CSV (address[,label][,source])")
    iw.add_argument("--chain", help="по умолчанию — все сети из CHAINS")
    iw.add_argument("--file", required=True)

    cw = sub.add_parser("clear-watchlist", help="очистить список отслеживаемых кошельков (с их касаниями за окно S14)")
    cw.add_argument("--chain", help="по умолчанию — все сети из CHAINS")
    cw.add_argument("--yes", action="store_true", help="не спрашивать подтверждения")

    bf = sub.add_parser("backfill-baseline", help="построить бакеты за диапазон блоков через RPC (с оценкой стоимости)")
    bf.add_argument("--chain", required=True)
    bf.add_argument("--from", dest="from_block", type=int, required=True)
    bf.add_argument("--to", dest="to_block", type=int, required=True)
    bf.add_argument("--yes", action="store_true", help="не спрашивать подтверждения")
    bf.add_argument("--dry-run", action="store_true", help="только оценка стоимости")

    rp = sub.add_parser("replay", help="прогон истории через те же детекторы; алерты в stdout или --send в каналы")
    rp.add_argument("--chain", required=True)
    rp.add_argument("--from", dest="from_block", type=int, required=True)
    rp.add_argument("--to", dest="to_block", type=int, required=True)
    rp.add_argument("--send", action="store_true", help="слать алерты в реальные каналы, а не в stdout")
    rp.add_argument("--baseline-file", help="CSV с бакетами для baseline (формат import-baseline)")
    rp.add_argument("--db", help="DB_URL для состояния прогона (по умолчанию ./replay_<chain>_<from>-<to>.db)")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        cfg = load_settings(env_file=args.env, yaml_path=args.config)
    except SettingsError as exc:
        print(f"Ошибка конфигурации: {exc}", file=sys.stderr)
        return 2

    setup_logging(cfg.log_level, secrets=secrets_of(cfg))
    for warning in cfg.warnings:
        log.warning(warning)

    try:
        if args.command == "test-alert":
            return asyncio.run(run_test_alert(cfg))
        if args.command == "run":
            from monitor.runner import run_command

            return asyncio.run(run_command(cfg, web=not args.no_web))
        if args.command == "import-baseline":
            return asyncio.run(run_import(cfg, args.chain, args.file))
        if args.command == "import-watchlist":
            return asyncio.run(run_import_watchlist(cfg, args.chain, args.file))
        if args.command == "clear-watchlist":
            return asyncio.run(run_clear_watchlist(cfg, args.chain, yes=args.yes))
        if args.command == "backfill-baseline":
            return asyncio.run(run_backfill(cfg, args.chain, args.from_block, args.to_block, yes=args.yes,
                                            dry_run=args.dry_run))
        if args.command == "replay":
            from monitor.replay import run_replay_command

            return asyncio.run(run_replay_command(cfg, find_chain(cfg, args.chain), args.from_block, args.to_block,
                                                  send=args.send, baseline_file=args.baseline_file, db_url=args.db))
    except SettingsError as exc:
        print(f"Ошибка конфигурации: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        log.info("остановлено по Ctrl+C")
        return 130
    return 2

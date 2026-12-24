"""replay: прогон диапазона блоков через те же ingest → rollup → детекторы → pipeline.

Состояние живёт в отдельной БД (replay_<chain>_<from>-<to>.db), алерты печатаются в stdout; --send шлёт в каналы.
Baseline для S1/S2 берётся из бакетов самого прогона (первые 12 бакетов диапазона — разогрев) и/или из
--baseline-file. S3 от baseline не зависит и срабатывает сразу. Ограничение stale_after в replay не действует.
"""

from __future__ import annotations

import dataclasses
import html
import logging
import re
import sys
from collections import Counter
from dataclasses import dataclass
from typing import Callable

import aiohttp

from monitor.alerts.factory import build_pipeline, links_for
from monitor.alerts.format import ExplorerLinks, format_telegram
from monitor.alerts.pipeline import AlertPipeline, SinkWorker
from monitor.alerts.sinks.base import Sink
from monitor.baseline.backfill import estimate_backfill
from monitor.ingest.chain import ChainIngester, RpcLike
from monitor.ingest.normalize import to_int
from monitor.models import Alert, Event
from monitor.rpc import RpcStats
from monitor.rpc.errors import RpcError, RpcUnavailable
from monitor.settings import AppConfig, ChainRuntime, SettingsError
from monitor.store import Store
from monitor.topics import ingest_topics

log = logging.getLogger("monitor.replay")

_TAG_RE = re.compile(r"<[^>]+>")


@dataclass
class ReplayReport:
    blocks: int
    events: int
    alerts: dict[str, int]
    first_ts: int | None
    last_ts: int | None


class PrintSink(Sink):
    """Канал для replay: тот же текст, что уходит в Telegram, но без HTML — в stdout."""

    name = "stdout"

    def __init__(self, links: Callable[[str], ExplorerLinks] | None = None, tx_links: int = 3):
        self._links = links or (lambda chain: ExplorerLinks(tx="{}", address="{}"))
        self._tx_links = tx_links

    async def send(self, alert: Alert) -> None:
        text = html.unescape(_TAG_RE.sub("", format_telegram(alert, self._links(alert.chain), tx_links=self._tx_links)))
        print("─" * 60 + "\n" + text, flush=True)


async def replay_range(cfg: AppConfig, chain: ChainRuntime, pool: RpcLike, store: Store, pipeline: AlertPipeline,
                       session: aiohttp.ClientSession | None, from_block: int, to_block: int, *,
                       on_progress: Callable[[int, int], None] | None = None) -> ReplayReport:
    from monitor.runner import Runner

    runner = Runner(dataclasses.replace(cfg, chains=[chain]), store, {chain.slug: pool}, pipeline, RpcStats())
    (engine,) = runner.build_engines(session, stale_after_sec=None)
    counter: Counter[str] = Counter()

    async def on_events(events: list[Event]) -> None:
        for alert in await engine.on_events(events):
            counter[alert.signal] += 1

    ingester = ChainIngester(chain, pool, store, ingest_topics(cfg.root, chain.cfg), on_events=on_events)
    header = await pool.call("eth_getBlockByNumber", [hex(to_block), False])
    if not header:
        raise RuntimeError(f"[{chain.slug}] блок {to_block} не найден")
    head_ts = to_int(header["timestamp"])

    total = to_block - from_block + 1
    events = 0
    cur = from_block
    while cur <= to_block:
        end = min(to_block, cur + chain.cfg.catchup_chunk_blocks - 1)
        events += await ingester.process_range(cur, end, head_number=to_block, head_ts=head_ts)
        for alert in await engine.tick():
            counter[alert.signal] += 1
        await engine.on_tick(end)
        cur = end + 1
        if on_progress is not None:
            on_progress(cur - from_block, total)

    row = await store.db.fetchone(
        "SELECT MIN(block_ts) AS t0, MAX(block_ts) AS t1 FROM events WHERE chain = ? AND block_number >= ? AND block_number <= ?",
        (chain.slug, from_block, to_block),
    )
    first_ts = int(row["t0"]) if row and row["t0"] is not None else None
    last_ts = int(row["t1"]) if row and row["t1"] is not None else None
    return ReplayReport(blocks=total, events=events, alerts=dict(counter), first_ts=first_ts, last_ts=last_ts)


async def run_replay_command(cfg: AppConfig, chain: ChainRuntime, from_block: int, to_block: int, *, send: bool,
                             baseline_file: str | None, db_url: str | None) -> int:
    from monitor.baseline.csv_import import ImportError_, import_buckets
    from monitor.runner import KNOWN_SIGNALS, build_pools, verify_chain_ids

    if to_block < from_block:
        raise SettingsError(f"--to ({to_block}) меньше --from ({from_block})")
    estimate = estimate_backfill(chain, from_block, to_block)
    db_url = db_url or f"sqlite:///./replay_{chain.slug}_{from_block}-{to_block}.db"
    print(f"Replay [{chain.slug}] блоки {from_block}–{to_block}: {estimate.blocks} блоков, ~{estimate.total} запросов; "
          f"БД {db_url}; алерты → {'каналы' if send else 'stdout'}")

    store = await Store.open(db_url)
    stats = RpcStats()
    pools = build_pools(cfg, stats)
    try:
        if baseline_file:
            try:
                from pathlib import Path

                report = await import_buckets(store, chain.slug, Path(baseline_file), cfg.root.storage.bucket_seconds, KNOWN_SIGNALS)
            except ImportError_ as exc:
                print(f"Ошибка импорта baseline: {exc}", file=sys.stderr)
                return 2
            print(f"Baseline: строк={report.rows} контрактов={report.contracts}")
        await verify_chain_ids([chain], pools, stats)
        async with aiohttp.ClientSession() as session:
            if send:
                pipeline = build_pipeline(cfg, session)
            else:
                pipeline = AlertPipeline([SinkWorker(PrintSink(links_for(cfg), cfg.root.alerts.tx_links))],
                                         cooldown_sec=cfg.root.alerts.cooldown_sec)
            await pipeline.start()
            try:
                result = await replay_range(
                    cfg, chain, pools[chain.slug], store, pipeline, session, from_block, to_block,
                    on_progress=lambda done, total: print(f"  {done}/{total} блоков", flush=True),
                )
            except (RpcUnavailable, RpcError) as exc:
                print(f"Прервано: {exc}", file=sys.stderr)
                print("  " + stats.report(chain.slug), file=sys.stderr)
                return 1
            finally:
                await pipeline.stop()
    finally:
        await store.close()
        for pool in pools.values():
            await pool.close()

    alerts = ", ".join(f"{k}={v}" for k, v in sorted(result.alerts.items())) or "нет"
    print(f"Готово: блоков={result.blocks} событий={result.events} алертов: {alerts}")
    print("  " + stats.report(chain.slug))
    return 0

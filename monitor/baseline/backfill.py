"""backfill-baseline: история бакетов через RPC. Запасной путь (основной — import-baseline из CSV).

Стоимость считается заранее: батчи eth_getLogs, заголовки-якоря, на block path — полный блок на каждый блок.
События пишутся в ту же БД (их подчистит TTL), chain_state не трогается, бакеты закрываются с source=backfill.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from typing import Callable

from monitor.aggregate.rollup import Rollup
from monitor.ingest.chain import ChainIngester, RpcLike
from monitor.ingest.normalize import to_int
from monitor.settings import ChainRuntime
from monitor.store import Store

log = logging.getLogger("monitor.backfill")


@dataclass(frozen=True)
class BackfillEstimate:
    blocks: int
    chunks: int
    getlogs_calls: int
    getblock_calls: int

    @property
    def total(self) -> int:
        return self.getlogs_calls + self.getblock_calls


@dataclass(frozen=True)
class BackfillReport:
    blocks: int
    events: int
    buckets: int
    first_ts: int | None
    last_ts: int | None


def estimate_backfill(chain: ChainRuntime, from_block: int, to_block: int) -> BackfillEstimate:
    blocks = to_block - from_block + 1
    chunks = math.ceil(blocks / chain.cfg.catchup_chunk_blocks)
    logs = "logs" in chain.ingest
    block_path = "block" in chain.ingest
    getlogs = chunks if logs else 0
    getblock = (blocks if block_path else chunks) + 1   # полные блоки либо якорь на батч; +1 заголовок конца диапазона
    return BackfillEstimate(blocks=blocks, chunks=chunks, getlogs_calls=getlogs, getblock_calls=getblock)


async def backfill(chain: ChainRuntime, pool: RpcLike, store: Store, topics: list[str], from_block: int, to_block: int, *,
                   bucket_seconds: int, activity_mode: str | None, mint: bool, transfer_topic0: str,
                   on_progress: Callable[[int, int], None] | None = None) -> BackfillReport:
    header = await pool.call("eth_getBlockByNumber", [hex(to_block), False])
    if not header:
        raise RuntimeError(f"[{chain.slug}] блок {to_block} не найден")
    head_ts = to_int(header["timestamp"])

    ingester = ChainIngester(chain, pool, store, topics, persist_state=False)
    blocks_total = to_block - from_block + 1
    events = 0
    cur = from_block
    while cur <= to_block:
        end = min(to_block, cur + chain.cfg.catchup_chunk_blocks - 1)
        events += await ingester.process_range(cur, end, head_number=to_block, head_ts=head_ts)
        cur = end + 1
        if on_progress is not None:
            on_progress(cur - from_block, blocks_total)

    row = await store.db.fetchone(
        "SELECT MIN(block_ts) AS t0, MAX(block_ts) AS t1 FROM events WHERE chain = ? AND block_number >= ? AND block_number <= ?",
        (chain.slug, from_block, to_block),
    )
    first_ts = int(row["t0"]) if row and row["t0"] is not None else None
    last_ts = int(row["t1"]) if row and row["t1"] is not None else None
    buckets = []
    if first_ts is not None and last_ts is not None:
        rollup = Rollup(store, chain.slug, bucket_seconds, activity_mode, mint, transfer_topic0)
        buckets = await rollup.rollup_range(first_ts, last_ts, source="backfill")
    log.info("[%s] backfill %d–%d: событий=%d бакетов=%d (крайние бакеты диапазона могут быть неполными)",
             chain.slug, from_block, to_block, events, len(buckets))
    return BackfillReport(blocks=blocks_total, events=events, buckets=len(buckets), first_ts=first_ts, last_ts=last_ts)

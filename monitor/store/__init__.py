"""Хранилище: фасад над БД и репозиториями таблиц."""

from __future__ import annotations

from monitor.store.alerts import AlertsRepo
from monitor.store.block_gas import BlockGasRepo
from monitor.store.buckets import BaselinesRepo, BucketsRepo
from monitor.store.chain_state import ChainState, ChainStateRepo
from monitor.store.contracts_meta import ContractsMetaRepo
from monitor.store.db import Database
from monitor.store.drops import DropRow, DropsRepo
from monitor.store.events import EventsRepo
from monitor.store.live_cards import LiveCardsRepo
from monitor.store.mint_progress import MintProgress, MintProgressRepo
from monitor.store.mutes import IgnoreOverride, Mute, MutesRepo
from monitor.store.pending_pools import PendingPool, PendingPoolsRepo
from monitor.store.signal_settings import SignalSettingsRepo
from monitor.store.wallets_meta import WalletMeta, WalletsMetaRepo
from monitor.store.watchlist import WalletCluster, WatchlistEntry, WatchlistRepo


class Store:
    def __init__(self, db: Database):
        self.db = db
        self.chain_state = ChainStateRepo(db)
        self.events = EventsRepo(db)
        self.alerts = AlertsRepo(db)
        self.buckets = BucketsRepo(db)
        self.baselines = BaselinesRepo(db)
        self.contracts_meta = ContractsMetaRepo(db)
        self.pending_pools = PendingPoolsRepo(db)
        self.wallets_meta = WalletsMetaRepo(db)
        self.watchlist = WatchlistRepo(db)
        self.block_gas = BlockGasRepo(db)
        self.mint_progress = MintProgressRepo(db)
        self.mutes = MutesRepo(db)
        self.signal_settings = SignalSettingsRepo(db)
        self.drops = DropsRepo(db)
        self.live_cards = LiveCardsRepo(db)

    @classmethod
    async def open(cls, db_url: str) -> "Store":
        db = await Database.open(db_url)
        try:
            await db.migrate()
        except BaseException:
            await db.close()  # иначе поток aiosqlite не даст процессу завершиться
            raise
        return cls(db)

    def transaction(self):
        return self.db.transaction()

    async def close(self) -> None:
        await self.db.close()


__all__ = ["ChainState", "DropRow", "IgnoreOverride", "Mute", "PendingPool", "Store", "WalletMeta", "WalletCluster",
    "WatchlistEntry"]

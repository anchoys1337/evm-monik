"""Сборка каналов и pipeline из AppConfig."""

from __future__ import annotations

import asyncio
import time
from typing import Awaitable, Callable

import aiohttp

from monitor.alerts.format import ExplorerLinks
from monitor.alerts.live import LiveCards
from monitor.alerts.pipeline import AlertPipeline, SinkWorker
from monitor.alerts.repeats import RepeatPolicy
from monitor.alerts.sinks.base import Sink
from monitor.alerts.sinks.discord import DiscordSink
from monitor.alerts.sinks.telegram import DEFAULT_API_BASE, TelegramSink
from monitor.logging_setup import redactor
from monitor.models import Alert
from monitor.settings import AppConfig
from monitor.store.live_cards import LiveCardsRepo

_NO_EXPLORER = ExplorerLinks(tx="{}", address="{}")


def links_for(cfg: AppConfig) -> Callable[[str], ExplorerLinks]:
    table = {
        slug: ExplorerLinks(tx=chain.explorer.tx, address=chain.explorer.address)
        for slug, chain in cfg.root.chains.items()
    }

    def resolve(chain: str) -> ExplorerLinks:
        return table.get(chain, _NO_EXPLORER)

    return resolve


def network_names(cfg: AppConfig) -> dict[str, str]:
    """Имена сетей для карточек. «Robinhood Chain» — просто «Robinhood»: слово Chain ничего не добавляет."""
    return {slug: chain.name.removesuffix(" Chain") for slug, chain in cfg.root.chains.items()}


def secrets_of(cfg: AppConfig) -> list[str]:
    """Всё, что не должно попасть в логи: токены каналов и RPC URL (ключи провайдеров живут в пути)."""
    secrets: list[str] = []
    if cfg.channels.telegram:
        secrets.append(cfg.channels.telegram.bot_token)
    if cfg.channels.discord:
        secrets.append(cfg.channels.discord.webhook_url)
    for chain in cfg.chains:
        secrets.extend(chain.rpc_http)
        secrets.extend(chain.rpc_ws)
    return secrets


def build_sinks(cfg: AppConfig, session: aiohttp.ClientSession, *, telegram_api_base: str = DEFAULT_API_BASE,
                mute_base: str | None = None, live_cards: LiveCardsRepo | None = None) -> list[Sink]:
    """live_cards — где помнить сообщения для правки на месте; без него (test-alert) каждое сообщение новое."""
    resolve = links_for(cfg)
    alerts = cfg.root.alerts
    sinks: list[Sink] = []
    if cfg.channels.telegram:
        sinks.append(TelegramSink(cfg.channels.telegram, resolve, session, tx_links=alerts.tx_links,
                                  api_base=telegram_api_base, mute_base=mute_base))
    if cfg.channels.discord:
        live = None
        if live_cards is not None and alerts.live_cards.signals:
            live = LiveCards(live_cards, frozenset(alerts.live_cards.signals), alerts.live_cards.revive_after_sec)
        sinks.append(DiscordSink(cfg.channels.discord, resolve, session, colors=alerts.discord_colors,
                                 networks=network_names(cfg), mute_base=mute_base, live=live,
                                 push_text_sec=alerts.push_text_sec))
    return sinks


def build_pipeline(cfg: AppConfig, session: aiohttp.ClientSession, *, telegram_api_base: str = DEFAULT_API_BASE,
                   last_sent: dict[tuple[str, str, str], float] | None = None,
                   on_accepted: Callable[[Alert], Awaitable[None]] | None = None,
                   repeat_count: Callable[[tuple[str, str, str], float], Awaitable[int]] | None = None,
                   policy: RepeatPolicy | None = None,
                   on_dropped: Callable[[Alert, str, str], None] | None = None,
                   on_delivered: Callable[[str, dict], Awaitable[None]] | None = None,
                   mute_base: str | None = None, live_cards: LiveCardsRepo | None = None,
                   ) -> AlertPipeline:
    alerts_cfg = cfg.root.alerts
    intervals = {"telegram": alerts_cfg.telegram_min_interval_sec, "discord": alerts_cfg.discord_min_interval_sec}
    redact = redactor(secrets_of(cfg))
    workers = [
        SinkWorker(sink, max_attempts=alerts_cfg.max_attempts, min_interval_sec=intervals.get(sink.name, 0.0),
                   clock=time.monotonic, sleep=asyncio.sleep, redact=redact)
        for sink in build_sinks(cfg, session, telegram_api_base=telegram_api_base, mute_base=mute_base,
                                live_cards=live_cards)
    ]
    return AlertPipeline(workers, cooldown_sec=alerts_cfg.cooldown_sec, last_sent=last_sent,
                         on_accepted=on_accepted, suppress_cooldown_sec=alerts_cfg.suppress_cooldown_sec,
                         repeat_cooldown_sec=alerts_cfg.repeat_cooldown_sec, repeat_count=repeat_count,
                         repeat_window_sec=alerts_cfg.repeat_window_sec,
                         cooldown_overrides=alerts_cfg.cooldown_overrides, policy=policy, on_dropped=on_dropped,
                         on_delivered=on_delivered)

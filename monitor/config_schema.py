"""Pydantic-схема config.yaml. Ключи с опечатками отвергаются (extra=forbid), адреса нормализуются в lowercase."""

from __future__ import annotations

import re
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

_ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")


def _normalize_address(value: str) -> str:
    if not isinstance(value, str) or not _ADDRESS_RE.match(value):
        raise ValueError(f"не похоже на EVM-адрес: {value!r}")
    return value.lower()


Address = Annotated[str, AfterValidator(_normalize_address)]
IngestMode = Literal["block", "logs"]

# Все сигналы, которые может нести алерт. Нужны, чтобы опечатка в chains.<slug>.ignore не превращалась в молча
# не работающий фильтр.
SIGNALS = frozenset({
    "contract_activity", "mint_erc20", "mint_erc721", "approval_spike", "liquidations",
    "new_pool", "liquidity_removal", "watchlist_first_touch", "fresh_wallet_cluster", "dormant_wallet",
    "flash_loan", "gas_spike", "admin_upgraded", "admin_ownership", "admin_paused", "identical_deposits",
    "watchlist_cluster", "inscriptions",
})


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class StorageConfig(_Strict):
    events_ttl_hours: int = Field(default=48, ge=1)
    bucket_seconds: int = Field(default=300, ge=60)
    rollup_interval_sec: int = Field(default=60, ge=5)


class RpcConfig(_Strict):
    # Провайдеры отвечают «Unable to complete request at this time» вперемешку с успехами: одной попытки мало,
    # особенно когда endpoint на сеть один и переключаться некуда.
    retries: int = Field(default=2, ge=0, le=5)
    retry_backoff_sec: float = Field(default=0.5, ge=0)
    timeout_sec: float = Field(default=20, gt=0)
    unhealthy_after_errors: int = Field(default=3, ge=1)
    unhealthy_minutes: float = Field(default=5, gt=0)
    ws_reconcile_blocks: int = Field(default=100, ge=1)
    stats_log_interval_sec: int = Field(default=600, ge=10)


class EtherscanConfig(_Strict):
    base_url: str = "https://api.etherscan.io/v2/api"
    rps: float = Field(default=4, gt=0)


# Чьи карточки можно обновлять на месте: у обоих повтор — те же числа, только свежее. У остальных сигналов каждое
# сообщение несёт новость (новый кошелёк, новая волна), и правка без уведомления её спрятала бы.
LIVE_CARD_SIGNALS = ("mint_erc721", "gas_spike")


class LiveCardsConfig(_Strict):
    """Повтор не шлёт новое сообщение, а обновляет прежнюю карточку."""

    signals: list[str] = Field(default_factory=list)      # пусто — каждое сообщение новое
    revive_after_sec: int = Field(default=21600, ge=0)    # столько тишины — и следующий алерт снова новость

    @model_validator(mode="after")
    def _known_signals(self) -> "LiveCardsConfig":
        wrong = sorted(set(self.signals) - set(LIVE_CARD_SIGNALS))
        if wrong:
            raise ValueError(f"alerts.live_cards.signals: {', '.join(wrong)} — на месте обновляются только "
                             f"{', '.join(LIVE_CARD_SIGNALS)}")
        return self


class AlertsConfig(_Strict):
    # Повторное срабатывание того же ключа: приходит чаще обычного cooldown и помечается в заголовке.
    repeat_cooldown_sec: int = Field(default=300, ge=0)
    repeat_window_sec: int = Field(default=86400, ge=60)
    cooldown_sec: int = Field(default=1800, ge=0)
    # Сколько молчать про ключ, который обогащение отвергло (EOA-цель, мало свежих кошельков): проверка стоит
    # запросов, а бакет пересчитывается каждую минуту. По умолчанию — как cooldown.
    suppress_cooldown_sec: int | None = Field(default=None, ge=0)
    stale_after_sec: int = Field(default=3600, ge=0)   # в live не алертить по бакетам старше (0 = без ограничения)
    tx_links: int = Field(default=3, ge=0)
    max_attempts: int = Field(default=5, ge=1)
    telegram_min_interval_sec: float = Field(default=1.0, ge=0)
    discord_min_interval_sec: float = Field(default=2.0, ge=0)
    discord_colors: dict[str, int] = Field(default_factory=dict)
    # Сигналы, у которых свой cooldown. Нужно там, где повтор — это и есть смысл сообщения: S14 присылает
    # «уже 2 кошелька», «уже 5», и глушить это общим получасовым cooldown нельзя. Дедуп там внутри детектора.
    cooldown_overrides: dict[str, int] = Field(default_factory=dict)
    live_cards: LiveCardsConfig = Field(default_factory=LiveCardsConfig)
    # Сколько секунд текст для пуша остаётся в сообщении Discord (monitor/alerts/sinks/discord.py); None — навсегда.
    push_text_sec: float | None = Field(default=10, gt=0, le=300)

    @model_validator(mode="after")
    def _known_signals(self) -> "AlertsConfig":
        unknown = sorted(set(self.cooldown_overrides) - SIGNALS)
        if unknown:
            raise ValueError(f"alerts.cooldown_overrides: неизвестные сигналы: {', '.join(unknown)}")
        return self


class OpenSeaConfig(_Strict):
    """OpenSea API v2 (S14). Работает только когда в .env есть OPENSEA_API_KEY."""

    floor_ttl_sec: float = Field(default=600, ge=0)   # floor меняется часто, метаданные коллекции — нет


# Сигналы, у детекторов которых есть проверка вторичного рынка коллекции. Остальные в фильтр вписать нельзя: он
# молча ничего бы не делал.
# watchlist_cluster — Смарт-мани только по коллекциям со вторичкой.
NFT_VOLUME_SIGNALS = ("mint_erc721", "contract_activity", "watchlist_cluster")


class NftVolumeFilterConfig(_Strict):
    """NFT-коллекции без вторичного рынка."""

    enabled: bool = False
    min_volume_eth: float = Field(default=0.1, gt=0)
    # Или столько в долларах по цене ETH; None — только порог в ETH.
    min_volume_usd: float | None = Field(default=200, gt=0)
    paid_mint_passes: bool = True          # платный минт проходит без объёма (false — вариант «только объём»)
    signals: list[str] = Field(default_factory=lambda: list(NFT_VOLUME_SIGNALS))

    @model_validator(mode="after")
    def _known_signals(self) -> "NftVolumeFilterConfig":
        unknown = sorted(set(self.signals) - set(NFT_VOLUME_SIGNALS))
        if unknown:
            raise ValueError(f"nft_volume_filter.signals: {', '.join(unknown)} — проверка объёма есть только у "
                             f"{', '.join(NFT_VOLUME_SIGNALS)}")
        return self


class DexScreenerConfig(_Strict):
    """DexScreener API: рынок токена в алертах. Ключ не нужен; сеть включается полем chains.<slug>.dexscreener_chain."""

    ttl_sec: float = Field(default=600, ge=0)         # капитализация и объём за сутки меняются медленно


class BaselineConfig(_Strict):
    min_buckets: int = Field(default=12, ge=1)
    min_weeks: int = Field(default=3, ge=1)
    noise_floor: float = Field(default=200, ge=0)
    std_floor: float = Field(default=1.0, gt=0)


class DetectorConfig(BaseModel):
    # Специфичные для детектора ключи валидирует сам детектор при старте.
    model_config = ConfigDict(extra="allow")
    enabled: bool = True


class ExplorerConfig(_Strict):
    tx: str
    address: str


class FactoryConfig(_Strict):
    name: str
    kind: Literal["univ2", "univ3"]
    address: Address


class ProtocolConfig(_Strict):
    """Контракт, у которого админские события (S12) интересны сами по себе, без baseline."""

    name: str
    address: Address


class AssetConfig(_Strict):
    """Актив для оценки суммы в долларах (S10): либо стейбл 1:1, либо Chainlink-фид."""

    symbol: str
    address: Address
    decimals: int = Field(ge=0, le=36)
    stable: bool = False
    feed: Address | None = None          # агрегатор Chainlink <asset>/USD

    @model_validator(mode="after")
    def _needs_price_source(self) -> "AssetConfig":
        if not self.stable and self.feed is None:
            raise ValueError(f"{self.symbol}: нужен stable: true или feed (Chainlink) — иначе сумму не оценить")
        return self


class ChainBaselineConfig(_Strict):
    mode: Literal["rolling", "hour_of_week"] = "rolling"
    weeks: int = Field(default=3, ge=1)


class IgnoreRule(_Strict):
    """Контракт, чей шум не нужен. Пустой signals — глушить все сигналы."""

    address: Address
    signals: list[str] = Field(default_factory=list)
    note: str = ""
    label: str = ""          # имя для сообщений: у роутеров и кошельков бирж нет name()/symbol()

    @model_validator(mode="before")
    @classmethod
    def _bare_address(cls, value: Any) -> Any:
        return {"address": value} if isinstance(value, str) else value

    @model_validator(mode="after")
    def _known_signals(self) -> "IgnoreRule":
        unknown = sorted(set(self.signals) - SIGNALS)
        if unknown:
            raise ValueError(f"неизвестные сигналы в ignore: {', '.join(unknown)}")
        return self


class ChainConfig(_Strict):
    chain_id: int = Field(ge=1)
    name: str
    block_time_sec: float = Field(gt=0)
    poll_interval_sec: float = Field(gt=0)
    confirmations: int = Field(default=0, ge=0)
    default_ingest: list[IngestMode] = Field(min_length=1)
    getlogs_max_blocks: int = Field(default=2000, ge=1)
    max_lag_blocks: int = Field(default=100, ge=1)
    catchup_chunk_blocks: int = Field(default=500, ge=1)   # блоков на одну транзакцию БД при догонке
    events_ttl_hours: int | None = Field(default=None, ge=1)  # переопределяет storage.events_ttl_hours для сети
    # true — мониторить только то, что происходит при работающем скрипте: простой между запусками не догоняется,
    # а отставание сверх max_lag_blocks пропускается прыжком к голове (свежесть важнее полноты).
    realtime_only: bool = False
    explorer: ExplorerConfig
    etherscan_chain_id: int | None = None
    # Идентификатор сети в OpenSea: "ethereum", "robinhood" и т.д. (см. GET /api/v2/chains). None — сети в
    # OpenSea нет или запрашивать её не нужно: тогда floor, картинка и ссылки в S14 не подтягиваются.
    opensea_chain: str | None = None
    # Идентификатор сети в DexScreener: "ethereum", "robinhood" и т.д. None — рынок токенов в алертах не ищется.
    dexscreener_chain: str | None = None
    # Символ нативной монеты сети: им подписываются цены в сообщениях — цена минта, сделки кошельков из watchlist,
    # разбор газа. На Arc газ и оплата идут в USDC, и «0.001 ETH» называло бы чужую монету.
    native_symbol: str = Field(default="ETH", min_length=1, max_length=12)
    weth: Address | None = None
    # Обёртки нативной монеты 1:1 (Blur Pool и т.п.), кроме weth — он учитывается сам. По ним S14 видит оплату в
    # ETH, когда кошелёк платит не нативной монетой: «куплено 1 шт по 0.33 ETH, продали в бид».
    eth_wrappers: list[Address] = Field(default_factory=list)
    baseline: ChainBaselineConfig = Field(default_factory=ChainBaselineConfig)
    factories: list[FactoryConfig] = Field(default_factory=list)
    aave_pools: list[Address] = Field(default_factory=list)          # эмитенты LiquidationCall / FlashLoan (S9, S10)
    protocols: list[ProtocolConfig] = Field(default_factory=list)    # контракты под админскими событиями (S12)
    assets: list[AssetConfig] = Field(default_factory=list)          # оценка сумм в долларах (S10)
    ignore: list[IgnoreRule] = Field(default_factory=list)           # контракты, чей шум не нужен


class WebConfig(_Strict):
    """Страница монитора (monitor/web). Слушает только 127.0.0.1: хост намеренно не настраивается — пароля нет."""

    enabled: bool = True
    port: int = Field(default=8766, ge=1024, le=65535)
    open_browser: bool = True
    mute_links: bool = True                                   # ссылка «Заглушить» в сообщениях
    log_lines: int = Field(default=1000, ge=100, le=10000)
    drops_retention_days: int = Field(default=7, ge=1, le=90)


class RootConfig(_Strict):
    storage: StorageConfig = Field(default_factory=StorageConfig)
    rpc: RpcConfig = Field(default_factory=RpcConfig)
    etherscan: EtherscanConfig = Field(default_factory=EtherscanConfig)
    alerts: AlertsConfig = Field(default_factory=AlertsConfig)
    opensea: OpenSeaConfig = Field(default_factory=OpenSeaConfig)
    nft_volume_filter: NftVolumeFilterConfig = Field(default_factory=NftVolumeFilterConfig)
    dexscreener: DexScreenerConfig = Field(default_factory=DexScreenerConfig)
    web: WebConfig = Field(default_factory=WebConfig)
    baseline: BaselineConfig = Field(default_factory=BaselineConfig)
    detectors: dict[str, DetectorConfig] = Field(default_factory=dict)
    chains: dict[str, ChainConfig]

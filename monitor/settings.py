"""Загрузка .env (pydantic-settings) + config.yaml, валидация, сборка списка активных сетей.

Правила:
- сеть работает только если есть в CHAINS и описана в yaml; слаг без секции — ошибка, секция без слага — игнор;
- <SLUG>_RPC_HTTP обязателен (>= 1 url); _RPC_WS и _INGEST опциональны, дефолт ingest — из yaml;
- block-ingest на блок-тайме < 1 c — предупреждение с расчётом запросов/сутки, не запрет;
- Telegram активен только при обоих значениях, половина — ошибка; ни одного канала — ошибка.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml
from pydantic import ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from monitor.config_schema import ChainConfig, RootConfig

INGEST_MODES = ("block", "logs")


class SettingsError(Exception):
    """Ошибка конфигурации: сообщение предназначено для чтения человеком при старте."""


class _Env(BaseSettings):
    model_config = SettingsConfigDict(env_file_encoding="utf-8", extra="ignore", case_sensitive=False)

    chains: str = ""
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    discord_webhook_url: str = ""
    etherscan_api_key: str = ""
    opensea_api_key: str = ""
    log_level: str = "INFO"
    db_url: str = "sqlite:///./monitor.db"


class _ChainEnv(BaseSettings):
    """Ключи <SLUG>_RPC_HTTP / _RPC_WS / _INGEST; префикс подставляется при создании."""

    model_config = SettingsConfigDict(env_file_encoding="utf-8", extra="ignore", case_sensitive=False)

    rpc_http: str = ""
    rpc_ws: str = ""
    ingest: str = ""


@dataclass(frozen=True)
class TelegramConfig:
    bot_token: str
    chat_id: str


@dataclass(frozen=True)
class DiscordConfig:
    webhook_url: str


@dataclass(frozen=True)
class ChannelsConfig:
    telegram: TelegramConfig | None
    discord: DiscordConfig | None


@dataclass(frozen=True)
class ChainRuntime:
    slug: str
    cfg: ChainConfig
    rpc_http: list[str]
    rpc_ws: list[str]
    ingest: frozenset[str]


@dataclass(frozen=True)
class AppConfig:
    root: RootConfig
    chains: list[ChainRuntime]
    channels: ChannelsConfig
    etherscan_api_key: str | None
    opensea_api_key: str | None
    log_level: str
    db_url: str
    warnings: list[str]


def _split_csv(raw: str) -> list[str]:
    return [item.strip() for item in raw.split(",") if item.strip()]


def _load_yaml(yaml_path: Path) -> RootConfig:
    if not yaml_path.is_file():
        raise SettingsError(f"Файл конфигурации не найден: {yaml_path}")
    try:
        data = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise SettingsError(f"{yaml_path}: не удалось разобрать YAML: {exc}") from exc
    if not isinstance(data, dict):
        raise SettingsError(f"{yaml_path}: ожидался словарь верхнего уровня")
    try:
        return RootConfig.model_validate(data)
    except ValidationError as exc:
        raise SettingsError(f"{yaml_path}: неверная конфигурация:\n{exc}") from exc


def _load_chain(slug: str, root: RootConfig, env_file: Path | None, warnings: list[str]) -> ChainRuntime:
    prefix = f"{slug.upper()}_"
    if slug not in root.chains:
        known = ", ".join(sorted(root.chains)) or "нет ни одной"
        raise SettingsError(
            f"CHAINS содержит '{slug}', но в config.yaml нет секции chains.{slug}. Описанные сети: {known}"
        )
    cfg = root.chains[slug]
    chain_env = _ChainEnv(_env_prefix=prefix, _env_file=env_file)

    rpc_http = _split_csv(chain_env.rpc_http)
    if not rpc_http:
        raise SettingsError(f"{prefix}RPC_HTTP не задан или пуст: сети '{slug}' нужен хотя бы один HTTP RPC url")
    rpc_ws = _split_csv(chain_env.rpc_ws)

    if chain_env.ingest.strip():
        modes = [m.lower() for m in _split_csv(chain_env.ingest)]
        unknown = [m for m in modes if m not in INGEST_MODES]
        if unknown:
            raise SettingsError(
                f"{prefix}INGEST={chain_env.ingest!r}: неизвестный режим {unknown[0]!r}. "
                f"Допустимо: {', '.join(INGEST_MODES)}"
            )
        ingest = frozenset(modes)
    else:
        ingest = frozenset(cfg.default_ingest)

    if "block" in ingest and cfg.block_time_sec < 1:
        per_day = round(86400 / cfg.block_time_sec)
        warnings.append(
            f"[{slug}] ingest=block при блок-тайме {cfg.block_time_sec} с: это ~{per_day} запросов "
            f"getBlock в сутки. Рекомендуется {prefix}INGEST=logs"
        )

    return ChainRuntime(slug=slug, cfg=cfg, rpc_http=rpc_http, rpc_ws=rpc_ws, ingest=ingest)


def _load_channels(env: _Env) -> ChannelsConfig:
    token = env.telegram_bot_token.strip()
    chat_id = env.telegram_chat_id.strip()
    if token and not chat_id:
        raise SettingsError("TELEGRAM_BOT_TOKEN задан, но TELEGRAM_CHAT_ID пуст: Telegram настраивается целиком либо никак")
    if chat_id and not token:
        raise SettingsError("TELEGRAM_CHAT_ID задан, но TELEGRAM_BOT_TOKEN пуст: Telegram настраивается целиком либо никак")
    telegram = TelegramConfig(bot_token=token, chat_id=chat_id) if token and chat_id else None

    webhook = env.discord_webhook_url.strip()
    discord = DiscordConfig(webhook_url=webhook) if webhook else None

    if telegram is None and discord is None:
        raise SettingsError(
            "Ни один канал алертов не активен: заполните TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID и/или DISCORD_WEBHOOK_URL"
        )
    return ChannelsConfig(telegram=telegram, discord=discord)


def load_settings(env_file: str | Path | None = ".env", yaml_path: str | Path = "config.yaml") -> AppConfig:
    """Собирает AppConfig. Любая проблема конфигурации — SettingsError с понятным текстом."""
    env_path = Path(env_file) if env_file is not None else None
    if env_path is not None and not env_path.is_file():
        env_path = None  # переменные могут быть экспортированы в окружение без файла

    root = _load_yaml(Path(yaml_path))
    env = _Env(_env_file=env_path)

    slugs = [s.lower() for s in _split_csv(env.chains)]
    if not slugs:
        raise SettingsError("CHAINS пуст: укажите хотя бы одну сеть, например CHAINS=eth")

    warnings: list[str] = []
    chains = [_load_chain(slug, root, env_path, warnings) for slug in slugs]
    channels = _load_channels(env)

    return AppConfig(
        root=root,
        chains=chains,
        channels=channels,
        etherscan_api_key=env.etherscan_api_key.strip() or None,
        opensea_api_key=env.opensea_api_key.strip() or None,
        log_level=env.log_level.strip().upper() or "INFO",
        db_url=env.db_url.strip() or "sqlite:///./monitor.db",
        warnings=warnings,
    )

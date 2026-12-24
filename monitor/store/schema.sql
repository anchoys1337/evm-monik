-- Общий диалект SQLite / Postgres: BIGINT, DOUBLE PRECISION, TEXT, INTEGER; без autoincrement; время — unix-секунды.

CREATE TABLE IF NOT EXISTS chain_state (
  chain                TEXT PRIMARY KEY,
  last_processed_block BIGINT NOT NULL,
  last_processed_ts    BIGINT NOT NULL,
  head_block           BIGINT,
  head_ts              BIGINT,
  last_block_hash      TEXT,
  ingest_started_ts    BIGINT NOT NULL,
  updated_at           BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
  chain        TEXT NOT NULL,
  block_number BIGINT NOT NULL,
  block_ts     BIGINT NOT NULL,
  tx_hash      TEXT NOT NULL,
  log_index    INTEGER NOT NULL,
  address      TEXT NOT NULL,
  topic0       TEXT,
  topic1       TEXT,
  topic2       TEXT,
  topic3       TEXT,
  data         TEXT,
  tx_from      TEXT,
  kind         INTEGER NOT NULL,
  PRIMARY KEY (chain, tx_hash, log_index)
);
CREATE INDEX IF NOT EXISTS ix_events_chain_ts ON events (chain, block_ts);
CREATE INDEX IF NOT EXISTS ix_events_chain_block ON events (chain, block_number);

CREATE TABLE IF NOT EXISTS buckets (
  chain        TEXT NOT NULL,
  contract     TEXT NOT NULL,
  signal       TEXT NOT NULL,
  bucket_start BIGINT NOT NULL,
  value        DOUBLE PRECISION NOT NULL,
  events_count INTEGER NOT NULL DEFAULT 0,
  extra        TEXT,
  closed       INTEGER NOT NULL DEFAULT 0,
  source       TEXT NOT NULL DEFAULT 'live',
  updated_at   BIGINT NOT NULL,
  PRIMARY KEY (chain, contract, signal, bucket_start)
);
CREATE INDEX IF NOT EXISTS ix_buckets_chain_signal_start ON buckets (chain, signal, bucket_start);

CREATE TABLE IF NOT EXISTS baselines (
  chain       TEXT NOT NULL,
  contract    TEXT NOT NULL,
  signal      TEXT NOT NULL,
  slot        INTEGER NOT NULL,
  mode        TEXT NOT NULL,
  mean        DOUBLE PRECISION NOT NULL,
  std         DOUBLE PRECISION NOT NULL,
  n           INTEGER NOT NULL,
  computed_at BIGINT NOT NULL,
  PRIMARY KEY (chain, contract, signal, slot)
);

CREATE TABLE IF NOT EXISTS alerts (
  id           TEXT PRIMARY KEY,
  chain        TEXT NOT NULL,
  contract     TEXT NOT NULL,
  signal       TEXT NOT NULL,
  bucket_start BIGINT NOT NULL,
  value        DOUBLE PRECISION,
  mean         DOUBLE PRECISION,
  std          DOUBLE PRECISION,
  z            DOUBLE PRECISION,
  payload      TEXT NOT NULL,
  delivery     TEXT,
  created_at   BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_alerts_key_created ON alerts (chain, contract, signal, created_at);

CREATE TABLE IF NOT EXISTS contracts_meta (
  chain                TEXT NOT NULL,
  address              TEXT NOT NULL,
  has_code             INTEGER,
  verified             INTEGER,
  name                 TEXT,
  symbol               TEXT,
  decimals             INTEGER,
  created_block        BIGINT,
  created_ts           BIGINT,
  creator              TEXT,
  first_tx_ts          BIGINT,
  etherscan_checked_at BIGINT,
  updated_at           BIGINT NOT NULL,
  PRIMARY KEY (chain, address)
);

CREATE TABLE IF NOT EXISTS pending_pools (
  chain         TEXT NOT NULL,
  pool          TEXT NOT NULL,
  dex           TEXT NOT NULL,
  factory       TEXT NOT NULL,
  token0        TEXT NOT NULL,
  token1        TEXT NOT NULL,
  fee           INTEGER,
  created_block BIGINT NOT NULL,
  created_tx    TEXT NOT NULL,
  expires_block BIGINT NOT NULL,
  PRIMARY KEY (chain, pool)
);

CREATE TABLE IF NOT EXISTS watchlist (
  chain    TEXT NOT NULL,
  address  TEXT NOT NULL,
  label    TEXT,
  source   TEXT,
  added_at BIGINT NOT NULL,
  PRIMARY KEY (chain, address)
);

CREATE TABLE IF NOT EXISTS block_gas (
  chain        TEXT NOT NULL,
  block_number BIGINT NOT NULL,
  block_ts     BIGINT NOT NULL,
  base_fee_wei BIGINT NOT NULL,
  PRIMARY KEY (chain, block_number)
);
CREATE INDEX IF NOT EXISTS ix_block_gas_chain_ts ON block_gas (chain, block_ts);

CREATE TABLE IF NOT EXISTS watchlist_seen (
  chain       TEXT NOT NULL,
  address     TEXT NOT NULL,
  contract    TEXT NOT NULL,
  first_block BIGINT NOT NULL,
  first_ts    BIGINT NOT NULL,
  PRIMARY KEY (chain, address, contract)
);

-- S14: журнал касаний watchlist. Отдельно от watchlist_seen, потому что там только первое касание за всю
-- историю, а кластер считает, кто заходил в контракт в последний час — включая тех, кто заходил и раньше.
CREATE TABLE IF NOT EXISTS watchlist_touches (
  chain    TEXT NOT NULL,
  contract TEXT NOT NULL,
  wallet   TEXT NOT NULL,
  first_ts BIGINT NOT NULL,
  last_ts  BIGINT NOT NULL,
  touches  INTEGER NOT NULL DEFAULT 1,
  tx_hash  TEXT,
  PRIMARY KEY (chain, contract, wallet)
);
CREATE INDEX IF NOT EXISTS ix_watchlist_touches_last ON watchlist_touches (chain, last_ts);

-- Прогресс минта между засечками (алерты mint_erc721 и S14 по NFT). Своя таблица: события живут часы, бакеты —
-- двое суток, а «уже было неделю назад» должно переживать и то и другое.
CREATE TABLE IF NOT EXISTS mint_progress (
  chain          TEXT NOT NULL,
  contract       TEXT NOT NULL,
  first_ts       BIGINT NOT NULL,
  first_supply   INTEGER,
  last_ts        BIGINT NOT NULL,
  last_supply    INTEGER,
  last_supply_ts BIGINT,
  detections     INTEGER NOT NULL DEFAULT 1,
  supply_method  TEXT,
  max_supply     INTEGER,
  updated_at     BIGINT NOT NULL,
  PRIMARY KEY (chain, contract)
);

CREATE TABLE IF NOT EXISTS wallets_meta (
  chain       TEXT NOT NULL,
  address     TEXT NOT NULL,
  first_tx_ts BIGINT,
  last_out_ts BIGINT,
  funder      TEXT,
  funded_ts   BIGINT,
  nonce       INTEGER,
  nonce_ts    BIGINT,
  balance_wei TEXT,
  checked_at  BIGINT,
  updated_at  BIGINT NOT NULL,
  PRIMARY KEY (chain, address)
);

-- Страница монитора (docs/superpowers/specs/2026-09-14-web-console-design.md).

-- Ручное глушение контракта со страницы. Действует: removed_at IS NULL AND (until_ts IS NULL OR until_ts > now).
-- until_ts NULL — навсегда; signals — JSON-список; alert_id — из какого алерта заглушили.
CREATE TABLE IF NOT EXISTS mutes (
  id          TEXT PRIMARY KEY,
  chain       TEXT NOT NULL,
  contract    TEXT NOT NULL,
  signals     TEXT NOT NULL,
  until_ts    BIGINT,
  note        TEXT,
  alert_id    TEXT,
  created_at  BIGINT NOT NULL,
  updated_at  BIGINT NOT NULL,
  removed_at  BIGINT
);
CREATE INDEX IF NOT EXISTS ix_mutes_contract ON mutes (chain, contract);

-- Правило config.yaml, выключенное со страницы: строка есть — правило не действует. Сам файл не правится.
CREATE TABLE IF NOT EXISTS ignore_overrides (
  chain       TEXT NOT NULL,
  contract    TEXT NOT NULL,
  note        TEXT,
  disabled_at BIGINT NOT NULL,
  PRIMARY KEY (chain, contract)
);

-- Интервал повторов по сигналу, заданный со страницы. Сильнее alerts.cooldown_overrides из файла.
CREATE TABLE IF NOT EXISTS signal_settings (
  signal      TEXT PRIMARY KEY,
  repeat_sec  BIGINT NOT NULL,
  updated_at  BIGINT NOT NULL
);

-- Отброшенные алерты, свёрнутые по часу: горячий контракт под cooldown иначе писал бы строку каждую минуту.
-- reason: ignore | mute | cooldown | quarantine | suppressed; detail — последняя причина словами.
CREATE TABLE IF NOT EXISTS alert_drops (
  chain       TEXT NOT NULL,
  contract    TEXT NOT NULL,
  signal      TEXT NOT NULL,
  reason      TEXT NOT NULL,
  hour_start  BIGINT NOT NULL,
  count       INTEGER NOT NULL,
  first_at    BIGINT NOT NULL,
  last_at     BIGINT NOT NULL,
  detail      TEXT,
  PRIMARY KEY (chain, contract, signal, reason, hour_start)
);
CREATE INDEX IF NOT EXISTS ix_alert_drops_hour ON alert_drops (hour_start);

-- Сообщение канала, которое показывает предмет сейчас: повтор правит его, а не шлёт новое (monitor/alerts/live.py).
-- subject — контракт алерта, у газа — контракт-виновник; seen_at — последний алерт о предмете.
CREATE TABLE IF NOT EXISTS live_cards (
  sink        TEXT NOT NULL,
  chain       TEXT NOT NULL,
  signal      TEXT NOT NULL,
  subject     TEXT NOT NULL,
  message_id  TEXT NOT NULL,
  stage       INTEGER NOT NULL DEFAULT 0,
  posted_at   BIGINT NOT NULL,
  seen_at     BIGINT NOT NULL,
  PRIMARY KEY (sink, chain, signal, subject)
);

-- Лента страницы идёт по времени, а ix_alerts_key_created начинается с (chain, contract, signal).
CREATE INDEX IF NOT EXISTS ix_alerts_created ON alerts (created_at);

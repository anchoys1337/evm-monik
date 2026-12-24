# EVM monik

An EVM monitor that posts alerts to Discord or Telegram. It watches Ethereum, Robinhood Chain, Arc and Ink, learns what is normal for every contract and writes to your channel when something unusual starts.

What it reports:

- **NFT mints**: a spike of minters in a collection that already trades on OpenSea, with mint price, floor, volume and progress. Also collections that sold out first and started trading later.
- **Smart money**: two or more wallets from your watchlist mint, buy or sell NFTs of the same collection within an hour.
- **Inscriptions**: 50+ addresses an hour minting the same ticker in calldata (eqc-20, ethscriptions).
- **Fixed-price deposits**: hundreds of identical ETH or stablecoin payments to one address, such as a presale.
- **Gas spikes** caused by a crowd mint, with the contract behind them.
- **Aave liquidations** and **admin events** (proxy upgrade, owner change, pause) on Ethereum and Ink.

More detectors are built in but off by default: new pools, liquidity removal, approval spikes, flash loans, fresh and dormant wallets, general contract activity. You can turn them on in `config.yaml`.

In Discord each collection gets one card that is updated in place. A local page at http://127.0.0.1:8766 shows the alert feed, mutes and the log.

It only reads the chain: no private keys, no transactions. Alerts, logs and code comments are in Russian.

## Quick start

You need Python 3.11+ and [uv](https://docs.astral.sh/uv/).

```shell
git clone https://github.com/anchoys1337/evm-monik
cd evm-monik
uv sync
cp .env.example .env
```

Fill in `.env`: the chains, an HTTP RPC for each of them, and a Discord webhook or a Telegram bot. Then:

```shell
uv run python -m monitor test-alert
uv run python -m monitor run
```

Mint alerts start after about an hour, once the monitor has enough history to compare with.

`OPENSEA_API_KEY` is optional but recommended: without it there is no floor or volume, and collections nobody trades are not filtered out.

## Commands

| Command | What it does |
|---|---|
| `uv run python -m monitor run` | live monitoring |
| `uv run python -m monitor test-alert` | sends a test alert to every configured channel |
| `uv run python -m monitor import-watchlist --file watchlist.csv` | loads the wallets to follow (`address,label,source`) |
| `uv run python -m monitor replay --chain eth --from <block> --to <block>` | runs past blocks through the same detectors and prints the alerts |

Thresholds, chains and ignored contracts are set in `config.yaml`.

## Tests

```shell
uv run pytest -q
```

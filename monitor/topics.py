"""Сигнатуры событий → topic0 и функций → селектор. Хэши считаются keccak'ом, а не копируются из памяти."""

from __future__ import annotations

from functools import lru_cache

from eth_utils import keccak

from monitor.config_schema import ChainConfig, RootConfig

SIGNATURES: dict[str, str] = {
    "Transfer": "Transfer(address,address,uint256)",                      # ERC-20 (3 топика) и ERC-721 (4 топика)
    "TransferSingle": "TransferSingle(address,address,address,uint256,uint256)",  # ERC-1155: operator, from, to
    "Approval": "Approval(address,address,uint256)",
    "PairCreated": "PairCreated(address,address,address,uint256)",        # Uniswap V2 factory и форки
    "PoolCreated": "PoolCreated(address,address,uint24,int24,address)",   # Uniswap V3 factory
    "Mint_v2": "Mint(address,uint256,uint256)",                           # UniV2 pair
    "Mint_v3": "Mint(address,address,int24,int24,uint128,uint256,uint256)",  # UniV3 pool
    "Burn_v2": "Burn(address,uint256,uint256,address)",
    "Sync": "Sync(uint112,uint112)",
    "Swap_v2": "Swap(address,uint256,uint256,uint256,uint256,address)",
    "Swap_v3": "Swap(address,address,int256,int256,uint160,uint128,int24)",
    "Deposit": "Deposit(address,uint256)",                                # WETH9
    "Withdrawal": "Withdrawal(address,uint256)",                          # WETH9
    # Этап 3: Aave v3 Pool и админские события прокси/владения (OpenZeppelin).
    "LiquidationCall": "LiquidationCall(address,address,address,uint256,uint256,address,bool)",
    "FlashLoan": "FlashLoan(address,address,address,uint256,uint8,uint256,uint16)",
    "Upgraded": "Upgraded(address)",
    "OwnershipTransferred": "OwnershipTransferred(address,address)",
    "Paused": "Paused(address)",
    "Unpaused": "Unpaused(address)",
}

FUNCTIONS: dict[str, str] = {
    "transfer": "transfer(address,uint256)",                              # ERC-20
    "transferFrom": "transferFrom(address,address,uint256)",              # ERC-20 и ERC-721
    "safeTransferFrom": "safeTransferFrom(address,address,uint256)",      # ERC-721
    "approve": "approve(address,uint256)",                                # ERC-20 и ERC-721
    "setApprovalForAll": "setApprovalForAll(address,bool)",               # ERC-721 / ERC-1155
}

POOL_TOPICS = ("PairCreated", "PoolCreated", "Mint_v2", "Mint_v3")
ADMIN_TOPICS = ("Upgraded", "OwnershipTransferred", "Paused", "Unpaused")
# Рутина — это рыночный оборот: перевести взаимозаменяемый токен, разрешить списание, обменять. Ни одно из этого
# не говорит о том, что происходит с самим контрактом. approve входит как первая половина обычного свапа.
#
# Свопы здесь потому, что пул, у которого весь бакет — свопы, делает ровно то, для чего создан. Sync рядом с ними
# обязателен: у пула V2 каждый своп эмитит и Swap, и Sync, поэтому без Sync доля рутины упиралась бы в 50% и
# каждый пул алертил бы на первой же свече (замерено на боевой базе: 56 контрактов за 30 минут против 5).
# Mint_v2/Burn_v2 сюда не входят — добавление и снятие ликвидности это события, а не оборот.
#
# NFT здесь нет намеренно. У коллекции перевод — это и есть активность: там торгуют конкретными предметами, а не
# гоняют объём, и заглушив переводы, мы ослепли бы на всю коллекцию целиком (проверено на Hashcats в Robinhood).
# Поэтому safeTransferFrom и setApprovalForAll, которые бывают только у ERC-721/1155, рутиной не считаются, а
# NFT-вариант события отличается наличием topic3 (tokenId) — см. Enricher.routine_share.
ROUTINE_FUNCTIONS = ("transfer", "transferFrom", "approve")
ROUTINE_TOPICS = ("Transfer", "Approval", "Swap_v2", "Swap_v3", "Sync")


@lru_cache(maxsize=None)
def topic0(name: str) -> str:
    return "0x" + keccak(text=SIGNATURES[name]).hex()


@lru_cache(maxsize=None)
def selector(name: str) -> str:
    """Первые четыре байта calldata: keccak сигнатуры функции."""
    return "0x" + keccak(text=FUNCTIONS[name]).hex()[:8]


def routine_markers(kind: int) -> frozenset[str]:
    """Маркеры рутины ERC-20 для block path (селекторы) и logs path (topic0)."""
    if kind == 1:
        return frozenset(selector(n) for n in ROUTINE_FUNCTIONS)
    return frozenset(topic0(n) for n in ROUTINE_TOPICS)


def ingest_topics(root: RootConfig, chain: ChainConfig) -> list[str]:
    """Объединение topic0 всех включённых детекторов для сети: это фильтр eth_getLogs."""
    names: list[str] = []
    detectors = root.detectors

    activity = detectors.get("contract_activity")
    if activity is not None and activity.enabled:
        names.extend((activity.model_extra or {}).get("activity_topics") or [])

    token_mint = detectors.get("token_mint")
    if token_mint is not None and token_mint.enabled:
        names.append("Transfer")

    deposits = detectors.get("identical_deposits")
    if deposits is not None and deposits.enabled:
        names.append("Transfer")      # токенный депозит виден только как лог Transfer

    watchlist_cluster = detectors.get("watchlist_cluster")
    if watchlist_cluster is not None and watchlist_cluster.enabled:
        # Заход отслеживаемого кошелька в коллекцию виден как Transfer (минт или покупка). Без этой строки
        # сигнал ослеп бы на logs-сети, если выключить contract_activity и token_mint.
        names.append("Transfer")

    new_pool = detectors.get("new_pool")
    if new_pool is not None and new_pool.enabled and chain.factories:
        names.extend(POOL_TOPICS)

    liquidity_removal = detectors.get("liquidity_removal")
    if liquidity_removal is not None and liquidity_removal.enabled and chain.weth:
        names.extend(("Burn_v2", "Sync", "Transfer"))   # доля резервов из Sync, размер снятия — из Transfer WETH

    approval_spike = detectors.get("approval_spike")
    if approval_spike is not None and approval_spike.enabled:
        names.append("Approval")

    liquidations = detectors.get("liquidations")
    if liquidations is not None and liquidations.enabled and chain.aave_pools:
        names.append("LiquidationCall")

    flash_loan = detectors.get("flash_loan")
    if flash_loan is not None and flash_loan.enabled and chain.aave_pools:
        names.append("FlashLoan")

    admin_events = detectors.get("admin_events")
    if admin_events is not None and admin_events.enabled and chain.protocols:
        names.extend(ADMIN_TOPICS)

    unknown = [n for n in names if n not in SIGNATURES]
    if unknown:
        raise ValueError(f"config.yaml: неизвестные имена событий {unknown}; известны: {', '.join(SIGNATURES)}")
    return [topic0(n) for n in dict.fromkeys(names)]

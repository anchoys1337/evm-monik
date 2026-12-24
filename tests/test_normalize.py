"""Нормализация сырых логов и транзакций в Event."""

from __future__ import annotations

from monitor.ingest.normalize import log_to_event, tx_to_event

RAW_LOG = {
    "address": "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2",
    "topics": [
        "0xDDF252AD1BE2C89B69C2B068FC378DAA952BA7F163C4A11628F55A4DF523B3EF",
        "0x000000000000000000000000000000000000000000000000000000000000dead",
        "0x000000000000000000000000000000000000000000000000000000000000beef",
    ],
    "data": "0x00000000000000000000000000000000000000000000000000000000000003e8",
    "blockNumber": "0x3e8",
    "transactionHash": "0xABCDEF0000000000000000000000000000000000000000000000000000000001",
    "logIndex": "0x5",
    "removed": False,
}


def test_log_to_event_lowercases_and_splits_topics():
    ev = log_to_event("eth", RAW_LOG, block_ts=4976)

    assert ev.chain == "eth"
    assert ev.block_number == 1000
    assert ev.block_ts == 4976
    assert ev.tx_hash == RAW_LOG["transactionHash"].lower()
    assert ev.log_index == 5
    assert ev.address == "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
    assert ev.topic0 == RAW_LOG["topics"][0].lower()
    assert ev.topic1.endswith("dead") and ev.topic2.endswith("beef") and ev.topic3 is None
    assert ev.data == RAW_LOG["data"]
    assert ev.kind == 0 and ev.tx_from is None


def test_log_to_event_skips_removed_logs():
    assert log_to_event("eth", {**RAW_LOG, "removed": True}, block_ts=1) is None


def test_log_to_event_handles_integer_fields_from_web3_formatters():
    raw = {**RAW_LOG, "blockNumber": 1000, "logIndex": 5}

    ev = log_to_event("eth", raw, block_ts=1)

    assert ev.block_number == 1000 and ev.log_index == 5


def test_log_without_topics_has_none_topic0():
    ev = log_to_event("eth", {**RAW_LOG, "topics": []}, block_ts=1)

    assert ev.topic0 is None


RAW_TX = {
    "hash": "0xAAAA000000000000000000000000000000000000000000000000000000000001",
    "from": "0x1111111111111111111111111111111111111111",
    "to": "0x2222222222222222222222222222222222222222",
    "input": "0xa9059cbb000000000000000000000000000000000000000000000000000000000000dead",
    "value": "0x2386f26fc10000",
    "blockNumber": "0x3e8",
}


def test_tx_to_event_uses_selector_as_topic0_and_value_as_data():
    ev = tx_to_event("eth", RAW_TX, block_ts=5000)

    assert ev.kind == 1
    assert ev.log_index == -1
    assert ev.tx_hash == RAW_TX["hash"].lower()
    assert ev.address == RAW_TX["to"]
    assert ev.tx_from == RAW_TX["from"]
    assert ev.topic0 == "0xa9059cbb"
    assert ev.data == "0x2386f26fc10000"
    assert ev.block_number == 1000 and ev.block_ts == 5000


def test_tx_to_event_skips_contract_creation():
    assert tx_to_event("eth", {**RAW_TX, "to": None}, block_ts=1) is None


def test_tx_to_event_plain_transfer_has_empty_selector():
    ev = tx_to_event("eth", {**RAW_TX, "input": "0x"}, block_ts=1)

    assert ev.topic0 == "0x"

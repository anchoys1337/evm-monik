"""Детекторы-плагины: name, signals, topics_needed, evaluate(bucket, baseline) -> Alert | None, enrich(alert)."""

from monitor.detectors.base import BucketDetector
from monitor.detectors.contract_activity import ContractActivityDetector
from monitor.detectors.token_mint import TokenMintDetector

__all__ = ["BucketDetector", "ContractActivityDetector", "TokenMintDetector"]

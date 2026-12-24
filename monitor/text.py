"""Русский текст сообщений: склонение по числу."""

from __future__ import annotations


def plural(n: int, one: str, few: str, many: str) -> str:
    """1 кошелёк, 2 кошелька, 5 кошельков, 11 кошельков, 21 кошелёк."""
    if n % 10 == 1 and n % 100 != 11:
        return one
    if n % 10 in (2, 3, 4) and n % 100 not in (12, 13, 14):
        return few
    return many

"""Интервал повторов: страница сильнее файла, файл сильнее общих cooldown; оценка жадным отбором по истории."""

from __future__ import annotations

import pytest

from monitor.alerts.repeats import MAX_REPEAT_SEC, RepeatPolicy, estimate_sends, span_text, validate_interval


def policy(**kwargs) -> RepeatPolicy:
    return RepeatPolicy(cooldown_sec=1800, repeat_cooldown_sec=300, **kwargs)


def test_default_is_the_old_rule():
    p = policy()

    assert p.cooldown_for("mint_erc721", is_repeat=True) == 300
    assert p.cooldown_for("mint_erc721", is_repeat=False) == 1800
    assert p.interval_of("mint_erc721") == (300, "default")


def test_config_override_applies_to_first_and_repeat():
    p = policy(config_overrides={"identical_deposits": 3600})

    assert p.cooldown_for("identical_deposits", True) == p.cooldown_for("identical_deposits", False) == 3600
    assert p.interval_of("identical_deposits") == (3600, "config")
    assert p.config_value("identical_deposits") == 3600 and p.config_value("mint_erc721") is None


def test_page_beats_config_and_clearing_returns_to_config():
    p = policy(config_overrides={"watchlist_cluster": 0}, page={"watchlist_cluster": 900})

    assert p.cooldown_for("watchlist_cluster", True) == 900
    assert p.interval_of("watchlist_cluster") == (900, "page")
    p.clear_page("watchlist_cluster")
    assert p.interval_of("watchlist_cluster") == (0, "config")


def test_set_page_validates_the_range():
    p = policy()

    p.set_page("mint_erc721", 0)
    p.set_page("mint_erc721", MAX_REPEAT_SEC)
    for bad in (-1, MAX_REPEAT_SEC + 1, 1.5, True, "60"):
        with pytest.raises(ValueError):
            p.set_page("mint_erc721", bad)
    assert p.page == {"mint_erc721": MAX_REPEAT_SEC}
    assert validate_interval(60) == 60


def test_estimate_keeps_a_send_only_after_a_full_interval():
    sent = [0, 300, 600, 900, 1200, 3600, 3700]

    assert estimate_sends(sent, 0) == 7
    assert estimate_sends(sent, 300) == 6          # 3700 — через 100 с после 3600
    assert estimate_sends(sent, 900) == 3          # 0, 900, 3600
    assert estimate_sends(sent, 3600) == 2         # 0, 3600
    assert estimate_sends(list(reversed(sent)), 3600) == 2
    assert estimate_sends([], 3600) == 0


@pytest.mark.parametrize("seconds, text", [(0, "0 с"), (45, "45 с"), (60, "1 мин"), (300, "5 мин"),
                                           (3600, "1 ч"), (5400, "1.5 ч"), (86400, "1 дн"), (604800, "7 дн")])
def test_span_text(seconds, text):
    assert span_text(seconds) == text

"""Логи: секреты (bot token, webhook URL) вычищаются из сообщений и трейсбеков, даже в DEBUG."""

from __future__ import annotations

import logging

from monitor.logging_setup import RedactingFormatter, setup_logging

TOKEN = "123456:ABC-def_ghi"
WEBHOOK = "https://discord.com/api/webhooks/9876/SeCrEt-token"


def make_record(msg: str, exc_info=None) -> logging.LogRecord:
    return logging.LogRecord("t", logging.INFO, __file__, 1, msg, (), exc_info)


def test_formatter_redacts_secrets_in_message():
    fmt = RedactingFormatter("%(message)s", secrets=[TOKEN, WEBHOOK])

    text = fmt.format(make_record(f"post to {WEBHOOK} with bot{TOKEN}"))

    assert TOKEN not in text and WEBHOOK not in text
    assert "***" in text


def test_formatter_redacts_secrets_in_traceback():
    fmt = RedactingFormatter("%(message)s", secrets=[WEBHOOK])
    try:
        raise RuntimeError(f"cannot reach {WEBHOOK}")
    except RuntimeError as exc:
        record = make_record("boom", exc_info=(type(exc), exc, exc.__traceback__))

    text = fmt.format(record)

    assert WEBHOOK not in text
    assert "RuntimeError" in text


def test_formatter_ignores_empty_secrets():
    fmt = RedactingFormatter("%(message)s", secrets=["", None])

    assert fmt.format(make_record("plain")) == "plain"


def test_setup_logging_installs_redaction_and_level(capsys):
    setup_logging("DEBUG", secrets=[TOKEN])
    log = logging.getLogger("monitor.test")

    log.debug("debug with %s", TOKEN)
    log.info("info line")

    err = capsys.readouterr().err
    assert TOKEN not in err
    assert "debug with ***" in err
    assert "info line" in err
    assert logging.getLogger("web3").level >= logging.WARNING  # web3 в DEBUG печатает URI с ключами


def test_setup_logging_is_idempotent(capsys):
    setup_logging("INFO")
    setup_logging("INFO")

    logging.getLogger("monitor.test").info("once")

    assert capsys.readouterr().err.count("once") == 1

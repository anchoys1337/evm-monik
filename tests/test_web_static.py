"""Страница соблюдает свою CSP и правило вывода: ни inline-кода, ни innerHTML — всё внешнее идёт через textContent."""

from __future__ import annotations

import re
from pathlib import Path

STATIC = Path(__file__).resolve().parent.parent / "monitor" / "web" / "static"


def test_page_files_exist():
    assert {p.name for p in STATIC.iterdir()} >= {"index.html", "app.js", "style.css"}


def test_index_has_no_inline_code_or_external_resources():
    html = (STATIC / "index.html").read_text(encoding="utf-8")

    assert re.findall(r"<script\b[^>]*>", html) == ['<script src="/app.js">']
    assert "<style" not in html
    assert not re.search(r"\sstyle\s*=", html)
    assert not re.search(r"\son[a-z]+\s*=", html)
    assert not re.search(r"(src|href)\s*=\s*\"(https?:)?//", html)


def test_script_never_parses_markup():
    js = (STATIC / "app.js").read_text(encoding="utf-8")

    for banned in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "new Function",
                   "setAttribute('style'", ".style."):
        assert banned not in js, banned


def test_links_from_data_go_through_the_http_check():
    js = (STATIC / "app.js").read_text(encoding="utf-8")

    assert js.count(".href =") == 1          # единственное место — link(), и оно зовёт safeUrl
    assert "function safeUrl" in js


def test_css_has_no_external_imports():
    css = (STATIC / "style.css").read_text(encoding="utf-8")

    assert "@import" not in css and "url(" not in css

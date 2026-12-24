"""import-baseline: CSV bucket_start,contract,signal,value → закрытые бакеты source=import."""

from __future__ import annotations

from pathlib import Path

import pytest

from monitor.baseline.csv_import import ImportError_, import_buckets
from monitor.store import Store

C1 = "0x" + "11" * 20
C1_CHECKSUM = "0x" + "11" * 20


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def write(tmp_path: Path, text: str) -> Path:
    p = tmp_path / "buckets.csv"
    p.write_text(text, encoding="utf-8")
    return p


async def test_import_accepts_csv_saved_by_excel_with_bom(store, tmp_path):
    """Экспорт, пересохранённый в Excel, начинается с BOM: без этого колонка bucket_start «не находилась»."""
    path = tmp_path / "buckets.csv"
    path.write_text(f"bucket_start,contract,signal,value\n1756814700,{C1},contract_activity,12\n", encoding="utf-8-sig")

    report = await import_buckets(store, "eth", path, bucket_seconds=300, signals={"contract_activity"})

    assert report.rows == 1


async def test_bad_events_count_is_reported_with_its_line(store, tmp_path):
    path = write(tmp_path, f"bucket_start,contract,signal,value,events_count\n1756814700,{C1},contract_activity,12,много\n")

    with pytest.raises(ImportError_, match="строка 2"):
        await import_buckets(store, "eth", path, bucket_seconds=300, signals={"contract_activity"})


async def test_import_unix_and_iso_timestamps(store, tmp_path):
    path = write(tmp_path, "bucket_start,contract,signal,value\n"
                           f"1756814700,{C1},contract_activity,12\n"
                           f"2025-09-02T12:10:00Z,{C1},contract_activity,15\n"
                           f"2025-09-02 12:15:00,{C1.upper().replace('0X', '0x')},mint_erc20,3\n")

    report = await import_buckets(store, "eth", path, bucket_seconds=300, signals={"contract_activity", "mint_erc20", "mint_erc721"})

    assert report.rows == 3 and report.contracts == 1
    assert report.first_ts == 1756814700 and report.last_ts == 1756815300
    b = await store.buckets.get("eth", C1, "contract_activity", 1756815000)
    assert b.value == 15 and b.closed is True and b.source == "import"
    assert (await store.buckets.get("eth", C1, "mint_erc20", 1756815300)).value == 3


async def test_import_rejects_misaligned_bucket(store, tmp_path):
    path = write(tmp_path, f"bucket_start,contract,signal,value\n1756814701,{C1},contract_activity,1\n")

    with pytest.raises(ImportError_, match="кратен"):
        await import_buckets(store, "eth", path, bucket_seconds=300, signals={"contract_activity"})


async def test_import_rejects_unknown_signal_and_bad_address(store, tmp_path):
    with pytest.raises(ImportError_, match="signal"):
        await import_buckets(store, "eth", write(tmp_path, f"bucket_start,contract,signal,value\n300,{C1},nope,1\n"),
                             bucket_seconds=300, signals={"contract_activity"})
    with pytest.raises(ImportError_, match="адрес"):
        await import_buckets(store, "eth", write(tmp_path, "bucket_start,contract,signal,value\n300,0x12,contract_activity,1\n"),
                             bucket_seconds=300, signals={"contract_activity"})


async def test_import_rejects_missing_columns(store, tmp_path):
    with pytest.raises(ImportError_, match="колонок"):
        await import_buckets(store, "eth", write(tmp_path, "ts,contract,value\n300,0x,1\n"), bucket_seconds=300,
                             signals={"contract_activity"})


async def test_import_is_idempotent(store, tmp_path):
    path = write(tmp_path, f"bucket_start,contract,signal,value\n300,{C1},contract_activity,1\n")

    await import_buckets(store, "eth", path, bucket_seconds=300, signals={"contract_activity"})
    report = await import_buckets(store, "eth", path, bucket_seconds=300, signals={"contract_activity"})

    assert report.rows == 1
    rows = await store.db.fetchall("SELECT COUNT(*) AS n FROM buckets")
    assert rows[0]["n"] == 1

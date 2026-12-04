"""Tes skrip ingest. Versi awal hanya mengecek muat penuh; di sesi 5 kamu menambah tes muat bertahap."""
import subprocess
import sys
from pathlib import Path

import duckdb

AKAR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(AKAR / "ingest"))
import ekstrak_app  # noqa: E402


def test_muat_penuh_lengkap(tmp_path):
    data = tmp_path / "data"
    subprocess.run([sys.executable, str(AKAR / "data/generator/buat_data.py"), "--keluar", str(data)], check=True, capture_output=True)
    gudang = tmp_path / "g.duckdb"
    hasil = ekstrak_app.ekstrak(str(data / "app.db"), str(gudang))
    con = duckdb.connect(str(gudang), read_only=True)
    assert con.execute("SELECT COUNT(*) FROM raw_app.orders").fetchone()[0] == hasil["orders"] > 0

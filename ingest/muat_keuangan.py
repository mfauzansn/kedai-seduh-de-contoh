"""Muat spreadsheet target dari tim keuangan ke raw_keuangan.target_toko, semua kolom sebagai teks.

Isinya sengaja berantakan (pemisah titik koma, "Rp95.000.000", "95000000", "Rp 95 jt", nama toko kadang tanpa
"Seduh"). Di lapisan raw tidak ada yang dibetulkan: yang dimuat persis yang dikirim, supaya kalau aturan bersih-bersih
di staging salah, data aslinya masih ada. Muat ulang = ganti utuh (berkas ini selalu dikirim lengkap).
"""
import argparse

import duckdb


def muat(berkas: str, gudang: str) -> int:
    con = duckdb.connect(gudang)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw_keuangan")
    con.execute(
        """CREATE OR REPLACE TABLE raw_keuangan.target_toko AS
           SELECT *, now() AS _dimuat_pada FROM read_csv(?, delim = ';', header = true, all_varchar = true)""",
        [berkas],
    )
    n = con.execute("SELECT COUNT(*) FROM raw_keuangan.target_toko").fetchone()[0]
    con.close()
    return n


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--berkas", default="data/kedai-seduh/keuangan/target_toko.csv")
    a.add_argument("--gudang", default="warehouse.duckdb")
    arg = a.parse_args()
    print(muat(arg.berkas, arg.gudang), "baris target")

"""Muat database aplikasi (SQLite app.db) ke lapisan raw di gudang data (DuckDB). VERSI AWAL: muat penuh.

Versi ini sengaja naif: tiap kali jalan, semua baris semua tabel dibaca ulang dan tabel raw diganti utuh. Benar,
tapi makin lama makin berat, dan perubahan di antara dua muatan tidak tercatat. Di sesi 5 kamu mengubahnya jadi
ekstrak bertahap dengan watermark dan upsert.

Pakai: python ingest/ekstrak_app.py --sumber data/kedai-seduh/app.db --gudang warehouse.duckdb
"""
import argparse
import sqlite3

import duckdb
import pandas as pd

TABEL = ["stores", "products", "customers", "orders", "order_items", "payments"]


def ekstrak(sumber: str, gudang: str) -> dict:
    src = sqlite3.connect(sumber)
    con = duckdb.connect(gudang)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw_app")
    hasil = {}
    for tabel in TABEL:
        # Semua kolom dimuat sebagai teks; mengubah tipe adalah tugas staging di dbt.
        df = pd.read_sql(f"SELECT * FROM {tabel}", src).astype("string")
        con.register("batch", df)
        con.execute(f"CREATE OR REPLACE TABLE raw_app.{tabel} AS SELECT *, now() AS _dimuat_pada FROM batch")
        con.unregister("batch")
        hasil[tabel] = len(df)
    con.close()
    return hasil


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--sumber", default="data/kedai-seduh/app.db")
    a.add_argument("--gudang", default="warehouse.duckdb")
    arg = a.parse_args()
    for t, n in ekstrak(arg.sumber, arg.gudang).items():
        print(f"{t:12s} {n:6d} baris dimuat")

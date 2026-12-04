"""Muat log event aplikasi (JSON Lines) ke raw_events.app_events. VERSI AWAL: semua berkas, ganti utuh.

Di sesi 4 kamu memperbaikinya: muat per partisi tanggal, siap untuk field baru, dan bisa diulang tanpa menumpuk.
"""
import argparse

import duckdb


def muat(folder: str, gudang: str) -> int:
    con = duckdb.connect(gudang)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw_events")
    con.execute(
        f"""CREATE OR REPLACE TABLE raw_events.app_events AS
            SELECT * FROM read_json('{folder}/*/events.jsonl', format = 'newline_delimited')"""
    )
    n = con.execute("SELECT COUNT(*) FROM raw_events.app_events").fetchone()[0]
    con.close()
    return n


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--folder", default="data/kedai-seduh/events")
    a.add_argument("--gudang", default="warehouse.duckdb")
    arg = a.parse_args()
    print(muat(arg.folder, arg.gudang), "baris event")

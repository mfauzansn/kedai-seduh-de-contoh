"""Cuaca harian per kota toko ke raw_cuaca.harian. VERSI AWAL: hanya membaca berkas cadangan (tanpa internet).

Di sesi 4 kamu menambah pemanggilan API NASA POWER (https://power.larc.nasa.gov, data publik; cantumkan sumbernya),
dengan timeout dan percobaan ulang. Berkas cadangan tetap dipakai kalau API tidak bisa dihubungi.
"""
import argparse
import json
from pathlib import Path

import duckdb


def ambil(gudang: str, cadangan: str) -> int:
    mentah = json.loads(Path(cadangan).read_text())
    con = duckdb.connect(gudang)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw_cuaca")
    con.execute("CREATE OR REPLACE TABLE raw_cuaca.respons (kota VARCHAR, respons JSON)")
    con.executemany("INSERT INTO raw_cuaca.respons VALUES (?, ?)", [[k, json.dumps(v)] for k, v in mentah.items()])
    con.execute(
        """CREATE OR REPLACE TABLE raw_cuaca.harian AS
           SELECT kota, strptime(t.tgl, '%Y%m%d')::DATE AS tanggal,
                  (respons -> '$.properties.parameter.T2M_MAX' ->> t.tgl)::DOUBLE AS t2m_max,
                  (respons -> '$.properties.parameter.PRECTOTCORR' ->> t.tgl)::DOUBLE AS prectotcorr,
                  (respons ->> '$.header.fill_value')::DOUBLE AS fill_value
           FROM raw_cuaca.respons,
                LATERAL (SELECT unnest(json_keys(respons -> '$.properties.parameter.T2M_MAX')) AS tgl) t"""
    )
    n = con.execute("SELECT COUNT(*) FROM raw_cuaca.harian").fetchone()[0]
    con.close()
    return n


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--gudang", default="warehouse.duckdb")
    a.add_argument("--cadangan", default="data/kedai-seduh/cuaca_cadangan.json")
    arg = a.parse_args()
    print(ambil(arg.gudang, arg.cadangan), "baris cuaca harian")

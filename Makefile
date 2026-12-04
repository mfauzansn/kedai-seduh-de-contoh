# Satu pintu untuk semua langkah, dipakai sama persis di Codespaces, laptop, GitHub Actions, dan Airflow.
PY ?= python
GUDANG ?= warehouse.duckdb
SAMPAI ?= 2026-06-30
# KS_GUDANG dari environment menang (mis. KS_GUDANG=md:kedai_seduh untuk MotherDuck); kalau kosong, berkas lokal.
ifeq ($(origin KS_GUDANG), undefined)
export KS_GUDANG := $(abspath $(GUDANG))
endif
export DBT_PROFILES_DIR := $(abspath kedai_dbt)

.PHONY: data ingest dbt semua uji bersih

data:            ## bangkitkan data rekaan Kedai Seduh (keadaan per SAMPAI)
	$(PY) data/generator/buat_data.py --keluar data/kedai-seduh --sampai $(SAMPAI)

ingest:          ## muat semua sumber ke lapisan raw
	$(PY) ingest/ekstrak_app.py --sumber data/kedai-seduh/app.db --gudang $(GUDANG)
	$(PY) ingest/ekstrak_events.py --folder data/kedai-seduh/events --gudang $(GUDANG)
	$(PY) ingest/muat_keuangan.py --berkas data/kedai-seduh/keuangan/target_toko.csv --gudang $(GUDANG)
	$(PY) ingest/ekstrak_cuaca.py --gudang $(GUDANG) --cadangan data/kedai-seduh/cuaca_cadangan.json

dbt:             ## seed + build (model, snapshot, tes) dari staging sampai mart
	cd kedai_dbt && dbt seed && dbt build

semua: data ingest dbt

uji:             ## tes Python untuk skrip ingest
	$(PY) -m pytest -q tests

bersih:
	rm -f $(GUDANG) $(GUDANG).wal

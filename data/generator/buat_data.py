#!/usr/bin/env python3
"""Pembangkit data rekaan Kedai Seduh untuk Bootcamp Data Engineering 2027.

Kedai Seduh adalah jaringan kedai kopi REKAAN di delapan kota. Satu kasus dipakai dari sesi 1 sampai capstone supaya
peserta tidak berganti konteks tiap sesi. Data dibangkitkan dengan benih tetap: dijalankan di laptop mana pun hasilnya
sama byte demi byte, jadi angka di materi bisa dihitung ulang (aturan bootcamp: setiap angka dihitung dari datanya).

Sumber yang dibangkitkan (meniru bentuk sumber sungguhan di kantor):
  app.db                  SQLite = database operasional aplikasi (pelanggan, produk, toko, pesanan, item, pembayaran)
                          dengan created_at/updated_at/deleted_at, supaya ingest bertahap dan SCD2 bisa dilatih
  events/dt=YYYY-MM-DD/   log event aplikasi JSON Lines, dengan duplikat dan perubahan skema
  keuangan/target_toko.csv   spreadsheet target dari tim keuangan, sengaja berantakan (format Rupiah, nama toko beda)

Masalah data yang SENGAJA disisipkan (masing-masing dipakai di satu sesi; jangan "dibersihkan" di pembangkit):
  - pesanan uji dari toko TEST (store_id 99)                  - email pelanggan kosong dan huruf besar-kecil campur
  - nama kota tidak seragam ("Jakarta Selatan"/"Jaksel")     - pembayaran yang datang terlambat (late-arriving)
  - perubahan harga produk dan pindah kota pelanggan (SCD2)  - produk yang dihapus lunak (deleted_at)
  - refund (amount negatif)                                  - event dobel (event_id sama) dan field baru di tengah rentang
  - waktu: created_at di database UTC, event di WIB (+07:00)

Pakai:
  python buat_data.py --keluar ../kedai-seduh                 # keadaan sampai 2026-06-30 23:59 WIB
  python buat_data.py --keluar /tmp/ks --sampai 2026-06-15     # keadaan database per tanggal itu (latihan incremental)
"""
import argparse
import bisect
import csv
import json
import random
import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

BENIH = 20270126
MULAI = date(2026, 1, 1)
AKHIR_BAWAAN = date(2026, 6, 30)
WIB = timezone(timedelta(hours=7))
UTC = timezone.utc

KOTA = [  # (kota rapi, ejaan lain yang muncul di data pelanggan)
    ("Jakarta Selatan", ["Jaksel", "JAKARTA SELATAN", "Jakarta Sel."]),
    ("Jakarta Barat", ["Jakbar"]),
    ("Bandung", ["bandung", "Kota Bandung"]),
    ("Surabaya", ["SBY", "surabaya"]),
    ("Yogyakarta", ["Jogja", "Yogya", "DIY"]),
    ("Medan", ["medan"]),
    ("Makassar", ["Ujung Pandang", "makassar"]),
    ("Denpasar", ["Bali", "denpasar"]),
]
TOKO = [  # store_id, nama, kota, buka
    (1, "Seduh Kemang", "Jakarta Selatan", date(2023, 3, 1)),
    (2, "Seduh Blok M", "Jakarta Selatan", date(2024, 1, 15)),
    (3, "Seduh Kebon Jeruk", "Jakarta Barat", date(2024, 6, 1)),
    (4, "Seduh Dago", "Bandung", date(2023, 9, 1)),
    (5, "Seduh Tunjungan", "Surabaya", date(2024, 2, 1)),
    (6, "Seduh Prawirotaman", "Yogyakarta", date(2024, 8, 1)),
    (7, "Seduh Kesawan", "Medan", date(2025, 1, 10)),
    (8, "Seduh Losari", "Makassar", date(2025, 5, 1)),
    (9, "Seduh Renon", "Denpasar", date(2025, 11, 1)),
    (10, "Seduh Sudirman", "Jakarta Selatan", date(2026, 4, 1)),  # baru buka di tengah rentang data
    (99, "TEST - jangan dihitung", "Jakarta Selatan", date(2023, 1, 1)),
]
PRODUK = [  # product_id, nama, kategori, harga awal
    (1, "Kopi Susu Gula Aren", "Kopi susu", 25000), (2, "Es Kopi Susu", "Kopi susu", 23000),
    (3, "Americano", "Kopi hitam", 22000), (4, "Es Americano", "Kopi hitam", 22000),
    (5, "Cappuccino", "Kopi susu", 30000), (6, "Latte", "Kopi susu", 30000),
    (7, "Kopi Tubruk", "Kopi hitam", 15000), (8, "V60 Gayo", "Manual brew", 35000),
    (9, "V60 Toraja", "Manual brew", 35000), (10, "Matcha Latte", "Non-kopi", 32000),
    (11, "Cokelat", "Non-kopi", 28000), (12, "Teh Tarik", "Non-kopi", 20000),
    (13, "Croissant", "Makanan", 22000), (14, "Roti Bakar", "Makanan", 18000),
    (15, "Pisang Goreng", "Makanan", 15000), (16, "Nasi Goreng Kampung", "Makanan", 32000),
    (17, "Es Kopi Pandan", "Kopi susu", 27000), (18, "Cold Brew", "Kopi hitam", 28000),
    (19, "Affogato", "Kopi susu", 33000), (20, "Teh Lemon", "Non-kopi", 18000),
]
NAMA_DEPAN = ["Andi", "Budi", "Citra", "Dewi", "Eka", "Fajar", "Gita", "Hadi", "Intan", "Joko", "Kartika", "Lina",
              "Made", "Nur", "Oki", "Putri", "Rina", "Sari", "Tono", "Umar", "Vina", "Wayan", "Yusuf", "Zahra",
              "Agus", "Bayu", "Dian", "Fitri", "Hendra", "Indah", "Kurnia", "Lestari", "Mega", "Nanda", "Rizki", "Siti"]
NAMA_BELAKANG = ["Saputra", "Wijaya", "Lestari", "Pratama", "Santoso", "Hidayat", "Siregar", "Nasution", "Putri",
                 "Kusuma", "Wibowo", "Rahman", "Simanjuntak", "Sihombing", "Halim", "Gunawan", "Utami", "Setiawan"]
METODE = ["qris", "qris", "qris", "kartu_debit", "tunai", "ewallet", "ewallet"]
KANAL = ["kasir", "kasir", "kasir", "aplikasi", "aplikasi", "ojol"]


def ts(d: datetime) -> str:
    """Disimpan sebagai teks ISO tanpa zona, dalam UTC, seperti kebanyakan kolom timestamp database aplikasi."""
    return d.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")


def bangun(keluar: Path, sampai: date) -> dict:
    r = random.Random(BENIH)
    batas = datetime(sampai.year, sampai.month, sampai.day, 23, 59, 59, tzinfo=WIB)
    keluar.mkdir(parents=True, exist_ok=True)
    db_path = keluar / "app.db"
    if db_path.exists():
        db_path.unlink()
    db = sqlite3.connect(db_path)
    db.executescript(
        """
        CREATE TABLE stores (store_id INTEGER PRIMARY KEY, store_name TEXT, city TEXT, opened_at TEXT,
                             created_at TEXT, updated_at TEXT);
        CREATE TABLE products (product_id INTEGER PRIMARY KEY, product_name TEXT, category TEXT, price INTEGER,
                               created_at TEXT, updated_at TEXT, deleted_at TEXT);
        CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, full_name TEXT, email TEXT, phone TEXT, city TEXT,
                                created_at TEXT, updated_at TEXT);
        CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER, store_id INTEGER, channel TEXT,
                             status TEXT, ordered_at TEXT, created_at TEXT, updated_at TEXT);
        CREATE TABLE order_items (order_item_id INTEGER PRIMARY KEY, order_id INTEGER, product_id INTEGER,
                                  quantity INTEGER, unit_price INTEGER, created_at TEXT);
        CREATE TABLE payments (payment_id INTEGER PRIMARY KEY, order_id INTEGER, method TEXT, amount INTEGER,
                               paid_at TEXT, created_at TEXT);
        """
    )
    awal = datetime(2025, 12, 1, 8, 0, tzinfo=WIB)

    # --- toko
    for sid, nama, kota, buka in TOKO:
        c = datetime(buka.year, buka.month, buka.day, 9, 0, tzinfo=WIB)
        db.execute("INSERT INTO stores VALUES (?,?,?,?,?,?)", (sid, nama, kota, buka.isoformat(), ts(c), ts(c)))

    # --- produk dan riwayat harga (SCD2: harga naik di tanggal tertentu; dua produk dihapus lunak)
    harga = {p[0]: p[3] for p in PRODUK}
    perubahan_harga = {1: (date(2026, 3, 1), 27000), 2: (date(2026, 3, 1), 25000), 5: (date(2026, 4, 15), 32000),
                       8: (date(2026, 5, 1), 38000), 13: (date(2026, 2, 1), 24000),
                       18: (date(2026, 6, 22), 30000)}  # sesudah 15 Juni: bahan demo SCD2 produk (sesi 8)
    dihapus = {15: date(2026, 4, 30), 20: date(2026, 5, 31)}
    for pid, nama, kat, h in PRODUK:
        upd, hapus, h_now = awal, None, h
        if pid in perubahan_harga and perubahan_harga[pid][0] <= sampai:
            tgl, h_now = perubahan_harga[pid]
            upd = datetime(tgl.year, tgl.month, tgl.day, 6, 0, tzinfo=WIB)
        if pid in dihapus and dihapus[pid] <= sampai:
            tgl = dihapus[pid]
            hapus = datetime(tgl.year, tgl.month, tgl.day, 22, 0, tzinfo=WIB)
            upd = max(upd, hapus)
        db.execute("INSERT INTO products VALUES (?,?,?,?,?,?,?)",
                   (pid, nama, kat, h_now, ts(awal), ts(upd), ts(hapus) if hapus else None))

    def harga_pada(pid: int, t: datetime) -> int:
        if pid in perubahan_harga and t.date() >= perubahan_harga[pid][0]:
            return perubahan_harga[pid][1]
        return harga[pid]

    # --- pelanggan: 2.400, sebagian mendaftar di tengah rentang; 120 pindah kota (SCD2)
    pelanggan = []
    for cid in range(1, 2401):
        kota, ejaan = KOTA[r.choices(range(len(KOTA)), weights=[22, 10, 14, 12, 10, 8, 7, 7])[0]]
        kota_tulis = r.choice([kota] * 4 + ejaan)
        nama = f"{r.choice(NAMA_DEPAN)} {r.choice(NAMA_BELAKANG)}"
        surel = None if r.random() < 0.06 else f"{nama.split()[0].lower()}.{cid}@contoh.id"
        if surel and r.random() < 0.08:
            surel = surel.capitalize()  # huruf besar-kecil campur: dedup per email harus lower()
        daftar = awal + timedelta(days=r.randint(0, 200), minutes=r.randint(0, 600))
        telp = f"08{r.randint(11, 99)}{r.randint(10000000, 99999999)}"
        pelanggan.append([cid, nama, surel, telp, kota_tulis, daftar, daftar, kota])
    pindah = r.sample(range(2400), 120)
    for i in pindah:
        p = pelanggan[i]
        t = p[5] + timedelta(days=r.randint(20, 150))
        baru = r.choice([k for k, _ in KOTA if k != p[7]])
        if t <= batas:
            p[4], p[6] = baru, t
    for p in pelanggan:
        if p[5] <= batas:
            db.execute("INSERT INTO customers VALUES (?,?,?,?,?,?,?)", (p[0], p[1], p[2], p[3], p[4], ts(p[5]), ts(p[6])))

    # --- pesanan harian. Pelanggan diurutkan menurut waktu daftar supaya "pelanggan yang sudah terdaftar pada jam t"
    # cukup dicari dengan bisect (versi pertama menyaring 2.400 pelanggan untuk tiap pesanan).
    urut_daftar = sorted(pelanggan, key=lambda p: p[5])
    waktu_daftar = [p[5] for p in urut_daftar]
    oid, iid = 0, 0
    # Pembayaran dikumpulkan dulu, lalu diberi payment_id menurut waktu tercatat (seperti autoincrement sungguhan).
    # Kalau id diberikan menurut urutan pesanan, pembayaran yang datang terlambat menggeser id pembayaran lain antara
    # snapshot 15 Juni dan 30 Juni, dan latihan merge per payment_id jadi salah.
    bayar = []
    hari = MULAI
    musim = {1: 1.0, 2: 0.95, 3: 1.05, 4: 1.1, 5: 1.0, 6: 1.08}
    while hari <= sampai:
        for sid, _, _, buka in TOKO:
            if buka > hari:
                continue
            dasar = 4 if sid == 99 else (26 if sid in (1, 2, 10) else 18)
            if sid == 99 and r.random() < 0.7:
                continue
            akhir_pekan = hari.weekday() >= 5
            n = max(0, int(r.gauss(dasar * musim[hari.month] * (1.25 if akhir_pekan else 1.0), 4)))
            for _ in range(n):
                oid += 1
                jam = r.choices(range(7, 23), weights=[4, 9, 8, 5, 5, 7, 6, 5, 6, 8, 9, 8, 6, 4, 3, 2])[0]
                t = datetime(hari.year, hari.month, hari.day, jam, r.randint(0, 59), r.randint(0, 59), tzinfo=WIB)
                n_aktif = bisect.bisect_right(waktu_daftar, t)
                cust = urut_daftar[r.randrange(n_aktif)][0] if n_aktif and r.random() < 0.78 else None  # 22% tanpa akun
                kanal = r.choice(KANAL)
                status = r.choices(["completed", "cancelled", "refunded"], weights=[93, 5, 2])[0]
                upd = t + timedelta(minutes=r.randint(1, 30))
                if status == "refunded":
                    upd_refund = t + timedelta(days=r.randint(1, 5))
                    # Keadaan per tanggal: refund yang terjadi sesudah batas belum ada, pesanan masih completed.
                    if upd_refund <= batas:
                        upd = upd_refund
                    else:
                        status = "completed"
                db.execute("INSERT INTO orders VALUES (?,?,?,?,?,?,?,?)",
                           (oid, cust, sid, kanal, status, ts(t), ts(t), ts(min(upd, batas))))
                total = 0
                for _ in range(r.choices([1, 2, 3, 4], weights=[45, 35, 15, 5])[0]):
                    iid += 1
                    aktif_produk = [p for p in PRODUK if not (p[0] in dihapus and dihapus[p[0]] < t.date())]
                    prod = r.choice(aktif_produk)
                    q = r.choices([1, 2, 3], weights=[80, 16, 4])[0]
                    up = harga_pada(prod[0], t)
                    total += q * up
                    db.execute("INSERT INTO order_items VALUES (?,?,?,?,?,?)", (iid, oid, prod[0], q, up, ts(t)))
                if status == "cancelled":
                    continue
                # pembayaran; 3% baru tercatat 1-3 hari kemudian (late-arriving)
                telat = r.random() < 0.03
                tb = t + (timedelta(days=r.randint(1, 3), hours=r.randint(0, 5)) if telat else timedelta(seconds=r.randint(20, 300)))
                # Diundi SEBELUM dicek terhadap batas: pengundian yang bergantung pada batas menggeser urutan acak, dan
                # data per 15 Juni tidak lagi jadi awalan data per 30 Juni (latihan ingest bertahap butuh sifat itu).
                metode = r.choice(METODE)
                if tb <= batas:
                    bayar.append((ts(tb), oid, metode, total))
                if status == "refunded":
                    bayar.append((ts(upd), oid, "refund", -total))
        hari += timedelta(days=1)
    for i, (t_bayar, o, m, jumlah) in enumerate(sorted(bayar), 1):
        db.execute("INSERT INTO payments VALUES (?,?,?,?,?,?)", (i, o, m, jumlah, t_bayar, t_bayar))
    db.commit()

    # --- log event aplikasi: 30 hari terakhir saja (cukup untuk latihan JSON dan partisi)
    ev_dir = keluar / "events"
    if ev_dir.exists():
        for f in sorted(ev_dir.rglob("*"), reverse=True):
            f.unlink() if f.is_file() else f.rmdir()
    n_ev = 0
    mulai_ev = sampai - timedelta(days=29)
    d = mulai_ev
    while d <= sampai:
        # Benih per hari: event hari yang sudah lewat tidak berubah walau --sampai berbeda (partisi yang dimuat ulang
        # harus identik; versi pertama memakai pengacak bersama dan isi partisi lama ikut berubah).
        r = random.Random(f"{BENIH}-event-{d.isoformat()}")
        baris = []
        for _ in range(r.randint(280, 420)):
            jam = r.randint(7, 22)
            t = datetime(d.year, d.month, d.day, jam, r.randint(0, 59), r.randint(0, 59), tzinfo=WIB)
            sesi = f"s{r.randint(10**7, 10**8 - 1)}"
            jenis = r.choices(["app_open", "view_menu", "add_to_cart", "checkout"], weights=[30, 35, 22, 13])[0]
            e = {"event_id": f"e{d.strftime('%Y%m%d')}{len(baris):05d}", "event_type": jenis,
                 "event_time": t.isoformat(), "session_id": sesi,
                 "customer_id": urut_daftar[r.randrange(max(1, bisect.bisect_right(waktu_daftar, t)))][0] if r.random() < 0.6 else None,
                 "store_id": r.choice([s[0] for s in TOKO if s[0] != 99 and s[3] <= d])}
            if jenis in ("add_to_cart", "checkout"):
                e["product_id"] = r.choice(PRODUK)[0]
            # perubahan skema: mulai 2026-06-20 aplikasi mengirim app_version
            if d >= date(2026, 6, 20):
                e["app_version"] = r.choice(["3.1.0", "3.2.0"])
            baris.append(e)
            if r.random() < 0.02:  # dikirim ulang oleh aplikasi: event_id sama
                baris.append(dict(e))
        p = ev_dir / f"dt={d.isoformat()}"
        p.mkdir(parents=True, exist_ok=True)
        with open(p / "events.jsonl", "w", encoding="utf-8") as f:
            for e in baris:
                f.write(json.dumps(e, ensure_ascii=False) + "\n")
        n_ev += len(baris)
        d += timedelta(days=1)

    # --- spreadsheet target keuangan (sengaja berantakan); benih sendiri, jadi tidak bergantung pada --sampai
    r = random.Random(f"{BENIH}-target")
    (keluar / "keuangan").mkdir(exist_ok=True)
    with open(keluar / "keuangan" / "target_toko.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(["Bulan", "Toko", "Target Omzet", "Catatan"])
        nama_lain = {1: "Kemang", 2: "Blok M", 3: "Kebon Jeruk", 4: "Dago", 5: "Tunjungan", 6: "Prawirotaman",
                     7: "Kesawan", 8: "Losari", 9: "Renon", 10: "Sudirman"}
        for bulan in range(1, 7):
            for sid, _, _, buka in TOKO:
                if sid == 99 or buka > date(2026, bulan, 28):
                    continue
                target = (95_000_000 if sid in (1, 2, 10) else 62_000_000) + r.randint(-6, 6) * 1_000_000
                tulisan = r.choice([f"Rp{target:,}".replace(",", "."), f"{target}", f"Rp {target / 1e6:.0f} jt"])
                w.writerow([f"2026-{bulan:02d}", r.choice([nama_lain[sid], f"Seduh {nama_lain[sid]}"]), tulisan,
                            "toko baru" if sid == 10 else ""])

    hitung = {t: db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
              for t in ("stores", "products", "customers", "orders", "order_items", "payments")}
    db.close()
    hitung["events"] = n_ev
    return hitung


if __name__ == "__main__":
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--keluar", default=str(Path(__file__).resolve().parents[1] / "kedai-seduh"))
    a.add_argument("--sampai", default=AKHIR_BAWAAN.isoformat(), help="keadaan database per tanggal ini (WIB)")
    arg = a.parse_args()
    s = date.fromisoformat(arg.sampai)
    if not MULAI <= s <= AKHIR_BAWAAN:
        raise SystemExit(f"--sampai harus di antara {MULAI} dan {AKHIR_BAWAAN}")
    print(json.dumps(bangun(Path(arg.keluar), s), indent=1))

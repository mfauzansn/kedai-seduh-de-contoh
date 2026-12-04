-- Waktu di database aplikasi tersimpan dalam UTC tanpa zona. Laporan Kedai Seduh memakai tanggal dan jam WIB:
-- pesanan pukul 08.15 WIB tercatat 01.15 UTC. Kedai buka 07.00-22.00 WIB, jadi tanggal pesanan sama di UTC dan WIB,
-- tapi jam sibuk dan pembayaran yang tercatat lewat tengah malam bergeser kalau WIB lupa dipakai.
select
    cast(order_id as integer) as order_id,
    cast(customer_id as integer) as customer_id,
    cast(store_id as integer) as store_id,
    channel as kanal,
    status,
    cast(ordered_at as timestamp) as ordered_at_utc,
    cast(ordered_at as timestamp) + interval 7 hour as ordered_at_wib,
    cast(cast(ordered_at as timestamp) + interval 7 hour as date) as tanggal_wib,
    cast(updated_at as timestamp) as updated_at
from {{ source('app', 'orders') }}

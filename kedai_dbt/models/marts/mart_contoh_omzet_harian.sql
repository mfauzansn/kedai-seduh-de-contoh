-- Contoh mart pertama (Pekan 0): omzet per tanggal WIB dari pesanan completed. Belum membuang toko TEST, belum
-- memakai item pesanan: angkanya belum benar, dan di sesi 6-8 kamu menggantinya dengan model yang lengkap dan teruji.
select
    tanggal_wib as tanggal,
    count(*) as pesanan_selesai
from {{ ref('stg_app__orders') }}
where status = 'completed'
group by 1

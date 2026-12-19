<!-- Dokumen desain ini ditulis dalam Bahasa Indonesia. Nama modul, state, tabel, field, dan istilah teknis dipertahankan agar dapat dicari di repositori. -->

# Desain Teknis Executor V2 — Nafazbot

- Repositori: nzf210/nafaz_arb
- Cabang implementasi yang diaudit: feat/v2-bootstrap-config-stop-fencing
- Baseline source audit: 97819da0d068ca67f8c51f74cb2f9129f150a270
- Status: DESAIN ACUAN; implementasi V2 parsial pada branch tersebut — NOT LIVE-CERTIFIED
- Ruang lingkup: desain ulang internal executor, lifecycle order, pengelolaan dua kaki, PnL, exit, dan pemulihan.
- Batas tegas: tidak ada perubahan kode trading, migrasi database, konfigurasi live, atau sumber daya produksi melalui dokumen ini.

## 0. Ringkasan keputusan yang telah disetujui

| Area | Keputusan |
|---|---|
| Model coordinator | Satu logical Execution Coordinator pusat |
| Deployment coordinator | Satu proses aktif + satu standby |
| State canonical | Supabase/PostgreSQL |
| Recovery | Event-driven sebagai jalur utama, ditambah startup recovery dan periodic safety sweep |
| Sumber event | Private WebSocket + REST fallback per CEX |
| Client order ID | Wajib digunakan jika didukung exchange; local intent ID selalu wajib |
| SUBMISSION_UNKNOWN | Recovery window dan kebijakan timeout per CEX |
| Exchange Gateway | Mutation Gateway khusus create/cancel; seluruh private API tetap melalui Exchange Adapter terstandardisasi |
| Kegagalan Supabase | Stop new exposure; tindakan protektif hanya jika state exchange dapat diverifikasi |
| Scope refactor | Rebuild internal executor; strategi dan formula ekonomi tetap dipertahankan |
| Opportunity ranking | Ranking kandidat berdasarkan estimasi profit bersih dan kualitas eksekusi, sebelum coordinator menerima kandidat |
| Two-leg | Spot dan Futures memiliki lifecycle independen; setiap Spot fill yang menambah exposure wajib dipertimbangkan untuk hedge Futures |
| Exit | Keputusan berdasarkan estimasi net PnL seluruh pasangan dan risiko exposure, bukan profit satu kaki secara terpisah |

Keputusan penting: satu coordinator pusat tidak berarti semua order harus diproses serial global. Coordinator adalah satu pusat otoritas; session berbeda boleh berjalan paralel dengan ownership, fencing, dan batas concurrency yang eksplisit.

## 1. Tujuan desain

Executor V2 harus menjadi pengendali lifecycle ekonomi dari kandidat peluang sampai seluruh exposure ditutup dan direkonsiliasi.

Sistem harus mampu:
1. Mengurutkan peluang berdasarkan potensi profit bersih yang realistis, bukan spread mentah.
2. Memvalidasi ulang peluang sebelum order dikirim karena harga, fee, saldo, dan likuiditas dapat berubah.
3. Membentuk dan mengelola Spot serta Futures secara independen tetapi dalam satu execution session.
4. Menjamin setiap Spot fill yang menciptakan exposure mendapatkan keputusan hedge yang eksplisit dan tepat waktu.
5. Menghitung PnL gabungan dua kaki, fee, funding, slippage, konversi mata uang, realized dan unrealized PnL.
6. Memilih exit berdasarkan net liquidation value yang dapat dieksekusi sekarang, target profit, biaya keluar, risiko, dan umur posisi.
7. Memulihkan order dan posisi setelah timeout, event hilang, WebSocket putus, atau proses restart.
8. Mencegah duplicate order, double-counted fill, ownership ganda, dan penutupan posisi yang salah.
9. Mempertahankan strategi yang sudah ada: Adaptive Maker Pegging, aggressive execution, dynamic profit target, fee engine, sizing, risk limits, dan aturan per CEX.

Non-goal:
- Tidak mengganti scanner Go menjadi Python atau sebaliknya.
- Tidak mengubah formula strategi secara diam-diam.
- Tidak mengasumsikan semua CEX mendukung kemampuan private WebSocket atau client order ID yang sama.
- Tidak menjadikan Redis sebagai sumber kebenaran order/posisi.
- Tidak mengaktifkan trading LIVE sebelum seluruh capability dan acceptance gate lulus.

## 2. Arsitektur tingkat tinggi

Opportunity Scanner / Evaluator
  -> Opportunity Normalizer
  -> Net Profit Estimator
  -> Opportunity Ranker + Priority Queue
  -> Central Execution Coordinator
       -> Risk & Admission Gate
       -> Execution Session Manager
       -> Spot Leg Manager
       -> Futures Leg Manager
       -> Pair PnL / Exposure Engine
       -> Exit Decision Engine
       -> Mutation Gateway (create/cancel)
       -> Exchange Adapter (private read + normalized venue contract)
       -> Reconciliation Engine
       -> Durable Command Processor

Supabase/PostgreSQL menyimpan canonical state:
- opportunity decision snapshot;
- execution sessions dan legs;
- order intents dan order registry;
- order events dan fills;
- balances/positions snapshots beserta freshness;
- PnL snapshots dan realized PnL ledger;
- risk state;
- leases/fencing tokens;
- command journal;
- transactional outbox.

Redis hanya untuk:
- ephemeral opportunity notification/queue acceleration;
- cache yang dapat dibangun ulang;
- wake-up signal;
- koordinasi non-canonical yang tidak menggantikan fencing database;
- telemetry/cache sementara.

### 2.1 Batas tanggung jawab

| Komponen | Tanggung jawab | Tidak boleh |
|---|---|---|
| Scanner | Mengumpulkan public market data dan membentuk kandidat | Mengirim private order |
| Opportunity Evaluator | Menghitung estimasi ekonomi dan kelayakan kandidat | Menganggap estimasi sebagai realized profit |
| Opportunity Ranker | Mengurutkan kandidat yang lolos hard filters | Mengubah risk limits atau mengabaikan freshness |
| Execution Coordinator | Satu otoritas untuk admission, session, ownership, lifecycle orchestration | Menanamkan kode khusus CEX atau formula strategi |
| Spot Leg Manager | Lifecycle order/fill/exposure Spot | Mengasumsikan Futures leg otomatis sama statusnya |
| Futures Leg Manager | Lifecycle order/fill/position Futures | Menutup posisi tanpa validasi side/position mode |
| Pair PnL Engine | Menghitung nilai ekonomi gabungan pasangan | Menjumlahkan persentase dua kaki secara naif |
| Exit Decision Engine | Memilih tindakan exit/hold/reduce/repair dari data tervalidasi | Menutup satu kaki hanya karena kaki itu sendiri hijau |
| Exchange Adapter | Private read dan normalisasi capability/response CEX | Mengirim create/cancel di luar gateway |
| Mutation Gateway | Semua create/cancel order; idempotency, timeout, rate policy | Blind retry pada hasil ambigu |
| Reconciliation Engine | Membandingkan durable state dengan bukti exchange | Menganggap event stream lengkap/berurutan |
| Telegram | Query dan membuat durable operator command | Memanggil private exchange langsung |

## 3. Opportunity Evaluation dan Ranking

### 3.1 Penempatan ranking

Ranking terjadi setelah kandidat dinormalisasi dan hard filters diperiksa, tetapi sebelum kandidat diserahkan ke Execution Coordinator.

Alur:
1. Scanner memperoleh book/ticker/funding dan status freshness.
2. Normalizer memastikan venue, market type, symbol, quote currency, contract size, tick/lot size, dan timestamp konsisten.
3. Hard filters menolak kandidat yang tidak valid: book stale/gap, symbol tidak cocok, market tidak didukung, minimum notional gagal, saldo tidak cukup, fee tidak terverifikasi, atau risk circuit terbuka.
4. Net Profit Estimator menghitung estimasi profit dua kaki pada ukuran kandidat yang realistis.
5. Ranker mengurutkan kandidat berdasarkan expected net return, expected net profit dalam mata uang dasar, kualitas fill, risiko, dan umur quote.
6. Kandidat dikirim ke priority queue dengan ranking snapshot dan expiry.
7. Coordinator mengambil kandidat dan melakukan final revalidation menggunakan data terbaru sebelum membuat intent.

Ranking tidak boleh menjadi otoritas untuk melewati risk gate. Kandidat nomor satu tetap dapat ditolak coordinator jika harga, saldo, fee, atau exposure berubah.

### 3.2 Hard filters dan ranking score

Hard filters dijalankan sebelum scoring. Contoh:
- kedua market/leg capability berstatus ENABLED dan telah tersertifikasi;
- book kedua kaki masih fresh dan tidak crossed/malformed;
- fee source memiliki status valid;
- order size memenuhi min amount, min notional, precision dan contract size;
- saldo tersedia dan tidak sedang reserved;
- funding/position mode dapat dibaca bila dibutuhkan;
- tidak ada unresolved orphan order atau RECONCILIATION_REQUIRED pada scope terkait;
- tidak melampaui max pending/open Spot order per CEX;
- estimated net profit melewati minimum strategy threshold.

Setelah hard filters, ranking score dapat menggunakan faktor:
- expected net profit dalam mata uang dasar;
- expected net ROI atas modal yang benar-benar terikat;
- estimated fill probability;
- spread depth/slippage pada ukuran order;
- quote age dan volatilitas;
- fee confidence dan funding uncertainty;
- execution latency dan venue health;
- imbalance/unwind risk.

Rekomendasi: gunakan lexicographic gates + normalized score, bukan satu rumus campuran yang membuat hard risk dapat dikalahkan oleh profit tinggi. Urutan prioritas:
1. Validity/safety gate — wajib lolos.
2. Minimum net-profit gate — wajib lolos.
3. Ranking score — mengurutkan kandidat yang lolos.
4. Coordinator final admission — pemeriksaan terakhir sebelum create.

Skor awal yang dapat diuji (bukan formula final produksi):
- komponen utama: expected net profit / expected capital;
- penyesuaian positif: fill probability dan depth;
- penalti: slippage, quote staleness, volatility, funding uncertainty, API degradation, dan unwind cost.
Bobot tidak boleh ditetapkan tanpa backtest/replay terhadap data historis dan paper/shadow validation. Jangan menyortir hanya berdasarkan spread persen.

### 3.3 Candidate snapshot dan freshness

Setiap kandidat harus menyimpan snapshot:
- opportunity_id dan candidate version;
- venue/account scope dan canonical pair;
- native market symbols;
- bid/ask depth kedua kaki;
- exchange timestamp dan receive timestamp;
- estimated order quantity/notional;
- expected entry price dan expected exit assumptions;
- maker/taker fee assumptions dan sumbernya;
- funding assumptions;
- conversion rates untuk IDR/USDT/USDC atau mata uang dasar;
- estimated gross/net PnL, net ROI, slippage dan confidence;
- ranking score dan alasan ranking;
- expiry/deadline.

Saat coordinator menerima kandidat, semua input yang dapat berubah harus divalidasi ulang. Candidate yang expired atau snapshot-nya stale tidak boleh dieksekusi.

### 3.4 Queue semantics

Redis priority queue boleh mempercepat dispatch, tetapi tidak menjadi satu-satunya catatan kandidat atau execution intent. Jika kandidat hilang dari queue, tidak boleh ada order yang sudah terkirim tanpa durable intent. Jika diperlukan delivery yang dapat dipulihkan, gunakan durable opportunity dispatch/outbox di Postgres dengan Redis sebagai wake-up.

Ranking harus stabil untuk kandidat dengan snapshot yang sama; tie-breaker deterministik: score, expected net profit, timestamp, lalu opportunity_id. Hindari starvation: kandidat bernilai lebih kecil tidak boleh tertahan tanpa batas jika tetap valid dan belum kedaluwarsa.

## 4. Ekonomi dua kaki dan Pair PnL Engine

### 4.1 Prinsip wajib

Semua keputusan profit/exit menggunakan hasil gabungan dua kaki dalam satu unit mata uang dasar yang disepakati untuk strategy/account, setelah memasukkan biaya relevan.

Jangan:
- menjumlahkan persentase profit Spot dan Futures secara langsung;
- menganggap unrealized PnL Futures sama dengan keuntungan yang sudah dapat direalisasikan;
- mengabaikan fee entry/exit, funding, borrow/interest jika berlaku, conversion spread, dan slippage;
- memakai last price/mark price sebagai bukti bahwa posisi dapat ditutup pada harga tersebut;
- menilai Spot untung secara terpisah lalu menutupnya tanpa menghitung exposure Futures yang tersisa.

### 4.2 Tiga tampilan profit yang berbeda

A. Estimated entry PnL:
- estimasi sebelum order, berdasarkan book dan ukuran kandidat;
- mencakup expected entry/exit fee, slippage, funding assumptions, conversion dan depth;
- hanya untuk ranking/admission.

B. Actual realized/unrealized PnL:
- berdasarkan fills aktual dan posisi aktual;
- realized PnL dihitung dari fill close yang terkonfirmasi;
- unrealized PnL memakai valuation yang sesuai dengan instrument dan side;
- fee aktual dan funding aktual dicatat terpisah agar tidak dihitung dua kali.

C. Net liquidation PnL (jika ditutup sekarang):
- nilai yang diperkirakan dapat direalisasikan jika kedua kaki ditutup sekarang;
- menggunakan bid/ask depth yang dapat dieksekusi untuk ukuran aktual;
- memasukkan expected close fee, slippage, funding accrued/expected sampai close, dan conversion cost;
- menjadi input utama Exit Decision Engine.

### 4.3 Rumus konseptual

Untuk Spot:
- Spot net liquidation value = proceeds jual berdasarkan bid depth yang dapat dieksekusi - expected exit fee - slippage/impact - conversion cost.
- Spot economic PnL = net liquidation value - allocated entry cost - entry fee - biaya terkait lainnya.
- Jika ada beberapa entry fills, gunakan lot/cost-basis policy yang eksplisit dan konsisten (misalnya weighted average cost atau metode yang sudah berlaku). Jangan mengubah metode tanpa migration/reconciliation plan.

Untuk Futures:
- Unrealized PnL dihitung sesuai contract type, contract size, side, entry average, mark/valuation policy, dan venue.
- Short linear contract secara konseptual: (average entry price - executable close buy price) × base exposure/contract multiplier, setelah penyesuaian contract denomination.
- Short inverse/contract khusus harus memakai formula venue/instrument; jangan menggunakan formula linear generik.
- Kurangi close fee, slippage/impact, funding accrued dan biaya relevan.
- Close price harus memakai ask depth untuk menutup short dengan BUY, bukan ticker last.

Pair net liquidation PnL:
- Pair net liquidation PnL = Spot net liquidation PnL + Futures net liquidation PnL + realized PnL yang belum masuk pair ledger - biaya pair yang belum dialokasikan.
- Jika realized PnL sudah dimasukkan ke cost basis/snapshot, jangan ditambahkan lagi.
- Seluruh komponen dikonversi ke mata uang dasar menggunakan rate yang timestamp/freshness-nya tervalidasi.

Pair net return:
- Pair net ROI = pair net liquidation PnL / capital basis yang didefinisikan secara konsisten.
- Capital basis harus menjelaskan apakah memakai gross notional, margin committed, atau total capital at risk. Jangan mencampur denominator antar kandidat.

### 4.4 Fee, funding dan konversi

Setiap fee record menyimpan:
- venue, account, market, order/trade ID;
- maker/taker classification jika tersedia;
- fee amount, fee currency, rate/source, confidence;
- actual vs estimated flag;
- timestamp dan fill association.

Fee engine harus:
- mempertahankan existing maker/taker source dan verification state;
- memakai fee aktual dari trade bila tersedia;
- tidak menggandakan fee aktual dengan estimasi;
- menandai fee yang belum diketahui sebagai uncertainty, bukan nol;
- memasukkan fee dalam token lain melalui conversion rate yang valid.

Funding:
- catat funding payment aktual dari exchange bila tersedia;
- estimasi funding berikutnya hanya untuk keputusan hold/exit, dengan uncertainty;
- bedakan realized funding dari projected funding;
- jangan menganggap funding rate positif/negatif memberi hasil yang sama untuk semua side.

FX/conversion:
- setiap conversion memakai source, timestamp, spread/fee dan freshness;
- jika quote currencies berbeda, semua legs dinormalisasi ke base currency yang sama;
- jika conversion rate stale/tidak tersedia, tandai PnL confidence rendah dan tahan entry baru sesuai risk policy.

### 4.5 PnL reconciliation

PnL ledger dibangun dari fill, fee, funding, conversion dan adjustment yang memiliki identitas sumber. Snapshot PnL adalah hasil turunan yang dapat dibangun ulang. Setiap update harus idempotent. PnL engine harus menyediakan breakdown per:
- Spot;
- Futures;
- realized;
- unrealized;
- fee entry;
- fee exit estimate;
- funding realized/projected;
- slippage/impact;
- conversion;
- total pair net liquidation;
- confidence/freshness.

## 5. Two-Leg Execution Controller dan kewajiban hedge

### 5.1 Makna "wajib open order saat Spot terbuka"

Desain membedakan tiga kondisi:
1. Spot order masih OPEN tetapi belum ada fill: belum ada Spot exposure dari order tersebut. Sistem harus memiliki kebijakan hedge readiness sebelum membiarkan order maker tetap aktif, tetapi tidak boleh menciptakan Futures quantity fiktif.
2. Spot order PARTIALLY_FILLED atau FILLED: setiap tambahan Spot fill yang meningkatkan exposure wajib menghasilkan hedge decision untuk delta yang belum terlindungi. Secara default strategi pasangan ini harus mengirim/menjaga Futures hedge order sesuai target hedge ratio dan aturan existing.
3. Spot order cancel/reject/unknown: tetap rekonsiliasi kemungkinan fill/cancel race sebelum menyimpulkan exposure nol.

Jadi, aturan yang tepat bukan "selalu kirim Futures order sebesar total Spot order saat Spot pending". Aturannya adalah **setiap Spot fill yang terkonfirmasi dan belum terlindungi harus segera diproses oleh hedge controller**. Ini menghindari short berlebih sebelum Spot benar-benar terisi, tetapi tetap melindungi exposure begitu fill terjadi.

### 5.2 Hedge accounting

Untuk setiap leg simpan:
- target quantity;
- submitted quantity;
- cumulative filled quantity;
- canceled/rejected quantity;
- verified net position quantity;
- hedge target ratio;
- hedged quantity;
- unhedged quantity;
- in-flight hedge quantity;
- tolerance/rounding remainder;
- exposure age.

Unhedged quantity:
- Spot exposure terverifikasi dikurangi Futures hedge exposure terverifikasi yang ekuivalen setelah contract-size conversion.
- In-flight Futures order tidak boleh dianggap sebagai hedge terisi.
- Futures position yang belum diverifikasi tidak boleh dianggap melindungi Spot.
- Rounding/lot-size remainder harus terlihat dan dibatasi oleh risk policy.

### 5.3 Urutan eksekusi

Urutan maker/aggressive harus tetap mengikuti strategy yang sudah ada. Controller mengelola lifecycle dan delta:
1. Coordinator menyimpan session dan kedua leg.
2. Spot Leg Manager mengirim order sesuai strategi.
3. Fill event Spot masuk ledger dan dideduplikasi.
4. Controller menghitung delta Spot baru yang belum terlindungi.
5. Futures Leg Manager mengirim hedge untuk delta yang diizinkan, dengan side/position mode/contract size benar.
6. Reconciliation memastikan Futures fill/position benar.
7. Controller memperbarui residual exposure.
8. Jika hedge gagal/terlambat, risk policy menjalankan tindakan protektif yang sudah disetujui: retry terbatas setelah ambiguity resolved, cancel remaining Spot order, reduce/rollback, atau force-close. Tidak boleh mengirim create ulang saat hasil sebelumnya unknown.

### 5.4 Hedge deadline dan fail-safe

Setiap CEX/pair mempunyai hedge latency budget yang dapat dikonfigurasi. Jika terlampaui:
- tandai session DEGRADED/UNHEDGED;
- stop menambah Spot exposure;
- batalkan sisa Spot entry jika aman dan sesuai state;
- verifikasi order/position Futures;
- jalankan existing rollback/force-close policy berdasarkan exposure aktual;
- eskalasi Telegram/incident bila hedge tidak dapat dipastikan.

Tidak ada satu angka global sebelum latency, API behavior dan market liquidity diukur.

## 6. Exit Decision Engine — kapan waktu keluar paling tepat

### 6.1 Tujuan

Exit bukan sekadar "profit salah satu kaki sudah positif". Exit Engine memilih tindakan yang memaksimalkan expected net outcome sambil menjaga risiko pair dan memastikan kedua kaki ditutup/diimbangkan dengan benar.

Input wajib:
- actual Spot fills dan cost basis;
- verified Futures position, entry average, contract size dan side;
- open/pending orders kedua kaki;
- pair net liquidation PnL;
- actual fee dan estimated close fee;
- funding realized/projected;
- bid/ask depth dan executable close VWAP;
- spread convergence/divergence;
- volatility dan quote freshness;
- remaining unhedged exposure;
- target profit dinamis;
- stop loss/risk limits;
- time-in-trade dan opportunity cost;
- exchange health, rate-limit state, private stream freshness;
- exit strategy/maker/aggressive configuration.

### 6.2 Exit conditions

Engine mengevaluasi:
1. Target profit: pair net liquidation PnL mencapai dynamic net target setelah biaya.
2. Stop loss: pair net loss atau risk metric melewati batas.
3. Spread convergence: expected edge tersisa tidak cukup membayar biaya/risiko hold.
4. Spread reversal: kondisi pasar bergerak melawan pasangan.
5. Funding/holding cost: biaya hold yang diproyeksikan menghapus expected edge.
6. Time stop: posisi terlalu lama atau opportunity cost melampaui manfaat menunggu.
7. Liquidity deterioration: depth tidak cukup untuk keluar dengan slippage yang dapat diterima.
8. Risk/emergency: posisi, exchange, data, atau account state tidak lagi aman.
9. Partial exit: hanya bila strategy/risk policy mengizinkan dan residual pair exposure dihitung ulang.

### 6.3 Menilai Spot yang masih untung

Jika Spot masih profit tetapi Futures mengalami loss, jangan melihat Spot secara terpisah. Hitung:
- Spot net liquidation PnL jika dijual sekarang;
- Futures net liquidation PnL jika short ditutup sekarang;
- total pair net liquidation PnL;
- fee dan slippage untuk kedua tindakan;
- exposure yang tersisa jika hanya satu kaki ditutup.

Contoh konseptual:
- Spot net liquidation PnL: +12 unit mata uang dasar.
- Futures net liquidation PnL: -7 unit.
- Estimasi close fees/slippage tambahan: -2 unit.
- Pair net liquidation PnL: +3 unit.

Walaupun Futures sedang rugi, pasangan masih berpotensi net profit jika ditutup sekarang. Sebaliknya, Spot yang untung +12 tidak berarti exit menguntungkan jika Futures loss -15 dan biaya close -2. Keputusan dibuat pada angka pair + biaya close.

Jika satu kaki ditutup lebih dahulu karena keterbatasan likuiditas, sistem wajib menandai leg lain sebagai residual directional exposure, memperbarui risk limits, dan segera membuat rencana penyelesaian. Jangan menganggap session selesai hanya karena salah satu leg sudah closed.

### 6.4 Exit action planning

Exit Engine mengeluarkan keputusan terstruktur:
- HOLD;
- CANCEL_REMAINING_ENTRY;
- REDUCE_SPOT;
- CLOSE_FUTURES;
- CLOSE_SPOT;
- CLOSE_BOTH;
- REPAIR_HEDGE;
- EMERGENCY_UNWIND;
- WAIT_FOR_RECONCILIATION.

Keputusan harus berisi alasan, input snapshot, estimated net PnL before/after, expected slippage, exposure after action, deadline, dan confidence. Coordinator memvalidasi risk/ownership sebelum menjalankan action.

Urutan close tidak boleh hard-coded sama untuk semua CEX. Pilihan close Spot dahulu atau Futures dahulu mempertimbangkan:
- mana yang paling likuid/cepat;
- risiko market bergerak saat kaki lain belum ditutup;
- margin/liquidation risk Futures;
- kemampuan reduceOnly;
- actual exposure dan hedge ratio;
- fee dan slippage;
- order state/unknown state.

### 6.5 Anti-churn dan hysteresis

Untuk mencegah order cancel/replace/exit bolak-balik:
- gunakan threshold hysteresis;
- minimum dwell/cooldown yang sesuai strategy;
- evaluasi perubahan PnL setelah biaya, bukan noise tick;
- pertahankan Adaptive Maker Pegging dan dynamic target semantics;
- emergency/risk exit boleh mengesampingkan dwell time;
- setiap perubahan target/exit decision dicatat dengan reason code.

Parameter threshold tidak ditetapkan di dokumen desain; harus diambil dari konfigurasi strategi saat ini atau ditinjau terpisah dengan data replay.

## 7. State machine

### 7.1 Order lifecycle

State yang diusulkan:
- INTENT_CREATED
- SUBMISSION_PENDING
- SUBMISSION_UNKNOWN
- OPEN
- PARTIALLY_FILLED
- CANCEL_PENDING
- FILLED
- CANCELED
- REJECTED
- RECONCILIATION_REQUIRED

Aturan:
- intent durable sebelum write;
- timeout create -> SUBMISSION_UNKNOWN;
- timeout cancel -> tetap CANCEL_PENDING/RECONCILIATION_REQUIRED sampai diverifikasi;
- cancel ack bukan bukti tidak ada fill;
- state tidak boleh mundur akibat event lama;
- FILLED/CANCELED tidak menghapus kemungkinan fill yang belum direkonsiliasi;
- status terminal hanya final setelah order/trade evidence cukup.

### 7.2 Leg lifecycle

CREATED -> ENTRY_WORKING -> PARTIALLY_EXPOSED -> HEDGING/PROTECTED -> OPEN_PROTECTED -> EXIT_WORKING -> CLOSED_VERIFIED

Status pengecualian:
- UNHEDGED
- DEGRADED
- RECOVERY_REQUIRED
- RECONCILIATION_REQUIRED
- ABORTING

### 7.3 Execution session lifecycle

CREATED -> VALIDATING -> EXECUTING -> MANAGING -> EXITING -> RECONCILING -> COMPLETED

Status pengecualian:
- REJECTED
- DEGRADED
- RECOVERY_REQUIRED
- ABORTING
- FAILED

Session hanya COMPLETED jika:
- tidak ada order aktif/pending yang dimiliki session;
- Spot exposure verified sesuai target terminal (biasanya nol);
- Futures position verified flat atau residual exposure secara eksplisit dialihkan ke incident/manual ownership;
- fills, fees, funding dan PnL telah direkonsiliasi sesuai toleransi;
- tidak ada command kritis yang belum selesai.

## 8. Reconciliation dan event architecture

### 8.1 Jalur event utama

Private WebSocket event -> Event Normalizer -> Durable Event Inbox/Outbox -> Deduplication -> Order/Fill/Position Reconciliation -> State transition -> PnL/Exposure update -> Coordinator notification.

Jika event source tidak tersedia atau tidak tersertifikasi untuk suatu CEX:
- gunakan REST fallback terjadwal dan terkontrol;
- tandai source mode REST_ONLY;
- jangan mengklaim event-driven live coverage untuk venue tersebut.

### 8.2 Event contract

Minimal:
- event_id;
- venue/account/market scope;
- event_type;
- exchange_order_id;
- client_order_id bila ada;
- native symbol;
- trade_id/fill_id;
- cumulative filled quantity;
- last fill quantity/price/fee bila tersedia;
- exchange timestamp;
- received timestamp;
- source (private_ws, rest_reconcile, internal);
- sequence/update version bila tersedia;
- raw payload reference/hash untuk audit tanpa membocorkan credential.

Event duplikat harus idempotent. Event tidak berurutan tidak boleh menurunkan cumulative fill. Jika exchange tidak menyediakan sequence, gunakan trade IDs, timestamps, cumulative quantities dan REST verification.

### 8.3 Tiga lapisan recovery

1. Event-driven reconciliation: jalur normal tercepat.
2. Startup recovery: wajib sebelum coordinator READY dan sebelum new exposure.
3. Periodic safety sweep: menemukan event yang hilang, stream gap, atau state mismatch.

Periodic sweep menggunakan budget API per CEX; interval dan pagination harus capability-specific. Jika inventory tidak lengkap, scope tetap UNKNOWN/DEGRADED.

### 8.4 WebSocket disconnect dan stale data

- Private stream putus: private event freshness menjadi STALE.
- REST fallback membaca open orders, order detail, trades/fills, balances dan positions sesuai kebutuhan.
- Setelah reconnect, lakukan resync sebelum menganggap stream sehat.
- Event gap/unknown order mapping masuk reconciliation queue.
- New exposure dibatasi jika status order/position tidak dapat diverifikasi.
- Public market-data freshness dan private order-event freshness adalah dua health dimension berbeda.

## 9. Coordinator, standby, ownership dan concurrency

Deployment:
- satu active coordinator;
- satu standby coordinator yang tidak mengirim mutasi sebelum memperoleh lease dan fencing token baru;
- health check dan heartbeat;
- failover hanya setelah lease expired/ownership transfer tervalidasi.

Database:
- lease scope minimal account + canonical pair/session ownership;
- fencing token monotonik;
- semua state-changing operation memvalidasi token;
- stale coordinator tidak dapat menulis state atau mengirim mutasi;
- transaction/constraint mencegah duplicate claim.

Parallelism:
- session berbeda dapat berjalan paralel;
- satu session hanya punya satu logical owner;
- mutation scheduling dibatasi per account/venue/endpoint;
- per-CEX Spot max pending/open order slot direservasi atomik;
- default cap 2 tetap dipertahankan kecuali konfigurasi operator mengubahnya;
- Redis lock bukan satu-satunya bukti ownership.

Standby tidak boleh aktif hanya karena proses utama gagal health check lokal. Ia harus memastikan lease/fencing dari Postgres. Jika Postgres tidak tersedia, standby tidak boleh mengambil alih hak mutasi.

## 10. Exchange Adapter dan Mutation Gateway

### 10.1 Exchange Adapter

Semua private API harus melalui adapter contract:
- create/cancel hanya dapat dipanggil oleh Mutation Gateway;
- read order/open orders/history/trades/balance/positions dilakukan melalui adapter;
- capability metadata per venue/account/market;
- normalized order/fill/position/error types;
- native response/raw metadata disimpan untuk audit terbatas.

### 10.2 Mutation Gateway

Mengatur:
- create/cancel;
- client order ID generation/mapping;
- idempotency key;
- shared rate limit/cooldown;
- request deadline;
- typed result: confirmed, rejected, unknown, deferred;
- request tracing dan audit;
- bounded concurrency dan priority.

Tidak ada blind retry create. Retry hanya setelah reconciliation membuktikan order pertama tidak diterima atau idempotency venue benar-benar menjamin safe replay. Client order ID wajib jika didukung; local intent ID tetap wajib di semua venue.

### 10.3 Capability registry

Per CEX/account/market type harus menyatakan:
- create/cancel;
- client order ID support dan lookup support;
- private WS order/trade stream;
- REST open orders/order history/trades;
- pagination completeness;
- partial fill semantics;
- reduceOnly/position side/margin mode;
- post-only/TIF;
- precision/contract size;
- fee/funding endpoints;
- balance/position read;
- rate-limit weights;
- ambiguity recovery method.

Status capability:
- VERIFIED;
- VERIFIED_WITH_LIMITS;
- REST_ONLY;
- UNSUPPORTED;
- UNKNOWN.

UNKNOWN tidak boleh dianggap VERIFIED.

### 10.4 Batas CEX baseline

Mengikuti baseline audit:
- Tokocrypto: Spot private route evidenced; client-ID mapping dan endpoint shape harus dites.
- Indodax: Spot TAPIv2 custom adapter; pertahankan signature, history, myTrades, post-only/TIF semantics.
- OKX: Futures private route evidenced; verifikasi posSide, reduceOnly, position mode, contract sizing.
- MEXC: Futures private route evidenced; verifikasi swap params, contract sizing, history dan position semantics.
- Binance/Bybit: baseline hanya membuktikan auxiliary balance clients; jangan aktifkan trading sampai end-to-end capability test lulus.

Private WebSocket availability tidak boleh diasumsikan dari adanya public WebSocket manager.

## 11. Supabase/Postgres schema proposal

Nama tabel berikut usulan konseptual; harus dibandingkan dengan schema existing sebelum migration. Jangan membuat tabel duplikat jika fungsi serupa sudah ada.

| Tabel/konsep | Data utama | Constraint penting |
|---|---|---|
| execution_sessions | session_id, opportunity_id, strategy snapshot, status, owner/fencing, timestamps | idempotent session key |
| execution_legs | leg_id, session_id, leg_type, venue/account/market, target/filled/exposure/hedge quantities | unique session + leg_type |
| opportunity_decisions | candidate snapshot, rank, score, assumptions, rejection reason | candidate version/idempotency |
| order_intents | intent_id, leg_id, client_order_id, requested side/type/qty/price, status | unique intent; unique client ID per venue/account where applicable |
| order_registry | local/exchange order identity, latest status, cumulative fill, last verified time | unique venue/account/exchange order ID |
| order_events | append-only event history | unique event dedupe key |
| order_fills | trade ID, order ID, qty, price, fee, fee currency, timestamps | unique venue/account/trade ID |
| position_snapshots | venue/account/instrument, side, qty, entry price, margin, observed time | versioned snapshots |
| balance_snapshots | asset, free/used/total, observed time | freshness tracking |
| pair_pnl_snapshots | Spot/Futures/realized/unrealized/fee/funding/FX/net liquidation breakdown | source version and computed_at |
| pnl_ledger | immutable realized/fee/funding/adjustment entries | unique source transaction |
| execution_leases | scope, owner, token, expires_at, heartbeat | atomic ownership/fencing |
| order_slot_reservations | venue/account/slot key/session/order/status | atomic cap enforcement |
| command_journal | command_id, type, scope, payload, state, attempts, ack | idempotent command ID |
| outbox_events | event_id, aggregate_id, type, payload, published_at | transactional insert with state mutation |
| event_inbox | event_id, source, payload reference, processing status | unique dedupe key |

Schema rules:
- use NUMERIC/decimal-safe representation for price, quantity, fee and PnL; avoid binary float as persisted financial truth;
- timestamps store exchange time and receive time separately;
- all account/venue scoped records have explicit account identity (credential secret never stored in event payload);
- foreign keys and unique constraints enforce identity;
- indexes cover nonterminal orders/sessions, account+venue+symbol, event dedupe and command pending scans;
- append-only event/ledger rows are not silently overwritten;
- migrations must be additive and idempotent within the repository's migration runner conventions;
- inspect existing migrations and schema_migrations before adding any migration; never create duplicate version IDs.

### 11.1 Transactional outbox/inbox

A database state transition and its event publication intent must commit in one transaction. Publisher retries outbox delivery; consumers deduplicate by event ID. Redis Pub/Sub is only a wake-up mechanism.

Inbound exchange events are stored or durably checkpointed before being acknowledged as processed, subject to venue delivery guarantees. If durable event ingestion cannot be guaranteed, REST reconciliation remains required.

## 12. Durable command journal dan Telegram

Commands:
- cancel one order;
- cancel all within explicit scope;
- force close a session/pair/account;
- pause/resume new entries;
- run reconciliation;
- operator acknowledge/resolve incident.

Flow:
1. Telegram validates authorization and arguments.
2. Create command_id and persist command.
3. Emit outbox/wakeup.
4. Coordinator claims command under lease.
5. Validate current exchange state and risk.
6. Execute allowed action through adapter/gateway.
7. Reconcile actual outcome.
8. Persist terminal result and operator-visible details.

Emergency commands must survive Telegram/executor restart. Cancel-all and force-close must have explicit scope and preview/confirmation rules. A command cannot claim success based solely on request acknowledgement.

## 13. Supabase unavailable policy

Default:
- block new exposure and new entry intents;
- do not create orders without durable intent;
- do not promote Redis cache to canonical state;
- continue safe observation/read-only work only if rate policy and account scope permit;
- protective cancel/close is allowed only when actual order/position state can be verified sufficiently and a pre-approved emergency policy permits it;
- if protective write result is ambiguous, stop repeat writes and reconcile when service returns;
- persist local incident logs where possible, but local logs are not canonical proof;
- on database recovery, reconcile all actions/events before READY.

A protection exception must be narrowly scoped and tested. It must never become a general bypass for order creation.

## 14. Failure matrix

| Failure | Required behavior |
|---|---|
| Create timeout after exchange acceptance | SUBMISSION_UNKNOWN; lookup by client ID/order history/trades; no blind create |
| Create response success but DB update fails | durable intent remains; startup/event reconciliation resolves exchange order |
| Cancel timeout | CANCEL_PENDING/UNKNOWN; fetch order and fills |
| Cancel acknowledgement but late fill | ingest fill, recalc exposure/PnL, do not assume zero |
| Spot partial fill, Futures hedge fails | stop additional Spot exposure; reconcile hedge; execute bounded protective policy |
| Futures order filled but position read stale | hedge not considered fully verified until position/fill evidence reconciles |
| Private WS disconnect | mark stream stale; REST fallback and resync |
| Event duplicate/out of order | dedupe and monotonic cumulative-fill reconciliation |
| Unknown orphan order | record orphan, block relevant scope until resolved |
| Unknown futures position | never assume flat; block conflicting action/new exposure |
| Coordinator crash | standby waits for valid lease/fencing; recover nonterminal sessions |
| Old coordinator resumes after failover | fencing rejects stale writes; mutation gate checks ownership |
| Supabase unavailable | stop new exposure; verified protection only |
| Redis unavailable | canonical DB state remains; polling/wakeup fallback |
| Fee unavailable/unverified | mark PnL uncertain; block new entry if minimum net edge cannot be proven |
| FX conversion stale | PnL confidence degraded; do not rank as fully valid |
| Spot/Futures contract size mismatch | reject candidate or halt session; never infer quantity equivalence |
| Exit one leg succeeds, other fails | session remains open/degraded with residual directional exposure and recovery action |

## 15. Test strategy dan acceptance criteria

### 15.1 Opportunity ranking
- same snapshot produces deterministic rank;
- ranking uses net profit after fees and expected slippage;
- hard filters cannot be overridden by high score;
- stale/gapped book is rejected;
- queue expiry is respected;
- coordinator final revalidation rejects deteriorated opportunity;
- FX/fee uncertainty lowers confidence or rejects candidate;
- no starvation under sustained candidate load.

### 15.2 Pair PnL
- Spot and Futures PnL individually match venue contract fixtures;
- combined pair PnL equals sum of normalized components exactly once;
- maker/taker entry and exit fees are included correctly;
- fee in non-quote currency is converted using correct timestamped rate;
- funding actual vs projected is not double counted;
- partial fills produce correct weighted cost basis;
- close VWAP uses correct side/depth;
- inverse and linear contracts use different validated formulas;
- stale price/FX data marks PnL untrusted;
- PnL ledger rebuild yields same snapshot.

### 15.3 Two-leg and hedge
- no hedge for unfilled Spot quantity;
- every confirmed Spot fill delta creates exactly one hedge decision;
- in-flight Futures order is not treated as filled hedge;
- duplicate Spot fill event does not duplicate hedge;
- partial Futures fill leaves accurate residual unhedged quantity;
- contract rounding remainder is bounded;
- hedge timeout is ambiguous, not failed;
- Spot remainder is canceled/stopped after hedge deadline according to policy;
- restart between Spot fill and Futures submission recovers delta once.

### 15.4 Exit
- exit target uses pair net liquidation PnL after close costs;
- profitable Spot does not trigger isolated close if pair economics/risk say otherwise;
- a profitable pair is not reported when exit fees turn it negative;
- stop-loss/emergency overrides target/dwell;
- partial exit recalculates remaining pair exposure;
- close order side/position mode/reduceOnly are correct;
- one-leg close failure leaves session nonterminal;
- realized PnL and remaining unrealized PnL are not double counted.

### 15.5 Lifecycle/recovery
- create/cancel timeout, cancel/fill race, out-of-order events, duplicate fills;
- crash at every boundary before/after DB commit and exchange request;
- startup recovery before READY;
- periodic sweep catches dropped private WS events;
- lease expiry and fencing prevent stale coordinator writes;
- per-CEX Spot order cap remains atomic;
- command journal survives process downtime;
- Supabase outage blocks new exposure.

### 15.6 Existing regression suite

Existing tests listed in docs/REGRESSION-CONTRACT.md remain mandatory starting points, including adaptive maker, entry, exits, two-leg execution recovery, order persistence, recovery, force close, exposure/fill reconciliation, fee engine, signal priority, venue adapters, and production failure injection. Expand tests; do not replace the old suite with only new tests.

Go tests, Python tests/static analysis, SQL smoke/migration ordering, adapter capability tests, and CI must all pass for the touched scope. Paper/shadow validation is required before any LIVE write enablement.

## 16. Phased implementation plan

| Phase | Scope | Exit gate |
|---|---|---|
| 0. Source audit | Re-fetch latest branch; trace every caller, direct private API, state owner, current schema and tests | Complete file/function map and no unknown write path |
| 1. Contracts | Define typed domain contracts, state transitions, money/quantity types, capability schema | Contract tests pass without live behavior change |
| 2. Persistence | Additive schema, unique constraints, inbox/outbox, PnL ledger | Migration smoke and crash consistency pass |
| 3. Coordinator | Active/standby lease, fencing, session admission and ownership | Split-brain/failover tests pass |
| 4. Adapter/gateway | Central create/cancel path; read adapter contract; one writer per venue operation | No bypass and ambiguity tests pass |
| 5. Leg managers | Independent Spot/Futures lifecycle and hedge delta controller | Partial-fill/restart matrix passes |
| 6. PnL and exit | Pair PnL, net liquidation, exit decisions with strategy parity | Historical replay and regression parity pass |
| 7. Reconciliation | Private WS where verified, REST fallback, startup and periodic sweep | Event gap/drop/reorder tests pass |
| 8. Telegram/commands | Durable command journal and monitoring | Offline/restart command tests pass |
| 9. Shadow/paper | Run new decision path without order writes; compare old/new decisions | Explainable parity and no invariant breach |
| 10. Controlled LIVE rollout | Per-CEX flags, one writer, operator approval, rollback plan | Explicit readiness sign-off |

Jangan menggabungkan seluruh phase menjadi satu rewrite besar. Setiap phase harus memiliki commit, tests, CI evidence, and rollback boundary. Do not enable old and new create paths simultaneously.

## 17. KEEP / MODIFY / NEW / DEFER

| Area/file family | Decision | Arahan |
|---|---|---|
| Go scanner/public market data | KEEP + MODIFY | Pertahankan feed dan signal contract; tambahkan ranking snapshot/score tanpa private order access |
| Opportunity evaluation/ranking | MODIFY | Pisahkan hard filters, net profit estimation, rank score, final coordinator revalidation |
| executor/engine.py | MODIFY | Coordinator facade/orchestration; kurangi tanggung jawab lifecycle yang bercampur |
| Spot execution modules | MODIFY | Spot Leg Manager dan exposure accounting |
| Futures execution modules | MODIFY | Futures Leg Manager, position-side/reduceOnly correctness |
| executor/venues/* | KEEP + MODIFY | Adapter contract dan capability metadata; pertahankan venue quirks |
| Indodax TAPIv2 | KEEP + ADAPT | Pertahankan signing/endpoints/post-only; integrasikan gateway tanpa rewrite protokol |
| order registry/persistence | KEEP + MODIFY | Tambahkan event ledger, intent, constraints dan reconciliation version |
| Supabase modules/migrations | MODIFY | Audit schema existing dahulu; additive migration only |
| trade fill/exposure reconciliation | KEEP + MODIFY | Jadikan bagian dari reconciliation engine |
| fee engine | KEEP | Tidak mengubah sumber dan formula tanpa persetujuan |
| Adaptive Maker Pegging | KEEP | Strategi tetap; hanya lifecycle integration |
| dynamic profit target | KEEP + ADAPT | Exit engine mengonsumsi target yang sudah dihitung; tidak mengubah formula diam-diam |
| risk/circuit breaker | KEEP + MODIFY | Durable restore, coordinator admission, exposure-aware fail-safe |
| Redis queue/cache/PubSub | KEEP + MODIFY | Wake-up/cache only; durable dispatch/commands di Postgres |
| Telegram | KEEP + MODIFY | Query + durable command interface |
| private WebSocket ingestion | NEW / VERIFY | Implement per CEX hanya setelah capability evidence |
| Pair PnL Engine | NEW or consolidate existing | Audit existing PnL terlebih dahulu; jangan duplicate calculator |
| Exit Decision Engine | MODIFY / consolidate | Satu sumber keputusan pair-level; hindari exit logic ganda |
| Full event sourcing | DEFER | Relational canonical state + append-only ledger cukup untuk tahap ini |
| Full Go rewrite | DEFER | Tidak ada alasan untuk menggabungkan dengan refactor executor |
| Binance/Bybit live trading | DEFER | Sampai end-to-end capability certification |

Nama file/fungsi final belum dikunci. Sebelum implementasi, semua kandidat file harus diperiksa pada HEAD terbaru dan seluruh caller/test ditelusuri. Inventaris awal menyatakan beberapa file hanya diperiksa pada tingkat cakupan; status itu tidak boleh dianggap sebagai audit penuh.

## 18. Rollout, observability dan rollback

Feature flags harus memiliki scope per venue/account/market:
- coordinator_v2_enabled;
- order_mutation_gateway_enabled;
- reconciliation_v2_enabled;
- pair_pnl_v2_shadow;
- exit_engine_v2_shadow;
- private_ws_enabled per venue;
- live_mutation_enabled hanya setelah explicit operator approval.

Shadow mode:
- menghitung ranking, pair PnL, hedge decisions dan exit recommendations tanpa mengirim order;
- membandingkan dengan keputusan existing;
- menyimpan perbedaan dan alasan;
- tidak boleh mengirim create/cancel.

Metrics:
- opportunity rank distribution dan rejection reason;
- estimated vs realized net PnL;
- pair net liquidation PnL freshness;
- fee/funding/FX uncertainty;
- hedge latency, unhedged quantity dan exposure age;
- order submission unknown count/age per CEX;
- private WS freshness/gap/reconnect;
- REST fallback volume/rate-limit;
- reconciliation mismatch/orphan count;
- active coordinator/standby/lease/fencing rejects;
- pending/open Spot slot usage per CEX;
- exit reason, expected vs realized close PnL;
- command journal age/ack/retry.

Rollback:
- stop new entries first if ambiguity or invariant breach;
- preserve current durable order/position state;
- reconcile all open orders and positions;
- switch to last proven single writer only after old/new ownership is unambiguous;
- never activate two create-order writers as fallback;
- do not rollback by deleting ledger/migration data;
- keep protective operations available only under verified-state policy.

## 19. Pertanyaan yang masih harus dijawab sebelum implementasi

1. Mata uang dasar untuk ranking dan pair PnL: USD/USDT, IDR, atau configurable per strategy? Rekomendasi: configurable, dengan satu canonical reporting currency per strategy dan FX snapshot eksplisit.
2. Cost basis Spot: apakah existing weighted-average policy dipertahankan? Rekomendasi: pertahankan metode saat ini setelah diaudit dan diuji.
3. Hedge ratio: apakah wajib 1:1 setelah konversi contract size, atau ada toleransi strategi? Rekomendasi: target sesuai strategi sekarang; sisa rounding/tolerance dibatasi risk config.
4. Exit target: apakah target dynamic existing tetap menjadi target utama dan Exit Engine hanya mengoptimalkan kapan/cara mengeksekusinya? Rekomendasi: ya.
5. Partial exit: apakah strategi saat ini mengizinkan close sebagian? Jika belum, jangan menambahkan partial exit behavior pada refactor pertama tanpa persetujuan.
6. Urutan close: pertahankan aturan existing per venue/strategy; jangan globalisasi sebelum replay dan test membuktikan aman.

## 20. Status review

Dokumen ini merupakan desain teknis untuk review. Belum ada implementasi, migration, test execution, perubahan branch implementasi, atau deployment yang dilakukan sebagai bagian dari dokumen ini.

Desain dianggap siap menjadi implementation specification setelah:
- pemilik proyek menyetujui model ranking dan mata uang dasar;
- formula Pair PnL dan definisi capital basis disepakati;
- aturan hedge delta dan deadline ditentukan;
- exit behavior dan partial-close policy disetujui;
- audit source terbaru menyelesaikan pemetaan file/fungsi dan caller;
- capability matrix per CEX diverifikasi.



---

## 21. Arsitektur domain tanggung jawab — pemetaan lengkap

Enam domain berikut adalah batas tanggung jawab logis, bukan keputusan untuk memecah sistem menjadi enam microservice. Pada tahap awal semuanya dapat berjalan dalam satu deployment executor dengan interface internal yang tegas. Execution Coordinator tetap menjadi satu otoritas orkestrasi.

| Domain | Komponen | Tanggung jawab utama | Batas keselamatan |
|---|---|---|---|
| 1. Opportunity Intelligence | Scanner, Normalizer, Market Data Quality Gate, Net Profit Estimator, Ranker | Menghasilkan kandidat valid, terukur, berperingkat, dan memiliki expiry | Tidak memiliki akses mutation/private order |
| 2. Execution Orchestration | Coordinator, Session Manager, Admission/Risk Gate, Capital Allocation, Slot Reservation | Mengotorisasi session, mengalokasikan modal/slot secara atomik, mengelola ownership | Tidak mengirim order langsung; semua mutation melalui Gateway |
| 3. Leg Execution | Spot Leg Manager, Futures Leg Manager, Two-Leg Controller | Lifecycle tiap leg, fill delta, hedge, cancel/replace, residual exposure | Tidak mengasumsikan order submitted sama dengan filled atau posisi terlindungi |
| 4. Pair Economics & Position | Pair PnL, Fee/Funding, Hedge Drift, Exit Decision, Unwind Planner | Menilai ekonomi pasangan, kesehatan hedge, dan rencana keluar | Tidak menggunakan harga ticker sebagai jaminan harga eksekusi |
| 5. Exchange Connectivity | Exchange Adapter, Mutation Gateway, Private WS, REST Reconciliation | Normalisasi perilaku CEX, private read, create/cancel terkontrol, fallback | Capability per venue harus terverifikasi; tidak ada blind retry |
| 6. Durability & Operations | Postgres, Inbox/Outbox, Event Ledger, Recovery, Ownership, Readiness, Telegram, Incident | State durable, pemulihan, command operator, observability dan fail-safe | Redis bukan canonical; tindakan operator harus tercatat dan terotorisasi |

### 21.1 Alur lintas domain

1. Opportunity Intelligence menerbitkan candidate snapshot yang lolos hard filters.
2. Coordinator meminta revalidation; Admission Gate memeriksa risk, ownership, readiness, saldo, modal dan slot.
3. Capital Allocation dan Slot Reservation melakukan reservasi atomik sebelum intent dibuat.
4. Leg Managers menjalankan order melalui Mutation Gateway.
5. Private WS/REST memberi bukti order, fill, fee, balance dan position.
6. Two-Leg Controller mengubah Spot fill delta menjadi hedge obligation dan memantau drift.
7. Pair Economics menghitung PnL gabungan dan Unwind Planner menilai risiko keluar.
8. Semua perubahan state dan event penting disimpan durable; Telegram hanya membaca atau mengirim command melalui journal.

### 21.2 Aturan dependency

- Domain tingkat atas boleh menggunakan kontrak domain di bawahnya, tetapi adapter CEX tidak boleh memanggil strategi atau Telegram.
- Tidak boleh ada siklus dependency, misalnya Pair PnL memanggil Coordinator untuk mengubah fill.
- Exchange Adapter tidak memiliki wewenang membuat keputusan entry/exit.
- Telegram tidak boleh memanggil CCXT/TAPI atau mengubah database lifecycle di luar command service.
- Domain baru harus memakai kontrak yang sama; jangan membuat jalur order kedua.

## 22. P0 tambahan — wajib sebelum LIVE

### 22.1 Portfolio & Capital Allocation Manager

Tujuan: mencegah penggunaan modal ganda dan overcommit lintas session, pair, market, serta CEX.

Wajib mengelola:
- Spot free/used/locked balance dan saldo yang telah direservasi oleh bot;
- Futures available margin, initial/maintenance margin, leverage, margin mode dan buffer;
- modal untuk open order, partial fill, posisi terbuka, fee cadangan dan protective close;
- batas per account, CEX, asset, symbol, strategy, pair, dan total portfolio;
- reservasi yang sedang dibuat, aktif, dilepas, kedaluwarsa, atau perlu rekonsiliasi.

Aturan:
1. Reservasi dilakukan dalam transaksi database atomik sebelum order intent dapat dikirim.
2. Dua coordinator/session tidak boleh mengalokasikan saldo yang sama.
3. Partial fill mengubah reserved amount menjadi committed exposure; sisa order tetap memegang reservasi sampai cancel/terminal state terverifikasi.
4. Cancel acknowledgement saja tidak cukup untuk melepas seluruh modal jika ada cancel/fill race yang belum direkonsiliasi.
5. Modal Futures dihitung menurut margin mode dan contract specification CEX, bukan notional generik.
6. Fee buffer, slippage buffer dan margin safety buffer harus eksplisit serta configurable.
7. Bila saldo exchange dan ledger internal berbeda, gunakan nilai konservatif dan tahan admission pada scope terdampak.
8. Tidak boleh mengandalkan balance cache stale untuk reservasi baru.

Konsep data minimum: capital_reservations, capital_reservation_events, account_risk_limits, asset_exposure_limits, dan balance_snapshots. Unique/idempotency key harus mengikat reservation ke session/leg/intent. Pelepasan reservation harus memiliki alasan dan bukti terminal/reconciliation.

Acceptance:
- Dua session bersamaan tidak dapat menghabiskan saldo yang sama.
- Restart tidak menghilangkan reservasi aktif.
- Partial fill/cancel race menghasilkan committed dan reserved amount yang benar.
- Futures margin buffer tidak dapat digunakan untuk entry baru.
- DB unavailable berarti tidak ada reservasi baru dan tidak ada new exposure.

### 22.2 Orphan Order & Position Discovery

Tujuan: menemukan perbedaan antara exchange dan database sebelum sistem mengirim order baru atau mengambil tindakan berisiko.

Discovery harus membandingkan:
- open orders;
- order history dan closed/canceled/rejected orders;
- trades/fills dengan pagination dan overlap window;
- posisi Futures dan position mode;
- saldo Spot/asset yang relevan;
- local intents, registry, session dan ledger.

Klasifikasi minimal:
- BOT_MATCHED: ditemukan bukti kuat mengikat order ke intent/session bot;
- MANUAL: diketahui dibuat operator/manual melalui bukti yang tersedia;
- ORPHAN_UNKNOWN: ada di exchange tetapi tidak dapat diidentifikasi;
- DB_ONLY: tercatat lokal tetapi tidak ditemukan di exchange setelah pencarian yang memadai;
- POSITION_UNOWNED: posisi exchange tidak mempunyai ownership yang terbukti;
- IDENTITY_CONFLICT: beberapa intent atau account scope cocok secara ambigu.

Aturan keselamatan:
1. Client order ID adalah petunjuk korelasi, bukan satu-satunya bukti universal.
2. Cocokkan venue, account, market type, symbol, side, quantity, timestamp, exchange order ID, trade IDs dan client ID.
3. Jangan auto-adopt, cancel, atau close ORPHAN_UNKNOWN/MANUAL/POSITION_UNOWNED.
4. Tandai scope terkait HOLD/RECONCILIATION_REQUIRED sampai operator/policy menyelesaikan ownership.
5. DB_ONLY tidak boleh langsung dianggap order gagal; periksa history, fills, retention window dan endpoint pagination.
6. Discovery berjalan saat startup sebelum READY, secara periodik, setelah WS gap, dan setelah hasil mutation ambigu.
7. Simpan bukti, waktu pemeriksaan, endpoint/source, pagination cursor, serta alasan klasifikasi.

Acceptance:
- Order manual tidak pernah diadopsi sebagai order bot hanya karena symbol/side sama.
- Order bot yang hilang dari cache ditemukan kembali lewat history/client ID/trade reconciliation.
- Posisi Futures tanpa ownership memblokir entry yang dapat memperbesar risiko.
- Pagination dan overlapping query tidak menggandakan fill.

### 22.3 Pair Integrity & Hedge Drift Monitor

Monitor ini memeriksa apakah exposure Spot dan Futures benar-benar seimbang setelah konversi contract size dan denomination.

Metrik wajib:
- Spot net exposure terverifikasi;
- Futures net exposure ekuivalen dalam base quantity;
- target hedge ratio;
- hedge coverage ratio;
- residual unhedged quantity/notional;
- in-flight hedge quantity (ditampilkan terpisah, tidak dihitung sebagai filled hedge);
- rounding/lot-size remainder;
- exposure age dan hedge latency;
- confidence serta freshness sumber posisi/fill.

Aturan:
- Perubahan posisi harus bersumber dari fill/position evidence, bukan submitted quantity.
- Contract multiplier, linear/inverse, quanto, settlement currency dan position mode harus diketahui.
- Threshold quantity dan notional harus configurable per pair/venue; jangan menetapkan angka universal tanpa data.
- Drift di atas warning threshold memicu alert; di atas hard threshold menghentikan penambahan exposure dan memulai protective workflow.
- Jika position snapshot stale atau bertentangan dengan fill ledger, status hedge menjadi UNKNOWN, bukan HEDGED.
- Perubahan manual pada salah satu kaki harus memicu ownership conflict dan rekonsiliasi.

Acceptance:
- Partial fills di kedua kaki menghasilkan residual yang benar.
- Contract rounding menghasilkan sisa terukur dan dibatasi.
- WS gap, duplicate fill dan restart tidak membuat drift hilang atau dihitung dua kali.
- Hedge dianggap pulih hanya setelah bukti posisi/fill memadai.

### 22.4 Exchange Capability Certification

Jangan menyimpulkan sebuah CEX siap LIVE hanya karena create order pernah berhasil. Sertifikasi dilakukan per kombinasi venue, account type, market type, symbol/instrument class, dan capability.

State:
UNVERIFIED -> TESTING -> VERIFIED -> DEGRADED -> DISABLED.
Perubahan state menyimpan bukti, versi adapter/CCXT, tanggal, environment, dan alasan.

Capability yang diuji:
- authentication/signature dan permission;
- create, cancel, fetch order, open/closed history, trades dan pagination;
- client order ID: format, uniqueness scope, lookup dan retention;
- private WebSocket: auth, subscription, reconnect, sequence/gap, duplicate/out-of-order;
- partial fill dan cancel/fill race;
- post-only behavior, reject semantics dan maker classification;
- IOC/FOK/GTC dan amend/replace bila dipakai;
- reduce-only, hedge/one-way position mode, side mapping;
- contract size, precision, min amount/notional, tick/lot size;
- fee/funding retrieval dan balance/position consistency;
- rate limits, retry-after, ban behavior dan error classification;
- timestamp drift dan server time.

Sertifikasi harus memiliki fixture dan contract tests yang dapat diulang. Sandbox/testnet tidak selalu identik dengan production; hasilnya harus diberi label lingkungan. LIVE capability baru aktif setelah smoke test aman dan persetujuan operator. Capability yang tidak diuji tetap UNSUPPORTED/UNVERIFIED, bukan diasumsikan tersedia.

### 22.5 Financial Reconciliation Engine

Tujuan: membuktikan bahwa internal ledger cocok dengan aktivitas keuangan exchange.

Rekonsiliasi meliputi:
- trade fills dan cumulative order fills;
- fee amount/currency dan maker/taker;
- funding payment;
- realized PnL Futures;
- posisi, average entry, margin dan saldo;
- transfer/adjustment yang relevan bila account mengizinkannya;
- conversion dan rounding.

Setiap mismatch harus memiliki:
- entity/account/instrument;
- internal value vs exchange value;
- source records dan query window;
- amount/currency delta;
- severity dan status;
- root cause jika diketahui;
- operator resolution dan audit trail.

Aturan:
- Exchange trade/funding record menjadi bukti aktual untuk komponen yang disediakan venue; internal snapshot dapat dibangun ulang.
- Jangan menimpa ledger immutable untuk menyembunyikan mismatch. Gunakan adjustment record dengan reason dan source.
- Gunakan pagination, overlap window, deduplication key, dan checkpoint per endpoint.
- Mismatch material menahan entry pada scope terkait; jangan mengubah posisi otomatis untuk membuat angka tampak cocok.
- PnL dashboard harus memisahkan actual, estimated, projected dan unreconciled.

Acceptance:
- Ledger dapat dibangun ulang dari fills/fees/funding tanpa double count.
- Fee currency non-quote dan funding tercatat tepat.
- Mismatch tidak hilang setelah restart.
- Semua adjustment dapat diaudit.

**Status implementasi (2026-11-15):** tabel `public.execution_fill_ledger` dan `public.pair_pnl_deviations` sudah ada; penulisan aktual memakai asyncpg (`executor/fill_ledger.py`) karena Supabase REST nonaktif di VPS. Lihat [TAHAP4-FILL-LEDGER-HARDENING.md](./TAHAP4-FILL-LEDGER-HARDENING.md). Acceptance di atas belum seluruhnya tertutup: replay trade individual per-fill masih bergantung pada worker yang memakai Supabase, dan `funding_deviation_usd` belum dimodelkan.

## 23. P1 tambahan — wajib sebelum ekspansi LIVE

### 23.1 Market Data Quality & Execution Readiness Gate

Validasi data sebelum admission:
- age exchange timestamp dan receive timestamp;
- sequence continuity dan gap detection;
- bid/ask valid, crossed/locked book, depth cukup;
- source consistency untuk harga dan FX;
- spread/depth abnormal dan volatilitas;
- clock synchronization;
- subscription health dan reconnect state.

Data stale/gap tidak boleh dipakai seolah-olah valid. REST resync harus menandai snapshot baru dan tidak menyambung sequence secara fiktif. Gate menghasilkan status READY/DEGRADED/REJECTED beserta alasan dan umur data.

### 23.2 Execution Cost & Slippage Prediction

Estimasi berdasarkan ukuran order dan book depth:
- executable VWAP per sisi;
- market impact dan depth depletion;
- maker fill probability dan expected waiting time;
- cancel/replace cost;
- latency dan adverse selection;
- expected vs actual slippage per venue/market/size bucket.

Model awal harus transparan dan konservatif. Jangan menggunakan machine learning atau bobot adaptif tanpa dataset, calibration, drift monitoring dan fallback yang dapat dijelaskan. Prediksi tidak boleh melewati hard risk gates.

### 23.3 Per-CEX Order Lifecycle Policy

Semua perilaku venue harus dinyatakan dalam capability/policy contract, bukan if/else tersebar:
- supported order types dan time-in-force;
- post-only semantics dan reject behavior;
- cancel/replace/amend semantics;
- client ID constraints;
- precision/minimums;
- cancel timeout dan SUBMISSION_UNKNOWN recovery window;
- reduce-only dan position mode;
- rate-limit class serta retry policy;
- fetch history coverage dan retention.

Policy memiliki version dan effective date. Default capability yang tidak diketahui adalah deny/unsupported untuk tindakan yang berisiko.

### 23.4 Position Ownership & Manual Intervention

Ownership minimal: BOT_SESSION, MANUAL_CONFIRMED, EXTERNAL_UNKNOWN, dan SHARED/CONFLICT bila venue/account tidak dapat memisahkan ownership.

- Jangan menggabungkan manual position/order ke session bot otomatis.
- Operator intervention wajib menjadi journal event dengan actor, scope, reason, before/after evidence.
- Perubahan manual pada posisi/order yang terkait bot menandai session sebagai INTERVENTION_DETECTED dan memicu reconciliation.
- Force close hanya menyentuh resource yang ownership dan scope-nya jelas, kecuali emergency policy eksplisit yang memerlukan konfirmasi.
- Jika ownership ambigu, HOLD dan eskalasi; jangan menebak.

### 23.5 Adaptive Exit & Unwind Risk Planner

Exit Decision Engine menghasilkan target tindakan; Unwind Planner menentukan urutan dan cara penutupan berdasarkan:
- net liquidation PnL kedua kaki;
- executable depth dan expected close slippage;
- liquidation/margin risk Futures;
- residual directional exposure jika satu kaki lebih dahulu tertutup;
- funding/holding cost dan deadline;
- fee, rate limit, venue health dan order policy;
- close sequence yang diizinkan strategi.

Bandingkan skenario Spot-first, Futures-first, dan coordinated/near-simultaneous hanya jika didukung venue dan strategi. Pilih skenario dengan batas worst-case exposure yang dapat diterima, bukan sekadar expected PnL tertinggi. Tidak boleh mengubah urutan close existing tanpa parity test dan persetujuan. Partial exit tetap nonaktif kecuali strategi saat ini secara eksplisit mengizinkannya.

### 23.6 Operational Safety & Incident Management

Status sistem global dan per-scope:
- READY;
- DEGRADED;
- ENTRY_PAUSED;
- PROTECTIVE_ONLY;
- RECOVERY;
- HALTED.

Transisi harus memiliki trigger, owner, allowed actions, recovery condition dan audit event. Sinyal pemicu termasuk DB, Redis, private WS, REST, rate limit, clock drift, disk/log pressure, coordinator lease, standby lag, stale balances, reconciliation mismatch dan Telegram command backlog.

Kebijakan:
- READY bukan hanya process alive; seluruh readiness gates harus lulus.
- ENTRY_PAUSED melarang exposure baru tetapi memungkinkan monitoring.
- PROTECTIVE_ONLY hanya mengizinkan tindakan yang telah ditentukan untuk mengurangi risiko dan state-nya dapat diverifikasi.
- RECOVERY tidak menerima entry sampai startup reconciliation selesai.
- HALTED memerlukan operator acknowledgement sesuai severity.
- Jangan otomatis kembali READY hanya karena koneksi pulih; jalankan resync dan reconciliation.

### 23.7 Configuration Versioning & Strategy Snapshot

Setiap session menyimpan snapshot immutable atas:
- strategy ID/version;
- fee assumptions/source/version;
- target profit dan stop policy;
- maker pegging/aggressive policy;
- sizing dan capital limits;
- hedge ratio/tolerance/deadline;
- exit/unwind policy;
- venue capability/adapter version;
- risk limits dan configuration revision.

Perubahan konfigurasi berlaku untuk session baru secara default. Session aktif mempertahankan snapshot awal, kecuali ada explicit migration procedure yang tervalidasi, tercatat, dan disetujui. Telegram config change harus divalidasi, versioned, journaled, dan tidak mengubah session aktif diam-diam.

## 24. P2 tambahan — penguatan dan optimasi bertahap

### 24.1 Historical/Event Replay dan Shadow Validation

Sediakan replay deterministik dari market snapshots, exchange events, fills, fees, funding dan config snapshot. Replay harus dapat:
- mengulang keputusan ranking/admission/hedge/exit;
- membandingkan hasil versi lama dan baru;
- mensimulasikan event duplicate, delayed, missing dan out-of-order;
- melakukan fault injection pada timeout, DB outage, WS disconnect dan restart;
- menjalankan shadow decision tanpa mutation.

Replay harus menyimpan versi kode/config dan seed/input agar hasil dapat direproduksi. Shadow mode tidak boleh mempunyai credential permission untuk create/cancel.

### 24.2 Security & Permission Boundary

- Exchange API key tidak memiliki withdrawal permission.
- Pisahkan credential per account/environment dan batasi IP bila didukung.
- Secret/token/signature tidak boleh masuk log, exception, event payload, telemetry atau Telegram.
- Telegram menerapkan RBAC, allowlist, command scope dan confirmation untuk tindakan berisiko.
- Force-close/cancel-all membutuhkan scope eksplisit, idempotency dan audit.
- Command memiliki expiry/replay protection.
- Rotasi key dan revocation diuji.
- Database role mengikuti least privilege; read path dan mutation path dipisah bila memungkinkan.
- Incident/security event disimpan dengan akses terbatas.

### 24.3 Economic Performance Analytics

Metrik:
- opportunities seen/qualified/ranked/accepted;
- conversion per tahap dan rejection reasons;
- estimated vs actual entry/exit slippage;
- gross vs net profit setelah seluruh fee/funding/conversion;
- hedge latency dan unhedged exposure duration;
- orphan/mismatch rate;
- exit decision vs realized outcome;
- PnL per venue, market, strategy, symbol dan size bucket;
- failure/rate-limit/unknown submission statistics.

Analytics adalah observability, bukan sumber keputusan trading kecuali model yang menggunakannya melewati validasi dan approval terpisah.

## 25. Integrasi dengan batas order Spot per CEX

Persyaratan operasional: batas maksimum order Spot pending/open harus dapat diatur per CEX melalui Telegram, dengan default awal **2 per CEX**.

Definisi slot:
- slot dihitung untuk order Spot nonterminal milik bot pada scope account/CEX yang ditentukan;
- OPEN, PARTIALLY_FILLED, PENDING_SUBMISSION, SUBMISSION_UNKNOWN, CANCEL_PENDING dan status ambigu tetap memegang slot;
- slot dilepas hanya setelah terminal state dan kemungkinan fill/cancel race direkonsiliasi;
- order manual tidak dihitung sebagai slot bot, tetapi tetap masuk ownership/discovery dan dapat memblokir admission melalui risk policy;
- limit berlaku lintas seluruh session yang berbagi account/CEX scope, bukan per process.

Implementasi desain:
1. Simpan konfigurasi max_spot_open_orders per venue/account scope dengan default 2.
2. Reservasi slot secara atomik sebelum create intent; unique/locking strategy harus mencegah race antarsession.
3. Slot reservation mengikat session, leg, intent, exchange order identity dan lifecycle state.
4. Saat order menjadi terminal, lakukan release idempotent setelah reconciliation.
5. SUBMISSION_UNKNOWN mempertahankan slot sampai hasil diketahui.
6. Startup discovery menghitung ulang slot dari order exchange dan registry; mismatch menahan entry.
7. Perubahan limit melalui Telegram menjadi durable command, RBAC, validasi integer/range, audit log dan config revision.
8. Menurunkan limit di bawah jumlah order aktif tidak membatalkan order otomatis; sistem masuk limit-overcommitted dan melarang slot baru sampai jumlah turun.
9. Menaikkan limit tidak boleh melewati portfolio/capital/risk gates lain.
10. Konfigurasi harus jelas apakah scope per CEX global atau per account. Rekomendasi: per account+CEX, dengan tampilan Telegram yang dapat merangkum total per CEX.

Acceptance:
- Dua process/session bersamaan tidak dapat melampaui cap.
- Default 2 diterapkan saat konfigurasi belum tersedia.
- Setiap CEX dapat memiliki nilai berbeda.
- Telegram change durable dan survive restart.
- Pending/unknown/cancel-pending tetap dihitung.
- Limit turun tidak memicu cancel otomatis.
- Recovery menemukan slot yang hilang/duplikat dan tidak membuka entry saat hitungan belum pasti.

## 26. Readiness gate dan matriks tindakan

Readiness dihitung per account/venue/market dan global. Status global tidak boleh menutupi satu venue yang degraded.

| Kondisi | Entry baru | Monitoring/read | Protective action |
|---|---|---|---|
| READY, semua evidence fresh | Diizinkan setelah admission | Diizinkan | Diizinkan sesuai policy |
| Market data stale/gap | Ditolak untuk scope terkait | Diizinkan | Hanya bila harga/state alternatif tervalidasi |
| Private WS down, REST fallback sehat | Sesuai policy dan fallback freshness | Diizinkan | Diizinkan jika state cukup terverifikasi |
| Balance/position unknown | Ditolak | Resync | Hanya tindakan dengan state terverifikasi |
| Orphan/ownership conflict | Ditolak pada scope terdampak | Discovery | Tidak auto-adopt/close |
| Pair hedge drift hard breach | Ditolak; stop adding exposure | Diizinkan | Jalankan hedge repair/unwind policy |
| Supabase unavailable | Ditolak | Cache/read-only terbatas | Hanya protective exception terverifikasi |
| Coordinator lease/fencing tidak valid | Ditolak | Standby/recovery | Tidak ada mutation oleh owner stale |
| Financial mismatch material | Ditolak sesuai scope | Diizinkan | Sesuai incident policy |
| Capability DEGRADED/DISABLED | Ditolak untuk capability terkait | Diizinkan | Hanya capability yang masih VERIFIED |

Setiap gate mengembalikan machine-readable reason codes, evidence timestamps dan scope. Operator harus dapat melihat mengapa entry dihentikan; tidak cukup hanya menampilkan status merah.

## 27. Penambahan schema konseptual dan invariant

Tambahan konsep schema (nama final harus dicocokkan dengan tabel existing sebelum migration):
- capital_reservations dan capital_reservation_events;
- portfolio_limits/account_risk_limits;
- exchange_capability_profiles dan capability_test_evidence;
- exchange_discovery_runs dan ownership_classifications;
- hedge_integrity_snapshots dan hedge_incidents;
- financial_reconciliation_runs dan reconciliation_differences;
- market_data_quality_snapshots;
- execution_cost_estimates dan slippage_observations;
- venue_order_policies;
- operator_interventions;
- system_readiness_snapshots dan incidents;
- configuration_revisions dan session_config_snapshots;
- replay_runs dan shadow_decisions;
- security_audit_events;
- spot_order_slot_config (atau perluasan konfigurasi yang sudah ada) dan order_slot_reservations.

Invariant lintas domain:
1. Tidak ada order mutation tanpa durable intent, ownership lease/fencing yang valid, dan admission yang lulus.
2. Tidak ada capital/slot reservation ganda untuk resource yang sama.
3. Unknown bukan terminal dan tidak membebaskan modal/slot.
4. Fill hanya dihitung sekali berdasarkan identitas trade/source yang unik.
5. Submitted/in-flight quantity bukan filled exposure.
6. Tidak ada hedge claim tanpa bukti fill/position yang memadai.
7. Tidak ada close mutation pada ownership yang ambigu.
8. Tidak ada entry jika pair economics, balance, market data atau capability berada di luar threshold.
9. Ledger finansial immutable; koreksi memakai adjustment beralasan.
10. Semua command/operator intervention memiliki actor, scope, idempotency dan hasil terverifikasi.

## 28. Tahapan implementasi yang diperbarui dan gerbang kelulusan

Urutan rekomendasi:
- **Tahap A — audit kontrak dan source**: petakan schema existing, ownership setiap state, semua private mutation path, adapter capability, caller dan regression tests. Hasil wajib berupa matriks KEEP/MODIFY/REUSE/NEW per file/fungsi; belum ada perubahan kode.
- **Tahap B — safety foundation**: readiness state, ownership classification, capability profile, capital reservation, slot reservation dan fencing. Tidak boleh lanjut ke live mutation sebelum race/restart tests lulus.
- **Tahap C — durable lifecycle**: inbox/outbox, order intent/registry, event/fill dedupe, orphan discovery dan startup/periodic reconciliation.
- **Tahap D — two-leg integrity**: leg managers, hedge obligation, hedge drift, deadline dan protective policy.
- **Tahap E — financial truth**: fee/funding/FX ledger, financial reconciliation, Pair PnL dan net liquidation.
- **Tahap F — exit/unwind**: exit decision dan unwind planner dengan replay parity; partial exit tetap mengikuti strategi existing.
- **Tahap G — operator/operations**: Telegram durable commands, RBAC, configuration revision, incident workflow dan analytics.
- **Tahap H — replay/shadow/paper**: historical replay, deterministic fault injection, shadow compare dan paper validation.
- **Tahap I — controlled LIVE**: per-CEX capability VERIFIED, per-scope flags, one writer, explicit operator sign-off, rollback rehearsal.

Tidak boleh melewati gerbang hanya karena CI hijau. LIVE readiness memerlukan bukti gabungan: unit/integration/contract tests, SQL migration smoke, crash/restart matrix, concurrency/race tests, adapter evidence, paper/shadow report, dan operator approval. Setiap tahap harus memiliki commit kecil dan rollback boundary sendiri.

## 29. Keputusan desain yang masih perlu dikunci

Tambahan pertanyaan untuk review sebelum implementation specification:
1. Batas modal: apakah limit utama ditetapkan per account, per CEX, per asset, per strategy, dan total portfolio sekaligus? Rekomendasi: dukung seluruh scope dengan inheritance; nilai paling ketat berlaku.
2. Spot order cap: rekomendasi default 2 per account+CEX; konfirmasi apakah akun berbeda pada CEX yang sama harus memiliki cap terpisah.
3. Ownership manual: rekomendasi tidak auto-adopt dan tidak auto-close; hanya operator/policy eksplisit yang dapat mengubah klasifikasi.
4. Hedge drift: tetapkan toleransi berbasis quantity dan notional per instrument setelah contract size dan lot-size diverifikasi.
5. Incident recovery: tentukan siapa yang berhak mengakui incident dan mengembalikan HALTED ke READY.
6. Reporting currency dan cost basis tetap mengikuti pertanyaan pada bagian 19; jangan mengunci asumsi sebelum review.
7. Replay data retention dan security audit retention perlu ditentukan sesuai kebutuhan operasional dan biaya.



---

# Addendum — Runtime Bootstrap, PostgreSQL Config Authority & CEX IP-Block STOP

**Added:** 2026-11-13  
**Status:** Design requirement; implementation and test evidence remain OPEN.

Dokumen utama di atas sudah menetapkan satu logical Execution Coordinator, PostgreSQL sebagai canonical state, Mutation Gateway, dan fencing. Addendum ini memperjelas lifecycle deployment dan insiden rate-limit/IP ban. Jika ada perbedaan, invariant keselamatan pada addendum dan checklist V2 harus dipenuhi tanpa mengubah strategi/risk/venue configuration yang sudah disetujui.

## A. Startup lifecycle dan admission

`BOOTING -> CONFIG_LOADED -> INFRA_READY -> LEASED -> RECOVERING -> CONSUMERS_READY -> HEARTBEATING -> READY`

1. Baca runtime config aktif dari PostgreSQL dan validasi schema version/checksum.
2. Connect PostgreSQL transaction pool dan Redis.
3. Acquire lease dengan fencing generation monotonik.
4. Restore active STOP, positions, order registry/intents, pending commands, risk state, dan snapshot.
5. Reconcile open orders serta actual venue exposure.
6. Start Redis/durable consumers dan STOP listener.
7. Start heartbeat dengan conditional lease renewal.
8. Open admission hanya jika semua pemeriksaan lulus.

Dependency/config/snapshot/lease/heartbeat failure harus membuat admission tertutup. Monitoring posisi aktif dan protective workflow tidak boleh dihapus hanya karena entry admission tertutup.

## B. Runtime configuration cutover

- Import semua legacy `config.json` dan environment keys ke PostgreSQL dengan provenance.
- Shadow-read dan bandingkan effective config secara semantik.
- Protected fields meliputi risk limits, sizing, exposure/order caps, execution mode, leverage/margin mode, venue/account binding, symbols, precision, dan venue order settings.
- Setiap diff pada protected fields memblokir cutover; tidak ada silent normalization/default substitution.
- Setelah cutover, PostgreSQL authoritative untuk trading runtime config. Environment hanya untuk infrastructure bootstrap dan secret references.
- PostgreSQL unavailable atau config invalid berarti no new admission; jangan fallback diam-diam ke file lama.

## C. STOP-submit serialization

STOP mutation dan seluruh create-order path harus menggunakan satu PostgreSQL serialization primitive. Order intent/client order ID dibuat durable sebelum request venue. Jika submit memperoleh serialization boundary terlebih dahulu, STOP menunggu sampai request terjawab atau ditandai ambiguous. Jika STOP menang, semua submit setelah commit ditolak.

Database tidak dapat membuat HTTP side effect exchange atomic. Timeout tetap dapat berarti order diterima oleh venue. Gunakan stable client order ID dan reconciliation; jangan blind retry. Redis hanya menyebarkan wake-up notification, bukan otoritas STOP.

## D. CEX IP block karena rate limit

Bedakan:
- `RATE_LIMITED`: 429/throttle tanpa bukti IP ban -> venue cooldown, Retry-After, exponential backoff + jitter; bukan otomatis global STOP.
- `IP_BANNED`: bukti eksplisit venue bahwa egress IP diblokir (misalnya Binance 418 ban response atau kode resmi setara) -> tulis durable global STOP `CEX_IP_BLOCK` di PostgreSQL dan naikkan STOP/fencing epoch.
- `VENUE_ACCESS_BLOCKED_UNKNOWN`: 403/WAF yang tidak membuktikan IP ban -> tutup admission venue terkait dan minta review; jangan menyebutnya confirmed IP ban.

Confirmed IP ban default-nya menghentikan seluruh new-entry admission pada semua instance yang berbagi egress IP. Instance harus membaca canonical STOP PostgreSQL; Redis event hanya mempercepat propagasi. Catat venue, detector instance, waktu, error code, ban-until/Retry-After jika ada, dan evidence yang sudah di-redact.

Selama ban:
- hindari retry storm, aggressive polling, dan cancel-all berulang;
- jangan menyatakan order canceled atau posisi flat tanpa bukti venue;
- state yang tidak dapat diverifikasi menjadi `RECONCILIATION_REQUIRED`;
- reduce-only/emergency request hanya melalui jalur yang terbukti dapat diakses dan aman;
- STOP tidak boleh otomatis hilang saat cooldown lokal habis.

Resume memerlukan verified unblock/ban expiry, low-rate venue health probe, order/position reconciliation, operator acknowledgement, dan fencing epoch baru. Jika STOP tidak dapat dipersist ke PostgreSQL, tutup local admission segera dan laporkan CRITICAL; retry persistensi secara bounded.

## E. Review evidence

Wajib ada tests untuk:
- 429 biasa tidak memicu false IP-ban STOP;
- explicit IP-ban response memicu durable `CEX_IP_BLOCK` STOP;
- beberapa instance dengan egress IP sama semuanya menutup admission;
- 403/WAF ambiguous tidak diklaim confirmed IP ban;
- timeout/5xx/invalid key/insufficient balance tidak salah diklasifikasikan;
- ban-until/Retry-After tidak menghasilkan request storm;
- active order/position selama ban tidak dianggap terminal/flat;
- STOP-vs-submit concurrency, lost Redis event, DB disconnect, stale fencing token, restart recovery;
- resume ditolak sebelum unblock verification + reconciliation + operator acknowledgement.

Detail acceptance checklist ada di [V2-BOOTSTRAP-CONFIG-STOP-FENCING-CHECKLIST.md](./V2-BOOTSTRAP-CONFIG-STOP-FENCING-CHECKLIST.md).


## 14. Implementasi awal PostgreSQL Global STOP / fencing (2026-11-13)

Branch \`feat/v2-bootstrap-config-stop-fencing\` menambahkan implementasi awal berikut:

- \`executor/global_stop.py\` mengelola pool \`asyncpg\`, membaca singleton STOP state, meminta STOP dengan epoch monotonik, dan menyediakan resume primitive yang mensyaratkan operator serta expected epoch.
- \`supabase/migrations/20261113000100_add_global_stop_fencing.sql\` membuat \`executor_global_control\` sebagai canonical STOP row.
- STOP request dan spot-entry submit memakai PostgreSQL transaction advisory lock yang sama (\`731904221\`). Lock ditahan selama satu create-order HTTP call; IP-ban response eksplisit dapat menulis STOP di transaksi tersebut sebelum lock dilepas.
- Redis Pub/Sub hanya notifikasi; PostgreSQL tetap canonical. HTTP 429 biasa tetap melalui venue cooldown dan tidak otomatis menjadi global STOP.
- LIVE startup menolak berjalan tanpa \`POSTGRES_DSN\` atau ketika migration/control row tidak tersedia. MOCK dapat berjalan tanpa PostgreSQL.
- Jalur hedge/exit/de-risking tidak dimasukkan ke entry STOP gate agar exposure yang sudah terbentuk tetap dapat di-hedge atau dikurangi. Semua jalur pembuka exposure lain masih harus diaudit dan difence sebelum cutover.

Status: fondasi awal, **belum LIVE-certified**. Belum ada heartbeat/lease generation PostgreSQL, config runtime PostgreSQL, audit journal append-only, operator API yang terotorisasi, adapter classifier per venue yang lengkap, maupun integration race test multi-instance. Referensi acceptance gate: [V2 Bootstrap/STOP checklist](./V2-BOOTSTRAP-CONFIG-STOP-FENCING-CHECKLIST.md).


## 15. Durable in-flight submit ledger dan restart reconciliation

Implementasi lanjutan pada branch ini menambahkan:

- Migration \`20261113000200_add_durable_submit_attempts.sql\` membuat \`executor_submit_attempts\`, dengan status \`PREPARED\`, \`SUBMITTING\`, \`UNKNOWN\`, \`ACKNOWLEDGED\`, \`REJECTED\`, dan \`ABORTED\`.
- Sebelum HTTP create-order, executor menulis \`PREPARED\` ke PostgreSQL. Di bawah session-level advisory lock yang sama, ia memeriksa Global STOP dan unresolved attempt lain, lalu mengubah row menjadi \`SUBMITTING\` dan commit **sebelum** melewati batas HTTP.
- Session lock ditahan selama request venue. Jika koneksi/proses mati, PostgreSQL melepaskan session lock tetapi row \`SUBMITTING\` tetap durable. Instance lain melihat row tersebut dan menolak entry baru.
- Acknowledgement positif mengubah row menjadi \`ACKNOWLEDGED\`; rejection venue yang definitif menjadi \`REJECTED\`; intent yang terbukti belum pernah melewati batas HTTP menjadi \`ABORTED\`. Timeout/transport ambiguity menjadi \`UNKNOWN\` jika database masih tersedia; bila tidak, row tetap \`SUBMITTING\`.
- Saat startup, executor mencari setiap unresolved attempt menggunakan exact client order ID pada venue yang tercatat. Order yang ditemukan diadopsi sebagai \`ACKNOWLEDGED\`. Hasil lookup "not found" atau lookup yang gagal **tidak** membebaskan gate karena endpoint venue dapat eventually consistent; entry tetap diblokir untuk rekonsiliasi manual.
- Tidak ada automatic resubmit untuk \`SUBMITTING\`/\`UNKNOWN\`. Redis tidak digunakan sebagai sumber kebenaran ledger.

**Batas penting:** Ini masih fondasi konservatif. Belum ada prosedur operator terotorisasi untuk menyelesaikan unresolved attempt setelah bukti venue independen, dan belum ada real PostgreSQL multi-process fault-injection test. Jalur spot-entry dan futures entry-hedge kini sama-sama menulis attempt durable dan menahan session fence saat request venue. Namun ini belum membuktikan seluruh jalur create-order lain (termasuk exit/close, rollback, dan adapter alternatif) telah memakai ledger yang sama. Jangan LIVE-cutover sebelum audit call-site menyeluruh, resolusi operator terotorisasi, dan real PostgreSQL multi-process fault-injection ditutup.

## 16. Audit jalur order dan market-aware submit recovery (2026-11-13)

Static call-site tracing mengidentifikasi dua jalur yang membuka/menambah eksposur: spot BUY (engine_entry_submission → place_local_limit_buy → CCXT/Indodax create_limit_buy_order) dan futures short SELL (entry_hedge → open_global_short_market → create_market_sell_order). Keduanya wajib menggunakan durable PREPARED/SUBMITTING ledger dan shared PostgreSQL session advisory fence. LIVE startup mensyaratkan GlobalStop/PostgreSQL; jalur tanpa service hanya merupakan compatibility/mock branch dan tidak boleh dianggap live-safe.

Startup recovery sebelumnya menggunakan spot lookup untuk semua ledger rows. Futures hedge rows memiliki market_type=perpetual dan harus dicari melalui fetch_global_order_by_client_id. Perbaikan pada commit a8eaee3 merutekan exact client ID berdasarkan market type dan menolak tipe yang tidak dikenal. Found order menjadi ACKNOWLEDGED; not-found atau lookup error tetap unresolved dan tidak memicu retry.

Commit 1183d4e memperketat idempotency PREPARED: selain exchange, market, symbol, side, order type, quantity, price, dan pair key, amount_spec juga harus identik. Spesifikasi ini menentukan konversi base amount ke unit kontrak/venue sehingga tidak boleh berubah saat client ID yang sama dipakai ulang.

Risk-reducing paths tetap dipisahkan dari entry gate: spot limit SELL exit, spot market SELL rollback/force-close, dan futures market BUY reduceOnly=True close. Ketiganya memerlukan idempotency dan reconciliation tersendiri, tetapi tidak boleh diblokir secara generik oleh Global STOP karena dapat memperburuk eksposur terbuka. Cancel bukan create-order dan juga tidak otomatis tunduk pada entry gate.

Status audit masih PARTIAL. Static inventory dan dua regression cases telah ditambahkan, tetapi full runtime adapter/call-graph audit, operator-authenticated manual resolution, serta real PostgreSQL multi-process disconnect/fault-injection belum selesai. Tidak ada klaim LIVE-ready, merge, deployment, atau cutover.


### Futures venue IP-ban behavior

Futures entry-hedge kini mengklasifikasikan signature IP-ban eksplisit dengan classifier yang sama seperti spot entry. Ketika terdeteksi, ia meminta canonical CEX_IP_BLOCK STOP melalui koneksi fence yang sedang memegang session advisory lock, lalu mengirim notifikasi Redis best-effort setelah lock scope selesai. Jika STOP tidak dapat dipersist, attempt tidak boleh diselesaikan sebagai REJECTED; status UNKNOWN/SUBMITTING tetap menahan peer admission. HTTP 429 generik tetap bukan bukti IP ban. Perubahan ini tidak mengubah futures close reduceOnly.

### Spot IP-ban STOP persistence failure guard

Spot entry now records whether canonical CEX_IP_BLOCK persistence failed inside the active submit fence. In that case, it must not run the post-submit exact-client-ID lookup (which could otherwise ACK an order while cross-instance STOP is absent). It best-effort marks the attempt UNKNOWN, records local ambiguity, and returns without retrying or acknowledging. If PostgreSQL is unavailable, the committed SUBMITTING row remains the durable peer guard. Regression test injects a venue lookup that would return an order and asserts it is never called after STOP persistence failure.

### De-risking order retry policy

Risk-reducing rollback and force-close spot market sells are not subject to the entry Global STOP fence. Their retry policy is nevertheless conservative: generic retry previously repeated any exception, including timeout/connection reset/HTTP 503 after a possible venue-side acceptance. Both call sites now pass an explicit retry predicate and retry only a confirmed HTTP 429 rejection. Ambiguous transport outcomes and HTTP 503 stop after the first attempt and remain for order-registry/manual reconciliation; they are not blindly resubmitted. This preserves the ability to reduce risk without risking duplicate market sells.

### Spot exit limit-sell ambiguity

The dynamic spot exit SELL remains outside the entry STOP fence because it reduces spot exposure. Its submit failure path now performs exact-client-ID lookup. A match is adopted and registered; a not-found or failed lookup is treated as inconclusive (venue history may be eventually consistent), so the pair is moved to RECONCILIATION_REQUIRED and no new repricing order is sent. This avoids duplicate SELL orders while preserving the separate risk-reducing policy. Futures reduceOnly close already enters RECONCILIATION_REQUIRED after any unverified close result and does not automatically retry.

### Remaining force-close reduceOnly caveat

The force-close futures BUY is reduceOnly and verifies authoritative position state before spot liquidation. LIVE force-close now derives a deterministic client ID from persisted position `opened_at_ms`, requires the durable order registry, and performs exact-ID lookup when a prior intent exists. Missing/inconclusive lookup, pending order, or partial fill blocks another submit and requires reconciliation. It will not create a new client ID to work around eventual consistency. Per-venue pending-close timing and terminal-state semantics remain a sandbox/paper release gate. The regular exit lifecycle continues to move to RECONCILIATION_REQUIRED after an unverified futures close.


### Operator resolution and multi-process test

The durable submit ledger now has a signed manual-resolution path. The operator envelope is HMAC-SHA256 signed over canonical JSON and contains an operator ID, attempt ID, decision, nonce, issue time, rationale, and two distinct evidence references. The database enforces nonce uniqueness and stores an append-only resolution audit row in the same transaction as the attempt transition. The CLI is `python -m executor.operator_resolution --envelope <file>`; the DSN and HMAC key must be supplied from a secret manager.

The integration suite now runs independent executor processes with a parent-controlled fake venue request against disposable PostgreSQL. It kills the executor after the durable SUBMITTING commit while the fake venue request remains active, then asserts a second process is blocked. Fake delayed-visibility and pending reduceOnly tests exist for the four configured venue modules. They are not substitutes for real venue sandbox/paper tests.

See `docs/ORDER-RUNTIME-VENUE-RECOVERY-MATRIX.md` for the runtime adapter/call-site and retry matrix. R-26's duplicate-new-client-ID path is fixed fail-closed. This branch remains NOT LIVE-CERTIFIED until the PostgreSQL integration workflow passes and live per-venue eventual-consistency/pending-close probes are completed.


### Force-close futures reduceOnly retry fence

LIVE force-close derives one deterministic client-order ID from the persisted position `opened_at_ms`, requires the durable order registry, and checks for an existing intent before any further close submit. Existing intent is reconciled by exact client ID. If not found, lookup errors, or non-terminal, the executor blocks rather than creating a new client ID. Only a terminal full-fill order is adopted, followed by an authoritative flat-position check. Partial fills and pending orders remain reconciliation-required; the executor does not auto-submit residual quantity.


## 30. Source audit: create-order lifecycle — 2026-11-14

Static call-graph review on \`feat/v2-bootstrap-config-stop-fencing\` identified two active exposure-increasing paths:

1. Spot BUY entry: \`_submit_entry_order\` → \`place_local_limit_buy\` → \`create_limit_buy_order\`.
2. Futures SELL hedge: \`_submit_entry_hedge_order\` → \`open_global_short_market\` → \`create_market_sell_order\` (\`reduceOnly=False\`).

Both active LIVE paths persist PREPARED before the request and hold the shared PostgreSQL session advisory fence through the venue HTTP call. Startup recovery selects the exact lookup method by \`market_type\`; a negative or failed exact-ID lookup remains unresolved and cannot authorize a retry. Positive venue acknowledgement is persisted before the entry fence is released. If ACK persistence fails, SUBMITTING/UNKNOWN remains the cross-instance admission guard.

A third, generic API surface exists at \`MutationGateway.execute_create_order\`. The branch had no active production caller for this create method (the command processor invokes only its cancel method), but the generic method itself previously allowed an absent/disabled GlobalStop and did not durably persist ACK. It is now fail-closed and records the durable attempt lifecycle. Direct LIVE calls to the spot/futures entry mixins also reject a missing GlobalStop; mock-only compatibility remains.

### De-risking boundaries

The following calls intentionally do not use the entry STOP fence:
- \`place_local_limit_sell\` for spot exit;
- \`place_local_market_sell\` for rollback/force-close;
- \`close_global_short_market\` for futures BUY with \`reduceOnly=True\`;
- cancel operations.

These are exposure-reducing or order-cancel operations. They retain their own idempotency, retry and reconciliation rules. A generic STOP must not block a safe reduce-only close or liquidation request without a separate risk analysis.

### Release limitations

This source audit and its regression tests do not certify live venue semantics. Operator-authenticated manual resolution still needs end-to-end operational review (identity, key custody, rotation, approval and runbook). The real PostgreSQL multi-process disconnect/fault-injection test must be verified on the final CI revision, and per-venue sandbox/paper probes remain open. The branch is NOT LIVE-CERTIFIED; do not merge, deploy, migrate production, or cut over based on CI alone.


## 31. Order mutation audit continuation — 2026-11-14

The current source review traces the two LIVE exposure-increasing order paths end to end:

- Spot BUY: `_submit_entry_order` → `place_local_limit_buy` → CCXT `create_limit_buy_order`; Indodax routes through the TAPIv2 `_create_order` method and signed `POST /api/v2/order`.
- Futures hedge SELL: `_submit_entry_hedge_order` → `open_global_short_market` → CCXT `create_market_sell_order` with `reduceOnly=False` and venue short-side parameters.

Both prepare a durable attempt before the request and execute the venue call inside `GlobalStopService.order_submit_fence`. The actual service signatures were checked against all reviewed call sites: `order_submit_fence(client_order_id=...)`, `request_stop(reason, source=..., metadata=...)`, and `request_stop_in_transaction(conn, reason, source=..., metadata=...)`. The session advisory lock conflicts with STOP's transaction advisory lock. The separately committed SUBMITTING row remains the cross-instance guard if the PostgreSQL session is disconnected during the HTTP request.

The generic `MutationGateway.execute_create_order` API remains a potentially exposure-increasing surface and is fail-closed: it requires an initialized GlobalStop service, writes PREPARED, enters the shared fence, and persists ACK/rejection/unknown outcomes. No production caller of its create method was found in the reviewed branch; `CommandProcessor` uses only its cancel method. The custom Indodax TAPIv2 create methods funnel through one raw POST boundary and do not implement a generic POST retry. The modular `executor/venues/*` files do not call create-order methods directly.

Risk-reducing operations remain intentionally outside the entry STOP fence:
- Spot limit SELL exit.
- Spot market SELL rollback and force-close.
- Futures market BUY close with `reduceOnly=True`.
- Cancel operations.

They retain their own stable client IDs, retry restrictions and reconciliation. In particular, ambiguous market-sell transport outcomes are not retried, spot exit repricing is blocked on inconclusive exact-ID lookup, and force-close futures does not mint a new close ID when a prior reduceOnly intent cannot be resolved.

### Intent idempotency continuation

The durable PREPARED reuse check compared the core order fields and `amount_spec`, but omitted `recovery_context`. That context binds a futures hedge to its originating spot order. The audit patch now compares the stored JSONB recovery context as part of the same client-ID intent equality check. Regression coverage proves an identical PREPARED intent can be reused, while a changed parent spot client ID is rejected. The corrected test passed in workflow 43572374744 after the SQL projection and fake query projection were both fixed.

### Current evidence and remaining boundaries

An initial recovery-context regression pass exposed a test-double weakness on review: the fake connection returned the full stored row even though the SQL SELECT omitted `recovery_context`. That earlier pass did not prove the real asyncpg projection. Commit `be30fc2` adds the missing column to the SELECT, and commit `df41a7c` makes the fake connection honor the selected columns. The corrected source/test head passed workflow [43572374744](https://github.com/nzf210/nafaz_arb/actions/runs/43572374744): all four jobs passed; the full Python suite reported 559 passed and 2 skipped; the PostgreSQL integration file reported 2 passed. Go tests, race tests, vet, Docker builds, migration idempotency, RLS/grants/triggers and shell syntax all passed. The two skips are in the general Python job; the dedicated PostgreSQL job explicitly ran both integration tests. Two unknown pytest `integration` marker warnings remain non-failing.

The HMAC operator-resolution code and audit persistence passed against disposable CI PostgreSQL, but deployment-side operator identity, secret custody/rotation, approval workflow, audit retrieval and runbook remain open. The multi-process PostgreSQL backend-disconnect/fake-venue test passed on the source patch and final documentation head; repeated stress/fault-boundary review and production VPS topology validation remain open. The test is not a real exchange probe. Per-venue sandbox/paper probes for exact-ID visibility, eventual consistency, partial/pending market hedge behavior, cancel/fill races and reduceOnly close semantics remain open.

The latest partial-fill sizing path can intentionally scale the futures short above the filled spot quantity to meet a futures minimum notional/contract minimum. It records/logs the delta imbalance; the current hard-drift branch logs but does not itself unwind the excess. This is an explicit strategy/risk-policy review gate, not an unfenced create-order path, and was not changed here.

**Branch status remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration or cutover was performed.


## V2 audit continuation — 2026-11-15 (source baseline `ca8f2e7095b7`)

### Complete mutation inventory from executor wrappers

The production Python order-mutation boundaries found in this pass are:

| Boundary | Raw venue call | Exposure classification | Durable entry ledger + shared session fence |
|---|---|---|---|
| `ExchangeOrdersMixin.place_local_limit_buy` | `create_limit_buy_order` | Spot BUY; opens exposure | REQUIRED; active LIVE caller `_submit_entry_order` prepares and fences |
| `ExchangeOrdersMixin.place_local_limit_sell` | `create_limit_sell_order` | Spot SELL; reduces inventory | Not entry-fenced; exact-ID ambiguity recovery and cancel/replace controls apply |
| `ExchangeOrdersMixin.place_local_market_sell` | `create_market_sell_order` | Spot SELL; rollback/force-close/sniper de-risking | Not entry-fenced; retry/ambiguity controls apply |
| `ExchangeFuturesMixin.open_global_short_market` | `create_market_sell_order`, `reduceOnly=False` | Futures SELL; opens/adds short | REQUIRED; active LIVE caller `_submit_entry_hedge_order` prepares and fences |
| `ExchangeFuturesMixin.close_global_short_market` | `create_market_buy_order`, `reduceOnly=True` | Futures BUY; closes short | Not entry-fenced; close lifecycle has independent exact-ID/reconciliation controls |
| `IndodaxTAPIv2._create_order` | signed `POST /api/v2/order` | Adapter raw boundary used by the above spot BUY/SELL wrappers | Inherits caller classification; no generic POST retry |
| `MutationGateway.execute_create_order` | `create_order_direct` or CCXT `create_order` | Generic, potentially exposure-increasing | REQUIRED; method itself fails closed and persists PREPARED/SUBMITTING/ACK/rejection/unknown. No active production create caller found; engine imports no create call and command processor uses cancel only |

The modular `executor/venues/{indodax,mexc,okx,tokocrypto}.py` modules contain client-ID formatting/venue parameter helpers, not raw create-order calls. Paper exchange methods are simulation-only and do not call a CEX. No additional direct create-order boundary was found in the reviewed executor orchestration, recovery, rollback, force-close, or Go market-data adapter files.

### R-34 — Taker-sniper spot SELL ambiguous ACK could fall through to another SELL

**Status: FIX IMPLEMENTED; first regression CI passed, fill-validation follow-up CI pending at time of this entry.**

- The taker-sniper path returned `False` for every market SELL exception. Its caller could then continue into smart-maker exit and submit a second SELL with a new client ID even when the first request might have reached the venue.
- It now classifies explicit venue rejection separately. For ambiguous timeout/transport outcomes it performs exact client-ID lookup; a match is adopted, while not-found/lookup failure marks the pair RECONCILIATION_REQUIRED and returns a handled result so no fallback SELL is sent.
- A venue ACK without an exchange order ID also becomes reconciliation-required.
- Regression tests cover lost ACK with exact-ID match and not-found. Workflow [43691790303](https://github.com/nzf210/nafaz_arb/actions/runs/43691790303) passed all four jobs on test head `17c4f67446d0`.

### R-35 — Taker-sniper futures close used requested amount instead of confirmed spot fill

**Status: FIX IMPLEMENTED; latest CI pending.**

- The prior code used `filled or amount or position_qty`. An acknowledged market SELL with `filled=0` could therefore close the entire futures short even though no spot quantity had sold; a partial fill could also over-close the short.
- The path now requires a present, finite, non-negative cumulative `filled` value no larger than the position quantity (within tolerance). Missing or invalid fill evidence becomes reconciliation-required.
- A zero-fill open order is retained as the same pending exit order; no futures close and no fallback SELL occurs. Explicit terminal no-fill rejection/cancel/expiry can be retired and the caller may continue with a replacement exit.
- Futures `reduceOnly=True` close is sent only for the confirmed spot-filled quantity. New fake-venue regressions cover zero-fill and half-fill behavior.
- These changes do not put exits behind Global STOP. They prevent a risk-reducing path from creating a naked spot-long delta by closing more futures than spot actually sold.

### Other exposure and STOP findings

- The two active LIVE exposure-opening call chains remain spot BUY and futures short SELL. Both commit PREPARED before the venue call and hold the shared PostgreSQL session advisory fence while the venue request is active.
- Generic gateway create is fail-closed but no active production create caller was found.
- GlobalStop signatures and callers were rechecked: `prepare_submit_attempt(...)`, `order_submit_fence(client_order_id=...)`, `request_stop(reason, source=..., metadata=...)`, and `request_stop_in_transaction(conn, reason, source=..., metadata=...)`. The entry fence uses the session-level advisory lock; STOP takes the conflicting transaction-level lock.
- Intent equality includes exchange, market type, symbol, side, order type, quantity, price, pair key, amount specification and recovery context. PREPARED reuse is only allowed for identical intent; SUBMITTING/UNKNOWN and terminal states cannot be reused.
- Startup recovery routes exact client-ID lookup by spot/perpetual market type. Found orders are ACKNOWLEDGED. NOT_FOUND and lookup failure remain unresolved; eventual consistency is not treated as definitive rejection. ACK persistence failure leaves the durable submit unresolved and does not authorize a new ID or submit.
- The entry `scale_to_min` policy can intentionally make the futures short larger than the actual spot fill to satisfy futures minimum notional/contract rules. This is fenced but remains a material strategy exposure decision; delta imbalance is recorded, and hard-drift does not yet automatically unwind the excess. Keep this as an explicit strategy approval gate.
- Risk-reducing spot SELL, futures `reduceOnly=True` BUY close, and cancel remain outside entry STOP by design. Their own exact-ID, retry, fill-quantity and reconciliation protections are required; do not apply a generic STOP to these operations.

### Verification and release state

- Source baseline CI before the new exit fixes: workflow [43677081780](https://github.com/nzf210/nafaz_arb/actions/runs/43677081780) passed all four jobs (Python, Go/race/vet, PostgreSQL schema/integration, Docker builds).
- R-34 exact-ID recovery regression head: workflow [43691790303](https://github.com/nzf210/nafaz_arb/actions/runs/43691790303) passed all four jobs.
- Source/test head `ee1c2db2707c` (including R-34/R-35 and all four new fake-venue regression tests) completed workflow [43691977186](https://github.com/nzf210/nafaz_arb/actions/runs/43691977186) with all four jobs successful: Python executor tests, Go tests/race/vet, PostgreSQL schema/integration, and Docker builds. The PostgreSQL job's multi-process backend-disconnect/fake-venue step also passed. The final documentation head `19c8b3aeebdc` completed workflow [43692065378](https://github.com/nzf210/nafaz_arb/actions/runs/43692065378) with all four jobs successful. CI uses disposable PostgreSQL and fake venue behavior; it does not validate production VPS topology or real CEX contracts.
- Operator HMAC resolution remains a shared-secret mechanism, not enterprise identity/SSO. Provisioning, key custody/rotation, dual approval, audit retrieval and operational runbook remain open.
- PostgreSQL multi-process disconnect/fake-venue integration has passed in prior CI, but repeated stress/fault-boundary review and production VPS topology validation remain open. It is not a real CEX contract probe.
- Real per-venue sandbox/paper probes remain open for client-ID visibility, eventual consistency, pending/partial hedge semantics, cancel/fill races and reduceOnly close behavior.

**Overall status: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.


## R-36 — OKX client-order-ID wire format was not applied to submit/recovery

**Status: FIX IMPLEMENTED; source/test CI passed on 2026-11-15.**

- The logical ID builder can produce up to 36 characters and includes dashes. OKX v5 requires `clOrdId` to be alphanumeric and no more than 32 characters ([official OKX order API](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-place-order)). Current CCXT OKX maps the unified `clientOrderId` parameter to `clOrdId`.
- `OKXVenue.format_client_order_id` existed but `venue_client_order_id` did not call it. Futures open/close passed the logical ID directly, and exact-ID recovery did not derive an OKX wire ID before an ACK alias had been learned.
- OKX now preserves already-valid short alphanumeric IDs; otherwise it maps the full logical ID to a deterministic 32-character SHA-256 hex prefix. It does not truncate the suffix, so distinct logical IDs do not collapse merely because their leading characters match.
- The same mapping is used by spot wrappers, futures short open, futures reduceOnly close, and generic MutationGateway create. Recovery's accepted-ID set includes the deterministic wire ID before ACK, and direct recovery lookup tries both logical and wire IDs. The OKX permission probe's raw order POST was separately removed; see R-37.
- Regression coverage verifies 32-character alphanumeric output, determinism, distinct logical IDs, accepted recovery aliases, and the actual futures short create call's wire parameter.
- Source/test CI for the OKX mapping and gateway commits passed all four jobs: workflows [43692450259](https://github.com/nzf210/nafaz_arb/actions/runs/43692450259), [43692452829](https://github.com/nzf210/nafaz_arb/actions/runs/43692452829), [43692456060](https://github.com/nzf210/nafaz_arb/actions/runs/43692456060), [43692515692](https://github.com/nzf210/nafaz_arb/actions/runs/43692515692), [43692520066](https://github.com/nzf210/nafaz_arb/actions/runs/43692520066), and [43692523689](https://github.com/nzf210/nafaz_arb/actions/runs/43692523689). These include Python executor tests, PostgreSQL schema/integration, Go/race/vet, and Docker builds.
- This is a source/CCXT contract fix; a real OKX sandbox/live contract probe is still required before relying on the mapping operationally. Other venue wire formats remain subject to per-venue probes.

**Overall status remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.


## R-37 — Unfenced OKX create-endpoint permission probe removed

**Status: FIX IMPLEMENTED AND VERIFIED IN CI (2026-11-15).**

- A final scan found one additional direct call to OKX `privatePostTradeOrder` inside `ExchangeFuturesMixin.probe_short_tradability`. It submitted an intentionally invalid zero-size/zero-price payload to infer trade permission.
- No production caller of this method was found, but the call still crossed a private create-order endpoint without the durable submit ledger or shared STOP fence. Relying on current venue validation to guarantee that a zero-size payload can never mutate state is not an acceptable safety boundary.
- The direct POST has been removed. For OKX, the method now returns a fail-closed “non-mutating probe unavailable” result and sends no order. A real permission probe must be a separately approved sandbox procedure or use a venue-supported read-only permission endpoint.
- A fake-venue regression asserts the method returns non-tradable and never invokes `privatePostTradeOrder`.
- This does not change any active spot/futures entry or risk-reducing close path; the method had no production caller in the reviewed branch.

Source head [b9716184e23c](https://github.com/nzf210/nafaz_arb/commit/b9716184e23ce1152d6e4ece1a1220f16748a10c) and regression-test head [5dcad7dc8cde](https://github.com/nzf210/nafaz_arb/commit/5dcad7dc8cde710c248bf7f7b8eb19ad738211f5) both passed all four CI jobs: [43692777060](https://github.com/nzf210/nafaz_arb/actions/runs/43692777060) and [43692785951](https://github.com/nzf210/nafaz_arb/actions/runs/43692785951). Python executor tests, PostgreSQL schema/integration, Go/race/vet and Docker builds all succeeded. Previous OKX wire-ID mapping and direct-recovery tests also passed workflows [43692697374](https://github.com/nzf210/nafaz_arb/actions/runs/43692697374) and [43692706776](https://github.com/nzf210/nafaz_arb/actions/runs/43692706776).

**Overall status remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.


## 17. Order mutation boundary — audit update 2026-11-16

### 17.1 Exposure-increasing submits

Only the following production lifecycle paths were found to open/add exposure:

1. **Spot entry BUY:** `EngineEntrySubmissionMixin._submit_entry_order` → `ExchangeOrderMixin.place_local_limit_buy` → venue `create_limit_buy_order`.
2. **Futures hedge SELL:** `EntryHedgeMixin._submit_entry_hedge_order` → `ExchangeFuturesMixin.open_global_short_market` → venue `create_market_sell_order` with `reduceOnly=False`.

Both paths require an initialized PostgreSQL `GlobalStopService` in LIVE mode. Their invariant is:

`register intent → durable PREPARED → shared session advisory lock → commit SUBMITTING → venue POST → persist ACK/REJECT/UNKNOWN`

A failure before the venue boundary is not an ambiguous submit. The futures `hedge_submit_started` flag is set only immediately before the actual create call, so a failed PREPARED/fence step can still invoke the spot rollback path. A failure after the boundary requires exact-client-ID recovery and must not allocate a replacement ID while unresolved.

The generic `MutationGateway.execute_create_order` supports `create_order_direct` or CCXT `create_order`, but the audited source has no active production caller. It independently rejects create requests if Global STOP is missing/disabled and uses the same PREPARED/SUBMITTING fence.

### 17.2 Risk-reducing submits and cancellation

| Operation | Venue behavior | Admission policy |
|---|---|---|
| Spot limit SELL | Sell existing base inventory | Allowed under Global STOP; de-risk fence |
| Spot market SELL | Rollback, taker exit, force-close | Allowed under Global STOP; de-risk fence |
| Futures market BUY | `reduceOnly=True`, short position side | Allowed under Global STOP; de-risk fence |
| Cancel existing order | Cancel by venue order ID | Not a create-order path; do not block solely because STOP is active |

Risk-reducing calls do not use the entry PREPARED/SUBMITTING ledger because they must remain available to remove exposure. They retain stable logical/wire client IDs, order-intent registration, and their lifecycle's exact-ID/position reconciliation. When PostgreSQL is available, they take the same session advisory lock as STOP/entry. STOP-active state and unresolved entry rows are advisory only for de-risking; they do not reject the close.

If PostgreSQL connectivity/serialization is unavailable before a de-risk request enters the venue call, the de-risk helper may proceed without the shared lock and emits a CRITICAL audit log. This is an intentional safety asymmetry: LIVE entry remains fail-closed, while a known open position is not stranded solely by a database outage. Invalid client IDs and non-connectivity integrity failures (for example a missing canonical STOP row or schema/permission error) still block and require operator repair. A DB disconnect during an active de-risk POST remains an ambiguous venue result and must be reconciled by exact client ID; it is not automatically resubmitted.

### 17.3 Adapter boundary inventory

- Spot CCXT create wrappers: `create_limit_buy_order`, `create_limit_sell_order`, `create_market_sell_order`.
- Futures CCXT create wrappers: `create_market_sell_order` for short entry and `create_market_buy_order` for reduceOnly close.
- Indodax TAPIv2 maps its three public create methods to one raw `_create_order` → `POST /api/v2/order`; caller lifecycle classification remains authoritative.
- Generic Mutation Gateway dynamically invokes `create_order_direct` or `create_order`.
- No additional raw CEX order POST was found in `executor/venues/*` or the Go scanner/exchange packages. Go POSTs found in the audit target scanner persistence/configuration and Telegram API endpoints, not CEX trading.

### 17.4 Error and recovery semantics

- Explicit venue business rejection and explicit HTTP 429 may be treated as definitive only where the venue response proves the create was rejected.
- Timeout, connection reset, generic internal error, HTTP 5xx/service unavailable, and lookup NOT_FOUND remain ambiguous after a create POST.
- Rollback's transient-settlement retry is limited to explicit Tokocrypto matching-engine/balance rejection signatures (2206/989012); generic transport/server errors are not retryable.
- PREPARED client-ID reuse requires exact equality of exchange, market type, symbol, side, order type, quantity, price, pair key, `amount_spec`, and `recovery_context`.
- ACK persistence failure leaves the durable attempt unresolved. Startup exact-client-ID lookup routes by market type; a negative/eventually-consistent lookup records NOT_FOUND but does not release the global gate.
- PostgreSQL fencing code distinguishes exceptions raised before the venue boundary from errors raised inside the yielded venue request. A venue TimeoutError/ConnectionResetError must not by itself demote a healthy PostgreSQL pool; a failed PostgreSQL session unlock does demote it while the durable SUBMITTING row remains.

The current implementation is PARTIAL. Venue-specific live contract tests, operator identity/secret governance for signed manual resolution, and repeated fault injection against the deployment's actual PostgreSQL topology remain release gates. Do not infer LIVE readiness from source-level fencing or CI alone.


### 17.5 Terminal transition guard

`ABORTED` is reserved for an intent proven not to have crossed the venue HTTP boundary. The PostgreSQL transition now permits `PREPARED → ABORTED` only. A `SUBMITTING` or `UNKNOWN` attempt cannot be retired by a pre-submit abort handler; it remains globally unresolved until exact-ID reconciliation or authenticated operator resolution. Definitive venue rejection remains a separate `REJECTED` transition, and positive venue acknowledgement remains `ACKNOWLEDGED`.


### 17.6 Force-close spot idempotency and order-registry authority

LIVE force-close spot liquidation uses a deterministic client ID derived from the pair and the persisted position `opened_at_ms`. It requires a durable order-registry intent before the first POST. A retry first checks the registry; if an intent exists, the executor performs exact-client-ID lookup and adopts only a terminal, verified full fill. NOT_FOUND/eventual-consistency, lookup failure, non-terminal, or partial-fill outcomes do not authorize another SELL or a new client ID.

The GlobalStop PostgreSQL DSN is not the universal order-registry writer. Required LIVE order intents now require the actual enabled Supabase/outbox writer; a local STOP database alone cannot make a Redis-only order record durable. Optional de-risk intents remain best-effort so ordinary exits are not globally blocked by the registry writer, but this is a documented residual recovery risk if Redis data is lost while Supabase is disabled.

Force-close cancellation still waits for terminal venue status and reconciles racing entry/exit fills before closing legs. This can delay force close when a pending order cannot be verified; it is intentional because an unverified entry may fill after the close and reopen exposure.
## 17.7 Terminal spot-entry recovery must not discard a late fill — R-45

A terminal spot-entry order can still contain a cumulative fill that has not yet been propagated into the spot/futures lifecycle. Recovery must not retire that record merely because a newer pending entry for the same pair exists.

The previous sequence registered and retired the terminal record before `_finalize_terminal_entry`. The latter detected a different live `order_id`, but returned success to avoid overwriting the newer pending record. That combination could remove the older order from recovery without proving its fill had been hedged.

The current sequence is:

1. Register the recovered venue state.
2. Run terminal ENTRY lifecycle finalization.
3. Retire the order only when finalization returns success.
4. If the older terminal entry conflicts with a newer pending entry, pair context is missing, or fill reconciliation fails, call `retain_for_reconciliation`.
5. That explicit registry transition persists the record as `open` + `UNVERIFIED`, restores it to the recovery index, records a pending-recovery reason, and halts new exposure for the pair.
6. Keep the newer pending entry object untouched. Do not merge the older venue fill into the newer order's context and do not submit another hedge automatically.

`retain_for_reconciliation` deliberately bypasses the registry's normal terminal-status monotonic merge only for this explicit unresolved lifecycle state. The venue's true status is fetched again during the next recovery pass; the local `open` status means “keep indexed for reconciliation,” not “the venue order is still open.”

A fake-venue regression exercises a late terminal fill (`order_id=501`, partial fill) while a newer pending entry (`order_id=902`) exists. It asserts that the newer pending order is unchanged, the older record remains `UNVERIFIED` and indexed, the pair is halted in `RECONCILIATION_REQUIRED`, and no hedge is submitted from the mismatched context.

**Verification status:** R-45 head `a3b4e937` passed GitHub Actions run [44044178958](https://github.com/nzf210/nafaz_arb/actions/runs/44044178958): Python 711 passed / 4 skipped, disposable PostgreSQL submit-fencing integration 4 passed, and migration/schema, Go/race/vet, and Docker jobs passed. This does not cover later commits.

Overall status remains **PARTIAL / NOT LIVE-CERTIFIED**. Real venue contracts, operator-resolution governance, and repeated PostgreSQL multi-process fault injection against the VPS topology remain open.
### 17.8 Recovered submit ACK requires a durable lifecycle record — R-46

Startup exact-client-ID recovery has two persistence layers: the durable Global STOP submit-attempt ledger and the universal order registry that carries the order's Spot/Futures lifecycle context. A venue order found after a lost ACK must be written to the order registry before the submit attempt can transition to `ACKNOWLEDGED`.

Previously, `_persist_reconciled_submit_order` returned silently if `order_registry` was absent. The caller then ACKed the Global STOP attempt, removing it from the unresolved-submit query even though no lifecycle record had been attached. This was an invariant gap, even though normal startup recovery should already require an order registry.

The function now raises when the registry is missing. Lookup/persistence exceptions are recorded as `UNKNOWN`; only a successful exact-ID lookup that returns `None` records `NOT_FOUND`. Both remain unresolved and keep the global entry gate blocked. A fake-venue regression covers the missing-registry boundary. The positive recovery test supplies a fake durable registry and asserts it is written before the Global STOP attempt is ACKed.

**Verification status:** R-46 source/test head `77906cf1` passed GitHub Actions [44046589327](https://github.com/nzf210/nafaz_arb/actions/runs/44046589327): Python 712 passed / 4 skipped, disposable PostgreSQL submit-fencing integration 4 passed, and all five migration/schema, Go/race/vet, and Docker jobs passed. The initial fixture failures were corrected before this successful run. Overall status remains **PARTIAL / NOT LIVE-CERTIFIED**.
### 17.9 Exact-ID recovery evidence must distinguish absence from failure — R-47

`NOT_FOUND` is evidence that the exact-client-ID lookup completed successfully and returned no order. It is not a generic recovery-error bucket. A timeout, rate limit, venue-history failure, unsupported lookup, malformed response, missing durable order intent, order-registry write failure, or Global STOP ACK persistence failure does not prove absence.

Startup recovery now records `NOT_FOUND` only when the lookup call successfully returns `None`. Lookup exceptions and all post-lookup adoption/persistence failures call `mark_submit_unknown`; if PostgreSQL is unavailable, the previously committed `SUBMITTING` row remains unresolved. A malformed non-None result without a verifiable exchange order ID is also `UNKNOWN`, not `NOT_FOUND`.

Regression coverage includes a fake venue history timeout, a venue order found while the durable registry writer fails, a missing registry, a missing intent, and a successful exact-ID `None` lookup. The successful-not-found case remains globally blocking and is not treated as a definitive venue rejection.

**Verification status:** R-47 source/test head `8f2d309c` passed GitHub Actions [44047469831](https://github.com/nzf210/nafaz_arb/actions/runs/44047469831): Python 714 passed / 4 skipped, disposable PostgreSQL submit-fencing integration 4 passed, and all five CI jobs passed. Overall status remains **PARTIAL / NOT LIVE-CERTIFIED**.

## Spot slot reservation lifecycle (R-50)

The LIVE spot entry ordering is:

1. Build the stable client order ID and persist the universal order intent.
2. Commit the Global STOP submit attempt as `PREPARED`.
3. Atomically reserve both the venue-wide slot and the quote-account slot.
4. Acquire the shared PostgreSQL session advisory fence; verify STOP, durable intent scope, and unresolved same-scope attempts; commit `SUBMITTING`.
5. Submit the venue BUY while holding the session fence. Persist the pending-entry record before releasing the fence.
6. Persist ACK and activate the slot. If the venue outcome or persistence is ambiguous, retain the unresolved attempt and its reservation.

The stale slot sweeper must not equate an old `RESERVED` row with an order that was never submitted. The row can remain `RESERVED` while a venue POST is active. It is now retained if its client ID is active in the caller or its durable submit attempt is `PREPARED`, `SUBMITTING`, or `UNKNOWN`. Only an aged reservation without an active ID or nonterminal durable attempt may be released automatically. An explicit pre-submit `ABORTED` or definitive `REJECTED` transition makes cleanup safe.

The PostgreSQL integration regression verifies that stale PREPARED and SUBMITTING reservations remain held and that an explicitly ABORTED PREPARED attempt can be released. The fake-venue regression verifies PREPARED is committed before slot reservation and the venue create boundary.

**R-50 status:** fixed in source/test head `868f568d8890a133a64c6ef72993b1f844a6f455`; workflow [44492169205](https://github.com/nzf210/nafaz_arb/actions/runs/44492169205) passed all five jobs. This CI result is disposable-environment evidence, not validation of the production VPS database or a live CEX contract.


### Stale PREPARED cleanup under the shared submit lock

A stale `PREPARED` row is safe to abort only because the state machine commits `SUBMITTING` before the venue create call. The slot sweeper therefore attempts the same advisory key as entry fencing with `pg_try_advisory_xact_lock(FENCE_LOCK_KEY)`:

- If the key is busy, a submit/admission critical section is active. Do not abort PREPARED and do not release its slot.
- If the key is available, PREPARED rows older than the configured slot cutoff can be transitioned to ABORTED. A paused submitter later fails the fence's PREPARED-state check before any venue call.
- SUBMITTING/UNKNOWN are never aged out by the slot sweeper. Their slots remain held until exact-ID reconciliation or authorized resolution.
- Active caller IDs remain protected even when no submit-ledger row is present.

The PostgreSQL regression exercises the lock-held and lock-free cases using separate pooled sessions. Final test head `4e169fb3f50e9ad9693da99d07081d203402b915` passed workflow [44493239020](https://github.com/nzf210/nafaz_arb/actions/runs/44493239020).


## 17.10 Ambiguous unacknowledged submit retirement — R-51

An exact client-order-ID lookup that completes successfully and returns `None` is not a definitive venue rejection. It may reflect venue-history retention, delayed propagation, or eventual consistency. The age of an intent and absence of its parent position are also not proof that the matching engine never accepted it.

The recovery shortcut that auto-marked aged/missing-parent `submitting` or `pending` records as canceled, retired them from the recovery index, and cleared pending recovery has been removed. Recovery now retains the record, records pending-reconciliation evidence, and halts the affected exposure scope. The durable submit attempt remains subject to its own PREPARED/SUBMITTING/UNKNOWN state machine. Only authoritative venue evidence or authorized operator resolution may release the ambiguity.

Regression coverage exercises both the aged-intent and missing-parent cases with a fake venue returning NOT_FOUND. Neither case may retire the order record or clear the pending-recovery marker.

## 17.11 Local market identity consistency — R-52

The local-market single-flight admission key is `(local_exchange, base_asset, normalized_quote_asset)`. The parsed local symbol is authoritative when compared with explicit signal metadata. If both are present and disagree, the identity is invalid; the executor must not choose one field and continue admission.

`resolve_local_market_identity` now checks the symbol's parsed base/quote against `PairInfo.base_asset` and `PairInfo.quote_asset`. Both the early signal gate and the PostgreSQL-fenced pre-submit guard reject contradictory or incomplete identities. An active/pending record on the same venue whose identity cannot be safely resolved blocks new exposure on that venue until reconciliation repairs it. This is intentionally fail-closed; it does not affect exit, close, cancel, or de-risking.

**Verification:** source/test head `43163e1580cd8c48a585ddeed94e81feb0202770` passed workflow [44698742920](https://github.com/nzf210/nafaz_arb/actions/runs/44698742920): Python 754 passed / 10 skipped, disposable PostgreSQL integration 11 passed, and all five CI jobs passed. This is CI evidence, not live CEX or production VPS validation.

**Release state remains PARTIAL / NOT LIVE-CERTIFIED.** Operator-resolution governance, repeated fault injection on the actual VPS PostgreSQL topology, venue sandbox contracts, and minimum-notional overhedge/de-risk persistence decisions remain open.


## 17.12 Market-scoped durable submit recovery — R-53

A durable submit attempt stores both exchange and market type. Recovery must resolve the exact (exchange, market) client before selecting the spot or futures client-order-ID lookup. This is mandatory for dual-market venues such as MEXC. Calling for_venue(exchange) without market scope can return the base/default client and query the wrong account. The recovery path now maps spot/local to spot and future/futures/perpetual/swap to futures, calls the market-aware resolver, and treats a missing resolver/client as UNKNOWN. It must never downgrade to an ambiguous one-argument lookup. A wrong-market lookup previously could produce a false NOT_FOUND observation; the durable attempt still remained unresolved and globally blocked entry.

## 17.13 Aggregate restored spot backing — R-54

Startup verification must compare the aggregate required spot quantity for each (local_exchange, base_asset) with the venue's single reported balance. It must not compare each pair independently against the same aggregate balance. For example, two restored routes requiring 1 BTC each cannot both be considered backed by a 1.5 BTC venue balance. The recovery verifier now sums all quantities in that venue/base group, fetches the balance once, and marks every affected global symbol reconciliation-required when the aggregate is short. Invalid/non-finite quantities or balances fail closed.

## 17.14 Manual de-risk utility is not an entry path

scripts/resolve_ai_position.py contains direct spot market SELL and futures market BUY with reduceOnly=True. These are explicitly de-risk-only operations and are not subject to the entry Global STOP fence. The utility is operator-invoked, not an executor production caller. It currently uses fixed client IDs and does not perform exact-client-ID recovery after a lost/ambiguous create acknowledgement; operators must not rerun it after an ambiguous result without first verifying venue state. This is a separate idempotency/runbook limitation, not justification to block risk-reducing operations with the entry STOP.

Verification: source/test head 817eec2bafac85f2b0f242b3681cc4e06574f46b passed workflow [44881614430](https://github.com/nzf210/nafaz_arb/actions/runs/44881614430), all five jobs. The PostgreSQL job exercised a disposable real PostgreSQL multi-process submit-disconnect test. Actual VPS topology fault injection and real venue sandbox contracts remain open. Overall status remains PARTIAL / NOT LIVE-CERTIFIED.


## 2026-11-22 audit correction — submit ledger, order registry, and mutation routing

The PostgreSQL `executor_submit_attempts` table and the universal `order_registry` are separate authorities with different responsibilities:

- `GlobalStopService` owns the canonical STOP state, fencing epoch, and durable PREPARED/SUBMITTING submit-attempt record. It proves whether a venue create request may be in flight and preserves ambiguity after a lost database session.
- The universal order registry owns the order's lifecycle identity, venue order ID, fill/hedge watermarks, and startup recovery projection. A GlobalStop DSN is not a substitute for the durable order-registry/outbox writer.

LIVE `_register_order_intent(required=True)` now requires the Supabase/outbox writer to be enabled. If that writer is disabled, the executor rejects before venue submission even when GlobalStop PostgreSQL is connected. This closes the Redis-only LIVE intent acceptance defect (source commit `203d74480ee6b4c3e984ccab1a48ebc7b9b843b4`; regression `1e68e26f3462a4550c69e8532e9e6bc139931124`).

### Generic MutationGateway boundary

`MutationGateway.execute_create_order` is an exposure-increasing entry lane, not a universal path for every create-order operation:

- It resolves the exact venue and market via `for_venue(exchange, market)` when a facade is supplied, then verifies the resolved raw client's `.id` equals the durable intent's exchange. Direct clients without a verifiable matching venue ID fail before PREPARED or slot reservation.
- Spot SELL and futures `reduceOnly=True` are rejected from this entry method. Existing spot SELL exit/rollback/force-close and futures reduceOnly close wrappers remain on the independent de-risk lane and are not placed behind the entry STOP.
- The generic gateway still has no production caller in the inspected branch paths. Existing LIVE spot BUY and futures short SELL continue to use their dedicated fenced lifecycle wrappers. Do not claim the gateway is the sole private mutation boundary until every production caller is routed or explicitly classified and the order-registry lifecycle is integrated.

The gateway's pre_submit_guard is now intent-scoped: GlobalStopService.order_submit_fence supplies an immutable SubmitAdmissionContext derived from the durable PREPARED row, including a SHA-256 fingerprint over amount specification and recovery context. The row is re-read under FOR UPDATE before SUBMITTING; legacy no-argument callbacks fail closed.

### Cross-instance market admission limitation

The current spot active-market check reads in-memory state and shared Redis active/pending keys. It fails closed when Redis is unavailable, but an empty keyspace after Redis eviction/flush is not distinguishable from a truly empty market. The shared PostgreSQL submit lock serializes submitters, yet ACKNOWLEDGED attempts do not themselves represent a still-open position and cannot be used as a permanent market lock. A durable market-exposure reservation or equivalent canonical transactionally checked gate remains required to prove duplicate-market exclusion through Redis data loss.

This limitation does not justify putting risk-reducing orders behind entry STOP. Spot SELL, futures reduceOnly close, rollback, force-close, and cancel retain their separate protective semantics.

Verification for the 2026-11-22 follow-up is tracked in `docs/AUDIT-FINDINGS.md` and `docs/V2-BOOTSTRAP-CONFIG-STOP-FENCING-CHECKLIST.md`. No CI pass is claimed until the updated branch head has a verifiable check run.


## 2026-11-23 audit addendum — active-market durability boundary

The current market admission implementation is not yet Redis-loss-safe. `EngineSignalMixin._has_active_or_pending_market` checks process-local active/pending maps and Redis keys. It does not consult a canonical PostgreSQL active-market reservation. The universal order registry is not sufficient as a substitute: entry order records may be retired after the hedge lifecycle is complete while the position remains open.

The Supabase position writer queues `positions` and `position_legs` through each process's local SQLite outbox; network delivery is asynchronous. The inspected query path can restore open order-registry rows, but does not provide a canonical active-position query used by entry admission. Startup active-position restoration still begins from Redis. A Redis flush/eviction can therefore erase the only shared market identity before the position outbox is visible to peers. The PostgreSQL submit ledger protects PREPARED/SUBMITTING ambiguity, but ACKNOWLEDGED rows are not active-position locks.

**Required architecture before claiming cross-instance market uniqueness:**

1. Add a PostgreSQL market-exposure reservation keyed by normalized (local venue, base asset, quote asset), with pair/position and entry client-order identity.
2. Acquire it atomically inside the same shared PostgreSQL submit-fence critical section before SUBMITTING/venue request. A REST lookup or Redis marker is not an atomic substitute.
3. Retain the reservation across ACK, partial fill, hedge, restart, and RECONCILIATION_REQUIRED.
4. Release only after authoritative zero-fill terminal/rejection/abort, or after both spot and futures legs are independently verified flat. Unknown/not-found/eventual-consistency states retain it.
5. Reconcile/backfill existing active positions before a replica becomes READY; conflicting or unclassifiable reservations fail closed.
6. Keep spot SELL, futures reduceOnly close, rollback, force-close, and cancel on the independent de-risk path. Entry reservations must never become a reason to deny risk reduction.

This requires a schema migration plus lifecycle wiring at spot terminal-zero-fill, rollback completion, normal exit completion, force-close completion, startup recovery, and operator resolution. No incomplete reservation-only patch is acceptable because it could either leak a market lock permanently or release it while exposure remains.

The generic MutationGateway now uses the same intent-scoped admission context. It has no production create caller in the inspected paths and is not the sole mutation boundary.

Verification addendum: strict fake venue fixtures replaced permissive bare AsyncMock objects after run 45000129249 exposed 7 test-harness failures. Commit `8fffeda` passed workflow `45132361737`: Python 789 passed/10 skipped, PostgreSQL schema/integration 11 passed, Go race/vet, Docker builds, and migration-runner validation passed. These are CI results, not VPS/live venue certification.


## Exact-venue recovery invariant — 2026-11-23

Recovery must never substitute the configured base pair client when the order record names another exchange/market. `_client_for_exchange(exchange, market)` returning `None` is a hard resolution failure. Both client-ID lookup and order-ID lookup must stop before venue I/O; a default-client lookup can return a false NOT_FOUND and cannot prove anything about the owning venue. Mock/paper mode may fall back to its venue-neutral simulator; LIVE mode must raise before venue I/O when exact venue/market resolution returns None. Regression coverage now exercises unbound spot and futures records and verifies that the base client's lookup methods remain untouched.


## 2026-11-23 production call-site inventory closeout

A source-pattern scan covered all 102 executor Python modules, all 43 non-test Go source files, and the sole Python utility under `scripts/`. No direct CEX order creation exists in the Go scanner/API/Telegram component, modular `executor/venues/*` adapters, or recovery/order-sync modules.

The complete runtime creation boundary set is: `ExchangeOrderMixin.place_local_limit_buy` (spot entry), `ExchangeOrderMixin.place_local_limit_sell` and `place_local_market_sell` (de-risk), `ExchangeFuturesMixin.open_global_short_market` (futures short entry, reduceOnly false), `close_global_short_market` (de-risk, reduceOnly true), Indodax three public wrappers converging on raw `_create_order`, generic `MutationGateway.execute_create_order` dynamic `create_order_direct/create_order`, and the two direct de-risk-only calls in `scripts/resolve_ai_position.py`. Paper client methods are simulation only.

R-59 is now CI-verified: LIVE recovery fails closed when exact venue/market resolution is unavailable; only mock/paper mode can fall back to the venue-neutral simulator. Workflow `45133454526` on source/test head `cf8edbbb` passed 5/5 jobs (Python 790 passed, 10 skipped; PostgreSQL schema/integration 11 passed; Go race/vet, Docker, and migration runner passed).

This closes the source call-site inventory for the current tree, not the operational readiness gates. R-58's canonical PostgreSQL local-market reservation is implemented and created atomically with spot BUY SUBMITTING; the remaining R-58 gate is Redis/outbox-loss recovery and startup backfill completeness, especially when the process-local outbox volume is unavailable. R-57 is fixed at the API boundary; the generic gateway still has no production create caller. Manual operator identity/dual approval, real VPS fault injection, and venue sandbox contracts also remain open.


## Durable local-market exposure reservations

The PostgreSQL executor_market_exposure_reservations table is the canonical cross-process claim for a local spot market (local_exchange, base_asset, quote_asset). Its partial unique index permits at most one ACTIVE or RECONCILIATION_REQUIRED claim per market.

For every exposure-increasing spot BUY, GlobalStopService.order_submit_fence derives the market identity from the durable PREPARED intent and inserts the reservation in the same transaction that commits SUBMITTING, while the shared session advisory fence is held. The reservation therefore survives Redis key loss, ACK persistence failure, and a PostgreSQL session disconnect after the venue request has started.

Startup recovery backfills claims from active PostgreSQL positions, unresolved spot BUY submit attempts, open spot BUY registry rows, and the process's restored active/pending state. An identity conflict, missing claim for an open order, or database read/write failure prevents startup recovery from completing.

A claim remains active after venue ACK and through partial fills, hedge completion, and position management. It is released only after:
- a definitive rejection of the exact spot entry client order ID; or
- the verified exit/force-close lifecycle confirms both spot and futures are flat; or
- a terminal zero-fill spot entry is confirmed with no hedge submission.

NOT_FOUND, timeout, transport failure, UNKNOWN, failed ACK persistence, partial close, and incomplete rollback never release a claim. Manual release requires a separate authenticated operator-resolution workflow and evidence.

This is an admission invariant, not a de-risk fence. Spot SELL, futures reduceOnly=true, cancel, rollback, and force-close remain independent of Global STOP entry admission. A failed post-close reservation release may temporarily block a later entry, but it must never prevent or reverse the already-completed close.


## 2026-11-25 safety addendum — generic futures admission and rejection atomicity

The generic `MutationGateway.execute_create_order` is deliberately restricted to spot BUY. It rejects every futures exposure-increasing create before PREPARED or venue I/O. Futures short creation must use `EntryHedgeMixin._submit_entry_hedge_order`, which owns the durable parent spot-fill generation claim and exact hedge client ID. Futures `reduceOnly=True` and spot SELL continue to use their independent de-risk paths; this change does not place exits behind the entry STOP fence.

For spot BUY, GlobalStopService.order_submit_fence creates the canonical PostgreSQL local-market reservation in the same transaction as PREPARED -> SUBMITTING. The supplemental guard now receives an immutable context derived from the durable intent and the row is revalidated under FOR UPDATE; a legacy no-argument callback fails closed. The PostgreSQL reservation remains the uniqueness authority.

Definitive rejection is now atomic with release of the reservation owned by that exact client order ID. The submit-attempt transition and reservation release share one PostgreSQL transaction. In-fence callers reuse the yielded session connection; callers outside the submit scope acquire one connection for both writes. A failure releasing the claim rolls back the REJECTED transition, leaving the prior unresolved state and reservation intact.

**Verification boundary:** source/test head `6d211b0d` passed workflow [45571240202](https://github.com/nzf210/nafaz_arb/actions/runs/45571240202), 5/5 jobs: Python 811 passed/11 skipped, disposable PostgreSQL integration 12 passed, Go tests/race/vet, Docker builds, and migration-runner checks passed. Documentation head `45910f22` passed workflow [45571374728](https://github.com/nzf210/nafaz_arb/actions/runs/45571374728), 5/5 jobs. Actual VPS PostgreSQL topology, operator identity/dual-approval governance, and per-venue sandbox contracts remain release gates. Status remains **PARTIAL / NOT LIVE-CERTIFIED**.


## Manual de-risk utility retry boundary — R-62

`scripts/resolve_ai_position.py` submits spot market SELL and futures market BUY with `reduceOnly=True`; these are intentionally not fenced by Global STOP. The utility currently uses fixed client IDs and does not perform exact-client-ID lookup before a subsequent invocation. It only fetches an order by exchange order ID after an ACK supplied that ID. A lost ACK followed by a rerun can repeat a create request, and venue client-ID idempotency is not yet verified. Do not move these de-risk operations behind the entry fence; instead require venue contract evidence and an operator-controlled exact-ID resolution/retry procedure before repeated use. After an ambiguous result, inspect the venue before rerunning.

Operator resolution is cryptographically HMAC-signed but not yet bound to a provisioned operator identity or dual-approval system. The payload's operator ID is a claim, and the separate resume method accepts a plain operator string. Neither is approved as a production operator-authentication boundary yet.

## 17.16 Intent-scoped pre-submit admission — R-57 fixed (2026-11-26)

SubmitAdmissionContext is a frozen value derived from the persisted PREPARED row while the shared session advisory lock is held. It binds the callback to client order ID, exchange, market type, symbol, side, order type, quantity, price and pair key. Its SHA-256 fingerprint includes the full durable intent, including amount specification and recovery context.

The guard is invoked outside the database transaction to avoid holding a transaction open across asynchronous Redis/local-state checks. Before SUBMITTING, the service re-reads the row FOR UPDATE, rebuilds the context and rejects any mismatch. A no-argument legacy callback raises TypeError, is converted to GlobalStopError, and leaves PREPARED unresolved for safe abort. The spot entry guard validates the context against the active order before checking local active/pending state.

This is an API-scope hardening, not a replacement for the canonical PostgreSQL market-exposure reservation. The generic MutationGateway still has no production create caller in the inspected tree and is not the only mutation boundary. R-58 Redis/outbox-loss recovery, operator-authenticated manual resolution, repeated VPS PostgreSQL fault injection, and venue sandbox contracts remain open.

**Status remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.

### Verification — R-57 scoped admission source/test head

Source/test commit `a5d7c05f8a217c565a91dc007874dcb1e83c4f79` passed GitHub Actions workflow [45777304013](https://github.com/nzf210/nafaz_arb/actions/runs/45777304013), **5/5 jobs SUCCESS**. Python executor suite: **812 passed, 11 skipped, 11 warnings**. Disposable PostgreSQL schema/integration job: **12 passed**, including the real PostgreSQL multi-process submit-disconnect scenario. Go tests, Go race tests, Go vet, scanner/executor Docker builds, and isolated VPS migration-runner validation all passed. The pytest warnings are unregistered `integration` marks; no test failed. This is CI evidence, not repeated testing against the actual VPS PostgreSQL topology or real CEX sandbox certification.


## Audit implementation note — R-63 pre-submit hedge failure handling (2026-11-27)

The futures hedge lifecycle keeps the durable parent-spot-fill claim until the hedge is confirmed or an unsubmitted claim is safely abandoned. A failure before the futures venue boundary is a de-risk case: release only the exact current claim using the client ID persisted on the order context, then continue the guarded spot rollback. Do not derive the claim ID from a return tuple that may never have been assigned.

Claim abandonment is best-effort and must not suppress a risk-reducing rollback. If PostgreSQL is unavailable, the claim remains CLAIMED and therefore conservative/blocking; it is not safe to invent a new hedge ID or retry a possibly submitted order. A new cumulative-fill attempt clears stale in-memory claim metadata before acquiring its own durable claim.

Regression coverage added for the correct persisted client ID, stale-generation isolation, and a PostgreSQL cleanup failure while asserting that the spot rollback still executes. This is a pre-submit error-path fix only; no venue create-order behavior or de-risk fencing policy is changed.


**R-63 verification:** source/test commit `70507e392129ffb6cad1f1afc7637c99d7a793b3` passed workflow [45957394891](https://github.com/nzf210/nafaz_arb/actions/runs/45957394891), 5/5 jobs. Python: 815 passed, 11 skipped, 11 warnings. Disposable PostgreSQL integration: 12 passed. Go tests/race/vet, Docker builds, and isolated migration-runner validation passed. This does not close actual VPS-topology fault injection or venue sandbox contract gates.


## 2026-11-28 safety addendum — R-64 hedge-claim outage vs contention

HedgeIntentClaimService.claim_generation now has a strict result contract:
- a returned claim authorizes exactly one parent-Spot cumulative-fill generation;
- None means PostgreSQL positively observed another unresolved claim for that parent order;
- HedgeClaimUnavailableError means the database/pool/claim transaction could not prove ownership.

This distinction is required because the two outcomes have different de-risk behavior. A peer-owned claim must not trigger rollback while that peer may have submitted the futures hedge. A database outage must not be reported as ordinary minimum-notional deferral. It raises HedgeClaimUnavailableError with the deterministic claim key; the pair is marked RECONCILIATION_REQUIRED, its entry scope is halted, and the existing spot market reservation remains active. No futures venue call is made without a successful durable claim. If the database response is lost after a claim transaction may have committed, the claim can remain CLAIMED and block later generations. Automatic spot rollback is withheld until exact claim-row and venue client-ID reconciliation proves no peer hedge can exist, because rolling back while a peer may be submitting could create a naked futures short. Independent/manual de-risk remains available.

Regression coverage verifies DB acquisition failure halts the pair with its claim key, sets RECONCILIATION_REQUIRED, and makes zero futures venue calls or automatic rollback; peer contention causes neither duplicate futures submit nor a competing rollback. A missing/disabled LIVE claim authority also fails closed before PREPARED or venue I/O.

## 2026-11-28 safety addendum — R-65 de-risk serialization fallback

derisk_fence is used by:
- RollbackMixin._liquidate_unhedged_spot for spot market SELL;
- ExitExecutionMixin for futures short close with reduceOnly=True;
- ForceCloseLegMixin for futures reduceOnly close and spot market SELL.

These are risk-reducing operations and must not be denied merely because the optional PostgreSQL advisory serialization authority cannot be established. Fence-entry GlobalStopError and asyncpg database/schema/grant errors now produce a critical audit log and yield without a shared lock. Entry creation remains fail-closed in order_submit_fence and startup/readiness gates.

The fallback is narrowly scoped to the fence context manager's enter/exit. Exceptions inside the yielded venue call are preserved, so a timeout/lost ACK remains ambiguous and must be reconciled by exact client ID. Invalid de-risk client IDs remain rejected before the fallback. No order side, quantity, reduceOnly flag, or venue routing was changed.

**Verification boundary:** regression tests were added in tests/test_hedge_claims.py, tests/test_hedge_pre_submit_recovery.py, and tests/test_derisk_fence.py. Current source/test head 35b06ee7c073c669341745e3e520bf938872dbfe is not yet CI-verified; the latest previously verified head remains a4a6af72 / workflow 45957800613 (5/5 jobs). Do not treat the earlier CI result as evidence for these changes.

## 14. Recovery untuk durable hedge-generation claim (R-66)

Hedge-generation claim dan submit-attempt ledger adalah dua state machine yang berbeda. `executor_hedge_intent_claims` dapat memiliki baris `CLAIMED` sebelum `executor_submit_attempts` memiliki baris `PREPARED`. Karena itu, rekonsiliasi startup yang hanya membaca `executor_submit_attempts` belum cukup untuk membuktikan seluruh futures hedge attempt telah terklasifikasi.

### Batas yang sudah benar

- Claim PostgreSQL harus diperoleh sebelum futures create-order.
- Kegagalan/hasil commit claim yang ambigu menghasilkan `HedgeClaimUnavailableError`; caller tidak boleh mengirim futures order.
- Pada jalur R-64, pair ditandai `RECONCILIATION_REQUIRED`, market reservation dipertahankan, dan automatic Spot rollback tidak dijalankan karena peer mungkin telah memiliki claim atau melewati venue boundary.
- Claim `CLAIMED`/`SUBMITTED` tidak boleh dilepas hanya karena satu exact-client-ID lookup mengembalikan NOT_FOUND.
- Terminal zero-fill yang telah diverifikasi mengganti client order ID claim sebelum retry; karena itu ID yang benar harus dibaca dari row claim, bukan selalu dihitung ulang dari claim key.

### Status implementasi startup pada branch `9f7f0c9`

R-66 startup enumeration sudah diimplementasikan setelah catatan audit awal 2026-11-28:

- `HedgeIntentClaimService.list_unresolved_claims(limit=1000)` membaca semua row `CLAIMED`/`SUBMITTED` dengan exact stored hedge client ID dan parent/futures identity.
- `Engine.initialize()` menjalankan `_reconcile_durable_submit_attempts()` lalu `_reconcile_durable_hedge_claims()` sebelum `EngineRuntimeMixin.start()` membuat listener dan signal-processing tasks. Kegagalan salah satu rekonsiliasi mempertahankan global entry halt.
- `_reconcile_durable_hedge_claims()` memilih `for_venue(futures_exchange, "futures")`, melakukan exact-client-ID lookup, memeriksa submit-intent/parent context, mengadopsi order ke durable registry sebelum ACK, dan hanya mengonfirmasi full fill. NOT_FOUND, missing attempt, missing venue, timeout/error, malformed result, partial terminal fill, dan evidence mismatch tetap unresolved.
- Terminal zero-fill hanya dapat merotasi claim client ID setelah venue menyatakan order terminal dengan fill nol. ID baru dibaca dari row claim pada retry berikutnya.

### Residual R-66

1. Peer contention masih mengembalikan `None` setelah query yang hanya memilih `claim_key,status`; waiting worker belum menerima stored peer client ID.
2. Claim enumeration startup dijalankan hanya jika normal `_run_startup_recovery()` sudah complete. Jika recovery normal gagal, startup tetap entry-halted, tetapi claim-specific exact lookup tertunda.
3. Regression suite `tests/test_hedge_claim_recovery.py` saat ini mencakup enam skenario: found/open adoption, NOT_FOUND, full fill, partial terminal fill, REJECTED/ABORTED retention, dan parent-context mismatch. Belum mencakup claim tanpa submit attempt, missing exact venue, timeout, malformed/wrong-ID result, missing registry record, serta commit-response-loss/restart.
4. Durable submit intent belum memiliki dedicated `reduce_only` field. Adapter futures mengirim `reduceOnly=False` untuk short entry dan `True` untuk close, tetapi flag itu belum independently persisted/validated by the submit ledger. Tambahkan schema/API field dan adapter regression sebelum menyatakan intent lengkap.
5. Disposable CI PostgreSQL tidak menggantikan repeated fault injection pada topologi PostgreSQL VPS sebenarnya.

**R-66 status:** startup claim enumeration/exact-ID reconciliation implemented; residual tests, intent completeness, operator-authenticated resolution, and actual-VPS fault injection remain open. **PARTIAL / NOT LIVE-CERTIFIED.**

## 15. Ketersediaan de-risk ketika PostgreSQL tidak tersedia (R-65)

Entry dan exposure-increasing submit tetap fail-closed melalui `order_submit_fence`. Sebaliknya, `derisk_fence` adalah pagar serialisasi opsional yang terpisah: STOP tidak boleh menghalangi Spot SELL, Futures close `reduceOnly=True`, rollback, atau force-close. Jika otoritas lock PostgreSQL tidak dapat dimasuki, helper mencatat CRITICAL dan mengizinkan operasi pengurangan risiko berjalan tanpa shared serialization.

Tradeoff ini disengaja agar posisi yang sudah terbuka tidak tertinggal hanya karena database tidak tersedia. Namun tanpa lock, dua proses dapat menjalankan de-risk bersamaan. Karena itu:
- gunakan stable client order ID;
- jangan retry timeout/lost ACK sebagai definitive rejection;
- lakukan exact-ID lookup dan verifikasi balance/position sebelum retry;
- Futures close wajib tetap `reduceOnly=True`;
- Spot SELL harus dibatasi pada saldo bebas/kuantitas yang benar-benar dapat dijual;
- kegagalan database saat lock release tidak boleh mengganti exception venue asli.

R-65 belum menjadi bukti idempotensi seluruh venue. Sandbox contract dan manual exact-ID retry tetap menjadi release gate.

**Status desain/implementasi:** PARTIAL / NOT LIVE-CERTIFIED.


## 2026-11-30 architecture update — explicit reduceOnly intent

The Global STOP submit ledger now stores a dedicated nullable `reduce_only` field. It is part of the immutable intent fingerprint and is re-read under the shared PostgreSQL session advisory fence before PREPARED -> SUBMITTING.

Policy:
- Spot/local entry intents: `reduce_only = NULL`.
- Futures/perpetual exposure-increasing hedge entry: `reduce_only = FALSE` (explicit boolean required).
- Futures `reduce_only = TRUE` close orders are not accepted by the entry ledger and continue through the separate de-risk lane.
- Unknown market types and missing/incorrect futures flags fail closed before venue create-order.

The additive migration leaves historical rows NULL. Historical unresolved futures attempts with NULL are not inferred to be entries or closes; startup exact-ID recovery retains the global entry gate until the attempt is reconciled with authenticated evidence. No automatic backfill or production migration was performed.

The admission context/fingerprint, client-ID reuse comparison, unresolved submit reads, and exact hedge-claim recovery all include the flag. The spot SELL, futures reduceOnly close, cancel, rollback and force-close paths remain independent of the entry STOP fence.


## 2026-11-30 verification evidence — R-67

**CI evidence (2026-11-30):** source/test head `50b5545f8f07ee0fe230e80b8094d79b05f2df08`, GitHub Actions run [46378078440](https://github.com/nzf210/nafaz_arb/actions/runs/46378078440) completed **5/5 jobs successfully**. Python: **835 passed, 12 skipped, 12 warnings**. Disposable PostgreSQL schema/integration: **13 passed, 12 warnings**, including the multi-process disconnect test and the new reduce_only persistence test. Go tests, Go race tests and go vet passed. Scanner/executor Docker builds passed. The migration-runner job applied/replayed all 17 migrations only against its isolated CI Docker PostgreSQL and verified backup/restore; no production database was touched.

This CI used an isolated GitHub Actions PostgreSQL container. It did not run the migration against production. Existing legacy futures submit attempts with NULL `reduce_only` remain unresolved rather than being guessed or backfilled.


## 2026-11-30 architecture update — entry intent shape enforcement

The durable entry ledger now admits only the order shapes supported by the current executor:
- Spot/local: BUY LIMIT or BUY MARKET, `reduce_only = NULL`.
- Futures/perpetual: SELL MARKET, explicit boolean `reduce_only = FALSE`.
- Spot SELL, futures BUY/close, futures SELL LIMIT, futures `reduceOnly=True`, and unsupported market types are rejected before PREPARED. Risk-reducing operations continue through their independent de-risk lane.

The same validation runs again after the intent is re-read under row lock inside the shared PostgreSQL session fence. Startup generic futures reconciliation requires SELL MARKET + reduce_only FALSE and leaves legacy/invalid rows unresolved. The futures hedge caller persists FALSE before the venue request. MEXC/OKX fake-venue regressions assert entry sends FALSE and short close sends TRUE.

Static inventory covered 102 Python executor files, the one Python manual-unwind script, and 43 production Go files. No Go production create-order path was found. Runtime instrumentation and venue sandbox contract testing remain open.

**R-68 CI evidence (2026-11-30):** source/test head `98e15de947bc7ea0e265b269f271a300ec8425cc`, GitHub Actions run [46378939346](https://github.com/nzf210/nafaz_arb/actions/runs/46378939346) completed **5/5 jobs successfully**. Python: **837 passed, 12 skipped, 12 warnings**. Disposable PostgreSQL schema/integration: **13 passed, 12 warnings**. Go tests, Go race tests and go vet passed. Scanner/executor Docker builds passed. The migration-runner test applied/replayed migrations only in its isolated CI Docker PostgreSQL; no production database was touched.



## 2026-12-01 — HTTP 503 is an ambiguous submit outcome (R-69)

An HTTP 503 response is not interchangeable with an explicit HTTP 429 rejection. Some proxy/WAF/server bodies use the text "Too Many Requests" for 503 responses, but that body text does not prove that a venue did not accept an order POST.

The shared is_explicit_rate_limit_rejection helper now rejects 503 status/code markers before checking exception type or text. A standalone "too many requests" phrase is no longer sufficient; explicit HTTP 429 and known venue 429 codes remain retryable. Spot/futures entry and the generic mutation gateway also veto 503 before transitioning SUBMITTING to REJECTED.

Expected behavior after the venue boundary:
- HTTP 429 with an explicit rejection response may be marked REJECTED and retried under the existing stable-ID policy.
- HTTP 503, timeout, reset, or ambiguous proxy response remains SUBMITTING/UNKNOWN until exact-client-ID reconciliation proves the order.
- NOT_FOUND or delayed visibility does not authorize a fresh client ID.
- ACK persistence failure retains the durable unresolved row.
- Rollback/force-close do not blind-retry HTTP 503. They remain de-risk operations outside the entry STOP fence; only the unsafe retry classification changed.

Regression tests cover a generic HTTP 503 body containing "Too Many Requests", Indodax IndodaxRateLimitError(http_503), explicit 429 behavior, the generic mutation gateway fake venue, and the shared retry predicate.

**CI:** source/test head 524d8f2e1c384ec7b7538fa706ede6a99cb1aff3 passed [workflow 46604114875](https://github.com/nzf210/nafaz_arb/actions/runs/46604114875), 5/5 jobs. Full Python suite 840 passed / 12 skipped / 12 warnings; disposable PostgreSQL integration 13 passed / 12 warnings; Go tests/race/vet, Docker builds, and isolated migration-runner validation passed.

Static mutation inventory at this head: 102 executor Python files + one manual-unwind script; 43 production Go files (69 Go files including 26 tests). No Go production create-order path or direct create-order call in the modular executor/venues/* adapters was found. The generic gateway has no production create caller in the current branch; Telegram command processing invokes cancel only.

The HMAC submit-resolution CLI still uses a shared secret and a payload-supplied operator ID; resume still accepts an operator string. Operator identity binding, dual approval, actual-VPS PostgreSQL fault injection, runtime instrumentation, manual de-risk exact-ID recovery, and per-venue sandbox idempotency/eventual-consistency proof remain release gates.

**Overall remains PARTIAL / NOT LIVE-CERTIFIED.**

## 2026-12-01 follow-up — HTTP 503 path trace

The post-submit path was re-traced for spot entry, futures hedge, and the generic mutation gateway. The definitive-rejection classifier vetoes HTTP 503 before consulting the exception type/message allowlists. Once a venue create call has started, a 503 remains SUBMITTING/UNKNOWN until exact-client-ID reconciliation can prove the order; NOT_FOUND does not authorize a new client ID. Futures hedge keeps its durable generation claim unresolved, and the generic gateway retains its slot.

The spot `_is_entry_rate_limited()` helper contains broad 503/"Too Many Requests" markers for cooldown/reporting. It does not retire a SUBMITTING attempt or trigger a create retry: the post-submit branch returns through ambiguity handling before the pre-submit failure reporter. Indodax's adapter tags HTTP 503 as `http_503`, which is explicitly recognized as ambiguous.

A CCXT-style fake `RateLimitExceeded(status=503)` regression was added in test commit `929efbbb93b66a95d28bc4346e6c5d78fd133872`; an explicit status 429 remains definitive. This follow-up adds test coverage only, not a source behavior change. The parent source/test head `524d8f2e1c384ec7b7538fa706ede6a99cb1aff3` passed workflow [46604114875](https://github.com/nzf210/nafaz_arb/actions/runs/46604114875), 5/5 jobs. The new test commit has not yet been CI-verified in this audit run.

No new create-order bypass was proven. Operator identity binding/dual approval, manual de-risk exact-ID retry, deployed-process instrumentation, per-venue sandbox contracts, Redis/outbox-loss recovery, and actual-VPS PostgreSQL multi-process fault injection remain release gates. **PARTIAL / NOT LIVE-CERTIFIED.**

## 2026-12-01 recovery correction — R-70 ambiguous futures NOT_FOUND

An ambiguous futures hedge submit must not be considered absent from one exact-client-ID lookup returning `None`, even when the current position snapshot is flat. An accepted but not-yet-visible open short order can remain pending and fill after an automatic Spot SELL rollback, creating a naked short.

`RollbackMixin._verify_ambiguous_hedge_absent()` now returns unresolved immediately on exact-ID NOT_FOUND. It does not use a flat position snapshot to override missing order evidence. Automatic Spot rollback is permitted only after the exact futures order is found with terminal zero fill and the futures position is independently confirmed flat. Open, partial, malformed, wrong-ID, missing, or non-terminal order evidence retains the hedge claim/submit attempt and market reservation for reconciliation.

This is deliberately narrower than the de-risk lane: Spot SELL, Futures BUY with `reduceOnly=True`, cancel, manual unwind, and force-close remain outside Global STOP. Only the automatic rollback following an ambiguous futures create is withheld until the potentially-live short order is proven terminal/absent. This avoids making a pending hedge fill into an unpaired short.

Regression coverage was added for (1) NOT_FOUND + flat position remaining unresolved, (2) exact terminal zero-fill + flat position permitting guarded rollback, and (3) an open order blocking rollback despite a flat position. Source commit `c2b348f055847d2c6f14f7bcec2354c13330f5c3`; tests commit `62f06a3a7f37826aa45ad064265e84966dfb5a63`. Local clone/test was blocked by DNS; CI for these commits is not yet verified. The parent source head's workflow [46604114875](https://github.com/nzf210/nafaz_arb/actions/runs/46604114875) passed 5/5, but predates R-70 and is not evidence for it.

**R-70: source fix and regression tests committed; CI unverified. PARTIAL / NOT LIVE-CERTIFIED.**

**Final source-tree correction:** the first R-70 source edit was followed by commit `287916e25865341eeb710abbba15346b384b2071`, which corrects indentation in the terminal-order verification block. The branch's current source file has the NOT_FOUND fail-closed guard and correctly indented terminal zero-fill checks. The final R-70 source head for verification is therefore at or after `287916e`, not the intermediate `c2b348f` commit.


## 2026-12-02 follow-up — R-70 integration test correction and CI evidence

- [x] Re-read branch HEAD `71aabcc0f8d1ca34f5bb47f8f655e41eeb5c1792` and confirmed `EntryHedgeMixin._execute_entry_hedge()` calls `_verify_ambiguous_hedge_absent()` after a futures venue boundary has been crossed.
- [x] Confirmed exact futures client-ID NOT_FOUND returns `verified_absent=False`; the caller records the submit as ambiguous and returns without invoking Spot rollback. A flat position snapshot is not used as proof that a pending order cannot still fill.
- [x] Confirmed an exact terminal zero-fill order plus independently verified flat futures position is the only ambiguous-submit path that can authorize the guarded Spot rollback; open, partial, malformed, wrong-client-ID, lookup-error, and NOT_FOUND results remain blocked.
- [x] Inspected push workflow `46608140580` for head `71aabcc0`: Python job failed because the pre-existing integration test `tests/test_order_recovery.py::test_ambiguous_hedge_missing_order_and_flat_position_allows_rollback` still expected a single NOT_FOUND + flat position to permit rollback. Actual source behavior correctly blocked it. The other four jobs succeeded: disposable PostgreSQL integration (including multi-process submit disconnect), Go tests/race/vet, Docker builds, and isolated migration-runner validation.
- [x] Updated that stale integration test to assert no rollback, entry blocked, `RECONCILIATION_REQUIRED`, and a retained pending-recovery record. Commit: `1a419a5289c70953c8c3b1b57fafbaf9a27560f8`.
- [ ] Run targeted recovery tests and full Python suite on commit `1a419a52`; the new push workflow result is not yet verified in this update.
- [ ] Re-run/verify all CI jobs on the corrected head. The previous run `46608140580` is a confirmed failure and must not be reported as passing.
- [ ] Keep the terminal zero-fill resolution status semantics under review: the current helper retires the durable submit attempt through the existing REJECTED transition after exact terminal zero-fill + flat-position proof. The evidence is safe for release, but the label is not a literal venue rejection; consider a dedicated terminal-zero-fill state only with a coordinated schema/reader migration and tests.
- [ ] Complete operator-authenticated manual resolution, dual approval/HMAC custody and rotation; exact-client-ID manual de-risk retry; deployed runtime call-site instrumentation; per-venue sandbox idempotency/eventual-consistency proof; Redis/outbox-loss recovery; legacy `reduce_only=NULL` resolution; minimum-notional overhedge/delta-drift policy; and actual-VPS PostgreSQL multi-process disconnect/fault-injection.

**R-70 source behavior:** implemented and directly re-traced; **integration suite:** stale expectation corrected in commit `1a419a52`; **CI on corrected head:** pending/unverified. Disposable PostgreSQL CI is not actual-VPS topology sign-off. **Overall: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.


## 2026-12-02 follow-up — R-71 explicit terminal zero-fill evidence

- [x] Re-trace the ambiguous futures hedge path: `EntryHedgeMixin._execute_entry_hedge()` invokes `RollbackMixin._verify_ambiguous_hedge_absent()` after the venue submit boundary; NOT_FOUND, lookup errors, malformed payloads, wrong client IDs, open orders, and partial fills remain unresolved and do not authorize Spot rollback.
- [x] Identify a false-absence edge in the terminal-order verifier: `order.get("filled") or 0.0` treated a missing/null fill field as zero, and `closed`/`filled` statuses were accepted as if they were no-execution terminal states.
- [x] Fix the verifier to require an explicit, non-null, parseable finite fill quantity and accept only explicit no-execution terminal states `canceled`, `cancelled`, `rejected`, or `expired`. `closed`/`filled` are no longer used to prove zero fill. The existing independent flat-position verification remains mandatory.
- [x] Add fake-venue parameterized regression coverage for missing, null, nonnumeric fill values and `closed`/`filled` status with zero quantity. Keep the explicit canceled + filled=0 case as the positive guarded-rollback case.
- [x] Correct the stale R-70 integration expectation in `tests/test_order_recovery.py`: one exact-client-ID NOT_FOUND plus flat position must block rollback and retain RECONCILIATION_REQUIRED/pending recovery. Commit `1a419a5289c70953c8c3b1b57fafbaf9a27560f8`; CI [46832614986](https://github.com/nzf210/nafaz_arb/actions/runs/46832614986) passed 5/5 jobs, Python **844 passed, 12 skipped, 12 warnings**.
- [x] Final R-71 source/test head `36a3f4ef3cb4342004b2a9ee43f6d38ec824fd8a`: workflow [46833160351](https://github.com/nzf210/nafaz_arb/actions/runs/46833160351) passed **5/5 jobs**. Python **849 passed, 12 skipped, 12 warnings**; disposable PostgreSQL integration **13 passed, 12 warnings**, including the multi-process submit-disconnect scenario; Go tests, race tests and vet passed; scanner/executor Docker builds passed; isolated migration-runner validation passed. The interim head `178a7f90` had one test assertion-message mismatch (848 passed, 1 failed); the assertion was corrected in `36a3f4ef`, and the final head is green.
- [ ] Review terminal zero-fill status semantics: after exact terminal zero-fill + flat-position proof, the existing code retires the submit attempt through REJECTED. The release evidence is explicit, but REJECTED is not a literal venue rejection for canceled/expired orders. A dedicated terminal-zero-fill state would require coordinated schema, transition, unresolved-reader and migration tests; do not add a partial state change.
- [ ] Complete operator identity binding: current HMAC authenticates the payload with a shared out-of-band secret, but `operator_id` is merely a signed claim and `acknowledge_resume(operator, expected_epoch)` accepts a string. No independent identity-provider/role/dual-approval binding is present.
- [ ] Complete manual de-risk exact-client-ID adoption before retry in `scripts/resolve_ai_position.py`; its fixed IDs are stable, but the utility still POSTs before exact-ID lookup on a rerun. Keep this de-risk utility outside entry STOP and do not alter its close order without a separate exposure-impact review.
- [ ] Complete deployed runtime call-site instrumentation and per-venue sandbox idempotency/eventual-consistency proof.
- [ ] Prove Redis/local SQLite outbox-loss backfill and resolve legacy futures attempts with `reduce_only=NULL` only from exact venue evidence and authenticated operator resolution.
- [ ] Repeat PostgreSQL multi-process disconnect/fault injection on the actual VPS topology. The CI PostgreSQL test uses an isolated disposable database and is not actual-VPS sign-off.
- [ ] Close minimum-notional overhedge/delta-drift policy and durable post-close state persistence.

**R-70/R-71 status:** NOT_FOUND and malformed/ambiguous order evidence cannot authorize automatic Spot rollback; final source/test CI is green on `36a3f4ef`. Operator-authenticated resolution, manual de-risk exact-ID retry, runtime inventory instrumentation, per-venue certification and actual-VPS fault injection remain OPEN. **Overall: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.


## 2026-12-03 scheduled follow-up — targeted critical-path verification

Branch HEAD verified: `9a228d8fe6620daa38bb903bddc227c262f34ba3`. The R-70/R-71 futures ambiguity safeguards and Global STOP submit-fence contract were re-read in the current branch source. Entry submission still requires durable PREPARED/SUBMITTING state and the shared PostgreSQL session advisory fence; PostgreSQL unavailability blocks create-order. Risk-reducing operations remain on their separate de-risk path and are not blocked by entry STOP. The separate de-risk fence may proceed unfenced when PostgreSQL is unavailable; this is an intentional emergency policy with residual duplicate-close risk, not an entry admission path.

Known manual utility gap remains: `scripts/resolve_ai_position.py` uses stable client IDs but does not perform exact-client-ID adoption before a repeated POST. It was not changed because it performs Spot SELL and Futures reduceOnly BUY, and retry/order sequencing needs explicit de-risk impact tests. The current workflow for HEAD `9a228d8f` passed 5/5 jobs (run [46833586704](https://github.com/nzf210/nafaz_arb/actions/runs/46833586704)); this is verification of the existing head only. No exhaustive fresh source-wide call-site scan was completed in this execution, so runtime/call-site inventory remains OPEN. **PARTIAL / NOT LIVE-CERTIFIED.**


## 2026-12-04 verification update

The current branch push workflow [47061201080](https://github.com/nzf210/nafaz_arb/actions/runs/47061201080), associated with documentation head `55ba8f7266d7e949d4c384c594b8c63f52eac9a0`, completed successfully with all five jobs: Python, Go, PostgreSQL schema/integration, Docker images, and VPS migration-runner validation. The database tests and migration-runner checks used isolated disposable CI PostgreSQL containers; they are not production-VPS fault-injection sign-off and no production migration was run. Source/test behavior remains at the previously verified R-70/R-71 implementation; no source or test change was made in this execution. Full call-site inventory, independently authenticated operator resolution, manual de-risk exact-ID adoption, per-venue certification, outbox-loss recovery, legacy intent adjudication, and actual-VPS PostgreSQL fault injection remain OPEN. **PARTIAL / NOT LIVE-CERTIFIED.**


## 2026-12-05 order-boundary re-trace and CI correction

The actual branch HEAD before this documentation update was `2d8bd0958de4570f1cd9fbe2fe47c87b08c4c916`; the earlier `55ba8f72` reference in this document was stale. The push workflow for the actual HEAD is [47287747186](https://github.com/nzf210/nafaz_arb/actions/runs/47287747186), 5/5 jobs successful. Python: 849 passed, 12 skipped, 12 warnings. PostgreSQL integration/migration checks ran against disposable CI containers, not the production VPS.

### Order-boundary classification (targeted trace)

| Boundary | Lifecycle | Required control |
|---|---|---|
| `place_local_limit_buy` -> local `create_limit_buy_order` | Spot entry | Durable PREPARED/SUBMITTING + shared session advisory fence |
| `open_global_short_market` -> futures `create_market_sell_order` | Hedge entry, `reduceOnly=False` | Durable hedge generation/intent + same Global STOP submit fence |
| Generic MutationGateway -> `create_order_direct/create_order` | Spot exposure increase | Durable ledger + shared fence; generic futures create disabled |
| `place_local_limit_sell` / `place_local_market_sell` | Spot exit/de-risk | Separate de-risk policy; do not block on entry STOP |
| `close_global_short_market` -> futures `create_market_buy_order`, `reduceOnly=True` | Futures close/de-risk | Separate de-risk policy; preserve reduceOnly invariant |
| Indodax adapter `_create_order` raw POST | Adapter boundary | Inherit caller lifecycle; method alone cannot decide entry vs de-risk |

The spot and futures entry methods retain no-GlobalStop compatibility branches. The normal LIVE startup path rejects a missing GlobalStop service, so these branches are intended for mock/compatibility use. They remain a residual hardening concern for any caller that bypasses normal engine initialization; do not enable them for alternate LIVE bootstrap paths. This run did not change source or tests.

The inspected Global STOP API still exposes `prepare_submit_attempt`, `order_submit_fence`, `request_stop_in_transaction`, `mark_submit_acknowledged`, `mark_submit_rejected`, and `mark_submit_unknown`. SUBMITTING is committed before the venue call and unresolved attempts remain durable on disconnect/ACK persistence failure. R-70/R-71 continue to reject a single NOT_FOUND or incomplete zero-fill evidence as proof that a futures hedge never existed.

This is a targeted critical-path trace, not a complete 170-file source/runtime inventory. Operator-authenticated manual resolution, manual de-risk exact-ID adoption, venue-specific eventual-consistency certification, outbox-loss recovery, legacy intent adjudication, and real VPS PostgreSQL multi-process fault injection remain OPEN. **PARTIAL / NOT LIVE-CERTIFIED.**


## Audit execution note — 2026-12-06

The current branch ref was verified as `088f6cc1c76b312d2672aff03e1bfd64be99db47` at the start of this audit. Treat conflicting HEAD SHAs in prior audit notes as historical/unverified.

Current source observations:

- Spot BUY LIVE path: durable PREPARED intent, shared PostgreSQL session advisory fence, pre-submit admission guard, venue call under the fence, then durable ACK/UNKNOWN handling. Lost ACK lookup is exact client-ID based; failure to verify leaves the submit unresolved. ACK persistence failure does not trigger a second venue POST.
- Futures hedge LIVE path: requires enabled GlobalStop plus hedge-generation claim authority; durable intent is SELL MARKET perpetual with explicit `reduce_only=False`; the create call is made under the shared submit fence. Its no-GlobalStop branch is guarded by mock mode in the current function.
- Engine initialization refuses LIVE startup without GlobalStop and starts the PostgreSQL authority before startup recovery/readiness.
- PREPARED ID reuse compares amount_spec and recovery_context in addition to core intent fields.
- Exit/rollback/force-close remain distinct risk-reduction flows. The optional de-risk fence may proceed without PostgreSQL serialization after a database-fence acquisition failure, with CRITICAL logging; do not convert this to entry STOP behavior without a separate emergency-risk design and concurrency tests.

One classification inconsistency remains: spot entry cooldown/reporting recognizes an `http_503` text marker as rate-limit, while the definitive-rejection predicate treats ambiguous HTTP 503 as non-definitive and the submit path retains unresolved state. This currently appears to affect classification/cooldown reporting, not trigger an automatic duplicate POST. Add focused 429/503 tests before correcting the label.

This note is not an exhaustive proof of all dynamic adapter dispatch or raw HTTP create-order routes. Runtime wiring across every optional venue and all transitive callers remains an acceptance gate. Status: PARTIAL / NOT LIVE-CERTIFIED.

## 2026-12-07 audit delta — HTTP 429 vs ambiguous HTTP 503

The spot-entry cooldown classifier now delegates exclusively to `is_explicit_rate_limit_rejection()`. It no longer infers a definitive rate-limit response from generic `http_503`, `rate limit`, or `too many requests` text. A proxy/WAF can return those words in a 503 after the venue may have accepted the order POST; that result must remain ambiguous. This is a classification/cooldown correction only and does not authorize retry or alter the durable PREPARED/SUBMITTING/UNKNOWN lifecycle.

A regression was added for explicit 429 versus 503 with rate-limit wording. It has not yet been executed locally; CI on the resulting branch HEAD is pending verification. Existing entry, hedge, GlobalStop, and de-risk contracts are unchanged. Exhaustive dynamic call-site audit and operational acceptance gates remain open.


## 2026-12-08 scheduled audit — startup hedge fill evidence

- [x] Re-read the branch implementations of `executor/engine_entry_submission.py`, `executor/entry_hedge.py`, `executor/global_stop.py`, `executor/engine_recovery.py`, `executor/hedge_claims.py`, `executor/exchange_common.py`, `executor/derisk_fence.py`, and `scripts/resolve_ai_position.py`, plus the current CI workflow.
- [x] Confirmed R-66 startup hedge-claim reconciliation is now implemented: unresolved CLAIMED/SUBMITTED rows are enumerated, the stored exact futures client order ID and venue are used, durable submit intent is cross-checked (including SELL/MARKET and `reduce_only=False`), and NOT_FOUND/missing venue/malformed/mismatched evidence keeps startup entry-gated. This supersedes earlier R-66-open notes in this file.
- [x] Confirmed R-67 `reduce_only` is persisted in PREPARED intent and immutable-context checks. Existing legacy NULL rows remain deliberately unbackfilled and require evidence-based adjudication.
- [x] Found a concrete R-71-class evidence bug in `EngineRecoveryMixin._reconcile_durable_hedge_claims`: `float(order.get("filled") or 0.0)` treated an omitted or NULL venue fill field as zero. For terminal canceled/rejected/expired responses this could call `mark_zero_fill_terminal`, retire the durable hedge claim, and let startup reconciliation complete without explicit zero-fill evidence.
- [x] Minimal fix: require the exact venue response to contain a non-NULL `filled` field before numeric validation or any terminal claim transition. Missing/NULL fill now raises into the existing unresolved-claim path, preserving SUBMITTED/claim state and blocking startup entry. No Spot rollback, close, cancel, or other de-risk behavior was changed.
- [x] Added parametrized fake-venue regression coverage for both missing and NULL `filled` on a canceled order; asserts no zero-fill retirement, claim remains SUBMITTED, and global entry halt is retained.
- [ ] No local test runner was available in this GitHub connector execution. The push CI for the source/test head must complete before this fix is called CI-verified.
- [x] Reconfirmed the entry/de-risk split: Spot BUY and Futures SELL with explicit `reduce_only=False` require PREPARED/SUBMITTING plus the shared PostgreSQL session advisory fence. Spot SELL, Futures `reduceOnly=True` BUY, cancel, rollback and force-close remain on the separate de-risk path and were not modified.
- [ ] Confirmed remaining R-62 gap: `scripts/resolve_ai_position.py` still submits fixed-client-ID Spot SELL and Futures reduceOnly BUY before exact-ID lookup on rerun. This is a de-risk-only duplicate-submit risk, not an entry STOP bypass. It remains unchanged pending dedicated partial-close/ambiguous-ACK tests.
- [ ] The current tree has explicit exact-ID lookup support in `executor/exchange_common.py` and startup hedge-claim recovery, but a fresh complete transitive scan of every Python/Go create-order wrapper and raw HTTP dispatch was not completed in this execution. Do not claim the full inventory is closed.
- [ ] Operator-authenticated identity/authorization, dual approval and HMAC key custody/rotation remain open. HMAC payload operator_id alone is not independent identity proof.
- [ ] Disposable CI PostgreSQL disconnect coverage is not proof of fault injection on the actual VPS topology. Real VPS multi-process disconnect while venue request is active remains open.

Source commit: `c594c7e1`. Regression-test commit: `dc0768f2`. No migration, merge, deployment, cutover, production DB operation, or live order. Overall status remains PARTIAL / NOT LIVE-CERTIFIED.


## Audit execution — 2026-12-09: recovered submit fill evidence

- Confirmed the hedge-claim startup reconciler already requires an explicit, non-null `filled` value before zero-fill/terminal adjudication; missing metadata remains unresolved and the hedge claim stays entry-gating.
- Found a separate gap in `EngineRecoveryMixin._persist_reconciled_submit_order`: an exact client-ID match with no `filled` field was previously coerced to 0.0 and registered as an OPEN order. This could incorrectly persist incomplete venue evidence and let the generic submit-attempt path acknowledge the match before normal order recovery.
- Fixed this adoption boundary to require explicit, finite, nonnegative fill metadata before registry mutation. Missing/null/invalid fill metadata raises and the caller retains the submit attempt as UNKNOWN; this does not alter exit/de-risk paths.
- Added a fake-registry regression proving a canceled exact-ID result without `filled` is not registered. Test execution and CI for the final branch HEAD are pending verification; do not treat the test as passing until a run reports success.
- Scope remains incomplete: exhaustive direct/indirect create-order inventory, operator-authenticated manual resolution, and real VPS PostgreSQL multi-process disconnect/fault-injection remain OPEN. No merge, deployment, production migration, or cutover.


## Audit execution — 2026-12-10: recovered-submit adoption boundary

`EngineRecoveryMixin._persist_reconciled_submit_order()` now validates the exact-ID venue snapshot and calculates fill/remaining/average values before mutating the in-memory durable order record. Missing/null/non-finite/negative `filled` metadata leaves the record unchanged and the caller preserves the submit attempt as UNKNOWN. The venue side effect is not repeated. This applies to recovery adoption, not to Spot SELL, Futures reduceOnly close, cancel, rollback, or force-close.

The first CI run exposed four legacy fake-venue fixtures that omitted `filled`, plus the new negative test exposed premature in-memory mutation. Fixtures now provide explicit fill data for positive exact-ID cases; the negative test checks status, order ID, filled and remaining quantities remain unchanged. CI for the corrective commits is pending. Overall status remains PARTIAL / NOT LIVE-CERTIFIED; exhaustive call-site inventory, operator-authenticated resolution, and real VPS PostgreSQL fault injection remain open.

## Audit execution — 2026-12-11: exact client-ID identity binding

The generic durable-submit recovery path now rejects a recovered venue order when its non-empty `clientOrderId` or `client_order_id` differs from the durable intent's client order ID. The check occurs before mutating/registering the in-memory order record; caller behavior remains UNKNOWN and exposure admission remains blocked. A missing client-ID field is not treated as a mismatch because some adapters omit it from lookup payloads; the lookup is still called with the exact persisted ID, and per-venue proof that this lookup is authoritative remains OPEN. A fake-registry regression covers mismatch and asserts no registry mutation. Commits: source `f0c6c554`, test `8039ecc4`; CI pending. This is recovery identity hardening only and does not change exit, close, cancel, rollback, or force-close behavior.

### Follow-up — 2026-12-11 CI fixture correction

The first workflow after adding the client-ID mismatch guard reported Python 2 failed / 852 passed / 12 skipped. Both failures were test-fixture issues: a prior positive lookup fixture lacked explicit `filled`, and another fixture deliberately returned a different client ID than the durable request. The fixtures now represent a valid exact-ID response. When a venue client ID is present and matches, recovery persists that verified alias; when it differs, adoption is rejected before record mutation. Corrective commits: `e3a29d67` and `a490edbf`. Follow-up CI was queued/in progress at report time; outcome remains pending. No behavior change to de-risk operations.


## Audit execution — 2026-12-12 (R-74 legacy pending-entry recovery)

**Audited branch head:** `a5ba65f9a2d2dac418763617dc6c28c2016f11ac`  
**Finding:** the Redis-backed legacy `arb:pending_entry:*` recovery path called `fetch_local_order(order_id, symbol)` but accepted a response without an exact matching exchange order ID and converted missing/NULL `filled` to `0.0`. That allowed incomplete venue evidence to be treated as a valid OPEN/terminal snapshot. This path is separate from the newer durable client-ID submit reconciliation and therefore required its own guard.

**Remediation:** `EngineRecoveryMixin._resolve_venue_order_state` now returns UNKNOWN unless the venue response is a dictionary with the exact requested order ID, a non-empty supported status, and an explicit finite non-negative `filled` value. Missing, NULL, malformed, NaN, negative, or mismatched-ID snapshots remain unresolved; startup recovery retains the pending record and exposure halt. No exit, cancel, rollback, force-close, or de-risk path was changed.

**Regression coverage:** six fake-venue cases cover missing fill, NULL fill, mismatched ID, missing ID, NaN, and negative fill. The prior durable-recovery fixture assertion was corrected to expect the verified matching venue client ID to be persisted (the implementation already does this).

**CI evidence before this remediation:** workflow [48739833354](https://github.com/nzf210/nafaz_arb/actions/runs/48739833354) failed the Python job: 853 passed, 12 skipped, 1 failed because `test_submit_reconciliation_binds_found_terminal_order_to_durable_intent` still expected an empty `venue_client_order_id` even though the source correctly persisted the matching ID. Go/race/vet, disposable PostgreSQL schema/integration (including the multi-process submit-disconnect test), Docker builds, and migration-runner validation passed. Workflow [48739838463](https://github.com/nzf210/nafaz_arb/actions/runs/48739838463) also failed; its Python result was 1 failed, 853 passed, 12 skipped. The failure was the same stale fixture expectation. No CI result is claimed for this R-74 source/test correction until a new run completes.

**Remaining:** full direct/indirect create-order inventory and runtime dispatch tracing; operator-authenticated manual resolution and dual-approval/secret governance; manual de-risk exact-ID retry; per-venue client-ID visibility/eventual-consistency contract probes; repeated PostgreSQL disconnect/fault injection against the actual VPS topology; outbox-loss and legacy intent adjudication; minimum-notional hedge drift policy.

**Release state remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.


## Audit execution — 2026-12-13 (R-75 live entry-fill snapshot validation)

**Finding:** the live entry hedge monitor used `order.get("filled", 0.0)` and converted a missing/NULL fill to zero. This could silently suppress the Futures hedge decision while a Spot BUY may already have executed. The force-close preflight cancellation path also defaulted a missing fill to zero and did not require the returned exchange order ID to match the requested order.

**Remediation:** `EntryHedgeMixin._handle_entry_fills` now rejects non-dict/missing/NULL/non-finite/negative fill snapshots and missing status, preserves the previous confirmed fill watermark, marks the pair `RECONCILIATION_REQUIRED`, and returns without submitting a hedge from incomplete evidence. `CancelMixin._cancel_pending_order_for_force_close` now requires an exact exchange order ID and explicit finite non-negative fill quantity before it can finalize/calculate either entry or exit order state. This does not apply the entry STOP to exit/close; it conservatively blocks the force-close sequence only when the pending order's final fill cannot be established, because proceeding could mis-size the protective close.

**Regression coverage:** parameterized fake-venue tests cover missing, NULL, NaN and negative live Spot fill snapshots. They assert the previously confirmed fill watermark is preserved, state becomes `RECONCILIATION_REQUIRED`, and no Futures hedge is submitted. Existing R-74 tests cover legacy pending-entry recovery exact ID and fill validation.

**Changes:** source commits `a6c51cdb` (entry hedge validation), `8a5bc08f` (force-close order identity/fill guard), `6a4f80b7` (import cleanup); test commit `23158e65`. No merge, deployment, production migration, cutover or live order.

**CI baseline:** R-74 commit `a8719676` workflow [48947545741](https://github.com/nzf210/nafaz_arb/actions/runs/48947545741) completed SUCCESS: Python, Go/race/vet, disposable PostgreSQL schema/integration (including multi-process submit-disconnect), Docker builds, and migration-runner validation all passed. This is baseline evidence only; it does not certify the R-75 commits. CI for the new R-75 source/test commits must be checked separately.

**Still OPEN:** exhaustive direct/indirect create-order inventory and runtime dispatch tracing; operator-authenticated manual resolution/dual approval/secret custody; manual de-risk exact-client-ID adoption; per-venue client-ID visibility/eventual-consistency probes; actual VPS PostgreSQL multi-process disconnect/fault injection; outbox-loss and legacy intent adjudication; minimum-notional hedge residual policy. Status remains PARTIAL / NOT LIVE-CERTIFIED.


### R-75 follow-up — 2026-12-13 test fixture correction

The first R-75 regression-test commit used `_entry_order_info()` without its required `pair_tag` and `now_ms` arguments. This was detected by source inspection before treating the test as valid and corrected in commit `6e9251c0`. The test now uses `_entry_order_info(pair_tag, int(time.time() * 1000))`. No test result is claimed for this correction until its push workflow is observed to completion. The earlier R-74 workflow [48947545741](https://github.com/nzf210/nafaz_arb/actions/runs/48947545741) completed SUCCESS across all five jobs; that result predates R-75 and is not evidence for the new changes.


### R-75 follow-up — force-close preflight regression coverage

Added `tests/test_order_recovery.py::test_force_close_preflight_retains_pending_entry_on_unverified_fill` (parameterized across missing, NULL, mismatched-ID, NaN and negative fill snapshots). It asserts force-close preflight returns false, retains the pending entry, and does not invoke entry-fill reconciliation when final venue evidence is incomplete. Test commit: `d6c76797`. The R-75 push workflow remains pending at this documentation update; no pass is claimed.


### Audit execution note — 2026-12-14

Branch HEAD was verified as `1407d24a37b63d48182d5b1f70428851bcf3ba34`. The recursive repository tree contains 281 files; the audited source scope includes 135 Python/Go files under executor, scripts, and internal exchange. Full call-graph closure remains OPEN.

The latest push workflow for this HEAD, [49084457533](https://github.com/nzf210/nafaz_arb/actions/runs/49084457533), completed FAILURE because the Python executor job failed. Go/race/vet, PostgreSQL disposable schema/integration (including multi-process submit disconnect), Docker builds, and migration-runner validation passed. The job summary did not expose the exact Python assertion, so the failure is recorded without guessing its cause. No test pass is claimed for the full workflow.

Source review reconfirmed that entry STOP/fencing is scoped to Spot BUY and Futures SELL MARKET with reduceOnly=false. Spot SELL, Futures reduceOnly close, cancel, rollback and force-close remain independent de-risk operations. `cancel.py` requires exact order ID, explicit valid fill and terminal status before force-close continuation. `entry_hedge.py` refuses invalid fill snapshots and requires reconciliation. `global_stop.py` fingerprints immutable intent fields including amount_spec and recovery_context.

R-76 remains OPEN: the manual resolver submits fixed-client-ID Tokocrypto Spot SELL and OKX Futures reduceOnly close without first adopting an existing exact-client-ID order on rerun. This is a de-risk idempotency gap, not an entry STOP bypass. Do not block the emergency close; implement exact-ID adoption plus current-position verification and venue-specific partial/delayed-visibility tests before changing it. No source/test changes were made in this execution. NOT LIVE-CERTIFIED.


## Audit execution note — 2026-12-15

Verified branch HEAD at start: `eab435d0146582e9bb03178f94f05fa6ebceb383`. This execution made no source/test changes and did not run tests locally.

Current boundary review:
- Spot BUY and Futures SELL with `reduceOnly=False` are exposure-increasing; every runtime caller must pass durable PREPARED/SUBMITTING and the shared PostgreSQL session advisory fence.
- `open_global_short_market` is a venue adapter, not proof of fencing by itself. Its callers and every alternate dispatch path still require exhaustive tracing.
- `global_stop.py` binds the durable intent fingerprint to exchange, market type, symbol, side, order type, reduce_only, quantity, price, pair key, amount_spec and recovery_context.
- `entry_hedge.py` rejects incomplete fill snapshots and preserves monotonic confirmed fill. This was source-reviewed only in this execution; no fresh regression result is claimed.
- De-risk paths remain separate. `derisk_fence.py` explicitly permits de-risk to proceed without shared DB serialization when that authority is unavailable. This can permit cross-instance concurrent de-risk and therefore needs its own VPS fault/concurrency evidence; do not silently replace it with entry STOP.
- `scripts/resolve_ai_position.py` still posts the fixed Tokocrypto and OKX de-risk client IDs without exact-ID adoption on rerun. It must be made idempotent with venue-certified lookup, partial-fill and current-position checks, without disabling emergency reduction.

CI run `49238803212` for this HEAD failed only in the Python job's `Run executor tests` step; Go, schema/PostgreSQL, migration-runner and Docker jobs succeeded. The PostgreSQL multi-process disconnect step succeeded in disposable CI PostgreSQL, not the actual VPS topology. The fetched job summary did not expose the Python traceback, so its precise failure remains undiagnosed.

NOT LIVE-CERTIFIED: full call-site/runtime tracing, operator-authenticated resolution, venue idempotency/eventual-consistency certification and real VPS multi-process disconnect/fault injection remain open.

CI follow-up 2026-12-15: GitHub accepted a rerun of the failed Python job from run `49238803212`; attempt 2 was QUEUED at last inspection. It runs against source/test HEAD `eab435d0146582e9bb03178f94f05fa6ebceb383`, not the later documentation-only HEAD. Result pending; do not treat the rerun as a pass.


## Audit note — 2026-12-16: Redis cache write precedes durable spot-fill/hedge processing

R-77 is OPEN. In `EntryHedgeMixin._handle_entry_fills`, the validated cumulative fill watermark is copied into `order_info`, then the method awaits Redis `setex`/`set` for the legacy pending-entry key before durable spot-fill recording and Futures hedge submission. A Redis exception therefore aborts the method before the hedge call, despite a confirmed Spot fill. Redis must not be a prerequisite for acting on confirmed exposure. The intended correction is to make durable PostgreSQL spot-fill/hedge-obligation persistence authoritative, then treat Redis as a recoverable cache; if the durable write fails, mark reconciliation-required and retain the exposure halt. Add fault tests for Redis unavailable/write ambiguity, at-most-once hedge claim, and restart recovery without Redis. No source change or test pass is claimed for this finding yet.

This does not change STOP policy: Spot BUY and Futures SELL reduceOnly=false remain entry-fenced; Spot SELL and Futures BUY reduceOnly=true remain protective de-risk operations outside entry STOP. The separate manual resolver still needs exact-ID adoption before rerun. Full call-site tracing, operator-authenticated resolution and real VPS PostgreSQL multi-process disconnect/fault injection remain OPEN.


### CI fixture correction — 2026-12-16

The latest fetched Python log for run `49238803212` reports 2 failed, 867 passed, 12 skipped. Both failures are legacy fake venue responses without explicit `filled`: force-close exit order `501` and emergency-cancel entry order `401`. The fail-closed code correctly retained reconciliation rather than assuming zero. Updated only the two fake fixtures to include `filled: 0.0` in commits `262309bf` and `051eddff`; new CI is pending. Do not weaken the runtime validation. R-77 Redis persistence preceding durable fill/hedge work remains open.


## Audit execution — 2026-12-17 (R-77 re-verification; no source change)

**Branch:** `feat/v2-bootstrap-config-stop-fencing`. The branch exists on GitHub. The connector did not expose the branch head SHA in its branch-search response, so this note does not invent a HEAD SHA. Source blobs inspected directly from this branch: `executor/entry_hedge.py` blob `dd3fefd7aecf7c951f164d0f7a749815946a9b6f`; `executor/global_stop.py` blob `4e5436fa927e701e012b3bc44592fde733b4a180`; `scripts/resolve_ai_position.py` blob `ad49d87ffed96528ca769003d5bd3eadc5240e29`.

### R-77 independently reconfirmed

In `EntryHedgeMixin._handle_entry_fills`, after validating the cumulative Spot `filled` value and advancing the in-memory monotonic watermark, the positive-fill path awaits Redis `setex()` or `set()` for `arb:pending_entry:<pair_tag>`. Only later, after hedge threshold/minimum checks, does it call `_record_spot_entry_fill(...)` and then `_execute_entry_hedge(...)`. The Redis await is not caught locally. Therefore a Redis exception can exit this handler before the durable spot-fill record and before the Futures hedge submission. The exact source order is confirmed; this is a fault-boundary defect, not an entry STOP bypass.

No source patch was made. The persistence contract behind `_record_spot_entry_fill` and the restart/hedge-generation semantics must be traced before moving or suppressing the Redis write. A blind catch-and-continue could lose the pending-order recovery record; a blind fail-closed return could strand a fill that is otherwise hedgeable. Required minimal remediation remains: commit the durable spot-fill obligation first; treat Redis as a recoverable cache; on durable persistence failure set reconciliation-required and retain the exposure halt; never hedge without the durable parent fill and idempotent hedge-generation claim. Add fake Redis failures before/after simulated write, durable-store fault injection, at-most-one hedge assertion, and restart recovery with Redis unavailable.

### Other source verification

- `_handle_entry_fills` still rejects missing/NULL/non-finite/negative fill and missing status, preserving the prior confirmed watermark.
- After hedge eligibility checks, the current sequence is durable spot-fill record then `_execute_entry_hedge`; however that sequence is unreachable when the earlier Redis write raises.
- `_submit_entry_hedge_order` remains the Futures SELL exposure-increasing path and requires GlobalStop/hedge-claim services in LIVE mode.
- `open_global_short_market` is SELL with `reduceOnly=False`; `close_global_short_market` is BUY with `reduceOnly=True`.
- `GlobalStopService.order_submit_fence` and durable PREPARED/SUBMITTING lifecycle remain present. This source inspection does not prove every adapter caller reaches that fence.

### CI result now verified

GitHub Actions workflow [49741380320](https://github.com/nzf210/nafaz_arb/actions/runs/49741380320) is complete. All five jobs succeeded: Python executor tests, Go tests/race/vet, disposable PostgreSQL schema/integration (including the multi-process submit-disconnect/fake-venue boundary), Docker images, and VPS migration-runner validation. This verifies the fixture-correction workflow; it does **not** test a source fix for R-77 (none was made), does not certify live venue eventual consistency, and does not replace the required real VPS PostgreSQL multi-process disconnect/fault-injection run. No tests were executed locally in this audit turn.

### Call-site inventory boundary

The branch's `docs/ORDER-RUNTIME-VENUE-RECOVERY-MATRIX.md` records the principal Spot BUY, Futures SELL hedge, Spot SELL exit/rollback, and Futures reduceOnly BUY close facades, with Indodax custom TAPI v2 and CCXT venue paths. It explicitly distinguishes fake delayed-visibility fixtures from live venue evidence. This run did not establish a fresh exhaustive repository-wide caller-to-bootstrap trace for all direct/indirect `create_order`, `create_market_order`, `create_limit_order`, raw HTTP mutations, dynamic dispatch, retry/recovery and optional venue configurations. Keep that gate OPEN.

### Manual de-risk and release gate

`scripts/resolve_ai_position.py` still sends Tokocrypto Spot market SELL (`resolveaispotv1`) and OKX Futures reduceOnly market BUY (`resolveaifuturesv1`) without exact-client-ID adoption before a rerun. This remains an idempotency gap in a risk-reducing utility, not an entry STOP bypass. Do not put protective close operations behind entry STOP; add venue-specific exact-ID adoption, partial-fill and position reconciliation tests before changing it.

**No source/test change in this execution.** The three audit documents were updated only. Remaining blockers: R-77 durable-fill/Redis fault boundary; exhaustive order-call and runtime dispatch inventory; operator-authenticated manual resolution/dual approval/secret custody; manual de-risk exact-ID adoption; per-venue idempotency and eventual-consistency evidence; real VPS PostgreSQL multi-process disconnect/fault injection; outbox-loss and legacy-intent adjudication. Status remains **PARTIAL / NOT LIVE-CERTIFIED**. No merge, deployment, production migration, cutover or live order.


## Audit execution — 2026-12-18 (fresh GitHub verification)

**Branch/HEAD at start:** `feat/v2-bootstrap-config-stop-fencing` / `50d7b05deb25f077f39f0d7d8e0e141a2e669fe3` (read from GitHub branch API). No source or test file changed in this execution.

### Fresh CI evidence

GitHub Actions push workflow [50004774233](https://github.com/nzf210/nafaz_arb/actions/runs/50004774233), run #4490, is completed with SUCCESS on exact HEAD `50d7b05deb25f077f39f0d7d8e0e141a2e669fe3`. All five jobs are successful: `python`, `go`, `supabase-schema`, `docker-images`, and `vps-migration-runner`. The job list was fetched and each job's conclusion was verified. This is docs-only/fixture-baseline evidence; it does not test a source remediation for R-77 (none was made) and the CI PostgreSQL test is disposable CI infrastructure, not the actual VPS topology.

### R-77 source re-check — still open

Read `executor/entry_hedge.py` directly from this branch (blob `dd3fefd7aecf7c951f164d0f7a749815946a9b6f`). In `EntryHedgeMixin._handle_entry_fills`, the order is still: validate venue cumulative fill/status; advance in-memory monotonic fill watermark; await Redis `setex` or `set` for `arb:pending_entry:<pair_tag>`; only after hedge eligibility checks call `_record_spot_entry_fill` and then `_execute_entry_hedge`. The Redis await is not locally caught. A Redis exception therefore interrupts the handler before durable fill recording/hedge processing for a positive fill. This is a proven fault-boundary gap, not evidence of a direct Global STOP bypass.

Do not apply a blind catch-and-continue or simply move the Redis write. The durable fill ledger must be idempotent for cumulative fill deltas and must cover below-threshold partial fills before Redis is treated as cache-only. Required proof before source patch: inspect the complete `_record_spot_entry_fill` contract, fill-ledger uniqueness/idempotency, startup recovery reconstruction, and hedge-generation claim semantics. Then add tests for Redis failure before/after simulated write, durable DB failure, partial fill below hedge threshold, retry of same cumulative snapshot, at-most-one hedge generation, and restart with Redis unavailable. Durable persistence failure must retain a reconciliation-required exposure halt; no hedge may be submitted without a durable parent-fill obligation and claim.

### Manual de-risk re-check

Read `scripts/resolve_ai_position.py` from the branch. Tokocrypto Spot market SELL uses fixed `resolveaispotv1`; OKX Futures market BUY uses `reduceOnly=True` and fixed `resolveaifuturesv1`. Both submit before exact-client-ID adoption on rerun. This remains a manual de-risk idempotency gap (not an entry STOP bypass). Preserve emergency de-risk availability; do not route these protective closes behind entry STOP. Venue-specific lookup and delayed-visibility semantics must be verified before changing behavior.

### STOP/fence and classification

The source re-check confirms the main entry hedge lifecycle uses a durable hedge-generation claim, registers intent, prepares the durable submit attempt, and uses `GlobalStopService.order_submit_fence` for the Futures SELL exposure-increasing request when the service is present. The path classifies as Spot BUY and Futures SELL with `reduceOnly=False` = exposure-increasing and requiring durable PREPARED/SUBMITTING + shared PostgreSQL session fence. Spot SELL, Futures BUY `reduceOnly=True`, cancel, rollback and force-close remain risk-reducing/protective and must not be blocked by entry STOP without separate impact analysis.

### Exhaustive inventory and governance limits

The existing `docs/ORDER-RUNTIME-VENUE-RECOVERY-MATRIX.md` is useful as a principal facade/venue matrix, but this execution did not prove a complete fresh caller-to-bootstrap inventory of every direct/indirect `create_order`, `create_market_order`, `create_limit_order`, raw HTTP mutation, dynamic dispatch, optional venue binding and retry/recovery caller. GitHub code-search index results returned stale commit references, so they were not treated as branch-current proof. Keep exhaustive inventory OPEN.

GitHub branch API currently reports `protected=false` and required status checks disabled; the current HEAD commit verification is `verified=false` (unsigned). These are governance controls, not order-path findings. No branch protection settings were changed.

**Remaining release blockers:** R-77 durable-fill/Redis boundary and its fault tests; exhaustive order-call/runtime dispatch inventory; operator-authenticated manual resolution and dual-approval/secret-custody closure; manual de-risk exact-ID adoption; per-venue idempotency and eventual-consistency evidence; actual VPS PostgreSQL multi-process disconnect/fault injection; outbox-loss and legacy-intent adjudication. Overall status: **PARTIAL / NOT LIVE-CERTIFIED**.

No merge, deployment, production migration, cutover, or live order. No tests were run locally in this execution. The successful CI run above is the only test evidence reported.


## Audit update — 2026-12-19: Spot partial-fill durability boundary

The current `EntryHedgeMixin._handle_entry_fills` sequence is not yet PostgreSQL-durable for every positive Spot fill. It updates the in-memory cumulative watermark, awaits Redis pending-entry persistence, and only calls `_record_spot_entry_fill` later when `should_hedge` is true. A below-threshold nonterminal partial fill remains in `ENTRY_PARTIAL` after the Redis write and does not pass through that durable fill-recording call in this handler.

Consequences:
- Redis is currently carrying restart-critical fill progress for the below-threshold branch.
- A Redis write exception can abort processing before hedge evaluation and later durable fill recording.
- Redis loss before restart recovery can remove the pending partial-fill snapshot.
- The fake-Redis test `test_pending_partial_fill_progress_is_persisted_for_restart` proves the Redis snapshot path, not a durable PostgreSQL parent-fill obligation.

Required architecture: every newly observed cumulative Spot fill must be represented as an idempotent durable parent-fill obligation (including below-threshold fills) before Redis is treated as a cache. Derive fill deltas monotonically from durable cumulative facts or unique venue trade IDs; repeated snapshots must not duplicate obligations. If durable persistence fails, halt exposure-increasing activity and require reconciliation. Hedge submission still requires the durable parent fill, an idempotent hedge-generation claim, durable PREPARED/SUBMITTING intent, and the shared PostgreSQL session advisory fence. Do not simply catch Redis errors and continue.

This finding does not change the STOP classification: Spot BUY and Futures SELL with `reduceOnly=False` are exposure-increasing; Spot SELL, Futures BUY with `reduceOnly=True`, cancel, rollback and force-close are protective/de-risk operations and remain outside the entry STOP gate unless a separate safety-impact analysis justifies otherwise.

R-77 remains OPEN; no source change or local test was made on 2026-12-19. Overall status: PARTIAL / NOT LIVE-CERTIFIED.

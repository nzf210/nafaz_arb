# V2 Bootstrap, Runtime Configuration, STOP Fencing & CEX IP-Block Review

**Status:** Partial implementation on this branch — remaining checklist items are OPEN until regression/integration evidence exists  
**Branch target:** `feat/v2-bootstrap-config-stop-fencing`  
**Baseline:** `audit/architecture-baseline-regression-contract`

Dokumen ini adalah kontrak review untuk pekerjaan V2. Item yang belum mempunyai implementasi, migration, dan regression test harus tetap dianggap OPEN. Jangan menandai LIVE-ready hanya karena dokumen atau schema sudah dibuat.

## 1. Non-negotiable invariants

1. Risk limits, sizing, leverage, symbol/venue mapping, dan pengaturan venue tidak berubah akibat migrasi.
2. PostgreSQL menjadi sumber konfigurasi runtime sebelum cutover. `config.json` dan environment lama hanya dipakai pada fase import/shadow dan untuk bootstrap secrets/infrastructure setelah cutover.
3. Admission order harus fail-closed ketika database, lease, snapshot, heartbeat, atau STOP state tidak dapat diverifikasi.
4. STOP dan submit order harus diserialisasi pada satu otoritas PostgreSQL lintas-instance; Redis Pub/Sub hanya notifikasi, bukan sumber kebenaran.
5. STOP memblokir order pembuka baru. Manajemen posisi yang sudah ada dan de-risking hanya boleh berjalan melalui jalur yang aman dan tervalidasi; jangan mematikan monitoring posisi aktif.
6. Setiap keputusan STOP, resume, fencing, dan CEX ban harus dapat diaudit tanpa menyimpan API key, secret, passphrase, atau credential.

## 2. Startup bootstrap V2

Urutan yang wajib diverifikasi:

- [ ] Load konfigurasi aktif dari PostgreSQL, validasi schema/version, required keys, dan checksum.
- [ ] PostgreSQL connection pool siap dan transaksi sederhana berhasil.
- [ ] Redis siap; consumer belum boleh membuka admission.
- [ ] Acquire instance lease dan fencing generation/token secara atomik.
- [ ] Load canonical runtime snapshot, open positions, pending order intents, order registry, risk/circuit-breaker state, dan active STOP state.
- [ ] Reconcile snapshot/registry dengan venue exposure dan open orders sebelum READY.
- [ ] Start Redis consumer, durable command consumer, dan STOP listener.
- [ ] Start heartbeat; heartbeat harus memperbarui lease dengan compare-and-set terhadap token/generation yang dimiliki.
- [ ] Admission gate dibuka hanya jika semua dependency dan reconciliation lulus.
- [ ] Shutdown/restart melepaskan lease secara aman; expired lease tidak boleh membuat token lama valid kembali.

**Fail-closed checks:** PostgreSQL unavailable, config missing/invalid, migration version mismatch, lease conflict, heartbeat lost, snapshot corrupt, unclassified order, unknown venue exposure, atau STOP active harus menahan READY/admission.

## 3. PostgreSQL runtime configuration migration

### 3.1 Mapping dan provenance

- [ ] Inventarisasi seluruh key `config.json`, nested `executor`, `redis`, `supabase`, `exchanges`, serta seluruh environment variable yang dibaca oleh `ExecutorConfig._apply_env()` dan adapter venue.
- [ ] Petakan setiap key ke kolom/JSON path PostgreSQL dengan type, default, validation, owner, secrecy classification, dan source provenance.
- [ ] Pisahkan runtime config non-secret dari secret references. Credential tidak boleh disimpan plaintext di tabel config atau log.
- [ ] Catat precedence lama secara eksplisit; jangan mengasumsikan urutan JSON/env. Baseline saat ini memanggil file config lalu environment override.
- [ ] Buat deterministic import/dry-run yang menghasilkan diff tanpa menulis atau mengubah nilai.
- [ ] Bandingkan effective config lama dan hasil PostgreSQL secara semantik (angka, boolean, null/default, case venue, symbol mapping).
- [ ] Risk limits dan venue settings harus identik; setiap diff pada field terlindungi menggagalkan cutover sampai disetujui secara eksplisit.
- [ ] Shadow-read PostgreSQL dan log diff redacted sebelum mengaktifkan PostgreSQL sebagai authority.
- [ ] Setelah cutover, jangan fallback diam-diam ke config.json/env untuk runtime trading config. Database/config unavailable = no new admission.
- [ ] Sediakan rollback cutover yang mengembalikan sumber config tanpa mengubah data risk/venue dan tetap mempertahankan audit trail.

### 3.2 Protected fields

Minimal perlakukan field berikut sebagai protected dan lakukan exact semantic comparison:
- risk limits, max loss, per-pair allocation, max exposure, order caps, sizing, slippage, fee assumptions;
- execution mode, mock/live mode, leverage/margin mode bila ada;
- local/global exchange, account binding, market type, symbol/pair mapping, quote/base asset;
- venue order parameters, precision/lot/tick constraints, testnet/live endpoint selection.

Tidak boleh melakukan normalisasi yang mengubah nilai efektif (mis. pembulatan numeric, mengubah 0 menjadi default nonzero, atau menghapus venue override).

## 4. Distributed lease, heartbeat, and STOP fencing

- [ ] PostgreSQL menyimpan canonical executor ownership, lease expiry, monotonic fencing generation, STOP state, STOP epoch, reason, actor/source, timestamps, dan audit event.
- [ ] Lease acquisition/renewal memakai transaksi dan conditional update; instance dengan token usang tidak boleh memperbarui lease atau mengirim order.
- [ ] Order intent dibuat durable sebelum network submit dengan idempotency key/client order id yang stabil.
- [x] Jalur spot entry `_submit_entry_order` dan STOP request memakai advisory transaction lock PostgreSQL yang sama; transaksi menahan lock selama create-order HTTP call.
- [ ] Audit dan integrasikan seluruh jalur create-order lain yang membuka exposure; tambahkan concurrent multi-instance integration test.
  - Sebagian: jalur de-risking (`exit_orders`, `exit_execution`, `force_close_legs`, `rollback`) sekarang melewati advisory lock serialisasi yang sama via `derisk_submit_fence`. Entry tetap fail-closed. Concurrent multi-instance integration test belum ada.
- [ ] STOP commit harus mendahului setiap submit yang belum melewati titik serialisasi; submit yang telah memperoleh hak serialisasi lebih dahulu dicatat sebagai in-flight dan diselesaikan/reconcile secara eksplisit.
- [ ] Jangan menganggap pemeriksaan STOP lalu melepas transaksi sebelum HTTP request sebagai fencing yang cukup.
- [ ] Redis Pub/Sub hanya mempercepat propagasi STOP. Setiap instance wajib membaca ulang state PostgreSQL sebelum order admission dan pada jalur submit.
- [x] STOP berulang idempotent terhadap epoch/reason pada singleton control row.
- [ ] Audit trail append-only dan audit actor/authorization belum tersedia.
- [x] Primitive resume mensyaratkan operator string dan expected epoch, serta menaikkan epoch.
- [ ] Endpoint authorization, health/ban verification, dan reconciliation gate sebelum resume belum diintegrasikan.
- [ ] Kehilangan koneksi database saat submit harus gagal tertutup untuk submit baru; status order yang sudah dikirim menjadi unknown dan wajib direconcile memakai client order id.

## 5. CEX rate limit vs IP block: STOP request policy

**Requirement baru — wajib diimplementasikan dan diuji.** Jika CEX secara eksplisit memblokir IP egress executor akibat rate limit, executor harus mengirim **global STOP request** ke otoritas PostgreSQL. STOP tersebut harus terlihat oleh semua instance yang menggunakan egress IP/NAT yang sama.

### 5.1 Classification (jangan menyamakan semua 429 dengan IP ban)

- [ ] Classifier per venue dari HTTP status, exchange error code, response headers, dan structured CCXT exception; implementasi awal baru mengenali signature teks eksplisit (418/IP banned) dan belum merupakan adapter classifier lengkap.
- [ ] Kategori `RATE_LIMITED`: HTTP 429 atau exchange-specific throttle yang berarti request dibatasi tetapi tidak membuktikan IP diban. Terapkan venue-scoped cooldown, exponential backoff + jitter, dan hentikan polling yang tidak perlu. Jangan otomatis mengklaim IP ban.
- [x] Signature eksplisit HTTP 418 / IP banned pada jalur spot entry memicu `CEX_IP_BLOCK`; STOP ditulis di transaksi submit yang sama sebelum advisory lock dilepas bila PostgreSQL tersedia.
- [ ] Tambahkan signature tervalidasi per venue dan response/header parser; jangan perluas ke HTTP 403 generik.
- [ ] HTTP 403/Cloudflare/WAF tidak otomatis dianggap IP ban kecuali adapter dapat membuktikan blok IP; selain itu klasifikasikan sebagai `VENUE_ACCESS_BLOCKED_UNKNOWN`, fail-closed untuk venue tersebut dan minta review operator.
- [ ] Error jaringan, timeout, 5xx, invalid key, insufficient balance, dan order rejection biasa tidak boleh salah diklasifikasikan sebagai IP ban.
- [ ] Simpan raw response secara redacted dan bounded: status, venue, error code, response headers allowlist, endpoint category, timestamp, request weight bila tersedia. Jangan simpan credential, signature, atau seluruh header sensitif.

### 5.2 STOP behavior on confirmed IP ban

Ketika `IP_BANNED` terkonfirmasi:

1. [ ] Instance yang mendeteksi segera menulis durable STOP request ke PostgreSQL melalui jalur yang atomik dan idempotent; jangan hanya publish Redis event.
2. [ ] STOP reason wajib `CEX_IP_BLOCK`; simpan venue, egress/NAT identity reference (bukan IP publik jika tidak diperlukan), exchange error code, ban-until bila disediakan, detector instance, dan evidence metadata redacted.
3. [ ] Naikkan STOP epoch/fencing generation secara monotonik agar semua instance lama kehilangan hak admission.
4. [ ] STOP berlaku global untuk semua instance yang berbagi egress IP, dan secara default menutup seluruh new-entry admission bot. Bila deployment memakai egress IP berbeda per venue, policy boleh scope lebih sempit hanya jika pemetaan egress sudah tervalidasi.
5. [ ] Broadcast event ke Redis untuk latensi rendah, tetapi consumer wajib membaca canonical STOP state dari PostgreSQL.
6. [ ] Jangan melakukan retry storm, health-check loop rapat, atau cancel-all berulang ke IP/venue yang sedang memblokir. Hormati ban-until/Retry-After jika ada dan gunakan backoff.
7. [ ] Existing positions tetap tercatat dan dipantau melalui jalur yang tidak memperparah ban. Order cancel/close pada CEX yang memblokir IP mungkin juga gagal; jangan menandai posisi flat atau order canceled tanpa konfirmasi venue.
8. [ ] Jika salah satu leg tidak dapat direconcile karena IP block, tandai exposure/order sebagai `RECONCILIATION_REQUIRED`, alert operator, dan jangan membuat hedge/close duplikat secara buta.
9. [ ] Jalur reduce-only/emergency action hanya boleh dipakai setelah venue mengizinkan request lagi atau melalui jalur akses alternatif yang telah disetujui dan aman. IP ban bukan alasan untuk mengirim request berulang.
10. [ ] STOP tidak boleh otomatis terhapus hanya karena cooldown lokal selesai atau satu request berhasil. Resume membutuhkan ban expiry/unblock terverifikasi, venue probe dengan rate aman, reconciliation posisi/order, dan operator acknowledgement.
11. [ ] Jika STOP store/PostgreSQL tidak tersedia saat IP ban terdeteksi, tutup local admission seketika, retry penyimpanan STOP secara bounded, dan tetap fail-closed; laporkan kegagalan persistensi sebagai CRITICAL.

### 5.3 Required observability and operator alert

- [ ] Status API memuat `trading_halted`, `halt_reason=CEX_IP_BLOCK`, `stop_epoch`, venue, detected_at, ban_until (jika ada), egress identity reference, dan resume eligibility.
- [ ] Alert high/critical dikirim satu kali per STOP epoch, dengan deduplication; alert berulang hanya untuk perubahan state/escalation.
- [ ] Dashboard/log harus membedakan `RATE_LIMITED`, `IP_BANNED`, `VENUE_ACCESS_BLOCKED_UNKNOWN`, dan `STOP_PERSISTENCE_FAILED`.
- [ ] Jangan memasukkan API key, secret, passphrase, signed URL, authorization header, atau credential ke alert.

## 6. Regression and integration test contract

### Bootstrap/config
- [ ] PostgreSQL unavailable / pool exhausted -> READY false, no entry.
- [ ] Invalid/missing config version or protected-field diff -> cutover rejected.
- [ ] Legacy config + env import -> effective values match exactly, including all risk and venue fields.
- [ ] Redis consumer failure, invalid snapshot, unknown exposure, or lease conflict -> admission closed.
- [ ] Heartbeat lost / lease stolen -> stale instance cannot submit.
- [ ] Restart recovers active STOP, lease epoch, order intents, and exposure before READY.

### STOP concurrency
- [ ] Submit wins serialization first -> STOP waits/records in-flight; no later submit can pass STOP commit.
- [ ] STOP wins first -> all subsequent submits from all instances are rejected.
- [ ] Two concurrent STOP requests -> one canonical active STOP epoch/reason with idempotent audit.
- [ ] Old fencing token after restart/lease expiry -> rejected.
- [ ] PostgreSQL disconnect at admission/submit boundary -> no new order submission.
- [ ] Redis notification loss -> periodic/call-path PostgreSQL check still enforces STOP.

### CEX IP-block cases
- [ ] Venue explicit IP-ban response (e.g. Binance 418 fixture) -> durable global STOP request with `CEX_IP_BLOCK`.
- [ ] Same egress IP on two executor instances -> both close admission after canonical STOP.
- [ ] Different egress IP mapping -> only explicitly configured scope may be stopped; default remains global.
- [ ] HTTP 429 throttle without ban evidence -> venue cooldown/backoff, no false IP-ban reason.
- [ ] HTTP 403/WAF ambiguous -> venue fail-closed + operator review, not false confirmed IP-ban.
- [ ] Invalid API key, insufficient balance, timeout, 5xx -> no false IP-ban STOP.
- [ ] Retry-After/ban-until -> no request storm before expiry.
- [ ] Existing open orders/positions during ban -> no false canceled/flat state; unresolved state is reconciliation-required.
- [ ] STOP persistence failure -> local admission closed and CRITICAL signal.
- [ ] Resume before ban expiry or without operator acknowledgement -> rejected.
- [ ] Resume after verified unblock + reconciliation + acknowledgement -> new epoch and admission may reopen.

## 7. Required documentation review

Sebelum merge/cutover, reviewer wajib membuka dan mencocokkan:
- [ ] `docs/AUDIT-FINDINGS.md` — R-19 dan status aktual CEX IP-block STOP.
- [ ] `docs/IMPROVEMENT-PLAN.md` — urutan dependency dan release gate V2.
- [ ] `docs/EXECUTOR-ARCHITECTURE-V2.md` — lifecycle, config authority, lease, STOP linearization.
- [ ] Migration SQL — constraints, indexes, RLS/grants, transaction functions, monotonic epochs.
- [ ] `executor/config.py` — legacy mapping, protected fields, secret handling, precedence.
- [ ] `executor/main.py` dan `executor/engine.py` — bootstrap ordering and admission gate.
- [ ] Exchange adapters — venue-specific 429/418/403/IP-ban classifiers and Retry-After parsing.
- [ ] Entry/exit/order submission mixins — every create-order path fenced; emergency path explicitly documented.
- [ ] Status/alert API — reason, epoch, venue, evidence redaction, deduplication.
- [ ] Python + PostgreSQL integration + multi-instance concurrency tests and CI output.

## 8. Release gate

- [ ] All required tests pass in CI and PostgreSQL integration tests run against a disposable non-production database.
- [ ] Migration reviewed and applied to staging; rollback plan rehearsed.
- [ ] Config shadow comparison has zero unexplained diffs, especially protected risk and venue fields.
- [ ] Multi-instance STOP-vs-submit race test passes repeatedly under injected latency and connection loss.
- [ ] CEX 429/418/403 fixtures validated per target venue using official venue semantics.
- [ ] Paper mode passes restart, recovery, throttling, confirmed IP-ban, STOP, and resume scenarios.
- [ ] No production/live cutover until all above are checked and an operator explicitly approves it.

**Safety note:** PostgreSQL STOP/fencing, durable submit ledger, startup exact-client-ID recovery, signed operator resolution, and a disposable PostgreSQL multi-process backend-disconnect test are now implemented on this branch. The latest workflow must pass before the integration test is marked verified. No staging/production database or real per-venue sandbox/paper contract probes have been exercised. Remaining unchecked items are release gates; this branch is not LIVE-certified.


## 9. Implementasi yang sudah ada di branch (2026-11-13)

| Komponen | Implementasi saat ini | Batas yang masih OPEN |
|---|---|---|
| `executor/global_stop.py` | Pool `asyncpg`, STOP epoch, session advisory lock, durable submit-attempt ledger (`PREPARED` → `SUBMITTING` → `ACKNOWLEDGED`/`REJECTED`/`UNKNOWN`), unresolved-attempt gate, exact-ID lookup resolution, Redis notification best-effort | Audit journal, authenticated operator API, heartbeat/lease generation, operator resolution workflow, retry/observability hardening |
| `executor/engine.py` / `engine_runtime.py` | LIVE startup membutuhkan `POSTGRES_DSN`; global STOP dibaca sebelum recovery; pool ditutup saat shutdown | Full bootstrap snapshot/config migration belum ada |
| `executor/engine_entry_submission.py` | Spot entry menulis durable `PREPARED`, commit `SUBMITTING` sebelum HTTP di bawah session advisory lock, menyimpan ACK/rejection, dan mempertahankan unresolved state pada timeout/DB loss | Seluruh create-order path belum diaudit; classifier masih signature-based |
| `supabase/migrations/20261113000100_add_global_stop_fencing.sql` | Singleton canonical control row + epoch | Deployment migration dan live DB integration test belum dijalankan |
| `supabase/migrations/20261113000200_add_durable_submit_attempts.sql` | Durable submit attempt table, unresolved index, status constraints, RLS/grants | Deployment migration dan DB disconnect/fault-injection test belum dijalankan |
| `tests/test_global_stop_fencing.py` | Unit tests untuk durable `SUBMITTING` survival setelah simulated connection loss, second-entry blocking, STOP update, dan classifier 429 vs IP-ban | Python suite passed (488 tests) in CI on commit `01b38c07`; belum ada race test multi-process/PostgreSQL nyata |

**Catatan operasi:** `POSTGRES_DSN` harus diberikan ke setiap instance LIVE melalui secret/environment manager dan migration harus diterapkan terlebih dahulu. Tanpa DSN, LIVE startup sengaja gagal; mode MOCK tetap dapat berjalan tanpa PostgreSQL. Jangan menganggap branch ini LIVE-certified sebelum checklist tersisa dan integration tests lulus.


## 10. Durable in-flight submit acceptance gates

- [x] Create-order intent is committed as \`PREPARED\` before the venue request.
- [x] Under the shared session advisory lock, status changes to \`SUBMITTING\` and commits before the HTTP call.
- [x] A disconnected session releases the PostgreSQL session lock but leaves \`SUBMITTING\` durable.
- [x] A later entry checks for any other \`SUBMITTING\`/\`UNKNOWN\` row and fails closed.
- [x] An acknowledged order is reconciled by exact client order ID at startup; found order becomes \`ACKNOWLEDGED\`.
- [x] A negative/failed lookup remains unresolved; it is not treated as proof the venue rejected the request.
- [ ] Add operator-authenticated/manual resolution requiring independent venue evidence and audit event.
- [ ] Add disposable PostgreSQL multi-process test: disconnect connection while fake venue still accepts order; prove second instance cannot submit.
- [ ] Add tests for crash before HTTP boundary (\`PREPARED\`), after request (\`SUBMITTING\`), after venue ack before ledger ack, and delayed exact-ID visibility.
- [~] Spot-entry and futures entry-hedge submissions now prepare durable attempts and hold the shared session fence across the venue call. Remaining exposure-opening paths and alternate adapters still require a complete call-site audit and integration.
- [ ] Define retention/archival policy for terminal attempt rows without deleting unresolved rows.

## 11. Audit eksekusi call-site order — 2026-11-13

Audit statis pada branch ini menelusuri facade, wrapper venue, serta lifecycle caller berikut. Ini adalah inventaris dari source yang diperiksa, bukan bukti bahwa semua kombinasi runtime venue sudah diuji.

| Jalur | Implementasi/caller | Klasifikasi STOP | Status durable ledger/fence |
|---|---|---|---|
| Spot entry BUY | engine_entry_submission.py → ExchangeOrderMixin.place_local_limit_buy → local.create_limit_buy_order | Membuka eksposur; wajib PREPARED/SUBMITTING + shared session fence | Terintegrasi; LIVE startup mensyaratkan PostgreSQL |
| Futures entry hedge SELL | entry_hedge.py → ExchangeFuturesMixin.open_global_short_market → global_fut.create_market_sell_order | Menambah short exposure; wajib PREPARED/SUBMITTING + shared session fence | Terintegrasi; exact-ID recovery sebelumnya salah memilih lookup spot, diperbaiki pada commit a8eaee3 |
| Spot exit SELL LIMIT | exit_orders.py → ExchangeOrderMixin.place_local_limit_sell → local.create_limit_sell_order | Mengurangi/menutup spot exposure; jangan otomatis diblokir oleh entry STOP | Tidak memakai entry ledger/fence; perlu audit terpisah untuk idempotensi, cancel/fill race, dan exit recovery |
| Spot rollback/emergency SELL MARKET | rollback.py dan force_close_legs.py → place_local_market_sell → local.create_market_sell_order | De-risking/rollback; jangan otomatis diblokir oleh entry STOP | Tidak memakai entry ledger/fence; tetap perlu verifikasi hasil venue dan larangan blind retry |
| Futures close BUY | exit_execution.py / force_close_legs.py → close_global_short_market → global_fut.create_market_buy_order dengan reduceOnly=True | Reduce-only close; bukan pembuka short/long dan tidak boleh diperlakukan sebagai entry | Tidak memakai entry ledger/fence; perlu audit idempotensi/reconciliation khusus close |

### Adapter dan wrapper

- ExchangeClient mengikat spot/futures client berdasarkan venue. for_venue() memilih client sesuai registry market; for_pair() memilih pasangan spot/futures.
- IndodaxTAPIv2 menyediakan create_limit_buy_order, create_limit_sell_order, dan create_market_sell_order yang semuanya melewati _create_order. Jalur pembuka spot BUY melewati wrapper spot entry; SELL digunakan oleh exit/de-risking.
- Adapter modular di executor/venues/{indodax,mexc,okx,tokocrypto}.py tidak menunjukkan direct create-order invocation pada source yang diperiksa; belum ada bukti bahwa modul-modul tersebut terpasang sebagai jalur submit aktif pada facade ini.
- Pencarian juga memeriksa create_order, create_market_order, create_limit_order, market/limit buy/sell, serta wrapper place_local_* dan open/close_global_*. Hasil statis tidak menggantikan runtime instrumentation untuk plugin/CCXT internal.

### Temuan dan perbaikan

1. R-20 — market-aware durable submit recovery. Sebelumnya semua unresolved attempt diarahkan ke fetch_local_order_by_client_id, termasuk market_type=perpetual. Startup dapat gagal mengadopsi futures hedge yang sebenarnya sudah diterima. Recovery sekarang memilih fetch_global_order_by_client_id untuk perpetual/future/futures/swap, dan lookup lokal untuk spot/local; market type tidak dikenal tetap fail-closed. Regression test menguji futures exact-client-ID lookup.
2. R-21 — amount specification adalah bagian dari idempotency intent. Reuse client order ID dengan quantity/price sama tetapi amount_spec berbeda dapat mengubah konversi jumlah order di adapter. Pemeriksaan reuse PREPARED sekarang membandingkan amount_spec JSONB juga; regression test menolak perubahan spesifikasi.
3. Hasil lookup not-found atau exception tetap unresolved dan menahan global entry gate. Tidak ada automatic resubmit; eventual consistency venue tetap dianggap mungkin.
4. ACK persistence failure / DB disconnect setelah request tidak boleh diubah menjadi REJECTED berdasarkan dugaan. Row SUBMITTING tetap durable dan harus direconcile; fake connection test yang ada menguji ledger survival, tetapi belum menguji proses PostgreSQL multi-process nyata saat fake venue masih menerima request.

Sisa OPEN: full runtime call-site/call-graph audit lintas seluruh adapter/konfigurasi, authenticated operator manual resolution, durable fencing untuk seluruh order-open path yang mungkin ditemukan berikutnya, real PostgreSQL multi-process disconnect/fault injection, serta uji venue contract dan eventual-consistency tertunda. Exit/close/cancel/de-risking sengaja tidak dimasukkan ke entry STOP fence tanpa policy khusus yang membuktikan aman untuk risk reduction.


### 11.1 Futures hedge IP-ban escalation

Audit lanjutan menemukan bahwa futures entry-hedge sudah memakai durable fence, tetapi explicit IP-ban response dari venue futures belum menulis canonical CEX_IP_BLOCK STOP. Commit f6da668 menambahkan request_stop_in_transaction di dalam session fence yang sama, local global-admission halt, dan Redis notification best-effort setelah transaksi. Jika persistensi STOP gagal, attempt dipertahankan UNKNOWN (atau SUBMITTING bila koneksi DB sudah putus), bukan ditandai REJECTED, agar instance peer tetap terblokir. Generic 429 tetap tidak dianggap IP ban.

### 11.2 Spot entry IP-ban persistence failure

Audit lanjutan menemukan celah serupa di spot entry: saat venue mengembalikan signature IP restriction yang eksplisit tetapi penulisan canonical Global STOP gagal, jalur fallback exact-client-ID lookup masih dapat berjalan untuk signature yang tidak masuk classifier definitive-rejection. Jika lookup menemukan order, ACK dapat dipersist dan unresolved guard terangkat tanpa Global STOP. Commit 9a0a269 menambahkan guard eksplisit: attempt tetap UNKNOWN/SUBMITTING, lookup tidak dijalankan, dan order ditandai ambiguous secara lokal. Regression test menggunakan fake venue yang sengaja mengembalikan order dari lookup untuk membuktikan lookup tidak dipanggil setelah STOP write failure.

### 11.3 Retry/recovery audit untuk de-risking

Ditemukan bahwa generic retry_with_backoff mengulang setiap exception. Dua pemanggil order yang diperiksa adalah spot rollback setelah hedge gagal dan spot market liquidation saat force-close. Walaupun keduanya mengurangi eksposur dan sengaja tidak masuk entry STOP fence, retry setelah timeout/connection reset/HTTP 503 tetap dapat menggandakan market SELL jika venue menerima request pertama tetapi ACK hilang. Perubahan commit 8c146f4, 8e2c67d, dan be54874 menambahkan retry predicate: kedua jalur hanya retry explicit HTTP 429 rejection; timeout, connection reset, HTTP 503, dan exception ambigu berhenti setelah satu percobaan. Client order ID tetap stabil untuk retry 429 yang eksplisit ditolak. Regression test memverifikasi 429 retry dan 503/timeout tidak diulang.

### 11.4 Spot exit limit SELL ambiguous acknowledgement

Exit limit SELL is intentionally not subject to the entry Global STOP fence. However, the previous exception handler only logged an ambiguous submit and left the position eligible for another repricing cycle with a new client ID. That could create duplicate sell orders if the first order was accepted but its ACK was lost. Commit a698308 now performs exact-client-ID lookup; if a verifiable order is found, normal exit registration continues. If not found or lookup fails, the pair is marked RECONCILIATION_REQUIRED and is not automatically repriced/submitted again. Regression test verifies lookup-not-found prevents a second exit attempt. This is a pair-level reconciliation gate, not a block on emergency risk-reducing actions.

### 11.5 Sisa audit khusus futures reduceOnly force-close

- Exit lifecycle futures BUY reduceOnly setelah spot exit fill masuk RECONCILIATION_REQUIRED jika hasil close tidak terminal/terverifikasi; tidak ada retry otomatis.
- Force-close futures BUY reduceOnly sekarang memakai client ID deterministik berbasis `opened_at_ms` dan memeriksa durable order registry sebelum submit ulang. Intent yang sudah ada hanya boleh diadopsi lewat exact-client-ID lookup; lookup miss/error, order pending, atau fill parsial memblokir submit baru dan memerlukan reconciliation.
- Karena reduceOnly=True dan fungsi utamanya mengurangi short, jalur ini tidak dimasukkan ke entry STOP fence. Tetap OPEN untuk audit idempotensi/venue pending-order semantics dan penyimpanan client ID close yang bisa direkonsiliasi. Jangan mengubahnya menjadi entry fence tanpa analisis risiko yang eksplisit.
- Cancel/replace spot exit sudah menunggu order lama mencapai status terminal dan menerapkan fill sebelum membuat replacement; jika cancel/status lookup inconclusive, replacement diblokir.


## 12. Latest hardening status — 2026-11-13

- [x] HMAC-signed operator resolution implemented with bounded timestamp, unique nonce, exact attempt-state precondition, two distinct evidence references, atomic row transition and append-only audit.
- [x] CLI entry point added: `python -m executor.operator_resolution --envelope <signed-envelope.json>`. Requires `POSTGRES_DSN` and `OPERATOR_RESOLUTION_HMAC_SECRET` supplied from a secret manager.
- [x] Real PostgreSQL multi-process test added: executor killed during a fake venue request; peer must remain blocked by durable SUBMITTING.
- [x] Fake delayed-visibility and pending reduce-only fixtures added for Indodax, Tokocrypto, MEXC and OKX.
- [ ] Wait for CI run after the dependency/Python-version correction to pass the new PostgreSQL integration job.
- [ ] Real per-venue sandbox/paper contract probes remain required; fake fixtures do not prove venue-side eventual consistency.
- [x] R-26 duplicate force-close reduceOnly submit is blocked using deterministic client-ID reuse and exact-ID recovery. Pending/partial/not-visible states remain reconciliation-required; per-venue pending-close probes are still open.
- [ ] HMAC is a shared-secret operator authentication mechanism, not SSO/OIDC. Secret rotation/custody and operator provisioning must be completed by deployment owners.


### R-26 closeout — futures reduceOnly force-close

- [x] Stable force-close client ID derived from persisted position `opened_at_ms`.
- [x] Require durable order registry in LIVE before futures force-close.
- [x] Existing intent triggers exact client-ID lookup; missing/error/pending result never triggers a new client ID.
- [x] Adopt only a terminal full-fill order and verify futures position flat before continuing.
- [x] Regression test confirms delayed lookup cannot cause duplicate reduceOnly close.
- [ ] Venue-specific pending-close timing/status probes remain part of the per-venue sandbox/paper release gate.


## 30. Full create-order call-site audit — 2026-11-14

Audited branch head before this patch: \`97819da0d068ca67f8c51f74cb2f9129f150a270\`.

### Exposure-increasing mutations

- [x] Spot entry chain identified: \`_submit_entry_order\` → \`place_local_limit_buy\` → CCXT \`create_limit_buy_order\` (Indodax routes through \`IndodaxTAPIv2._create_order\`). LIVE path prepares the durable intent and holds the PostgreSQL session advisory fence across the venue request.
- [x] Futures hedge chain identified: \`_submit_entry_hedge_order\` → \`open_global_short_market\` → CCXT \`create_market_sell_order\`, with \`reduceOnly=False\`. LIVE path prepares the durable intent and holds the same fence across the venue request.
- [x] Generic \`MutationGateway.execute_create_order\` inspected. It had an unfenced optional-service branch, no ACK persistence, and unsafe generic-error rejection. There was no active runtime create caller in this branch; \`CommandProcessor\` uses only the cancel method. The create method now fails closed without initialized PostgreSQL fencing and persists PREPARED/SUBMITTING/ACKNOWLEDGED/REJECTED/UNKNOWN outcomes.
- [x] LIVE spot/futures mixin boundaries now independently reject missing GlobalStop; the unfenced compatibility path remains mock-only.
- [x] Venue-specific modules inspected: no direct create calls in modular \`executor/venues/*\`; Indodax TAPIv2 funnels create methods through \`_create_order\`.

### Risk reduction — intentionally not fenced as entry

- Spot limit SELL exit, spot market SELL rollback/force-close, futures market BUY \`reduceOnly=True\` close, and cancel remain outside the entry STOP fence.
- These actions are not changed by this audit. A global STOP must not disable them generically; their separate retry, stable client-ID, terminal-state and reconciliation guards remain mandatory.

### Verification contract

- [x] Regression tests added for unfenced gateway denial, direct LIVE spot/futures missing-GlobalStop denial, connection-reset ambiguity, explicit rejection, missing order ID and ACK-persistence failure.
- [x] Focused Python regressions and full relevant CI passed: source/test workflow [43691977186](https://github.com/nzf210/nafaz_arb/actions/runs/43691977186); final documentation head workflow [43692065378](https://github.com/nzf210/nafaz_arb/actions/runs/43692065378).
- [ ] Review operator-authenticated resolution end-to-end (HMAC key custody/rotation, operator identity, dual evidence, approval, audit retrieval and runbook).
- [ ] Close real PostgreSQL multi-process disconnect/fault-injection review on the latest CI revision.
- [ ] Run real per-venue sandbox/paper probes for client-ID exact lookup, delayed visibility, pending/partial hedge market orders, and reduceOnly close semantics.

**Status remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.


## 31. Audit continuation — 2026-11-14

**Source baseline reviewed:** branch head `5956c23071b61ff075393cecfa5ed3de75a07420`.  
**Audit patch commits:** `01f412a09edcc5ec23781d1b0eedbfa4b061a942` and `d8eb70d647f452744c894a3f92c5b8fb3f1dde6c`.  
The recovery-context regression added by these commits is awaiting its own CI run; do not attribute the previous green workflow to this new test.

### 31.1 Call-site inventory and exposure classification

| Path / call site | Concrete call chain | Classification | Durable PREPARED/SUBMITTING + shared fence |
|---|---|---|---|
| Spot entry | `EngineEntrySubmissionMixin._submit_entry_order` → `ExchangeOrderMixin.place_local_limit_buy` → CCXT `create_limit_buy_order`; Indodax uses `IndodaxTAPIv2.create_limit_buy_order` → `_create_order` → signed `POST /api/v2/order` | Opens spot exposure | REQUIRED; LIVE path prepares and fences before HTTP |
| Futures hedge | `EntryHedgeMixin._submit_entry_hedge_order` → `ExchangeFuturesMixin.open_global_short_market` → CCXT `create_market_sell_order`, `reduceOnly=False`, short position-side parameters | Opens/adds short exposure; latest sizing may intentionally scale above the spot fill to meet venue minimums | REQUIRED; LIVE path prepares and fences before HTTP |
| Generic create gateway | `MutationGateway.execute_create_order` → `create_order_direct` or `create_order` | Potentially exposure-increasing | REQUIRED; service must be initialized, PREPARED is committed, fence changes to SUBMITTING, ACK/rejection/unknown is persisted. No production create caller found in the reviewed call graph |
| Spot exit | `ExitOrdersMixin` → `place_local_limit_sell` → CCXT `create_limit_sell_order` | Reduces spot inventory | Deliberately outside entry STOP fence; separate exact-ID and cancel/replace reconciliation |
| Spot rollback / force-close | `RollbackMixin` / `ForceCloseLegMixin` → `place_local_market_sell` → CCXT `create_market_sell_order` | Reduces spot inventory | Deliberately outside entry STOP fence; retries only explicit HTTP 429; ambiguous transport/503 is not retried |
| Futures exit / force-close | `ExitExecutionMixin` / `ForceCloseLegMixin` → `close_global_short_market` → CCXT `create_market_buy_order`, `reduceOnly=True` | Reduces short exposure | Deliberately outside entry STOP fence; deterministic force-close ID and exact-ID recovery; unresolved/pending/partial result blocks duplicate close |
| Cancel | `CommandProcessor` → `MutationGateway.execute_cancel_order` | Cancels an existing order; not a create | Not subject to entry admission |

Additional findings:
- The reviewed `executor/venues/{indodax,mexc,okx,tokocrypto}.py` modules do not call create-order APIs directly; they provide venue formatting/lookup support. Runtime venue/account-mode certification is still open.
- `IndodaxTAPIv2._create_order` is the custom raw HTTP create boundary. It makes one request and does not wrap POST in generic retry.
- `MutationGateway.execute_create_order` has no production caller in the inspected branch. The Telegram command processor calls only `execute_cancel_order`.
- No other live exposure-increasing create call site was found in the inspected executor lifecycle. This is source-level inventory, not live venue certification.

### 31.2 Durable intent and GlobalStop API review

- Actual API signatures are `prepare_submit_attempt(...)`, `order_submit_fence(client_order_id=...)`, `request_stop(reason, source=..., metadata=...)`, and `request_stop_in_transaction(conn, reason, source=..., metadata=...)`. Spot, futures hedge and generic gateway call sites use these signatures correctly.
- The shared key is a PostgreSQL **session-level** advisory lock for the full venue request. STOP uses a conflicting transaction-level advisory lock. The committed `SUBMITTING` row survives loss of the DB session and blocks a peer even after the session lock is released.
- Intent equality already included exchange, market type, symbol, side, order type, quantity, price, pair key and amount specification. Audit found it omitted `recovery_context`; a PREPARED client ID could therefore be reused with a different parent spot-order identity. Commit `01f412a` now compares JSONB `recovery_context` as well. Commit `d8eb70d` adds a regression test for same-context reuse and changed-parent rejection.
- Non-definitive transport failures, timeouts, connection resets, malformed ACKs and ACK-persistence failures remain UNKNOWN/SUBMITTING; they are not blind-retried. Explicit venue rejection may be marked REJECTED. IP-ban STOP persistence failure retains the unresolved attempt.
- Startup uses exact client-order-ID lookup routed by market type (spot/local vs perpetual/futures). Found orders become ACKNOWLEDGED. Not-found or lookup failure is recorded as evidence only and remains globally unresolved; eventual consistency is not treated as rejection.

### 31.3 Verified test evidence after the source patch

- A first recovery-context regression run passed, but a subsequent SQL review found the production SELECT projection still omitted `recovery_context`; the original fake connection returned the full row and masked that omission. That earlier pass is not treated as proof of the database read path.
- Commit `be30fc2` adds `recovery_context` to the existing-attempt SELECT projection. Commit `df41a7c` makes the fake connection return only selected columns, so the regression fails if the production query omits the field.
- Workflow [43572374744](https://github.com/nzf210/nafaz_arb/actions/runs/43572374744), on source/test head `df41a7c`, completed successfully: all four jobs (Go, PostgreSQL schema/integration, Docker image builds, Python) passed.
- The full Python suite reported **559 passed, 2 skipped**. The dedicated PostgreSQL integration file reported **2 passed**, including the multi-process backend-disconnect/fake-venue boundary and signed operator-resolution/audit test.
- Go tests, Go race tests, Go vet, both Docker builds, migration ordering/idempotency, RLS/grants/triggers and VPS migration runner shell syntax all passed.
- The two skips are in the general Python job; the separate PostgreSQL integration job explicitly ran both integration tests against disposable PostgreSQL. Pytest reports two unknown `integration` marker warnings; these are non-failing configuration warnings.

### 31.4 Remaining release gates

- [x] Recovery-context intent equality regression, including the actual SQL SELECT projection and a projection-aware fake, passed in workflow 43572374744.
- [x] HMAC operator-resolution signature, nonce/evidence checks and audit persistence passed the disposable PostgreSQL integration test. Identity provisioning, secret custody/rotation, dual-control approval, audit retrieval and runbook remain operationally OPEN; this is shared-secret HMAC, not SSO/OIDC.
- [x] PostgreSQL multi-process backend-disconnect/fake-venue boundary passed on the source patch and final documentation head. Repeated stress/fault-boundary review and production topology validation remain OPEN; CI does not validate a real CEX.
- [ ] Run per-venue sandbox/paper probes for exact client-ID lookup visibility, delayed history consistency, pending/partial market hedge behavior, cancel/fill races and reduceOnly close semantics.
- [ ] Review the latest `scale_to_min` partial-fill policy: it can deliberately open a futures short larger than the filled spot quantity to satisfy minimum notional/contract rules. Current code logs delta imbalance; the hard-drift branch logs but does not itself close the excess. This is a strategy/risk-policy approval gate, not a STOP-fence bypass, and was not changed in this audit.
- [ ] Verify every LIVE executor instance shares the same PostgreSQL authority/DSN and the required migrations before any deployment.

**Status: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.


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


## 10. Exposure-path audit execution — 2026-11-16

**Audited baseline:** `ea44caf051de4a435c5e40a8e36e288438c86063`  
**Source/test remediation head:** `838aac5baefd0f3f96f1763ec59293445078b32e`

### 10.1 Call-site coverage

- [x] Enumerated all 100 Python executor source files for direct and indirect create-order boundaries.
- [x] Enumerated all 69 Go source files; no CEX private create-order path was found in the scanner/exchange code.
- [x] Traced spot BUY through `_submit_entry_order` → `place_local_limit_buy` → `create_limit_buy_order`.
- [x] Traced futures short SELL through `_submit_entry_hedge_order` → `open_global_short_market` → `create_market_sell_order`.
- [x] Traced generic `MutationGateway.execute_create_order` dynamic `create_order_direct/create_order`; no active production caller was found.
- [x] Traced Indodax TAPIv2 create wrappers to `_create_order` → `POST /api/v2/order`.
- [x] Classified spot limit/market SELL and futures reduceOnly BUY as de-risking; cancellation is not a create-order path.

### 10.2 Findings fixed and regression evidence

- [x] Futures `hedge_submit_started` now flips only immediately before the venue create call. PREPARED/fence failure remains pre-submit and does not trigger false exact-ID ambiguity.
- [x] Rollback no longer retries timeout, connection reset, generic internal error, system busy, or service-unavailable responses. Only explicit venue settlement rejection and explicit HTTP 429 qualify for retry.
- [x] PostgreSQL fence no longer demotes a healthy pool solely because a venue request raised TimeoutError/ConnectionResetError inside the yielded submit scope. Failed session unlock still demotes the broken pool while durable SUBMITTING remains.
- [x] De-risking proceeds under active Global STOP and treats unresolved entry as advisory. If PostgreSQL connectivity is unavailable before the de-risk POST, it can proceed without shared serialization with a CRITICAL log; LIVE entry remains fail-closed.
- [x] Fake-venue/fault-boundary regressions cover rollback timeout single-submit, futures PREPARED failure, STOP-active de-risk, PostgreSQL-unavailable de-risk, venue timeout versus DB disconnect, and durable SUBMITTING preservation.

Source/test CI: [GitHub Actions run 43825962830](https://github.com/nzf210/nafaz_arb/actions/runs/43825962830) completed successfully for `838aac5`. All four jobs passed. Python, Go/race/vet, disposable PostgreSQL schema/idempotency/RLS and multi-process disconnect integration, and Docker image jobs passed.

### 10.3 Still-open release gates

- [ ] Run venue-specific sandbox/paper contract tests for client-ID idempotency, exact-ID visibility, eventual consistency, partial/pending hedge, cancel/fill race, and reduceOnly semantics on every configured CEX.
- [ ] Complete operator identity provisioning, HMAC secret custody/rotation, dual approval, audit retrieval, and signed-resolution runbook. The current HMAC/two-evidence code tests do not close operational governance.
- [ ] Repeat PostgreSQL disconnect/fault-injection under stress and validate the actual VPS topology. Disposable CI PostgreSQL success is not VPS production sign-off.
- [ ] Approve and implement a policy for `scale_to_min` futures over-hedge/delta imbalance, including hard-drift remediation.
- [ ] Resolve schema/permission/control-row integrity failures before allowing de-risking through the fence; only recognized connectivity loss has the explicit unfenced emergency fallback.

**Release state: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.

- [x] Restrict `ABORTED` transition to PREPARED only; SUBMITTING/UNKNOWN cannot be retired by a pre-submit abort path. Regression verifies the database rejects UPDATE 0 for an unresolved attempt.

- [x] LIVE force-close spot uses a position-bound deterministic client ID, durable-required intent, and exact-ID adoption; a prior NOT_FOUND/partial/non-terminal order cannot be resubmitted with a new ID.
- [x] Required LIVE order intents require the actual Supabase/outbox registry writer; local `postgres_dsn` alone is not treated as durable order-registry storage.
- [x] Force-close cancellation requires final terminal venue status and reconciles racing entry/exit fills before force-close legs continue.
- [ ] Decide/validate the operational policy for optional best-effort de-risk intents when Supabase is disabled and Redis is the only remaining registry store; do not claim restart-safe recovery in that configuration.

## Audit execution 2026-11-17 — R-45 terminal entry recovery

**Audited baseline:** `b699ab279524a1fdecaa6325ef771e2d51c4195a`  
**Source/test remediation:** `c2dfdd1`, `685bc8f`, `dc3971c`, `214bd3b`; regression test `3d32b4a`  
**Documentation commits:** `5477201`, `bb10958`, this checklist update  
**R-45 CI:** GitHub Actions [44044178958](https://github.com/nzf210/nafaz_arb/actions/runs/44044178958) SUCCESS for `a3b4e937`; Python 711 passed / 4 skipped, disposable PostgreSQL submit-fencing integration 4 passed, and migration/schema, Go/race/vet, Docker jobs passed.

### Revalidated order boundary inventory

- [x] Spot entry BUY: `_submit_entry_order` → `place_local_limit_buy` → CCXT `create_limit_buy_order`; LIVE requires durable PREPARED/SUBMITTING and shared PostgreSQL session advisory fence.
- [x] Futures hedge SELL: `_submit_entry_hedge_order` → `open_global_short_market` → CCXT `create_market_sell_order` with `reduceOnly=False`; LIVE requires the same durable ledger/fence plus the parent-spot hedge-generation claim.
- [x] Generic mutation gateway: dynamic `create_order_direct` / `create_order`; create is blocked without Global STOP and fenced when called; no active production caller found in inspected engine orchestration.
- [x] Indodax TAPIv2: `create_limit_buy_order`, `create_limit_sell_order`, `create_market_sell_order` → `_create_order` → `POST /api/v2/order`; classification follows the caller lifecycle.
- [x] Spot limit SELL / market SELL, futures reduceOnly BUY, rollback and force-close are de-risk operations; they use the separate de-risk fence and are not rejected merely because Global STOP is active.
- [x] Cancel is not a create-order path. After cancel, the executor polls exact order state up to three times; non-terminal/not-found/unavailable results retain pending recovery and do not authorize a replacement order.
- [x] Modular venue adapters and Go scanner/exchange code were rechecked; no additional private CEX create-order call was found in the inspected current tree.

### Finding and remediation

- [x] R-45: terminal ENTRY recovery could retire an older spot order before its lifecycle fill was reconciled when a newer pending order for the same pair existed.
- [x] ENTRY records are retired only after lifecycle finalization succeeds.
- [x] A mismatched older terminal entry, missing pair context, or failed fill reconciliation is explicitly retained as `open` + `UNVERIFIED` in the recovery index via `retain_for_reconciliation`; the reason is recorded and the pair is halted in `RECONCILIATION_REQUIRED`.
- [x] The newer pending entry context is not overwritten and no hedge is submitted from the mismatched old-order context.
- [x] Fake-venue regression covers older order `501` with a partial terminal fill while newer pending order `902` exists.

### Test and CI evidence

- Earlier head `b699ab2`: GitHub Actions [43986593318](https://github.com/nzf210/nafaz_arb/actions/runs/43986593318) SUCCESS; Python 710 passed / 4 skipped; disposable PostgreSQL submit-fencing integration 4 passed; migration runner, schema/idempotency/RLS, Go/race/vet and Docker jobs passed.
- R-45 targeted regression, full Python suite, disposable PostgreSQL integration, and all five CI jobs were subsequently verified by run `44044178958`.
- No VPS PostgreSQL or real CEX sandbox contract test was performed.

### Release gates still open

- [ ] Per-venue sandbox/paper contract verification: client-ID idempotency/visibility, eventual consistency, pending/partial hedge, cancel/fill race, reduceOnly semantics.
- [ ] Operator-authenticated manual resolution governance: operator identity, HMAC key custody/rotation, dual approval, audit retrieval, runbook.
- [ ] Repeated real PostgreSQL multi-process disconnect/fault-injection and validation against the actual VPS topology; CI disposable PostgreSQL is not production-topology sign-off.
- [ ] Approve the minimum-notional overhedge/delta-drift remediation policy.
- [ ] Review the residual best-effort/Redis-only de-risk intent mode when Supabase order-registry persistence is disabled.

**Overall release state: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.
## Audit execution 2026-11-17 — R-46 recovery ACK requires order registry

**Audited baseline:** `a3b4e9374288237b31a5905d6bdbd58afd615aea`  
**Source remediation:** `c4b1012f298c77e99b215e0fe8c0ed8f2c634cd6`  
**Regression test:** `9377aa7c310a501ba56c2e915cc28affd0d7a805`  
**Positive-fixture follow-up:** `77906cf1f650dc084ec01ab4a3ea65b6909994f8`  
**R-46 CI:** GitHub Actions [44046589327](https://github.com/nzf210/nafaz_arb/actions/runs/44046589327) SUCCESS for source/test head `77906cf1`.

### Finding and change

- [x] R-46: exact-client-ID startup recovery previously treated a missing `order_registry` as a successful no-op, then marked the Global STOP submit attempt ACKNOWLEDGED.
- [x] Missing registry now raises before ACK. The recovery handler leaves the durable attempt unresolved and retains the global entry fence.
- [x] Positive exact-ID recovery test now supplies a fake registry and verifies lifecycle record persistence.
- [x] New fake-venue regression verifies that a missing registry does not ACK the submit attempt and the entry gate remains halted.

### Revalidated boundary inventory

- [x] Spot BUY and futures short SELL remain the only active executor entry create paths found; both require durable PREPARED/SUBMITTING and shared PostgreSQL session advisory fence in LIVE mode.
- [x] Indodax raw `POST /api/v2/order` remains a wrapper boundary whose exposure classification is inherited from the caller.
- [x] Generic `MutationGateway.execute_create_order` is fenced and rejects missing Global STOP; no production caller found in inspected executor orchestration.
- [x] Spot SELL, futures `reduceOnly=True` BUY, rollback, force-close and cancel remain de-risk/cancel paths; Global STOP does not reject de-risk submits. They are not reclassified as exposure-increasing entries.
- [x] Exact-ID NOT_FOUND and lookup exceptions remain unresolved; no new client ID is allocated from a negative lookup.

### Verification and release gates

- R-45 prior head: run [44044178958](https://github.com/nzf210/nafaz_arb/actions/runs/44044178958) SUCCESS; Python 711 passed / 4 skipped; PostgreSQL integration 4 passed; all five jobs passed.
- R-46 final source/test head `77906cf1`: Python 712 passed / 4 skipped / 111 warnings; disposable PostgreSQL integration 4 passed; all five CI jobs passed. Initial runs failed on two positive recovery fixtures that lacked a registry; those fixtures were corrected and the final run passed.
- Real venue sandbox/paper contract tests, operator-authenticated manual-resolution governance, repeated PostgreSQL multi-process disconnect/fault injection against the actual VPS topology, and futures minimum-notional overhedge policy remain open.

**Overall release state: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.
## Audit execution 2026-11-17 — R-47 lookup evidence classification

**Audited baseline:** R-46 source/test head `77906cf1f650dc084ec01ab4a3ea65b6909994f8`  
**Source remediation:** `3f8e2af319aebccf6cbfaa4251e233d658129c35`  
**Regression tests:** `ff6466a353dcdaf223900b656c5b77ca3398fa69`  
**Helper restoration after CI failure:** `8f2d309c7d85128c30fa041bc5efc4da261eec35`  
**CI:** [44047469831](https://github.com/nzf210/nafaz_arb/actions/runs/44047469831) SUCCESS for `8f2d309c`.

### Finding and remediation

- [x] R-47: lookup exceptions and post-lookup persistence failures were incorrectly recorded through `reconcile_submit_attempt_not_found`, producing false `last_lookup_result=NOT_FOUND` evidence.
- [x] Only a successful exact-ID lookup returning `None` now records NOT_FOUND; the attempt remains SUBMITTING/UNKNOWN and globally blocking.
- [x] Lookup timeout, unsupported lookup, malformed response, missing registry/intent, registry write failure, and ACK persistence failure now remain UNKNOWN; if annotation itself fails, the committed SUBMITTING row remains unresolved.
- [x] Fake-venue timeout and registry-writer failure regressions prove these cases are not labeled NOT_FOUND.
- [x] Exact lookup returning `None` still records NOT_FOUND but does not release the global fence.

### Verification

- Python executor suite: **714 passed, 4 skipped, 111 warnings**.
- Disposable PostgreSQL multi-process submit-fencing integration: **4 passed**.
- All five CI jobs passed: Python, Go/race/vet, schema/idempotency/RLS + PostgreSQL integration, VPS migration runner, and Docker image builds.
- An initial R-47 CI attempt caught an accidentally omitted `_group_recovered_positions` helper; it was restored in `8f2d309c` and the final run passed.
- No VPS production PostgreSQL or live CEX contract test was performed.

**Remaining gates:** per-venue sandbox/paper contracts; operator identity/HMAC governance, dual approval and runbook; repeated PostgreSQL multi-process fault injection on the actual VPS topology; and approval/remediation for futures minimum-notional overhedge/hard-drift behavior.

**Overall release state: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.

## Audit execution 2026-11-19 — R-50 spot slot reservation durability

- [x] Commit Global STOP `PREPARED` before creating a LIVE spot slot reservation.
- [x] Preserve stale slot reservations while the matching durable submit attempt is `PREPARED`, `SUBMITTING`, or `UNKNOWN`.
- [x] Preserve active client IDs during the database stale-slot sweep.
- [x] Release an aged reservation after an explicit pre-submit `ABORTED` transition or when no active ID/nonterminal submit attempt remains.
- [x] Add fake-venue ordering regression: PREPARED → reserve slot → shared fence → venue create.
- [x] Add disposable PostgreSQL regression for aged PREPARED/SUBMITTING reservations and safe ABORTED cleanup.
- [x] Source/test head `868f568d8890a133a64c6ef72993b1f844a6f455`: workflow [44492169205](https://github.com/nzf210/nafaz_arb/actions/runs/44492169205), all five jobs passed; Python **746 passed / 10 skipped**, PostgreSQL schema/integration **11 passed**, Go/race/vet, migration runner, and Docker builds passed.

### Revalidated but not closed

- [ ] Fresh exhaustive clone-wide call-site grep on the latest branch head; this run reviewed all 33 commits since `deb503d` and revalidated changed execution paths, but clone/DNS access was unavailable.
- [ ] Operator-authenticated manual resolution governance: operator identity, HMAC custody/rotation, dual approval, audit retrieval and runbook.
- [ ] Repeated real PostgreSQL multi-process disconnect/fault injection against the actual VPS topology.
- [ ] Per-venue sandbox/paper contract tests.
- [ ] Futures minimum-notional overhedge/delta-drift policy and de-risk persistence review.

**Release state remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.


### R-50 follow-up — stale PREPARED retirement is lock-coordinated

- [x] The stale slot sweeper uses `pg_try_advisory_xact_lock(FENCE_LOCK_KEY)` before automatically aborting aged PREPARED attempts.
- [x] If an entry submit/admission owns the shared session fence, stale PREPARED and its slot remain untouched.
- [x] If the fence is free, an aged PREPARED row is transitioned to ABORTED; a resumed submitter fails its PREPARED-state check before reaching the venue.
- [x] SUBMITTING/UNKNOWN are not automatically retired; their reservations remain protected.
- [x] PostgreSQL integration covers lock-held PREPARED, lock-free stale PREPARED cleanup, persistent SUBMITTING, and active caller ID protection.
- [x] Final source/test head `4e169fb3f50e9ad9693da99d07081d203402b915`: workflow [44493239020](https://github.com/nzf210/nafaz_arb/actions/runs/44493239020) passed all five jobs; Python **746 passed / 10 skipped**, PostgreSQL integration **11 passed**, Go/race/vet, migration runner, and Docker builds passed.

**Status:** R-50 source/test remediation verified in CI. Release state remains PARTIAL / NOT LIVE-CERTIFIED.


## Audit execution 2026-11-20 — R-51 / R-52

### Recovery must not infer rejection from age or missing parent

- [x] Removed automatic retirement of unacknowledged `submitting`/`pending` order records based only on age greater than 180 seconds or absence of the parent position.
- [x] Exact client-order-ID lookup returning `None` remains ambiguous; retain the order in pending recovery and halt the affected exposure scope.
- [x] Added fake-venue regression cases for an aged intent with a restored parent position and a recent intent whose parent position is absent.
- [ ] Do not add automatic age-based retirement unless a venue-specific contract proves the exact lookup is authoritative after a defined retention/consistency window.

### Local market identity must be internally consistent

- [x] Parse local symbol base/quote and compare with explicit signal metadata.
- [x] Reject contradictory or incomplete incoming market identity before admission.
- [x] Repeat the identity check inside the shared PostgreSQL submit fence immediately before the venue create request.
- [x] Treat malformed active/pending market identity on the same local venue as a reason to block new exposure, not as an unmatched market.
- [x] Corrected ETH/SOL test fixtures and added base/quote mismatch regression coverage.

### Order-create boundary revalidation

- [x] Spot BUY wrapper: `exchange_orders.py:create_limit_buy_order` — PREPARED/SUBMITTING + shared PostgreSQL session fence.
- [x] Futures short wrapper: `exchange_futures.py:create_market_sell_order` with `reduceOnly=False` — PREPARED/SUBMITTING + shared fence.
- [x] Spot limit SELL, spot market SELL, futures `reduceOnly=True` BUY remain de-risk paths and are not blocked by entry STOP.
- [x] Indodax `_create_order` raw POST remains behind the public order wrappers; lifecycle classification follows the caller.
- [x] Generic MutationGateway create rejects if Global STOP PostgreSQL fencing is unavailable; no active production caller was found in the inspected orchestration.
- [x] Modular `executor/venues/*` adapters have no direct create-order call-site in the inspected files.
- [x] LIVE engine startup and both LIVE entry submit methods reject missing PostgreSQL Global STOP service; un-fenced compatibility is limited to mock mode.

### Verification

- Source/test head: `43163e1580cd8c48a585ddeed94e81feb0202770`.
- Workflow [44698742920](https://github.com/nzf210/nafaz_arb/actions/runs/44698742920): all five jobs passed.
- Python: **754 passed, 10 skipped, 117 warnings**.
- Disposable PostgreSQL schema/integration: **11 passed**.
- Go tests/race/vet, VPS migration runner, and scanner/executor Docker builds passed.
- No production VPS database, live venue, or CEX sandbox test was performed.

**Still OPEN:** operator identity/HMAC custody and rotation, dual approval and manual-resolution runbook; repeated PostgreSQL multi-process disconnect/fault injection on the actual VPS topology; per-venue sandbox/paper contract tests; minimum-notional overhedge/delta-drift policy; and durable de-risk persistence.

**Release state: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover.


## 13. Follow-up audit — 2026-11-21 (R-53/R-54)

### Recovery venue routing
- [x] Durable submit recovery resolves the exact (exchange, market) client before exact client-order-ID lookup.
- [x] spot/local maps to the spot client; future/futures/perpetual/swap maps to the futures client.
- [x] Missing market-aware resolver/client remains UNKNOWN and keeps the global entry gate closed; no ambiguous one-argument fallback.
- [x] MEXC dual-market fake-venue regression tests cover spot and futures recovery routing.
- [x] A legacy resolver that accepts only the exchange name fails closed.

### Restored spot inventory
- [x] Required quantities are aggregated by (local_exchange, base_asset) before comparison with the venue's aggregate balance.
- [x] An insufficient aggregate balance marks all affected global symbols reconciliation-required.
- [x] Different local venues are checked independently.
- [x] Invalid/non-finite/negative quantity or balance values fail closed.

### Explicit manual de-risk exception
- [x] scripts/resolve_ai_position.py direct spot market SELL and futures market BUY (reduceOnly=True) are classified as manual de-risk only; they are not exposure-opening entry paths and are not blocked by entry Global STOP.
- [ ] Add an operator runbook and exact-client-ID recovery for ambiguous results before rerunning this one-off script. Its fixed client IDs do not by themselves prove venue idempotency.

### Latest verified CI
- Source/test head: 817eec2bafac85f2b0f242b3681cc4e06574f46b.
- Workflow [44881614430](https://github.com/nzf210/nafaz_arb/actions/runs/44881614430): all five jobs succeeded, including Python, disposable PostgreSQL integration/multi-process disconnect, Go tests/race/vet, migration-runner checks, and scanner/executor Docker builds.
- This is CI evidence only. It is not a test of the VPS production PostgreSQL topology or any live CEX contract.

Still OPEN: full clone-wide/runtime-instrumented call-site inventory; operator identity, HMAC secret custody/rotation, dual approval and runbook; repeated PostgreSQL multi-process disconnect/fault injection on the actual VPS topology; per-venue sandbox/paper exact-ID and eventual-consistency validation; minimum-notional overhedge/delta-drift policy; and durable de-risk persistence. Release status remains PARTIAL / NOT LIVE-CERTIFIED. No merge, deployment, production migration, or cutover.


## 2026-11-22 follow-up audit — durable intent and generic mutation boundary

Reviewed branch head before this follow-up: `8167cefe153e5c950e4732c9120bf2c8a0f56fa8`.

### Findings closed in this follow-up

- [x] Required LIVE order intents no longer treat an enabled GlobalStop PostgreSQL service as a substitute for the separate durable universal order-registry/outbox writer. If `supabase.enabled` is false, `_register_order_intent(required=True)` fails before the venue boundary even when `GlobalStopService.enabled` is true. Source: `203d74480ee6b4c3e984ccab1a48ebc7b9b843b4`; regression: `1e68e26f3462a4550c69e8532e9e6bc139931124`.
- [x] Generic `MutationGateway.execute_create_order` resolves the requested venue + market client and verifies its exact venue ID before creating a durable intent. Wrong venue/client routing fails before slot reservation or venue call. Source: `b69d82cfe8b354c7fc71506a74661b0c23cad6e1`; fake-client regressions: `b10ae10a910eb9f7851ca26c88847496d2698802` and `e83fa8ec1ed7fa6c057e740919732455a528ee74`.
- [x] The generic create method is explicitly entry-only. Spot SELL and futures `reduceOnly=True` are not sent through the entry STOP fence; existing production de-risk wrappers remain unchanged.

### Remaining blockers — do not mark release-ready

- [ ] Full clone-wide and runtime-instrumented inventory of every direct create-order call, CCXT wrapper, adapter, retry and recovery caller.
- [x] R-57: GlobalStopService.order_submit_fence now supplies an immutable SubmitAdmissionContext built from the durable PREPARED intent (including a SHA-256 fingerprint over amount specification and recovery context); the row is re-read under FOR UPDATE and the fingerprint must match before SUBMITTING. Legacy no-argument callbacks fail closed. The active spot entry guard validates client ID, exchange, market, symbol, side, order type, quantity, price and pair key.
- [ ] Complete R-58 recovery coverage: the PostgreSQL local-market reservation is implemented and atomically created with spot BUY SUBMITTING; verify startup backfill and legacy recovery when Redis keys and/or the process-local SQLite outbox volume are lost, then repeat on the actual VPS topology.
- [ ] Wire MutationGateway into production lifecycle only after order-registry registration, parent/position linkage, exact-ID startup recovery, and post-ACK persistence are complete. It currently has no production create caller in the inspected paths.
- [ ] Operator-authenticated manual resolution: operator identity/provisioning, HMAC secret custody and rotation, dual approval, evidence retrieval, and runbook.
- [ ] Repeated real PostgreSQL multi-process disconnect/fault injection on the actual VPS topology. Disposable PostgreSQL CI evidence does not close this requirement.
- [ ] Per-venue sandbox/paper tests for exact client-ID visibility, delayed/eventually-consistent lookup, partial/pending futures hedge, cancel/fill race, and reduceOnly close.
- [ ] Resolve minimum-notional overhedge/delta-drift policy and durable de-risk persistence under Redis/registry-writer outage.

### Test and CI evidence

- Regression tests were added for the LIVE registry gate, wrong venue rejection, exact futures-client resolution, and de-risk lane isolation.
- A local clone attempt failed with `Could not resolve host: github.com`; no local test suite could be run in this execution.
- The prior branch head `8167cefe` had no combined-status entries and the available workflow-run lookup returned no PR-triggered runs. CI for the follow-up commits is therefore **PENDING / NOT VERIFIED** until a check run is observed on the final updated branch head. Do not mark tests or CI passed based only on source commits.
- No merge, deployment, production migration, cutover, or live order was performed.

**Overall status: PARTIAL / NOT LIVE-CERTIFIED.**


## Execution update — 2026-11-23 (source/test head 8fffeda)

### Call-site review

- [x] Enumerated the branch Git tree (276 files; 102 executor Python files; 151 Python files total).
- [x] Inspected the primary spot BUY, futures short SELL, Indodax raw order endpoint, generic MutationGateway create methods, direct manual unwind script, modular venue adapters, and principal recovery/order-sync modules.
- [x] Classified spot SELL, futures reduceOnly close, rollback, force-close, and cancel as de-risk/cancel operations outside the entry STOP fence.
- [ ] Full clone-wide source grep/runtime instrumentation of every Python and indirect create-order call remains OPEN; local clone failed due DNS and targeted connector reads are not equivalent to a full local grep.

### Confirmed open items

- [x] **R-58 durable PostgreSQL reservation:** atomic claim under the shared submit fence and lifecycle release are implemented/CI-tested. [ ] Residual R-58 gate: prove Redis + outbox-loss recovery/backfill and actual VPS multi-process fault injection.
- [x] **R-57 — Generic gateway guard: FIXED (2026-11-26).** Admission callbacks receive the immutable durable-intent context; no-argument callbacks fail closed. PostgreSQL market reservation remains the canonical cross-process uniqueness authority.
- [ ] Operator-authenticated manual resolution: operator identity/provisioning, HMAC secret custody/rotation, dual approval, evidence retrieval, and runbook.
- [ ] Repeated real PostgreSQL multi-process disconnect/fault injection on the actual VPS topology; disposable CI PostgreSQL does not close this.
- [ ] Per-venue sandbox/paper contract tests for exact client-ID visibility, eventual consistency, partial/pending hedge, cancel/fill race, and reduceOnly close.

### Test/CI evidence

- Run `45000129249` on `9ba44b1a`: failed (7 failed, 782 passed, 10 skipped). Cause was permissive bare AsyncMock test clients exposing a dynamic `for_venue` attribute; source resolver's exact-client validation rejected those fakes before the test's intended lifecycle path.
- Test fixture correction: `8fffeda582f9f4b09765b22c77ffe0ecd3969f3f` uses strict venue fakes with explicit IDs.
- Workflow `45132361737` on `8fffeda`: **SUCCESS 5/5**. Python **789 passed, 10 skipped, 117 warnings**; PostgreSQL schema/integration **11 passed**; Go race + vet passed; Docker images and VPS migration-runner validation passed.
- Local clone/test was not possible (`Could not resolve host: github.com`). CI PostgreSQL is disposable and is not the actual VPS multi-process fault-injection requirement.

No production source behavior was changed in this execution; the test fixture was corrected. No merge, deployment, production migration, cutover, or live order was performed.

**Overall: PARTIAL / NOT LIVE-CERTIFIED.**


## Additional recovery boundary — R-59 (2026-11-23)

- [x] Found final-boundary fallback in `RecoveryRegistryMixin._fetch_order_by_client_id` and `_fetch_order_by_role`: unresolved exact venue client was replaced by `self.client`.
- [x] Removed default-pair fallback in LIVE recovery; missing exact spot/futures client now raises before lookup. Venue-neutral fallback remains limited to mock/paper mode.
- [x] Added fake-client regression for both spot and futures and asserted no default-client lookup occurs.
- [x] CI verified: workflow `45133454526` on `cf8edbbb` succeeded 5/5 (Python 790 passed/10 skipped; PostgreSQL 11 passed; Go race/vet, Docker, migration runner passed).


## Runtime call-site scan closeout — 2026-11-23

- [x] Scanned all 102 production `executor/*.py` files for direct and indirect create-order patterns.
- [x] Scanned all 43 non-test Go source files; no CEX create-order call-sites found.
- [x] Scanned the sole Python utility script; it contains only Tokocrypto spot SELL and OKX futures reduceOnly BUY, both de-risk-only.
- [x] Classified the complete runtime call-site set: spot BUY limit; spot SELL limit/market; futures short SELL market (`reduceOnly=False`); futures close BUY market (`reduceOnly=True`); Indodax raw `_create_order` wrappers; generic MutationGateway dynamic create; and manual de-risk script calls. Paper client is simulation-only; modular venue adapters and recovery/order-sync modules have no direct create side effects.
- [x] R-59 LIVE exact-venue fallback fix passed workflow `45133454526` (5/5 jobs; Python 790 passed, 10 skipped; PostgreSQL 11 passed; Go race/vet, Docker, migration runner passed).

Still OPEN: R-58 Redis/outbox-loss recovery and reservation backfill completeness; operator-authenticated manual resolution; real VPS multi-process disconnect/fault injection; venue sandbox contracts. Source call-site inventory is closed for this tree, but the system remains **PARTIAL / NOT LIVE-CERTIFIED**.


## 4.1 Durable local-market exposure reservation (R-58)

- [x] Add PostgreSQL executor_market_exposure_reservations with a unique active local market scope.
- [x] Create the reservation in the same transaction as spot BUY SUBMITTING, under the shared session advisory fence.
- [x] Derive the reservation scope from the durable PREPARED intent, not from Redis or caller-only metadata.
- [x] Retain the reservation on ACK, partial fill, UNKNOWN, NOT_FOUND, ACK persistence failure, and DB disconnect.
- [x] Release on definitive rejection of the exact spot BUY intent.
- [x] Release after verified exit/force-close confirms both spot and futures flat; keep spot SELL/futures reduceOnly/cancel/rollback/force-close outside entry STOP admission.
- [x] Startup backfill active PostgreSQL positions, unresolved spot BUY attempts, open spot BUY order-registry rows, and Redis-restored state; conflict or incomplete evidence fails startup closed.
- [x] Run the multi-process reservation/disconnect test against disposable CI PostgreSQL; workflow `45568229845` passed (12 integration tests). Actual VPS-topology fault injection remains open.
- [ ] Repeat DB disconnect/fault injection against the actual VPS PostgreSQL topology and verify reservations remain after backend termination.
- [ ] Prove recovery of legacy positions when both Redis state and local SQLite outbox are unavailable; until then, keep this as an operational blocker.

**R-58 status:** implementation and disposable-PostgreSQL integration are CI-verified on baseline head `bfc69454`; not closed for production until actual VPS-topology fault injection and legacy/outbox-loss recovery are verified.


## 2026-11-25 follow-up — R-60/R-61

- [x] Disable generic futures BUY/SELL exposure-increasing creates before PREPARED or venue I/O. Futures entries must pass through `EntryHedgeMixin` and its parent-fill/hedge-generation claim.
- [x] Keep spot SELL, futures reduceOnly close, cancel, rollback, and force-close outside entry STOP admission.
- [x] Make definitive submit rejection and its exact client-ID market-reservation release atomic in one PostgreSQL transaction.
- [x] Add fake-connection fault injection: reservation-release failure rolls back the REJECTED transition; successful release commits both state changes.
- [x] Replace generic gateway's no-argument pre_submit_guard with the intent-scoped SubmitAdmissionContext contract and fail-closed legacy-callback regression (R-57).
- [ ] Complete operator identity/provisioning, HMAC secret custody/rotation, dual approval, audit retrieval, and runbook.
- [ ] Repeat multi-process disconnect/fault injection against the actual VPS PostgreSQL topology; disposable CI PostgreSQL is not production-topology sign-off.
- [ ] Complete per-venue sandbox/paper exact-client-ID visibility/idempotency, delayed lookup consistency, pending/partial hedge, cancel/fill race, and reduceOnly tests.
- [ ] Resolve minimum-notional overhedge/delta-drift policy and durable de-risk persistence when Redis/registry writers are unavailable.

Source/test head `6d211b0d` passed workflow [45571240202](https://github.com/nzf210/nafaz_arb/actions/runs/45571240202), **5/5 jobs**: Python **811 passed / 11 skipped / 11 warnings**, disposable PostgreSQL integration **12 passed**, Go tests/race/vet, Docker builds, and migration-runner checks. Documentation head `45910f22` also passed workflow [45571374728](https://github.com/nzf210/nafaz_arb/actions/runs/45571374728), **5/5 jobs**.

**Overall status remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover is authorized by this checklist.


## 2026-11-25 follow-up — R-62 manual de-risk retry

- [x] Confirmed the utility's two direct create calls are risk-reducing only: Tokocrypto spot market SELL and OKX futures market BUY with `reduceOnly=True`.
- [ ] Add exact-client-ID lookup/adoption before any rerun after ambiguous utility submission; verify Tokocrypto/OKX idempotency and lookup eventual consistency in sandbox.
- [ ] Keep manual de-risk operations outside entry STOP fencing. Until R-62 closes, inspect venue state before rerunning the utility after timeout/lost ACK.
- [ ] Bind signed manual resolution to provisioned operator identity, dual approval, HMAC secret rotation/custody, and auditable runbook. The current payload operator ID is not independently authenticated; `acknowledge_resume` accepts a plain string and has no production command caller.

**Verification:** source/test head `6d211b0d` passed workflow `45571240202`; documentation head `45910f22` passed `45571374728`. The current documentation-only commit will trigger a new workflow; no new source changes are included in this update.

**Overall status remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover.

## 2026-11-26 follow-up — R-57 intent-scoped admission contract

- [x] GlobalStopService.order_submit_fence reads the durable PREPARED row under the shared session advisory lock and constructs immutable SubmitAdmissionContext from its persisted fields.
- [x] The context carries client order ID, exchange, market type, symbol, side, order type, quantity, price, pair key, and a SHA-256 fingerprint covering amount specification and recovery context.
- [x] The callback runs outside the PostgreSQL transaction but while the session lock is held; the intent is then re-read FOR UPDATE and the full context/fingerprint must still match before PREPARED -> SUBMITTING.
- [x] The live spot-entry guard checks every scope field against the active entry and then checks active/pending pair state. A legacy no-argument callback raises and leaves the attempt PREPARED.
- [x] Generic MutationGateway fake-venue coverage now uses a scoped callback. No production create caller for the generic gateway was found; this change closes the loose API contract, not a claim that the gateway is the sole mutation boundary.
- [ ] R-58 Redis/outbox-loss recovery and reservation backfill completeness remain open. Operator-authenticated manual resolution, repeated VPS PostgreSQL fault injection, and per-venue sandbox contracts remain release gates.

**Overall status remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.

### Verification — R-57 scoped admission source/test head

Source/test commit `a5d7c05f8a217c565a91dc007874dcb1e83c4f79` passed GitHub Actions workflow [45777304013](https://github.com/nzf210/nafaz_arb/actions/runs/45777304013), **5/5 jobs SUCCESS**. Python executor suite: **812 passed, 11 skipped, 11 warnings**. Disposable PostgreSQL schema/integration job: **12 passed**, including the real PostgreSQL multi-process submit-disconnect scenario. Go tests, Go race tests, Go vet, scanner/executor Docker builds, and isolated VPS migration-runner validation all passed. The pytest warnings are unregistered `integration` marks; no test failed. This is CI evidence, not repeated testing against the actual VPS PostgreSQL topology or real CEX sandbox certification.


## 2026-11-27 follow-up — R-63 pre-submit hedge rollback boundary

- [x] Found a pre-submit failure bug in `EntryHedgeMixin._execute_entry_hedge`: its exception handler referenced local `hedge_coid`, which is assigned only after `_submit_entry_hedge_order` returns. A STOP/PREPARED/database failure after acquiring a durable hedge claim but before the venue request could therefore raise `UnboundLocalError` while trying to abandon the claim, preventing the existing risk-reducing spot rollback from running.
- [x] Resolve the claim client ID from `order_info.pending_hedge_client_order_id`, which is persisted by the claim owner before pre-submit validation/ledger work.
- [x] Clear the prior generation's claim key at the start of each new hedge attempt so a pre-claim failure cannot abandon a stale generation.
- [x] Make claim abandonment best-effort and log a failed release without suppressing the spot rollback. If PostgreSQL cannot persist ABANDONED, the durable CLAIMED row remains conservative/blocking for reconciliation.
- [x] Add fake-claim regressions for correct ID adoption, stale-claim isolation, and PostgreSQL failure while ensuring rollback still executes.
- [x] Source/test head `70507e392129ffb6cad1f1afc7637c99d7a793b3` verified by workflow [45957394891](https://github.com/nzf210/nafaz_arb/actions/runs/45957394891): **5/5 jobs SUCCESS**. Python **815 passed, 11 skipped, 11 warnings**; disposable PostgreSQL integration **12 passed**; Go tests/race/vet, Docker builds, and isolated migration-runner checks passed. This is CI evidence, not actual VPS-topology or CEX sandbox certification.

This change does not create or retry a futures order. It only repairs the pre-submit error path and preserves the existing spot SELL rollback/de-risk path. It does not move rollback behind the entry STOP fence.

**Remaining gates are unchanged:** operator-authenticated manual resolution, actual VPS PostgreSQL multi-process disconnect/fault injection, Redis/outbox-loss backfill proof, per-venue exact-ID/idempotency/eventual-consistency contracts, and minimum-notional overhedge/delta-drift policy.

**Overall status remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.


## 2026-11-28 follow-up — pre-submit hedge outage and de-risk availability

- [x] Separate a DB-confirmed peer-owned hedge claim (None) from PostgreSQL pool/connection/claim-transaction failure (HedgeClaimUnavailableError).
- [x] On claim-authority failure before the futures venue boundary, do not submit futures; persist the deterministic claim key in failure detail, retain the active market reservation, mark the pair RECONCILIATION_REQUIRED, and halt its entry scope.
- [x] Preserve peer-contention and ambiguous-claim behavior: do not duplicate the futures hedge or automatically roll back spot while a peer may already own/submit the hedge; require exact claim-row/client-ID reconciliation first.
- [x] Distinguish peer-owned claim wait from minimum-notional wait_until_covered in runtime state/logging.
- [x] Fail closed when LIVE Global STOP/hedge-claim authority is missing or disabled; do not fall through to a legacy hedge ID.
- [x] Keep risk-reducing spot SELL, futures reduceOnly close, rollback, and force-close outside entry STOP admission.
- [x] Treat missing Global STOP singleton and asyncpg schema/grant failures while acquiring the optional de-risk advisory fence as unavailable serialization; proceed unfenced with a critical log.
- [x] Preserve venue/caller exceptions inside the de-risk fence, including timeout/lost ACK, for exact-client-ID reconciliation; invalid client order IDs remain rejected.
- [ ] Verify current source/test head 35b06ee7c073c669341745e3e520bf938872dbfe in GitHub Actions and record the full Python/PostgreSQL/Go/Docker results. The prior workflow 45957800613 predates these changes and is not proof for this head.
- [ ] Repeat PostgreSQL multi-process disconnect/fault injection against the actual VPS topology; disposable CI PostgreSQL is not production-topology sign-off.
- [ ] Close operator identity/provisioning, dual approval, HMAC secret custody/rotation, audit retrieval, and manual-resolution runbook.
- [ ] Prove Redis/local-SQLite-outbox loss recovery and startup reservation backfill before any replica becomes READY.
- [ ] Complete per-venue sandbox exact-client-ID idempotency, visibility/eventual-consistency, partial-fill, cancel/fill-race, and reduceOnly contract tests.
- [ ] Close manual de-risk exact-client-ID retry, minimum-notional overhedge/delta-drift, and durable post-close state persistence.

**R-64/R-65 status:** source and regression-test changes are committed; CI is pending/unverified for the current head. Latest prior verified workflow 45957800613 passed 5/5 on the pre-change documentation head a4a6af72; it must not be reused as a pass claim for this head.

**Overall status remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.

## 2026-11-29 re-audit — R-66 implementation and residual gates

- [x] Confirmed `HedgeIntentClaimService.list_unresolved_claims(limit=1000)` enumerates persisted `CLAIMED`/`SUBMITTED` rows with stored exact hedge client ID and full parent/futures identity.
- [x] Confirmed `Engine.initialize()` invokes submit-attempt reconciliation and hedge-claim reconciliation before runtime listeners/signals are started; any unresolved result leaves the global entry gate blocked.
- [x] Confirmed hedge recovery routes through exact `for_venue(futures_exchange, "futures")` and exact stored client order ID; no configured/default venue fallback.
- [x] Confirmed attempt identity checks include exchange, futures market type, symbol, SELL/MARKET, claim key, hedge client ID, and parent Spot exchange/order/client IDs.
- [x] Confirmed found orders are persisted to the durable order registry before ACK adoption; full fill can confirm; terminal zero-fill rotates the claim ID; partial terminal fill and evidence mismatch remain unresolved.
- [x] Confirmed NOT_FOUND is only recorded as lookup evidence and never releases the claim.
- [ ] Return peer-owned claim metadata (including stored exact client ID) to the waiting runtime instead of only `None`; preserve no-duplicate/no-rollback behavior.
- [ ] Run claim reconciliation even when normal startup recovery is incomplete, while keeping entry blocked; ensure missing parent registry never causes adoption/release. Current code skips claim enumeration when normal recovery returns false, but remains fail-closed.
- [ ] Add regression tests for: claim row without submit-attempt row (both NOT_FOUND and order-found); missing exact futures client; timeout/transport failure; malformed or wrong-client-ID response; missing parent order-registry record.
- [ ] Add PostgreSQL commit-success/response-loss fault boundary followed by process restart, and verify exact stored client ID is reconciled without a second create-order.
- [ ] Persist and validate a dedicated `reduce_only` field in durable submit intent; adapter must assert `False` for futures short entry and `True` for futures close.
- [ ] Complete operator identity provisioning/authentication, dual approval, HMAC secret custody/rotation, audit retrieval, and signed manual-resolution runbook.
- [ ] Repeat PostgreSQL multi-process disconnect/fault injection on the actual VPS topology; disposable CI PostgreSQL remains supporting evidence only.
- [ ] Prove Redis + local SQLite outbox loss recovery/backfill and per-venue exact-ID idempotency/eventual-consistency contracts.
- [ ] Complete manual de-risk exact-client-ID adoption before rerunning `scripts/resolve_ai_position.py` after ambiguous outcomes.

### R-65 de-risk availability revalidation

- [x] Entry STOP and optional de-risk serialization use separate advisory-lock keys.
- [x] De-risk validates a stable client order ID before attempting the optional lock.
- [x] Database/lock-authority failure while entering the optional de-risk fence permits Spot SELL, Futures `reduceOnly=True` close, rollback, and force-close to proceed unfenced with a critical log.
- [x] Exceptions inside the venue call, including timeout/lost ACK, propagate unchanged for exact-ID reconciliation.
- [ ] Manual utility exact-ID retry and per-venue reduceOnly/spot-balance sandbox contracts remain open.

### Verification record — current branch

- Source/test head inspected before documentation commits: `9f7f0c99063b3439799ef664402d35d4803b61d7`; subsequent commits in this run are documentation-only; use the current branch ref for the latest docs head.
- Source now contains `_reconcile_durable_hedge_claims()`; the earlier 2026-11-28 checklist statement that no claim enumeration existed is superseded.
- `tests/test_hedge_claim_recovery.py` currently contains six startup-reconciliation tests. Additional fault cases listed above are not yet covered.
- GitHub combined commit status returned no status contexts; the connected workflow reader exposes PR-triggered runs only. `.github/workflows/test.yml` declares push triggers for `feat/**`, but no push-run result was retrievable in this execution. No CI PASS is claimed.
- Local clone/test attempt failed because `github.com` could not be resolved. No tests were run in this execution.

**R-66: implementation present; additional fault tests and real-VPS proof OPEN. Overall: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order.


## 2026-11-30 checklist — R-67 explicit reduceOnly intent

- [x] Add nullable `reduce_only` column to `executor_submit_attempts` via additive migration; leave legacy rows NULL.
- [x] Require spot/local fenced intents to store NULL.
- [x] Require futures/perpetual entry intents to store explicit boolean FALSE; reject missing, TRUE, non-boolean, and unsupported market values.
- [x] Bind the flag into client-ID idempotency comparison and SubmitAdmissionContext fingerprint/re-read.
- [x] Pass explicit FALSE from futures hedge and explicit NULL from spot entry/generic spot gateway.
- [x] Fail closed during unresolved futures submit and hedge-claim recovery when legacy intent lacks explicit FALSE.
- [x] Add fake-DB regression tests and a real PostgreSQL migration/persistence integration test.
- [x] **CI evidence (2026-11-30):** source/test head `50b5545f8f07ee0fe230e80b8094d79b05f2df08`, GitHub Actions run [46378078440](https://github.com/nzf210/nafaz_arb/actions/runs/46378078440) completed **5/5 jobs successfully**. Python: **835 passed, 12 skipped, 12 warnings**. Disposable PostgreSQL schema/integration: **13 passed, 12 warnings**, including the multi-process disconnect test and the new reduce_only persistence test. Go tests, Go race tests and go vet passed. Scanner/executor Docker builds passed. The migration-runner job applied/replayed all 17 migrations only against its isolated CI Docker PostgreSQL and verified backup/restore; no production database was touched.
- [ ] Reconcile any pre-existing unresolved futures rows with NULL using exact venue evidence and authenticated operator resolution. Never bulk-backfill.
- [ ] Keep all de-risking operations independent from the entry STOP fence.
- [ ] Complete operator-authenticated manual resolution, dual approval/HMAC custody, and VPS-topology PostgreSQL multi-process disconnect/fault-injection.
- [ ] Complete full runtime call-site instrumentation and per-venue exact-ID idempotency/eventual-consistency certification.

**R-67 implementation status:** committed; CI 5/5 passed on source/test head `50b5545f8f07ee0fe230e80b8094d79b05f2df08` (run [46378078440](https://github.com/nzf210/nafaz_arb/actions/runs/46378078440)). **Overall: PARTIAL / NOT LIVE-CERTIFIED.**


## 2026-11-30 checklist — R-68 entry intent shape enforcement

- [x] Re-scan all 102 Python executor files and all 43 production Go files for direct/indirect create-order paths; classify wrappers and manual unwind separately.
- [x] Require spot/local BUY LIMIT/MARKET with reduce_only NULL in Global STOP PREPARED and SUBMITTING.
- [x] Require futures/perpetual SELL MARKET with explicit reduce_only FALSE.
- [x] Reject generic futures BUY, futures SELL LIMIT, spot SELL, reduceOnly=True and unsupported market types from the entry ledger before PREPARED.
- [x] Revalidate order shape after locked intent re-read inside the shared PostgreSQL session fence.
- [x] Require the same futures order shape during startup unresolved-submit reconciliation.
- [x] Fake venue tests verify MEXC/OKX futures entry sends reduceOnly FALSE and futures close sends reduceOnly TRUE.
- [x] **R-68 CI evidence (2026-11-30):** source/test head `98e15de947bc7ea0e265b269f271a300ec8425cc`, GitHub Actions run [46378939346](https://github.com/nzf210/nafaz_arb/actions/runs/46378939346) completed **5/5 jobs successfully**. Python: **837 passed, 12 skipped, 12 warnings**. Disposable PostgreSQL schema/integration: **13 passed, 12 warnings**. Go tests, Go race tests and go vet passed. Scanner/executor Docker builds passed. The migration-runner test applied/replayed migrations only in its isolated CI Docker PostgreSQL; no production database was touched.
- [ ] Runtime instrumentation across all deployed processes/configurations.
- [ ] Venue sandbox contract proof for client-ID idempotency and eventual consistency.
- [ ] Operator-authenticated exact-ID manual resolution and manual de-risk retry.
- [ ] Real VPS PostgreSQL multi-process disconnect/fault-injection repetition.
- [ ] Evidence-based resolution of legacy futures submit rows with NULL reduce_only; never bulk-backfill.

**R-68 status:** implemented and CI-verified. **Overall: PARTIAL / NOT LIVE-CERTIFIED.**



## 2026-12-01 checklist — R-69 HTTP 503 ambiguity and inventory re-check

- [x] Re-scan 102 Python executor files and the single manual-unwind Python script for direct/indirect create-order boundaries.
- [x] Scan all 43 production Go files (69 Go files total including 26 tests); no Go production create-order endpoint/caller found.
- [x] Confirm active spot BUY and futures SELL hedge use durable PREPARED/SUBMITTING, immutable intent, and the shared PostgreSQL session advisory fence.
- [x] Confirm the generic create gateway has no production create caller in the current branch; the Telegram command processor uses cancel only. Generic futures creates remain disabled.
- [x] Confirm modular executor/venues/* files contain no direct create-order call; Indodax raw POST remains centralized in IndodaxTAPIv2._create_order.
- [x] Re-check exit/de-risk boundaries: spot SELL limit/market, futures BUY reduceOnly=True, rollback, force-close, and manual unwind remain outside entry STOP admission. No de-risk operation was moved behind entry STOP.
- [x] **R-69 fixed:** HTTP 503 with a "Too Many Requests" body is no longer treated as explicit HTTP 429. Entry/gateway classifiers keep it ambiguous; the shared retry predicate does not repeat it.
- [x] Add regression tests for generic and Indodax 503 ambiguity, explicit 429 preservation, generic gateway UNKNOWN behavior, and no blind retry.
- [x] **Source/test CI (2026-12-01):** head 524d8f2e1c384ec7b7538fa706ede6a99cb1aff3, workflow [46604114875](https://github.com/nzf210/nafaz_arb/actions/runs/46604114875), **5/5 jobs SUCCESS**. Python 840 passed / 12 skipped / 12 warnings; disposable PostgreSQL integration 13 passed / 12 warnings; Go tests/race/vet, Docker builds, and isolated migration-runner validation passed.
- [ ] Complete operator identity binding for manual resolution and resume; current shared HMAC secret/payload operator ID is not independent identity authentication. Add dual approval, secret custody/rotation, and an operational runbook.
- [ ] Complete exact-client-ID adoption for scripts/resolve_ai_position.py before any retry after ambiguous outcomes.
- [ ] Complete runtime instrumentation across every deployed process and venue configuration.
- [ ] Complete per-venue sandbox proof for client-ID idempotency, delayed visibility/eventual consistency, partial/pending orders, cancel/fill races, and reduceOnly close semantics.
- [ ] Prove Redis + local SQLite outbox-loss recovery and startup reservation backfill.
- [ ] Resolve legacy unresolved futures submit rows with reduce_only=NULL only through exact venue evidence and authenticated operator resolution; never bulk-backfill.
- [ ] Repeat the real PostgreSQL multi-process disconnect/fault-injection scenario on the actual VPS topology; the disposable CI PostgreSQL test passed but is not a VPS-topology sign-off.
- [ ] Close minimum-notional overhedge/delta-drift policy and durable post-close state persistence.

**R-69 status: FIXED AND CI-VERIFIED. Overall: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.

## 2026-12-01 follow-up — R-69 post-submit classification regression

- [x] Re-trace spot entry, futures hedge, and generic gateway after the venue create boundary.
- [x] Confirm HTTP 503 is vetoed by `is_ambiguous_http_503()` before definitive exception-type/message classification.
- [x] Confirm spot/futures submit attempts remain SUBMITTING/UNKNOWN after ambiguous 503; exact-client-ID lookup is required and NOT_FOUND does not authorize a new client ID.
- [x] Confirm the generic gateway retains its slot and returns SUBMISSION_UNKNOWN on HTTP 503.
- [x] Confirm Indodax emits `IndodaxRateLimitError(code="http_503")` and the shared classifier treats it as ambiguous.
- [x] Clarify that `_is_entry_rate_limited()` is a cooldown/reporting helper; it does not retire a post-submit attempt or retry create-order.
- [x] Add a fake CCXT-style `RateLimitExceeded(status=503)` regression while preserving explicit `status=429` rejection behavior (commit `929efbbb93b66a95d28bc4346e6c5d78fd133872`).
- [x] Verify parent source/test head `524d8f2e1c384ec7b7538fa706ede6a99cb1aff3`: workflow [46604114875](https://github.com/nzf210/nafaz_arb/actions/runs/46604114875), all five jobs successful.
- [ ] Verify CI for the added regression commit `929efbbb`; parent workflow is not evidence for this commit.
- [ ] Complete operator-authenticated manual resolution/dual approval and HMAC secret custody/rotation.
- [ ] Complete manual de-risk exact-client-ID adoption before retry.
- [ ] Complete runtime instrumentation and per-venue sandbox idempotency/eventual-consistency proof.
- [ ] Complete Redis + local SQLite outbox-loss recovery/backfill.
- [ ] Repeat PostgreSQL multi-process disconnect/fault-injection against the actual VPS topology.
- [ ] Resolve legacy unresolved futures attempts with `reduce_only=NULL` only from exact venue evidence and authenticated operator resolution.

No additional create-order bypass was proven in this follow-up; no source or de-risk behavior was changed. **Overall: PARTIAL / NOT LIVE-CERTIFIED.**

## 2026-12-01 — R-70 ambiguous hedge NOT_FOUND must not authorize Spot rollback

- [x] Identify the recovery path: `_execute_entry_hedge()` → `_verify_ambiguous_hedge_absent()` → `_rollback_hedge_failure()`.
- [x] Fix the unsafe case where a single exact futures client-ID NOT_FOUND plus an empty position snapshot authorized automatic Spot SELL rollback.
- [x] Keep NOT_FOUND unresolved immediately; retain the durable submit attempt, hedge-generation claim, and market reservation.
- [x] Permit automatic rollback only when the exact futures order is found terminal with zero fill and the futures position is independently confirmed flat.
- [x] Preserve independent Spot SELL, Futures reduceOnly close, cancel, manual unwind, and force-close paths outside entry STOP. Only automatic rollback after an ambiguous futures submit is withheld.
- [x] Add fake-venue regression for NOT_FOUND + flat position.
- [x] Add fake-venue regression for exact terminal zero-fill + flat position (rollback remains allowed).
- [x] Add fake-venue regression for an open order + flat position (rollback remains blocked).
- [x] Commit source `c2b348f055847d2c6f14f7bcec2354c13330f5c3` and tests `62f06a3a7f37826aa45ad064265e84966dfb5a63`.
- [ ] Run targeted tests and full Python suite on the R-70 head; local clone was blocked by DNS and no CI result for these commits is yet verified.
- [ ] Verify the latest push-triggered GitHub Actions result; parent workflow [46604114875](https://github.com/nzf210/nafaz_arb/actions/runs/46604114875) passed 5/5 but predates R-70.
- [ ] Complete operator-authenticated manual resolution, manual de-risk exact-ID retry, runtime call-site instrumentation, venue sandbox idempotency/eventual-consistency proof, Redis/outbox-loss recovery, and actual-VPS PostgreSQL multi-process fault injection.

**R-70 status: FIX COMMITTED / TESTS COMMITTED / CI UNVERIFIED. Overall: PARTIAL / NOT LIVE-CERTIFIED.**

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


## 2026-12-03 scheduled follow-up — targeted critical-path re-trace

- [x] Confirmed branch HEAD is `9a228d8fe6620daa38bb903bddc227c262f34ba3`; the branch ref has not advanced since the R-71 documentation commit.
- [x] Re-read the live branch implementations of `executor/rollback.py`, `executor/entry_hedge.py`, `executor/global_stop.py`, `executor/derisk_fence.py`, and `scripts/resolve_ai_position.py`.
- [x] Reconfirmed R-70/R-71 behavior: a single exact-client-ID NOT_FOUND remains unresolved; only an exact matching canceled/cancelled/rejected/expired order with explicit finite zero fill plus independently verified flat futures position can authorize the guarded Spot rollback. `closed`/`filled`, missing/null/malformed fill, wrong client ID, lookup error, open/partial order and uncertain position remain blocked.
- [x] Reconfirmed the entry submit fence requires PostgreSQL, a stable client ID, durable PREPARED intent, shared session advisory lock, locked intent re-read, STOP check and SUBMITTING transition before yielding to the venue request. PostgreSQL unavailability blocks create-order.
- [x] Reconfirmed the separate de-risk fence intentionally does not apply entry STOP or block on unresolved entry; it uses a distinct advisory key. If PostgreSQL serialization is unavailable, it raises an explicit error stating de-risk may proceed unfenced. This is retained as an emergency risk-reduction policy, not treated as an entry bypass; duplicate-close/idempotency risk remains a separate operational concern.
- [ ] The manual utility `scripts/resolve_ai_position.py` still sends fixed-client-ID Tokocrypto SELL / OKX reduceOnly BUY requests before exact-client-ID lookup on rerun. This is a known de-risk retry/idempotency gap. It was not modified because it is a risk-reducing sequence and changing close ordering/retry semantics requires dedicated exposure-impact tests.
- [ ] This execution did not complete a fresh line-by-line content scan of every Python and Go source file or all indirect raw-HTTP dispatches. The repository tree contains 170 Python/Go files under executor/scripts/internal; the full content-fetch scan was not completed. Do not mark the global call-site inventory closed based on this targeted re-trace.
- [x] Verified push workflow for current branch HEAD `9a228d8fe6620daa38bb903bddc227c262f34ba3`: run [46833586704](https://github.com/nzf210/nafaz_arb/actions/runs/46833586704) completed successfully, 5/5 jobs. This verifies the existing R-71 head, not new source changes in this execution.

**This execution:** no source or test changes; no new proven entry create-order bypass found in the targeted critical-path re-trace. Full call-site audit, operator-authenticated manual resolution, manual de-risk exact-ID adoption, per-venue idempotency/eventual-consistency certification, and actual-VPS PostgreSQL multi-process fault injection remain OPEN. **Overall: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.


## 2026-12-04 verification update

The current branch push workflow [47061201080](https://github.com/nzf210/nafaz_arb/actions/runs/47061201080), associated with documentation head `55ba8f7266d7e949d4c384c594b8c63f52eac9a0`, completed successfully with all five jobs: Python, Go, PostgreSQL schema/integration, Docker images, and VPS migration-runner validation. The database tests and migration-runner checks used isolated disposable CI PostgreSQL containers; they are not production-VPS fault-injection sign-off and no production migration was run. Source/test behavior remains at the previously verified R-70/R-71 implementation; no source or test change was made in this execution. Full call-site inventory, independently authenticated operator resolution, manual de-risk exact-ID adoption, per-venue certification, outbox-loss recovery, legacy intent adjudication, and actual-VPS PostgreSQL fault injection remain OPEN. **PARTIAL / NOT LIVE-CERTIFIED.**


## 2026-12-05 execution record — branch-head verification and order call-site trace

- [x] Read the live branch ref: pre-update HEAD was `2d8bd0958de4570f1cd9fbe2fe47c87b08c4c916`. Earlier references to `55ba8f72` as current HEAD were stale and are superseded by this record.
- [x] Verify push workflow for that exact HEAD: [run 47287747186](https://github.com/nzf210/nafaz_arb/actions/runs/47287747186), completed successfully, 5/5 jobs (Python, PostgreSQL schema/integration, VPS migration-runner validation, Go, Docker images). Python log: 849 passed, 12 skipped, 12 warnings.
- [x] Confirm the PostgreSQL job ran its multi-process submit-disconnect test and schema checks in disposable CI containers.
- [x] Trace critical spot entry from `EngineEntrySubmissionMixin` through `place_local_limit_buy` to the local CCXT create method; PREPARED and the shared submit fence surround the venue request in the fenced path.
- [x] Trace futures hedge from `EntryHedgeMixin` through `open_global_short_market` to futures `create_market_sell_order`; intent is `reduceOnly=False`, with durable claim and shared submit fence in the GlobalStop path.
- [x] Trace generic MutationGateway create path; durable ledger/fence required, generic futures create rejected.
- [x] Classify spot SELL and futures `reduceOnly=True` BUY as de-risk/exit operations, not entry STOP operations.
- [x] Trace Indodax raw POST adapter boundary and document that the caller's lifecycle supplies the entry/de-risk classification.
- [ ] Exhaustively inspect all 170 Python/Go source files and every dynamic/raw-HTTP order dispatch. This was not completed in this execution; call-site audit remains OPEN.
- [ ] Close residual no-GlobalStop compatibility branches against any alternate LIVE invocation. Normal LIVE startup rejects missing GlobalStop, but direct internal invocation outside the normal bootstrap was not exhaustively ruled out.
- [ ] Operator identity independently authenticated, authorized, and dual-approved for manual resolution.
- [ ] Manual de-risk exact-client-ID adoption and retry/partial-close tests.
- [ ] Venue-specific idempotency and eventual-consistency certification.
- [ ] Redis/SQLite outbox-loss and legacy intent recovery.
- [ ] Real production-VPS PostgreSQL multi-process disconnect/fault injection (CI disposable PostgreSQL is not equivalent).

No source, test, or migration file changed in this execution. No new production-path bypass was proven in the targeted trace. No local test command was run; the exact pre-update branch HEAD has the verified CI result above. Overall remains **PARTIAL / NOT LIVE-CERTIFIED**. No merge, deployment, production migration, cutover, or live order.


## Execution record — 2026-12-06

### Branch and CI verification

GitHub branch API returned `feat/v2-bootstrap-config-stop-fencing` at `088f6cc1c76b312d2672aff03e1bfd64be99db47`. This supersedes inconsistent branch HEAD references in prior prose. Push workflow run `47493796525` was fetched against that exact SHA and completed successfully with 5/5 jobs: `docker-images`, `python`, `vps-migration-runner`, `go`, and `supabase-schema`. The PostgreSQL job completed the step named “Exercise real PostgreSQL multi-process submit disconnect”. This is an isolated CI PostgreSQL environment, not the actual VPS. The Python job succeeded; no numeric pytest count is asserted in this record.

### Source checks performed

- `executor/engine_entry_submission.py`: LIVE spot BUY requires GlobalStop; durable intent/fence surrounds venue submission. Ambiguous submit performs exact client-ID lookup; unverified result remains unresolved. ACK persistence failure halts entry and leaves the durable attempt blocking.
- `executor/entry_hedge.py`: LIVE futures hedge requires enabled GlobalStop and hedge claim service; durable intent is perpetual SELL MARKET, `reduce_only=False`; submit is fenced. The no-GlobalStop branch is currently mock-only due to the preceding LIVE guard.
- `executor/engine.py`: LIVE initialization rejects missing GlobalStop and starts PostgreSQL authority before recovery/readiness.
- `executor/global_stop.py`: PREPARED reuse compares core intent, amount_spec and recovery_context.
- `executor/derisk_fence.py`: de-risk may continue without DB serialization if fence acquisition fails, with CRITICAL audit logging. This is deliberate protection of existing exposure, but concurrent de-risk remains a separate risk.
- Spot entry cooldown classification still includes a generic `http_503` marker, while definitive rejection correctly excludes ambiguous HTTP 503. Current submit handling retains unresolved state and does not establish a blind retry. Treat as classification/cooldown inconsistency pending focused tests, not as a proven duplicate-order bypass.

### Audit coverage and acceptance gates

This execution did not complete a full transitive audit of every direct/indirect create-order, dynamic venue adapter, raw HTTP mutation and optional runtime wiring across the entire repository. Keep call-site inventory OPEN. Also OPEN: operator-authenticated manual resolution/dual approval/key custody; actual VPS PostgreSQL multi-process disconnect/fault injection with venue request active; venue-specific idempotency and eventual-consistency probes; manual de-risk exact-ID adoption and concurrent unwind tests; outbox-loss recovery; legacy nullable reduce_only adjudication.

No source, test, or migration files were changed in this execution. No merge, deployment, production migration or cutover. Overall status remains PARTIAL / NOT LIVE-CERTIFIED.

## 2026-12-07 execution record — definitive rate-limit classification

- [x] Verified actual branch ref before source changes: `28c6f996fca7e2ff2df339f6ee5f73c9c6455fdb`.
- [x] Found and corrected the spot-entry cooldown classifier: generic HTTP 503 / “rate limit” / “too many requests” text no longer overrides the shared definitive rejection predicate.
- [x] Added a focused regression: HTTP 429 must classify as explicit rate-limit; HTTP 503 with “Too Many Requests” wording must remain ambiguous.
- [ ] Local pytest execution not performed; verify push CI for the final docs HEAD before marking this test passed.
- [ ] No submit retry, durable ledger, STOP fence, futures hedge, or exit/de-risk semantics changed by this patch.
- [ ] Full 170-file Python/Go transitive call-site and raw HTTP mutation audit remains OPEN; this execution used targeted source inspection plus recursive tree inventory, not line-by-line closure.
- [ ] Operator-authenticated manual resolution/dual approval, manual de-risk exact-ID adoption, venue-specific idempotency/eventual-consistency proof, outbox-loss recovery, legacy reduce_only adjudication, and real-VPS PostgreSQL multi-process fault injection remain OPEN.

Source commit: `df32835c630bad0ab6808f41e3e2997acb3124cd`; regression commit: `8695701ddcb0b442dc8764925897f5b7304beceb`. Status: PARTIAL / NOT LIVE-CERTIFIED. No merge, deployment, production migration, cutover, or live order.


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


## Audit execution — 2026-12-10: recovery adoption atomicity

- [x] Require explicit, finite, nonnegative `filled` before generic recovered-order adoption.
- [x] Do not mutate registry record fields until all venue snapshot validation and derived fill calculations succeed.
- [x] Regression asserts malformed/missing fill metadata leaves exchange order ID, status, filled quantity and remaining quantity unchanged.
- [ ] Re-run targeted Python tests and full CI after corrective commits `cba6a90d`, `9d0dc815`, `51803eed`; previous run `48255176554` failed Python (848 passed, 12 skipped, 5 failed), while Go, PostgreSQL CI integration, Docker, and migration-runner jobs passed.
- [ ] Exhaustive direct/indirect create-order and raw HTTP mutation inventory.
- [ ] Operator-authenticated manual resolution and dual approval.
- [ ] Real VPS-topology PostgreSQL multi-process disconnect/fault injection. CI disposable PostgreSQL test is not sufficient evidence for this item.

No merge, deployment, production migration, cutover, production DB operation, or live order. Status remains PARTIAL / NOT LIVE-CERTIFIED.

## Audit execution — 2026-12-11: exact client-ID adoption guard

- [x] Reject a non-empty venue-returned client order ID that differs from the durable submit intent before registry mutation/ACK adoption.
- [x] Add fake-registry regression asserting mismatched identity leaves the record unchanged and unregistered.
- [ ] Verify the new regression and full CI on the resulting branch HEAD; no pass is claimed yet.
- [ ] Complete exhaustive direct/indirect create-order and raw HTTP mutation inventory.
- [ ] Complete operator-authenticated manual resolution/dual approval.
- [ ] Complete real VPS-topology PostgreSQL multi-process disconnect/fault-injection; disposable CI PostgreSQL coverage is not a substitute.

Source commit: `f0c6c5549889304ff86dd5457686d3219e2077df`; test commit: `8039ecc47cfe7dc6f013771bffebb54e428ba431`. No merge, deployment, production migration, cutover, or live order. Status remains PARTIAL / NOT LIVE-CERTIFIED.

### Follow-up — 2026-12-11 CI correction status

- [x] Positive exact-ID fixtures now include explicit fill evidence.
- [x] Positive fixture client ID now equals the requested durable client ID.
- [x] Persist verified matching venue client-ID alias; reject mismatches before registry mutation.
- [ ] Await CI for corrective commits `e3a29d67` / `a490edbf`; the first run reported Python 2 failed, 852 passed, 12 skipped due to the two stale fixtures described above.
- [ ] Do not mark the new guard complete until the corrected workflow passes.

Exhaustive order-call inventory, operator-authenticated manual resolution, and real VPS PostgreSQL multi-process fault injection remain OPEN. Status PARTIAL / NOT LIVE-CERTIFIED.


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


## Execution record — 2026-12-15

- [x] Read branch ref from GitHub: starting HEAD `eab435d0146582e9bb03178f94f05fa6ebceb383`.
- [x] Read current Spot fill validation, futures open-short adapter, GlobalStop intent fingerprint, de-risk fence and manual resolver.
- [x] Inspect latest push workflow run `49238803212` for this HEAD.
- [ ] Python executor tests: FAILED at `Run executor tests`; exact traceback was not available in the fetched job summary and remains undiagnosed.
- [x] Go tests/race/vet job: succeeded.
- [x] PostgreSQL schema/integration job: succeeded, including the disposable-CI `Exercise real PostgreSQL multi-process submit disconnect` step.
- [x] VPS migration-runner validation job: succeeded in isolated CI; no production migration was run.
- [x] Docker image build job: succeeded.
- [ ] Run/re-run targeted Python regression and full suite after diagnosing the failure; no local test was run in this execution.
- [ ] Exhaustive direct/indirect create-order, raw HTTP mutation and dynamic-dispatch inventory with caller-to-bootstrap proof.
- [ ] Operator-authenticated manual resolution, dual approval and secret custody.
- [ ] R-76 exact-client-ID adoption for Tokocrypto Spot SELL and OKX Futures reduceOnly BUY, including partial fills, delayed visibility and current-position verification.
- [ ] Actual VPS-topology PostgreSQL multi-process disconnect/fault injection; disposable CI PostgreSQL is not equivalent.

**Manual resolver observation:** `scripts/resolve_ai_position.py` submits fixed client IDs on each invocation without first adopting an existing order by exact client ID. This is a de-risk idempotency gap, not an entry STOP bypass. No patch was made because venue lookup capability/semantics are not certified. Keep emergency de-risk available; do not route it through entry STOP.

**Repository controls observed:** branch API reports `protected=false`, no required status checks; current HEAD commit is unsigned. These are governance gaps to review separately.

No source/test change, merge, deployment, production migration, cutover or live order in this execution. Overall status: PARTIAL / NOT LIVE-CERTIFIED.

CI follow-up 2026-12-15: requested GitHub rerun of failed jobs for run `49238803212`; GitHub accepted it. Attempt 2 was QUEUED at last inspection. The rerun is against source/test HEAD `eab435d0146582e9bb03178f94f05fa6ebceb383`; no outcome is available yet. This supersedes the earlier note that no rerun was triggered. It does not test the final docs-only HEAD.


## Execution record — 2026-12-16

- [x] Read current branch source for `entry_hedge.py`, `global_stop.py`, `exchange_futures.py`, `mutation_gateway.py`, `engine_recovery.py`, and `scripts/resolve_ai_position.py`.
- [x] Confirmed LIVE hedge path requires enabled GlobalStop and hedge-claim services; Futures entry adapter uses SELL/`reduceOnly=False`, close adapter uses BUY/`reduceOnly=True`.
- [x] Confirmed generic mutation gateway rejects Futures exposure-increasing orders outside parent-linked hedge lifecycle and routes risk-reducing orders away from entry STOP.
- [ ] R-77: fix Redis pending-entry write fault boundary. Current `_handle_entry_fills` awaits Redis persistence before durable spot-fill recording and Futures hedge submission; Redis failure can interrupt handling of a confirmed Spot fill. Make durable spot-fill obligation authoritative; Redis must be recoverable cache. Add fake Redis failure/ambiguous-write, at-most-once hedge and Redis-absent restart tests.
- [ ] Exhaustive direct/indirect create-order, raw HTTP and dynamic dispatch inventory with caller-to-bootstrap proof remains open.
- [ ] R-76 manual de-risk exact-client-ID adoption for Tokocrypto and OKX remains open; preserve emergency de-risk availability.
- [ ] Operator-authenticated manual resolution, dual approval and secret custody remain open.
- [ ] Per-venue client-ID idempotency and eventual-consistency probes remain open.
- [ ] Actual VPS PostgreSQL multi-process disconnect/fault injection remains open; disposable CI PostgreSQL is not equivalent.
- [ ] Re-verify Python CI failure/rerun; no local tests or new CI pass were verified in this execution.

No source/test changes, merge, deployment, production migration, cutover or live order. Overall status: PARTIAL / NOT LIVE-CERTIFIED.


### CI follow-up — 2026-12-16

- [x] Retrieved the Python job log for run `49238803212`: 2 failed, 867 passed, 12 skipped, 12 warnings.
- [x] Identified both failures as stale fake venue payloads omitting explicit `filled`: force-close order 501 and emergency-cancel entry order 401.
- [x] Updated those fixtures with `filled: 0.0` in commits `262309bf` and `051eddff`; runtime fail-closed checks were not weakened.
- [ ] New CI for the fixture corrections: pending verification.
- [ ] R-77 Redis failure boundary between validated Spot fill and durable spot-fill/Futures hedge processing: open.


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


## Execution record — 2026-12-19

- [x] Confirmed branch `feat/v2-bootstrap-config-stop-fencing` exists.
- [x] Re-read branch `executor/entry_hedge.py`, `executor/engine_recovery.py`, `executor/global_stop.py`, `scripts/resolve_ai_position.py`, and `tests/test_entry.py`.
- [x] Refined R-77: below-threshold nonterminal positive Spot fills update in-memory state and Redis, then return through `ENTRY_PARTIAL` without invoking `_record_spot_entry_fill` in this handler. The test named `test_pending_partial_fill_progress_is_persisted_for_restart` checks fake Redis only; it does not establish PostgreSQL durable fill obligation.
- [x] Confirmed Redis setex/set is awaited before hedge eligibility and has no local exception handling in this method.
- [x] Confirmed main Futures hedge remains SELL/`reduceOnly=False`; close is BUY/`reduceOnly=True`. Do not route de-risk/cancel/force-close behind entry STOP.
- [x] Confirmed startup durable hedge-claim recovery requires exact venue/client identity and leaves NOT_FOUND/unresolved evidence open.
- [x] Reconfirmed R-76: Tokocrypto Spot SELL and OKX Futures reduceOnly BUY fixed client IDs are submitted without exact-ID adoption before rerun.
- [x] Verified workflow [50249929487](https://github.com/nzf210/nafaz_arb/actions/runs/50249929487): all five jobs passed, including disposable PostgreSQL multi-process submit-disconnect. This does not substitute for actual VPS-topology fault injection and does not test an R-77 source patch.
- [ ] Implement durable idempotent parent-fill recording for every cumulative Spot fill, including below-threshold partials; prove Redis-independent restart recovery.
- [ ] Add Redis fail-before/after-write, PostgreSQL persistence failure, duplicate/regressing snapshot, restart-without-Redis, and at-most-one hedge-generation regression tests.
- [ ] Exhaustive direct/indirect create-order, raw HTTP mutation, dynamic dispatch, retry/recovery and caller-to-bootstrap inventory remains OPEN.
- [ ] Operator-authenticated manual resolution, dual approval and HMAC secret custody remain OPEN.
- [ ] R-76 exact-client-ID adoption and venue-specific partial/delayed-visibility tests remain OPEN.
- [ ] Actual VPS PostgreSQL multi-process disconnect/fault-injection remains OPEN.

No source/test changes, no local test execution, no merge, deployment, production migration, cutover or live order. Status: **PARTIAL / NOT LIVE-CERTIFIED**.

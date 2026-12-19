# Audit Findings: Scanner & Executor
**Tanggal Audit:** 2026-11-03  
**Auditor:** Copilot AI (Static Code Inspection)  
**Status:** NOT READY FOR LIVE TRADING

> **Update 2026-11-03:** Seluruh bug P0 (BUG-01…BUG-06) sudah diperbaiki di Fase 0.
> **Update 2026-11-03 (Fase 1):** BUG-05, BUG-07, BUG-09, dan BUG-10 sudah diperbaiki.
> **Update 2026-11-03 (Fase 2):** BUG-08 sudah diperbaiki (P2-01) bersama P2-02..P2-06.
> **Update 2026-11-03 (Fase 3):** P3-01..P3-05 selesai (semua opt-in, default off).
> Seluruh bug audit (BUG-01..BUG-10) tertutup dan tidak ada temuan baru yang terbuka.
> Lihat [IMPROVEMENT-PLAN.md](./IMPROVEMENT-PLAN.md#progres) untuk detail implementasi.

## Ringkasan Temuan

| Kategori | Jumlah |
|---|---|
| Bug Kritis (P0) | 5 |
| Bug High (P1) | 5 |
| Fitur Hilang | 22 |
| Implementasi Parsial | 14 |
| Race Condition | 4 |
| Recovery Issue | 6 |

## Bug Kritis

| ID | Deskripsi | File | Baris | Status |
|---|---|---|---|---|
| BUG-01 | Short entry price selalu salah di mock mode — `open_global_short_market` tidak return `price` field, fallback ke `price_idr / usdt_rate` (harga spot, bukan futures) | `executor/exchange_client.py`, `executor/engine.py:_record_hedged_position` | ~L97, ~L512 | ✅ Fixed (P0-04) |
| BUG-02 | Unhedged spot exposure jika global futures gagal — tidak ada rollback/emergency sell spot | `executor/engine.py:_execute_entry_hedge` | ~L470 | ✅ Fixed (P0-01) |
| BUG-03 | Restart kehilangan semua active positions — tidak ada startup recovery dari Redis | `executor/engine.py:initialize` | ~L72 | ✅ Fixed (P0-03) |
| BUG-04 | Force close tidak melikuidasi spot leg — hanya close futures short | `executor/engine.py:handle_force_close` | ~L1060 | ✅ Fixed (P0-05) |
| BUG-05 | Race condition duplicate order pada signal burst | `executor/engine.py:handle_signal_notification` | ~L174 | ✅ P1-01 |
| BUG-06 | `NameError: name 'funding' is not defined` di force_close (crash!) | `executor/engine.py:handle_force_close` | ~L1142 | ✅ Verified (P0-02) |
| BUG-07 | Signal TTL tidak di-set di Redis — signal bisa stale selamanya | `internal/redishandler/client.go:PublishSignal` | - | ✅ P1-02 |
| BUG-08 | State `ENTRY_PARTIAL` tidak pernah di-set di engine | `executor/engine.py`, `executor/models.py` | - | ✅ Fixed (P2-01) |
| BUG-09 | Stale orderbook dikirim ke Executor — tidak ada max age validation | `internal/scanner/service.go:fetchMarketData` | ~L570 | ✅ P1-05 |
| BUG-10 | `short_exit_usdt` dari snapshot, bukan actual fill price | `executor/engine.py:_execute_exit_fill` | ~L870 | ✅ BUG-10 (Fase 1) |

### Defect tambahan yang ditemukan saat implementasi

Keduanya ditemukan di luar daftar audit asli, dan keduanya **blocking** untuk fase
yang sedang dikerjakan:

| ID | Deskripsi | File | Status |
|---|---|---|---|
| BUG-11 | `const ARB_TRADE_EVENTS = "arb:trade_events"` — sintaks Go di dalam class Python. Modul `executor/engine.py` **tidak bisa di-import sama sekali** sejak commit `86584ef`, sehingga seluruh suite Fase 1 tidak pernah benar-benar berjalan. Keempat call-site memakai nama yang tidak ada di scope. | `executor/engine.py` | ✅ Fixed (prasyarat Fase 2, jadi `self.ARB_TRADE_EVENTS` di `__init__`) |
| BUG-12 | `fetchMarketData` membungkus error dengan `fmt.Errorf(... , %v)`, yang **memutus rantai error**. Akibatnya `errors.Is(err, ErrExchangeUnavailable)` tidak pernah cocok dan deteksi maintenance P2-05 tidak berfungsi. | `internal/scanner/service.go` | ✅ Fixed (`errors.Join` + `%w`) |


---

## V2 review additions — 2026-11-13

V2 bootstrap/configuration/STOP work is tracked separately. The detailed review
contract, including CEX rate-limit versus confirmed IP-block behavior, is in
[ V2-BOOTSTRAP-CONFIG-STOP-FENCING-CHECKLIST.md ](./V2-BOOTSTRAP-CONFIG-STOP-FENCING-CHECKLIST.md).
These are open requirements, not completed remediations.

| ID | Current finding | Area | Required remediation / verification | Status |
|---|---|---|---|---|
| R-19 | A CEX may block the executor's shared egress IP after rate-limit abuse; current per-venue cooldown alone does not establish a durable cross-instance stop. A generic HTTP 429 is not proof of an IP ban. | Exchange adapter / global STOP / distributed admission | Classify venue-specific explicit IP-ban evidence (e.g. Binance 418), persist idempotent `CEX_IP_BLOCK` STOP in PostgreSQL, advance fencing epoch for all instances sharing egress, close new-entry admission, back off requests, preserve unresolved exposure for reconciliation, and require verified unblock + operator acknowledgement before resume. Add 429/418/403 and multi-instance regression tests. | PARTIAL — PostgreSQL STOP singleton + durable submit ledger/fence, exact-ID startup recovery, spot/futures IP-ban STOP, HMAC-signed operator resolution, and real PostgreSQL fault-injection test are implemented; latest CI must verify the new integration job, and live venue contract probes remain OPEN |

## Post-refactor review — 2026-11-07

The previous "all findings closed" status is historical and does not mean the current
main branch is production-ready. A fresh static review identified additional gaps
after the executor was split into mixins.

| ID | Current finding | Area | Remediation in this branch |
|---|---|---|---|
| R-01 | Entry TTL/adverse/emergency cancellation released state without verifying final venue status | Entry | Cancel + fetch + terminal-state verification; reconcile fills before releasing funds |
| R-02 | Startup recovery deleted the Redis pending key after re-adopting an open order | Recovery | Keep pending record durable; terminal partial fills are hedged before finalization; unknown status blocks pair |
| R-03 | Force close trusted cancel acknowledgement without checking the order | Cancellation | Verify final venue order state and reconcile raced exit/entry fills; abort force close if unresolved |
| R-04 | Force close treated missing futures close response as success | Force close | Require authoritative futures position query to confirm flat |
| R-05 | Force close treated any positive spot fill as full liquidation | Force close | Require filled quantity to cover requested quantity; partial fill remains reconciliation-required |
| R-06 | Entry hedge recorded requested quantity without checking actual futures fill | Entry hedge | Require a verifiable full futures fill before recording a hedged position |
| R-07 | Exit flow reduced position state without verifying futures close fill | Exit | Require full futures close fill; otherwise retain position and block automatic retries |
| R-08 | Funding accrual used estimated notional × rate and assumed an 8-hour interval | Funding | Use exchange funding history amounts and next-settlement schedule; never credit estimates |
| R-09 | Balance read failure skipped the mismatch guard | Risk | Halt new entries on both venues when balance data is unavailable |
| R-10 | Scanner HTTP API was unauthenticated | API | Go API requires Bearer token in LIVE mode; health remains public |
| R-11 | Startup restored Redis active positions without checking actual futures exposure | Recovery | Live startup compares exchange short quantity with restored base-asset quantity; mismatch/unknown state is blocked
| R-12 | LIVE API accepted arbitrarily short bearer tokens | API | LIVE config now requires a minimum 32-character token
| R-13 | Malformed futures position payload could be filtered into an empty list and mistaken for a flat account | Exchange adapter / recovery | `fetch_positions` now rejects non-list, malformed, or symbol-less position payloads; only a valid empty list means flat
| R-14 | Executor container ran as root and copied `config.json` into an image layer | Deployment | Executor now runs as a dedicated non-root user and receives config only at runtime; CI builds both images
| R-15 | Live CCXT client had no balance adapter, so fail-closed checks would halt every LIVE entry; sizing also requires IDR-to-USDT normalization | Risk / exchange adapter | Added async live balance reads for spot and futures, FX normalization from the fresh scanner snapshot, and fail-closed handling when FX/balance data is unavailable
| R-16 | Docker build context could include local `config.json` and `.env` secrets even when the image did not copy them | Deployment | Added `.dockerignore` to exclude secrets, credentials, runtime data, and repository metadata from build context
| R-17 | Scanner API returned raw Redis/scanner error details to HTTP clients, including status/latest result payloads | API | Return generic 500 responses, sanitize status/latest scan errors, log internal details server-side, and add regression tests
| R-18 | Repeating force close after futures closed but spot liquidation failed could submit a duplicate futures close and fail to retry spot | Force close | Retry verifies actual futures exposure first; if already flat, skips duplicate close and retries spot; if a short remains, blocks resubmission pending manual reconciliation

These changes are static-code remediations with regression tests added. They have not
been executed in this environment; CI must pass before the branch is approved.


| R-10 | Scanner HTTP API was unauthenticated | API | Go API now requires a Bearer token in LIVE mode; health remains public |

## V2 order-path audit update — 2026-11-13

| ID | Finding | Area | Remediation / current status |
|---|---|---|---|
| R-20 | Durable submit startup recovery used fetch_local_order_by_client_id for every attempt, including futures hedge rows marked market_type=perpetual. A real accepted futures order could remain unresolved because the wrong market adapter was queried. | Futures entry hedge / startup recovery | FIXED in commit a8eaee3: route perpetual/future/futures/swap to fetch_global_order_by_client_id; spot/local to local lookup; unknown market type fails closed. Regression test added. |
| R-21 | PREPARED client-order-ID reuse compared core fields but omitted amount_spec, even though adapter conversion can change the actual contract/order amount. | GlobalStop durable ledger / idempotency | FIXED in commit 1183d4e: include JSONB amount_spec in the intent equality check. Regression test rejects a changed contract specification. |

### Order-path inventory status

- Exposure opening: spot limit BUY and futures market SELL hedge are wired through durable PREPARED/SUBMITTING and the shared PostgreSQL session advisory fence.
- Risk reduction: spot limit SELL exit, spot market SELL rollback/force-close, and futures market BUY with reduceOnly=True remain outside the entry STOP fence by design. Their close/exit idempotency and reconciliation still need separate audit; they must not be blocked without explicit risk-reduction analysis.
- Adapter surface: Indodax TAPIv2 order methods funnel through _create_order; current facade invokes them through the spot wrapper. Modular executor/venues/* files showed no direct create-order invocation in the inspected source, but runtime wiring and all optional venue configurations remain to be proven.
- Reconciliation: exact client-ID not-found and lookup failures continue to block entry; they are not proof of rejection because venue history may be eventually consistent. No automatic resubmit is allowed.

Remaining blockers: complete runtime call-site/call-graph audit across all venue configurations and retry/recovery paths; authenticated operator manual resolution; and real PostgreSQL multi-process fault injection proving that a connection loss releases the session lock while the durable SUBMITTING row blocks another process even if the fake venue later accepts the original request. CI status must be checked after the latest commits. The branch remains NOT READY FOR LIVE TRADING.


| R-22 | Futures entry-hedge previously persisted UNKNOWN/REJECTED on submit errors but did not escalate explicit venue IP-ban evidence into canonical Global STOP. | Futures entry hedge / CEX IP-block policy | FIXED in commit f6da668: write CEX_IP_BLOCK inside the active submit fence; local halt immediately; notify Redis after the fence; if durable STOP persistence fails, keep the attempt unresolved rather than marking it REJECTED. Generic 429 remains non-ban. |

| R-23 | Spot entry could run exact-client-ID fallback after an explicit IP restriction when the in-transaction canonical STOP write failed; for some IP-restriction signatures the definitive-rejection classifier did not short-circuit lookup, so a lookup hit could ACK and retire the unresolved fence without canonical Global STOP. | Spot entry / CEX IP-block policy | FIXED in commit 9a0a269: explicit STOP-persistence-failed flag skips lookup, best-effort marks UNKNOWN, and preserves local ambiguity. Regression test supplies a positive fake lookup result and asserts lookup is not called. |

| R-24 | Generic retry_with_backoff retried every exception for rollback and force-close spot market sells. A timeout, connection reset, or HTTP 503 can occur after the venue accepted the first market SELL, so repeated attempts could oversell or duplicate liquidation even with a stable client ID on venues without enforced client-ID idempotency. | Risk-reducing rollback / force-close retry | FIXED in commits 8c146f4, 8e2c67d, be54874: add explicit retry predicate; only confirmed HTTP 429 rejections are retried. Ambiguous errors and HTTP 503 stop after one attempt. Tests cover 429 retry and 503/timeout no-retry. |

| R-25 | Dynamic spot exit limit SELL logged ambiguous submit failures but left the position eligible for the next repricing cycle, which generated a new client ID and could duplicate a venue-accepted order whose ACK was lost. | Spot exit / cancel-replace lifecycle | FIXED in commit a698308: exact-client-ID lookup adopts a found order; lookup not-found/failure marks pair RECONCILIATION_REQUIRED and blocks new repricing submits. Regression test covers inconclusive lookup. Exit remains outside entry STOP fencing. |

| R-26 | Force-close futures reduceOnly BUY previously could submit a new client ID after a stale position read. | Force-close futures de-risking | FIXED FAIL-CLOSED. LIVE now derives a deterministic position-scoped ID, requires durable registry lookup, and exact-ID reconciles any prior intent. Missing/pending/partial/inconclusive outcomes block resubmission; residual close is manual reconciliation. Per-venue pending-close probes remain OPEN. |


## R-27 — Operator-authenticated resolution for ambiguous submit attempts

**Status: IMPLEMENTED; PostgreSQL integration CI verified on 2026-11-14 (workflow 43570939910). Operational closure remains OPEN.**

- Added migration `20261113000300_add_submit_resolution_audit.sql` for an append-only audit table with unique nonce, operator ID, decision, two distinct evidence references, rationale and signed-payload hash.
- Added `GlobalStopService.resolve_submit_attempt_signed`: HMAC-SHA256 signature verification, bounded timestamp window, nonce replay protection through a unique DB constraint, shared fencing lock, row lock, and atomic transition from SUBMITTING/UNKNOWN to ACKNOWLEDGED/REJECTED/ABORTED.
- Added `executor/operator_resolution.py` CLI. It reads a signed envelope and requires `POSTGRES_DSN` plus `OPERATOR_RESOLUTION_HMAC_SECRET` from the runtime secret manager.
- `FOUND` requires the exact venue order ID. `DEFINITIVE_REJECTION` and `PROVEN_NOT_SUBMITTED` require two distinct evidence references and an operator-signed rationale. A plain NOT_FOUND lookup is never accepted as evidence.
- This is HMAC operator authentication, not an integrated corporate SSO/OIDC identity provider. Secret issuance, rotation and custody remain deployment responsibilities; do not expose the shared secret to the executor's general runtime environment.

## R-28 — PostgreSQL multi-process disconnect/fault injection

**Status: TEST PASSED against disposable PostgreSQL in CI on 2026-11-14 (workflow 43570939910). Production-topology review and repeated fault-boundary validation remain OPEN.**

- Added `tests/test_postgres_submit_fencing_integration.py`: independent executor process commits SUBMITTING and enters a fake venue request; parent kills the executor process while a separate fake venue process remains active; a peer executor process must be rejected by the durable unresolved-attempt gate.
- The same integration file verifies signed operator resolution against PostgreSQL and confirms the audit row is persisted.
- CI now provisions PostgreSQL and runs this test after applying all migrations. Initial CI attempts exposed a missing dependency install in the schema job; workflow was corrected to install the repository requirements under Python 3.12. The 2026-11-14 workflow ran this integration file with 2 passed tests, including the multi-process disconnect/fake-venue boundary and signed operator-resolution/audit case.

## R-29 — Venue recovery and pending-close contract coverage

**Status: PARTIAL.**

- Added fake endpoint delayed-visibility and pending reduce-only close fixtures for Indodax, Tokocrypto, MEXC and OKX in `tests/test_venue_recovery_contracts.py`.
- Added `docs/ORDER-RUNTIME-VENUE-RECOVERY-MATRIX.md` with active adapter/call-site and retry/recovery inventory.
- Fake fixtures prove executor behavior under delayed visibility; they do not establish live venue eventual-consistency SLAs or each venue's pending-close semantics. Those still require controlled per-venue sandbox/paper probes.
- R-26 duplicate-new-client-ID retry is fixed fail-closed with deterministic ID reuse and exact-ID lookup. Pending/partial/not-visible outcomes remain reconciliation-required; live per-venue pending-close semantics are still unverified.


## R-26 update — Force-close reduceOnly duplicate submit blocked

**Status: FIXED FAIL-CLOSED (2026-11-13).**

- LIVE force-close now derives a deterministic close client ID from the persisted position `opened_at_ms` and requires the durable order registry.
- If the intent already exists, the executor performs exact client-ID lookup. A lookup miss/error or non-terminal order blocks a new submit; it does not mint another client ID.
- A previously found terminal full-fill order is adopted and futures position flatness is verified before continuing spot liquidation.
- Partial terminal close, missing stable position timestamp, missing registry, or stale/non-flat position remains a reconciliation/manual-intervention condition. This is intentionally fail-closed; it does not auto-submit a residual close with a new ID.
- Regression: `test_force_close_prior_reduce_only_intent_not_found_never_resubmits`.


## V2 full create-order call-site audit — 2026-11-14

Audit scope: branch \`feat/v2-bootstrap-config-stop-fencing\`, head
\`97819da0d068ca67f8c51f74cb2f9129f150a270\` before this audit patch.

### Proven create-order inventory and classification

| Path | Call chain / adapter endpoint | Exposure effect | STOP ledger + shared session fence |
|---|---|---|---|
| Spot entry | \`EngineEntrySubmissionMixin._submit_entry_order\` → \`client.place_local_limit_buy\` → \`ExchangeOrdersMixin.place_local_limit_buy\` → CCXT \`create_limit_buy_order\`; Indodax TAPIv2 adapter funnels through \`IndodaxTAPIv2._create_order\` | Opens spot exposure | REQUIRED; implemented on the active LIVE path |
| Futures hedge entry | \`EntryHedgeMixin._submit_entry_hedge_order\` → \`client.open_global_short_market\` → \`ExchangeFuturesMixin.open_global_short_market\` → CCXT \`create_market_sell_order\` with \`reduceOnly=False\` and short position-side params | Opens/extends short exposure | REQUIRED; implemented on the active LIVE path |
| Generic gateway create | \`MutationGateway.execute_create_order\` → \`create_order_direct\` or CCXT \`create_order\` | Potentially opens/extends exposure depending on arguments | REQUIRED. This method had an unfenced \`global_stop=None/disabled\` branch, did not persist ACK, and treated all non-timeout exceptions as rejection. It had no production create caller in the inspected branch; the Telegram command processor calls only \`execute_cancel_order\`. This latent bypass is now fail-closed and ledger transitions are explicit. |

No direct create-order calls were found in \`executor/venues/{indodax,mexc,okx,tokocrypto}.py\`; those modules provide venue formatting/read fallbacks. The Indodax adapter's public create methods funnel through its single \`_create_order\` implementation. Runtime alternative-venue certification is still open.

### Risk-reducing paths deliberately excluded from entry STOP fence

- Spot limit SELL: \`exit_orders\` → \`place_local_limit_sell\` → \`create_limit_sell_order\`; exit only.
- Spot market SELL: \`rollback\` and \`force_close_legs\` → \`place_local_market_sell\` → \`create_market_sell_order\`; rollback/force-close only.
- Futures market BUY: \`exit_execution\` and \`force_close_legs\` → \`close_global_short_market\` → \`create_market_buy_order\` with \`reduceOnly=True\`; closes short exposure.
- Cancel: \`CommandProcessor\` → \`MutationGateway.execute_cancel_order\`; cancellation is not a create and is not routed through entry admission.

These actions remain outside the entry STOP fence intentionally. Their own stable-ID, cancel/replace, retry, reduceOnly and reconciliation controls remain separately audited; a global STOP must not suppress a verified risk-reducing action.

### R-30 / R-31 — latent unfenced entry paths

| ID | Finding | Status after this patch |
|---|---|---|
| R-30 | Generic \`MutationGateway.execute_create_order\` could call a venue without an initialized GlobalStop; ACK was not durably written and generic transport errors were mislabeled REJECTED. | FIXED FAIL-CLOSED: requires initialized service, writes PREPARED, enters shared fence, persists ACK, classifies only explicit rejections as REJECTED, and retains UNKNOWN/SUBMITTING on ambiguity or persistence failure. |
| R-31 | Spot and futures entry mixins retained \`global_stop is None\` compatibility branches. LIVE startup already rejects missing \`POSTGRES_DSN\`, but direct invocation could bypass the startup gate. | FIXED DEFENSE-IN-DEPTH: both submit boundaries reject missing GlobalStop in LIVE mode; mock compatibility remains available. |

Regression coverage added for missing service, connection reset, explicit rejection, missing venue order ID, ACK persistence failure, and direct LIVE spot/futures invocation without GlobalStop.

### Remaining blockers — NOT LIVE-CERTIFIED

1. Operator-authenticated resolution is implemented as HMAC-signed envelope + nonce/evidence audit, but operator identity provisioning, secret custody/rotation, approval workflow and operational runbook have not been independently closed.
2. The real PostgreSQL multi-process disconnect/fault-injection test must pass on the latest CI revision and its failure boundary must be reviewed; fake venue behavior is not a real CEX contract probe.
3. Real per-venue sandbox/paper probes remain open for exact client-ID visibility, pending/partial market hedge semantics, cancel/fill races and reduceOnly close behavior.
4. Runtime adapter configuration coverage, all account/position modes, and deployment-wide shared PostgreSQL DSN consistency still require verification.

No merge, deployment, production migration, or cutover was performed.


## R-32 — PREPARED intent reuse omitted recovery context

**Status: FIXED; corrected SQL projection regression and full CI verified on 2026-11-14 (workflow 43572374744).**

- `GlobalStopService.prepare_submit_attempt` already compared exchange, market type, symbol, side, order type, quantity, price, pair key and `amount_spec` when the same client order ID was presented again while PREPARED.
- It did not compare JSONB `recovery_context`. For a futures hedge, this context binds the submit to its parent spot exchange/order/client ID. A stale PREPARED ID could therefore be accepted with a different parent identity even though the actual venue parameters were unchanged.
- Commit `01f412a09edcc5ec23781d1b0eedbfa4b061a942` adds consistent JSONB mapping and compares `recovery_context` with the rest of the durable intent.
- Commit `d8eb70d647f452744c894a3f92c5b8fb3f1dde6c` adds a regression test: identical PREPARED context is reusable; changing the parent spot client ID is rejected.
- This does not permit a second venue submit from SUBMITTING/UNKNOWN/ACKNOWLEDGED rows; those states were already non-reusable. The patch tightens intent integrity rather than changing order admission policy.

## V2 audit continuation — 2026-11-14

The current source review traced the active exposure-increasing calls:
1. Spot BUY entry → `place_local_limit_buy` → CCXT `create_limit_buy_order`; Indodax uses TAPIv2 `_create_order` and one signed `POST /api/v2/order`.
2. Futures SELL hedge → `open_global_short_market` → CCXT `create_market_sell_order` with `reduceOnly=False` and short-side params.
3. Generic `MutationGateway.execute_create_order` is potentially exposure-increasing but has no production create caller in the reviewed branch; the command processor uses only the cancel method. The generic create API itself is fail-closed and uses the durable ledger/fence.

Risk-reducing paths remain outside the entry STOP fence by design: spot limit SELL exit, spot market SELL rollback/force-close, futures market BUY with `reduceOnly=True`, and cancel. Their independent retry, exact-ID and reconciliation controls remain required; a generic STOP must not block de-risking.

The checked GlobalStop signatures match the actual spot, futures and generic-gateway callers. Startup reconciliation routes exact client-ID lookup by market type. Found orders are ACKNOWLEDGED; NOT_FOUND and lookup errors remain SUBMITTING/UNKNOWN and block new entries because venue history may be eventually consistent. Ambiguous request errors are not retried; ACK persistence failures do not authorize a new client ID or new submit. Indodax's raw POST boundary has no generic POST retry. No direct create calls were found in the modular `executor/venues/*` adapters.

### CI evidence and remaining risk

- Corrected source/test head `df41a7c`: workflow [43572374744](https://github.com/nzf210/nafaz_arb/actions/runs/43572374744) passed all four jobs. PostgreSQL integration reported 2 passed; full Python suite reported 559 passed, 2 skipped. Go tests, race tests, vet, Docker builds, migration ordering/idempotency, RLS/grants/triggers and shell syntax all passed.
- The two Python skips are in the general job; the dedicated PostgreSQL integration job ran both tests against disposable PostgreSQL. Two non-failing pytest unknown-marker warnings remain.
- Operator resolution has a passing HMAC + PostgreSQL audit integration test. Deployment identity provisioning, secret custody/rotation, approval controls, audit retrieval and runbook remain OPEN; this is shared-secret HMAC, not SSO/OIDC.
- The multi-process PostgreSQL backend-disconnect test passed on disposable CI PostgreSQL in workflow 43572374744. Repeated stress/fault-boundary review and production topology validation remain OPEN.
- Real per-venue sandbox/paper probes remain OPEN for exact client-ID visibility, eventual consistency, pending/partial hedge market orders, cancel/fill races and reduceOnly close semantics.
- Latest partial-fill sizing may intentionally enlarge the futures short beyond actual spot fill to meet venue minimum notional/contract rules. Delta imbalance is logged; the hard-drift path currently logs rather than automatically unwinding. This is a strategy/risk-policy review gate, not a STOP-fence bypass; it was not changed in this audit.

**Overall status remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration or cutover was performed.


## R-33 — Recovery-context regression fake masked a missing SQL projection

**Status: FIXED AND VERIFIED IN CI (2026-11-14).**

- After adding the recovery-context equality check, the conflict-path SQL still selected `amount_spec` but not `recovery_context`.
- The first fake PostgreSQL connection returned the entire stored row regardless of the SELECT list. This let the test pass even though a real asyncpg Record would not contain the missing field and identical PREPARED reuse would be rejected.
- Commit `be30fc2710b3b24c325ac6f275a7ad5a5981eda9` adds `recovery_context` to the SELECT projection.
- Commit `df41a7c2d9e4234d85be42b0f16276aef9ca3a7f` makes the fake connection project only the columns actually selected, so the regression now detects a missing projection.
- Workflow `43572374744` passed: 559 Python tests passed (2 skipped), and the disposable PostgreSQL integration job reported 2 passed. This confirms the corrected fake/unit path and the real PostgreSQL fencing tests; it is not a production VPS or exchange test.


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


## Order-mutation and exposure-path audit — 2026-11-16

**Audited source baseline:** `ea44caf051de4a435c5e40a8e36e288438c86063`  
**Remediation/test head:** `838aac5baefd0f3f96f1763ec59293445078b32e`  
**Scope:** all 100 `executor/**/*.py` source files and all 69 Go source files at the audited baseline; focused review of the entry/hedge, adapter, recovery, STOP, rollback, exit, and force-close call chains.

### Call-site inventory and classification

| Call-site / wrapper | Lifecycle | STOP fencing classification |
|---|---|---|
| `ExchangeOrderMixin.place_local_limit_buy` → CCXT `create_limit_buy_order` | Spot BUY entry; opens exposure | Durable PREPARED/SUBMITTING + shared PostgreSQL session fence required |
| `ExchangeFuturesMixin.open_global_short_market` → CCXT `create_market_sell_order` (`reduceOnly=False`) | Futures short hedge; opens/adds exposure | Durable PREPARED/SUBMITTING + shared PostgreSQL session fence required |
| `MutationGateway.execute_create_order` → `create_order_direct` or generic `create_order` | Generic private create | Requires durable ledger + shared fence; no production caller was found in the audited tree |
| `place_local_limit_sell` → `create_limit_sell_order` | Spot exit | Risk-reducing; uses de-risk fence, not entry PREPARED/SUBMITTING |
| `place_local_market_sell` → `create_market_sell_order` | Rollback, taker exit, force-close | Risk-reducing; uses de-risk fence, not entry PREPARED/SUBMITTING |
| `close_global_short_market` → `create_market_buy_order` (`reduceOnly=True`) | Futures close | Risk-reducing; reduceOnly is mandatory; uses de-risk fence |
| Indodax `create_limit_buy_order` / `create_limit_sell_order` / `create_market_sell_order` → `_create_order` → `POST /api/v2/order` | Venue raw HTTP boundary | Classification is inherited from the caller; no independent production caller bypass was found |
| `cancel_local_order` / venue `cancel_order` | Cancel existing order | Not a create-order exposure path; must remain available under STOP and reconcile final fills/status |

The two live exposure-increasing call chains are spot BUY and futures short SELL. Both refuse LIVE operation without an initialized `GlobalStopService`, persist PREPARED before the venue boundary, and enter the shared session advisory fence before the create call. The direct no-service branches are compatibility/mock-only after the explicit LIVE guards. The Go scanner/exchange packages contain no CEX private create-order call; their POST requests found in this scan are scanner/Supabase/Telegram APIs. The modular `executor/venues/*` adapters do not expose another independent create-order call-site.

Risk-reducing spot SELL and futures reduceOnly BUY calls do not use the entry ledger. They use stable client IDs/order-intent registry and exact-ID recovery in their owning lifecycle. They take the shared PostgreSQL lock when available, but Global STOP itself does not reject them. An unresolved entry is advisory for de-risking rather than a global close blocker.

### Findings fixed in this execution

| ID | Finding | Remediation | Status |
|---|---|---|---|
| R-38 | Futures `hedge_submit_started` was set before durable PREPARED and before entering the submit fence. A DB/STOP failure before the venue POST could be misclassified as an ambiguous submitted hedge, suppressing the normal spot rollback path. | Reset the flag at function entry; set it only immediately before the futures venue create call (including mock-only direct path). | FIXED; regression test verifies PREPARED failure makes zero venue/lookup calls and leaves the flag false |
| R-39 | Rollback retry predicate treated generic `timeout`, `internal error`, `system busy`, and `service unavailable` text as transient settlement failures. Those can be ambiguous after POST and could resubmit a spot SELL. | Keep retries only for explicit venue business rejections (Tokocrypto 2206/989012 and matching-engine balance rejection) plus explicit HTTP 429. Generic transport/server errors no longer qualify. | FIXED; fake venue timeout test verifies exactly one POST |
| R-40 | `GlobalStopService.order_submit_fence` and `derisk_submit_fence` demoted the PostgreSQL pool for connection-shaped exceptions raised by the yielded venue request, because the exception handler enclosed the yield. A venue timeout/reset could therefore be mistaken for a PostgreSQL disconnect and prevent ACK/UNKNOWN persistence on the still-healthy pool. | Track whether control was yielded. Only pre-yield DB errors and failed advisory unlock demote the pool; a venue exception is propagated without falsely demoting PostgreSQL. | FIXED; fake boundary tests distinguish venue timeout from PostgreSQL unlock disconnect |
| R-41 | De-risk submissions were blocked when a configured PostgreSQL service could not reconnect, even though STOP must not prevent removal of existing exposure. | De-risk fence now falls back unfenced only for recognized PostgreSQL connectivity/authority-unavailable failures, logs CRITICAL, and still requires a stable client ID. LIVE entry remains fail-closed. Invalid IDs and non-connectivity integrity errors remain blocked. | FIXED; regression tests cover STOP-active/unresolved pass-through and DB-unavailable de-risk fallback |

### Lifecycle invariants rechecked

- PREPARED intent equality includes exchange, market type, symbol, side, order type, quantity, price, pair key, `amount_spec`, and `recovery_context`.
- Entry fence commits PREPARED → SUBMITTING before yielding to the venue request. A duplicate/reused non-PREPARED client ID is rejected.
- Venue ACK persistence failure leaves SUBMITTING/UNKNOWN durable; it does not authorize a new client ID.
- Definitive venue rejection is distinguished from timeout/reset/5xx ambiguity. The rollback retry predicate is now restricted to explicit business rejection and explicit 429 evidence.
- Startup exact-client-ID reconciliation routes spot versus perpetual lookup by market type. A NOT_FOUND result or unavailable lookup remains unresolved; eventual consistency is not treated as proof of rejection.
- STOP and entry submit use the same advisory lock key. The current `request_stop` and `request_stop_in_transaction` signatures match the spot/futures IP-ban call sites.
- HMAC manual resolution requires a valid signature, bounded timestamp, nonce, two distinct evidence references, and append-only audit persistence. Operational identity provisioning, key custody/rotation, dual control, and runbook are not complete.

### Verification and remaining release gates

GitHub Actions run [43825126487](https://github.com/nzf210/nafaz_arb/actions/runs/43825126487) for source/test head `f113e79` completed successfully: Python executor suite, Go tests/race/vet, PostgreSQL schema/idempotency/RLS checks, real disposable-PostgreSQL multi-process submit-disconnect integration, and Docker scanner/executor builds all passed. The new regression file is included in the passing Python job. No local VPS or CEX sandbox test was performed.

Still OPEN:
- Venue contract validation for each configured CEX: client-ID idempotency, exact-ID visibility, lookup eventual consistency, partial/pending hedge, cancel/fill race, and reduceOnly semantics.
- Operator resolution operational controls: verified operator identity, secret custody/rotation, dual approval, audit retrieval, and runbook.
- Repeated PostgreSQL chaos/fault injection and validation against the actual VPS topology. CI disposable PostgreSQL evidence is not a production-topology sign-off.
- `scale_to_min` may intentionally create a futures short larger than the spot fill to satisfy venue minimum notional; hard-drift still needs an approved automatic/manual remediation policy.
- De-risking remains blocked on non-connectivity integrity failures such as missing Global STOP control row/schema/permission errors; operator repair is required rather than silently bypassing a corrupt authority.

**Status remains PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.


### Additional status-transition hardening — 2026-11-16

| ID | Finding | Remediation | Status |
|---|---|---|---|
| R-42 | `mark_submit_aborted` used the generic transition predicate and could technically change SUBMITTING/UNKNOWN to ABORTED, despite its contract meaning “venue boundary was never crossed.” Current callers were guarded, but the service API itself did not enforce the invariant. | Restrict ABORTED SQL transition to `status='PREPARED'` only. SUBMITTING/UNKNOWN can no longer be cleared by a pre-submit abort path; a lost boundary/fence race remains unresolved and requires reconciliation. | FIXED; regression verifies UPDATE 0 is rejected for an unresolved attempt |

Latest source/test CI [43825126487](https://github.com/nzf210/nafaz_arb/actions/runs/43825126487) completed successfully for `f113e79`; all four jobs passed, including the full Python executor job and disposable PostgreSQL multi-process disconnect integration.


### Force-close and order-registry hardening — 2026-11-16

| ID | Finding | Remediation | Status |
|---|---|---|---|
| R-43 | LIVE force-close spot liquidation generated a new sequence-based client ID on each invocation and recorded its pre-submit intent as optional. After a lost acknowledgement, a later force-close retry could therefore create a second SELL with a new ID. | Bind the force-close spot ID deterministically to pair + position `opened_at_ms`; require the durable order registry for LIVE; if a prior intent exists, perform exact client-ID lookup and adopt only a terminal verified full fill. NOT_FOUND, lookup failure, partial, or non-terminal results never create a new ID. | FIXED; fake venue test proves one POST across a lost ACK and retry |
| R-44 | `_register_order_intent` treated `config.postgres_dsn` as proof that the universal order registry was durable, although that DSN is used by GlobalStop and does not enable the Supabase order-record writer. A required LIVE intent could be Redis-only while the code believed it was durable. | Required LIVE order intents now require `supabase.enabled`; a local GlobalStop DSN alone is not accepted as the order-registry writer. Optional de-risk intents remain allowed so the general exit/rollback path is not blocked solely by registry outage. LIVE force-close spot now uses a required intent. | FIXED; regression covers local PostgreSQL DSN + disabled Supabase |

Force-close cancellation remains deliberately conservative: cancel acknowledgement alone is not terminal proof. The executor fetches final venue status, reconciles any entry fill and hedges any exit fill before allowing force-close legs to proceed. If a pending order remains non-terminal or its final status cannot be verified, force-close waits for reconciliation rather than risk a late entry fill reopening exposure.

**Residual de-risk trade-off:** ordinary optional exit/taker intents may still be best-effort/Redis-backed when Supabase is disabled, because blocking all exits on the order-registry writer would strand exposure. Force-close spot is stricter because it can be invoked repeatedly after a lost ACK and now requires durable intent ownership. This asymmetry and venue client-ID contract tests remain release-review items.

Latest source/test CI [43825962830](https://github.com/nzf210/nafaz_arb/actions/runs/43825962830) passed all four jobs for `838aac5`: Python, Go/race/vet, PostgreSQL schema plus multi-process disconnect integration, and Docker builds.

## Exposure/recovery audit continuation — 2026-11-17

**Audited branch baseline:** `b699ab279524a1fdecaa6325ef771e2d51c4195a`  
**Current remediation commits:** `c2dfdd1`, `3d32b4a`, `685bc8f`, `dc3971c`, `214bd3b`  
**Scope:** revalidation of spot BUY, futures short hedge, Indodax raw order adapter, generic mutation gateway, de-risk/exit/force-close/rollback wrappers, hedge-claim lifecycle, Global STOP signatures, and the latest cancel/recovery changes.

### Call-site classification revalidated

| Boundary | Classification | Required control |
|---|---|---|
| `place_local_limit_buy` → venue `create_limit_buy_order` | Spot entry BUY; opens exposure | Durable PREPARED/SUBMITTING + shared PostgreSQL session fence |
| `open_global_short_market` → venue `create_market_sell_order`, `reduceOnly=False` | Futures hedge SELL; opens/adds short | Durable PREPARED/SUBMITTING + shared PostgreSQL session fence |
| `MutationGateway.execute_create_order` → `create_order_direct/create_order` | Generic create boundary | Durable PREPARED/SUBMITTING + shared fence; no active production caller found |
| `place_local_limit_sell` → `create_limit_sell_order` | Spot exit | De-risk fence; not entry STOP admission |
| `place_local_market_sell` → `create_market_sell_order` | Rollback, taker exit, force-close | De-risk fence; exact-ID ambiguity handling |
| `close_global_short_market` → `create_market_buy_order`, `reduceOnly=True` | Futures close | De-risk fence; mandatory reduceOnly |
| Indodax create wrappers → `_create_order` → `POST /api/v2/order` | Raw venue boundary | Inherits the calling lifecycle classification |
| Cancel wrappers | Cancel existing order | Not create exposure; retain final-fill reconciliation |

No additional private CEX create-order endpoint was found in the modular `executor/venues/*` adapters or Go scanner/exchange code during this continuation. The direct order wrappers remain concentrated in the exchange facade and the Indodax TAPIv2 adapter. Paper-exchange create methods are simulation-only. The generic mutation gateway is initialized but has no active production call-site in the inspected executor orchestration.

### New finding

| ID | Finding | Remediation | Status |
|---|---|---|---|
| R-45 | Startup recovery could retire an older terminal spot-entry record before its lifecycle fill was reconciled. If a newer pending entry for the same pair already existed, the guard in `_finalize_terminal_entry` returned success and skipped the older order's cumulative fill. A late partial/full spot fill could therefore be dropped from hedge reconciliation. | Do not retire ENTRY records until lifecycle finalization succeeds. When a terminal entry conflicts with a newer pending entry, or fill finalization cannot complete, explicitly reopen the record as `UNVERIFIED`, keep it in the recovery index, record the pending-recovery reason, and halt new exposure for that pair. A dedicated registry transition bypasses terminal monotonic merge only for this explicit unresolved-recovery case. | FIXED; R-45 regression and current-head CI passed |

### Latest non-bypass changes reviewed

- Cancel reconciliation now performs up to three short exact-order fetches after cancel, stopping only on a terminal status. A still-open, malformed, unavailable, or not-found result keeps the pending state; it does not authorize a replacement order.
- Balance-snapshot cleanup removes stale snapshots on sizing/risk rejection paths. This is state hygiene, not an order-submit path.
- Hedge claim transitions remain bound to the exact hedge client ID. Terminal zero-fill rotates the claim's venue ID; stale callbacks for an older ID cannot abandon or confirm a newer retry.
- Futures hedge PREPARED/fence failure is distinct from the actual venue boundary via `hedge_submit_started`; LIVE no-service branches remain blocked by the explicit GlobalStop requirement.
- Global STOP method signatures were rechecked against spot, futures, and gateway callers. NOT_FOUND and lookup exceptions leave submit attempts unresolved; they are not treated as definitive rejection.
- De-risk paths use the separate de-risk fence and remain allowed under STOP. Rollback retry predicates are limited to explicit HTTP 429 and explicit venue settlement/balance rejections; timeout/reset/5xx are not retryable.

### Verification

GitHub Actions run [44044178958](https://github.com/nzf210/nafaz_arb/actions/runs/44044178958) completed **SUCCESS** for R-45 head `a3b4e937`:
- Python executor suite: **711 passed, 4 skipped, 111 warnings**.
- Disposable PostgreSQL submit-fencing integration: **4 passed**.
- VPS migration runner, schema/idempotency/RLS checks, Go tests/race/vet, and Docker builds: all five jobs passed.
- The `integration` pytest marker remains unregistered and emits warnings; it did not fail the jobs.

These results verify the R-45 commits through `a3b4e937`, not the subsequent R-46 remediation. No local VPS or live CEX test was performed.

### Remaining release gates

- Real per-venue sandbox/paper contracts: client-ID idempotency and exact-ID visibility, eventual consistency, pending/partial hedge, cancel/fill race, and reduceOnly semantics.
- Operator-authenticated resolution operational controls: verified operator identity, HMAC secret custody/rotation, dual approval, audit retrieval, and runbook.
- Repeated real PostgreSQL multi-process disconnect/fault-injection and validation against the actual VPS topology; disposable CI PostgreSQL is not VPS production sign-off.
- Explicit approval/remediation for any futures minimum-notional overhedge policy and hard-drift handling.
- Optional de-risk intents can remain Redis/best-effort when the Supabase order-registry writer is disabled; this is a documented restart-recovery trade-off.

**Status: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.

### R-46 — Missing order registry must not ACK a recovered venue order

| ID | Finding | Remediation | Status |
|---|---|---|---|
| R-46 | `_persist_reconciled_submit_order` returned successfully when `order_registry` was `None`. Its caller then marked the durable Global STOP submit attempt `ACKNOWLEDGED`, even though the exact-client-ID venue order had not been attached to a durable lifecycle record. This contradicted the required persist-before-ACK recovery ordering. | Missing registry now raises. The existing recovery exception path records the lookup evidence but leaves the submit attempt in `SUBMITTING/UNKNOWN`; startup remains globally fenced. The successful recovery regression now supplies a fake registry, and a new fake-venue test proves that a missing registry cannot ACK the attempt. | FIXED; targeted regression and full CI passed |

**R-46 verification:** source/test head `77906cf1f650dc084ec01ab4a3ea65b6909994f8` passed GitHub Actions [44046589327](https://github.com/nzf210/nafaz_arb/actions/runs/44046589327). Python: **712 passed, 4 skipped, 111 warnings**; disposable PostgreSQL submit-fencing integration: **4 passed**; VPS migration runner, schema/idempotency/RLS, Go/race/vet, and Docker jobs all passed (five jobs total).

The first R-46 CI attempts failed because two positive recovery fixtures (including the futures lookup case) still omitted the now-required fake order registry. The fixtures were corrected to assert registry persistence before ACK; the final run above is green. The `integration` pytest marker and existing deprecation warnings remain non-fatal.
### R-47 — Recovery lookup errors were mislabeled as NOT_FOUND

| ID | Finding | Remediation | Status |
|---|---|---|---|
| R-47 | `_reconcile_durable_submit_attempts` routed every exception through `reconcile_submit_attempt_not_found`. A timeout/history endpoint failure, malformed lookup payload, missing order intent, or registry write failure could therefore be recorded as `last_lookup_result=NOT_FOUND` even though the venue lookup had not proven absence (and in some cases had actually found the order). The attempt stayed unresolved, so this was an evidence-integrity defect rather than an entry-fence release, but it could mislead manual resolution. | Only a successful exact-ID lookup returning `None` records `NOT_FOUND`. Lookup exceptions, malformed results, missing registry/intent, registry persistence failure, and ACK persistence failure are recorded as `UNKNOWN`; the durable `SUBMITTING/UNKNOWN` attempt remains globally blocking. Added fake-venue timeout and registry-write-failure regressions; retained a separate exact-NOT_FOUND test. | FIXED; full CI passed |

**R-47 verification:** source/test head `8f2d309c7d85128c30fa041bc5efc4da261eec35` passed GitHub Actions [44047469831](https://github.com/nzf210/nafaz_arb/actions/runs/44047469831). Python: **714 passed, 4 skipped, 111 warnings**; disposable PostgreSQL submit-fencing integration: **4 passed**; all five CI jobs (Go/race/vet, VPS migration runner, schema/idempotency/RLS, Docker builds, Python) passed.

The first R-47 CI attempt exposed two test/implementation follow-ups: the fake submit ledger needed an UNKNOWN transition method, and the recovery refactor had accidentally omitted `_group_recovered_positions`. Both were corrected; the final run above is green. The `integration` pytest marker and existing deprecation warnings remain non-fatal.

## Audit execution 2026-11-19 — R-50 stale spot-slot retirement during an in-flight submit

**Audited baseline:** `d3e5af62cafa03574ec46c2b631ee48543fa78e7`  
**Source fixes:** `409c730d414bddded57b65de1f8d6c3d0e4036fd`, `57d1c2cf1d783cd9e4fd7fd2b8d9f296d6bb40a9`  
**Regression tests:** `705e3751fcd8633daf81cace18be0330c432216c`, `e8b967dfa1bc9c225502c6676b1a2c9097cb0670`, `868f568d8890a133a64c6ef72993b1f844a6f455`

### Finding

- [x] R-50: `OrderSlotManager.reconcile_active_slots` released stale `RESERVED` rows unconditionally before considering active client IDs or the durable submit ledger. A spot slot remains `RESERVED` from admission until the venue acknowledgement is persisted and `activate_slot` runs.
- [x] The exchange-reconciliation loop runs independently of the entry request. If a venue POST remains in flight beyond the reservation age threshold (default 60 seconds), the sweeper could mark its reservation `RELEASED`. `activate_slot` updates only `RESERVED`, so a later acknowledgement could not restore the released slot. A subsequent entry could then exceed the configured venue/quote slot cap.
- [x] The old order also reserved a slot before committing the Global STOP `PREPARED` row, leaving a pre-submit interval in which the sweeper had no durable evidence that the reservation belonged to an admitted submit.

### Remediation

- [x] Spot entry now commits durable `PREPARED` before creating its slot reservation. If reservation/admission fails before the venue boundary, the existing exception path marks the attempt `ABORTED` and releases the reservation.
- [x] The database sweeper now releases an old `RESERVED`/`ACTIVE` reservation only when its client ID is absent from the caller's active set and no durable submit attempt for that ID is in `PREPARED`, `SUBMITTING`, or `UNKNOWN`.
- [x] A successful explicit `ABORTED`/definitive `REJECTED` transition permits stale reservation cleanup. Ambiguous attempts retain their slot.
- [x] The in-memory sweeper continues to preserve caller-supplied active client IDs; LIVE uses the PostgreSQL ledger-backed branch.

### Verification

- [x] Fake-venue regression asserts ordering: PREPARED → slot reservation → shared fence → venue create; definitive rejection releases the slot.
- [x] Disposable PostgreSQL integration ages reservations and verifies PREPARED and SUBMITTING rows remain reserved; after PREPARED is explicitly ABORTED, only that reservation is released.
- [x] Source/test head `868f568d8890a133a64c6ef72993b1f844a6f455` completed GitHub Actions workflow [44492169205](https://github.com/nzf210/nafaz_arb/actions/runs/44492169205): all five jobs successful. Python suite: **746 passed, 10 skipped, 117 warnings**. PostgreSQL schema/integration job: **11 passed**. Go tests/race/vet, migration runner, and Docker builds passed.
- [x] The branch head immediately before this execution, `d3e5af62`, also had all five CI jobs successful in workflow [44489672994](https://github.com/nzf210/nafaz_arb/actions/runs/44489672994).

### Revalidated surrounding paths

- [x] Spot BUY and futures short SELL remain the only active production entry create paths found in the previously enumerated executor/venue inventory; both require durable PREPARED/SUBMITTING and the shared PostgreSQL session advisory fence.
- [x] Indodax TAPIv2 raw `POST /api/v2/order` remains a wrapper whose exposure classification follows its caller. Generic MutationGateway create remains fenced; no active production caller was found in the inspected orchestration.
- [x] Spot SELL, futures `reduceOnly=True` BUY, rollback, force-close, and cancel remain de-risk/cancel paths. The separate de-risk lane still proceeds during Global STOP; no new entry fence was added to those operations.
- [x] The 33 commits since baseline were reviewed for execution-path changes: execution-module and hedge-venue allowlists, shared module/venue/quote slot caps, durable-intent-bound scoped fence, compatibility entry routing, and independent de-risk lock lane. No new direct CEX create-order bypass was found in those diffs.
- [x] `OrderSyncWorker.sync_once` currently has one production caller in `_exchange_reconciliation_loop`, which runs under `_exchange_reconciliation_lock`. Its `run()` worker is not scheduled by `start()`, and `maybe_sync()` has no production caller in the inspected engine. No concurrent OrderSyncWorker caller/race was established in this execution.

### Remaining release gates

- [ ] Finish a fresh, exhaustive branch-head call-site inventory across every Python/Go adapter and indirect wrapper; this execution revalidated the prior inventory and all changed execution paths, not a new local clone-wide grep (GitHub clone/DNS was unavailable).
- [ ] Complete operator identity provisioning, HMAC secret custody/rotation, dual approval, audit retrieval, and manual-resolution runbook.
- [ ] Repeat PostgreSQL multi-process disconnect/fault injection under stress and validate the actual VPS topology; disposable CI PostgreSQL is not VPS sign-off.
- [ ] Complete real per-venue sandbox/paper contracts for exact client-ID visibility/idempotency, eventual consistency, pending/partial hedge, cancel/fill race, and reduceOnly behavior.
- [ ] Approve the futures minimum-notional overhedge/delta-drift policy and close the Redis-only/best-effort de-risk persistence gap.

**Overall status: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.


### R-50 follow-up — safe retirement of stale PREPARED intents

**Additional source fix:** `513d7f8eee066892ab665620f36121316e78d18b`  
**Final regression head:** `4e169fb3f50e9ad9693da99d07081d203402b915`

- [x] The new PREPARED-before-slot ordering exposed a second lifecycle requirement: a process can crash after PREPARED and slot reservation but before acquiring the submit fence. Such a row is provably pre-venue, but preserving PREPARED forever would strand its slot.
- [x] The slot sweeper now attempts `pg_try_advisory_xact_lock(FENCE_LOCK_KEY)` before retiring stale PREPARED attempts. This is the same advisory key used by the session-level entry fence.
- [x] If another entry currently owns the session fence, cleanup does not retire PREPARED; its slot remains reserved. If the fence is free and the PREPARED attempt is older than the slot cutoff, it is transitioned to ABORTED with a reason and resolution timestamp. A paused submitter that later resumes cannot cross the venue boundary because `order_submit_fence` requires status PREPARED.
- [x] SUBMITTING and UNKNOWN are never automatically aborted by this cleanup. They remain durable and continue to protect their slots.
- [x] PostgreSQL regression holds the shared session lock from a separate connection and verifies stale PREPARED stays reserved; after releasing the lock, stale PREPARED becomes ABORTED/released, SUBMITTING remains reserved, and an active caller ID remains reserved until it is no longer active.

**CI history:** an initial run for the extended fixture failed because the test aged reservation rows but not the corresponding submit-attempt `created_at`; the implementation correctly uses the durable attempt age. The fixture was corrected to age both records. Final head `4e169fb3` passed workflow [44493239020](https://github.com/nzf210/nafaz_arb/actions/runs/44493239020): all five jobs successful; Python **746 passed, 10 skipped, 117 warnings**; PostgreSQL integration **11 passed**; Go tests/race/vet, VPS migration runner, and Docker builds passed.

**R-50 status remains FIXED in source and regression tests.** Production VPS and real CEX validation remain open.


## Audit execution 2026-11-20 — R-51 ambiguous submit retirement and R-52 market identity

**Audited branch head before documentation:** `43163e1580cd8c48a585ddeed94e81feb0202770`

### R-51 — aged unacknowledged orders must not be auto-retired

- [x] Removed the recovery shortcut that marked a `submitting`/`pending` order `canceled/RECONCILED`, retired its registry record, and cleared pending recovery when the parent position was absent or the order was older than 180 seconds.
- [x] A successful exact-client-ID lookup returning `None` remains ambiguous. Venue history retention, propagation delay, or eventual consistency can hide an accepted order; age and missing parent state are not proof of rejection.
- [x] Recovery now retains the record in the pending-recovery index and halts the affected exposure scope. Only authoritative venue evidence or authorized operator resolution may release it.
- [x] Added fake-venue regressions for both independent conditions: old intent with parent position restored, and recent intent with parent position absent.

### R-52 — contradictory local market metadata must fail closed

The single-flight market gate previously trusted `PairInfo.base_asset` before parsing the actual local symbol. A stale signal such as `ETH_IDR` with `base_asset=BTC` could be classified as BTC/IDR, allowing the same-market check to inspect the wrong market.

- [x] Added `resolve_local_market_identity`, requiring parsed symbol base/quote to agree with explicit metadata when both are present.
- [x] Signal admission and the in-fence pre-submit guard reject contradictory or incomplete market identity.
- [x] Existing active/pending records with invalid identity on the same venue block new exposure rather than being silently skipped.
- [x] Updated copied test fixtures to keep local symbol, base asset, and quote asset consistent; added base/quote mismatch regressions.

### Revalidated order-create inventory

| Boundary | Call-site | Classification |
|---|---|---|
| `executor/exchange_orders.py` | `create_limit_buy_order` | Spot entry BUY — durable PREPARED/SUBMITTING + shared PostgreSQL session fence |
| `executor/exchange_futures.py` | `create_market_sell_order` with `reduceOnly=False` | Futures short entry/hedge — durable PREPARED/SUBMITTING + shared fence |
| `executor/exchange_orders.py` | `create_limit_sell_order` | Spot exit — de-risk lane |
| `executor/exchange_orders.py` | `create_market_sell_order` | Spot rollback/force-close — de-risk lane |
| `executor/exchange_futures.py` | `create_market_buy_order` with `reduceOnly=True` | Futures close — de-risk lane |
| `executor/indodax_v2.py` | `_create_order` → `POST /api/v2/order` | Raw venue wrapper; public BUY/SELL methods inherit caller classification |
| `executor/mutation_gateway.py` | dynamic `create_order_direct` / `create_order` | Generic create is fenced and rejects when PostgreSQL fencing is unavailable; no active production caller found in inspected orchestration |
| `executor/venues/*` | modular adapters | No direct create-order call-site found in the inspected adapters |

Spot and futures LIVE entry methods explicitly reject a missing `GlobalStopService`; engine startup also refuses LIVE mode without `POSTGRES_DSN`. Mock mode is the only compatibility path without the PostgreSQL fence. Cancel and de-risk operations remain outside the entry STOP fence.

### Verification

- Source/test head: `43163e1580cd8c48a585ddeed94e81feb0202770`.
- GitHub Actions workflow [44698742920](https://github.com/nzf210/nafaz_arb/actions/runs/44698742920): all five jobs passed.
- Python suite: **754 passed, 10 skipped, 117 warnings**.
- Disposable PostgreSQL schema/integration job: **11 passed**, including the existing multi-process submit-disconnect tests.
- Go tests, race tests, vet, VPS migration-runner tests, and scanner/executor Docker builds passed.
- Earlier intermediate runs exposed three stale test fixtures whose copied ETH/SOL symbols still carried BTC metadata. The fixtures were corrected and the final source/test head passed. This was not treated as a production test pass until the corrected head completed CI.

**Remaining release gates:** operator identity and HMAC secret governance/rotation, dual approval and manual-resolution runbook; repeated PostgreSQL multi-process disconnect/fault injection against the actual VPS topology; real per-venue sandbox/paper contracts for exact client-ID visibility and eventual consistency; approved minimum-notional overhedge/delta-drift policy; and durable de-risk persistence when Redis/registry writers are unavailable.

**Overall status: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, or cutover was performed.


## 2026-11-21 follow-up — R-53 and R-54

### R-53 — durable submit recovery must resolve the exact venue market

EngineRecoveryMixin._reconcile_durable_submit_attempts previously called for_venue(exchange) without passing the durable attempt's market_type. This is incorrect for a venue such as MEXC that exposes both spot and futures clients. The base venue key can point to only one of those markets; a spot attempt could therefore query the configured/default client rather than the MEXC spot account (and vice versa). A wrong-client lookup could be recorded as NOT_FOUND. The attempt remained unresolved and the global entry gate stayed closed, so this was a recovery-routing defect rather than a demonstrated duplicate-entry bypass.

Fix: normalize the durable market type before resolving the client (spot/local → spot; future/futures/perpetual/swap → futures), pass that market to for_venue(exchange, market), and fail closed as UNKNOWN if a market-aware resolver or exact client is unavailable. There is no fallback to the ambiguous one-argument resolver.

### R-54 — startup spot-inventory verification undercounted shared asset requirements

_verify_recovered_spot_legs claimed to aggregate by (local venue, base asset) but its key also included pair_tag. Consequently, two active positions on the same venue and base asset were checked independently against the same total venue balance. Example: two restored routes each require 1 BTC while the venue holds 1.5 BTC; each 1 BTC check passed even though aggregate backing is short by 0.5 BTC.

Fix: aggregate required quantity by (local_exchange, base_asset), fetch the venue balance once per group, and apply a deficit to every affected global symbol. Non-finite/negative recovered quantities and non-finite/negative venue balances now fail closed.

### Explicit de-risk-only script call-sites

scripts/resolve_ai_position.py contains direct spot create_market_sell_order and futures create_market_buy_order calls. The former sells an existing spot holding; the latter sends reduceOnly=True to close an existing short. They are manual de-risk operations, not exposure-opening entry paths, and are intentionally not routed through the entry Global STOP fence. This script is not an executor production caller. Its static client IDs and lack of exact-client-ID recovery after an ambiguous submit remain a manual-operation limitation; reruns after a timeout must not be treated as safe/idempotent until venue behavior and an operator procedure are validated.

### Verification

- Source/test head: 817eec2bafac85f2b0f242b3681cc4e06574f46b.
- Workflow [44881614430](https://github.com/nzf210/nafaz_arb/actions/runs/44881614430): all five jobs succeeded, including Python executor tests, disposable PostgreSQL integration/multi-process submit-disconnect, Go tests/race/vet, migration-runner tests, and scanner/executor image builds.
- The two preceding intermediate commits had failed CI; the final source/test head above is the verified passing head.
- This does not validate the production VPS PostgreSQL topology or live CEX contracts.

Remaining gates: clone-wide/runtime-instrumented create-order inventory, operator identity and HMAC secret custody/rotation, dual approval and manual-resolution runbook, repeated PostgreSQL multi-process fault injection on the actual VPS topology, per-venue sandbox/paper exact-ID/eventual-consistency tests, minimum-notional overhedge policy, and durable de-risk persistence. Status remains PARTIAL / NOT LIVE-CERTIFIED.


## Follow-up order-path audit — 2026-11-22

Reviewed target branch head before this follow-up: `8167cefe153e5c950e4732c9120bf2c8a0f56fa8`. The follow-up source/test commits are listed below. This is a focused audit of the new generic MutationGateway path and the LIVE order-intent durability gate, not a claim that the entire repository has completed a runtime-instrumented call-site audit.

| ID | Finding | Status / evidence |
|---|---|---|
| R-55 | `EngineOrderIntentMixin._register_order_intent` treated an enabled `GlobalStopService` / `POSTGRES_DSN` as proof that the separate universal order registry was durable. When the Supabase/outbox writer was disabled, `OrderRegistryStorage._persist` could succeed from Redis alone, allowing a required LIVE order intent to pass despite the lifecycle registry not being durable. The code comment already stated that the STOP database is not the order-registry writer, but the condition contradicted it. | **FIXED** in `203d74480ee6b4c3e984ccab1a48ebc7b9b843b4`: required LIVE intents now require `supabase.enabled`; a GlobalStop connection alone no longer satisfies the registry gate. Regression test added in `1e68e26f3462a4550c69e8532e9e6bc139931124` proves Redis-only registry mode is rejected before `_register_order` is called. |
| R-56 | `MutationGateway.execute_create_order` previously submitted through the caller-supplied client without verifying that the client belonged to the exchange and market recorded in the durable intent. A mismatched client could therefore send to venue B while the ledger claimed venue A. The same entry method also accepted risk-reducing spot SELL / futures `reduceOnly` mutations, which would put exits behind the entry STOP lane. | **FIXED** in `b69d82cfe8b354c7fc71506a74661b0c23cad6e1`: resolve `for_venue(exchange, market)` when available, require the resolved client's exact `.id`, and fail before PREPARED/slot reservation on mismatch. The generic create method is now explicitly exposure-increasing only: spot SELL and futures reduceOnly are rejected from this lane and must continue through the independent de-risk path. Fake-client regressions are in `b10ae10a910eb9f7851ca26c88847496d2698802` and `e83fa8ec1ed7fa6c057e740919732455a528ee74`. |
| R-57 | The generic gateway and spot-entry pre_submit_guard previously received no durable intent scope. A no-op callback could not demonstrate which exchange/market/symbol/pair was admitted. | **FIXED (2026-11-26)** — order_submit_fence now passes immutable SubmitAdmissionContext derived from the durable PREPARED row, including a fingerprint over amount specification and recovery context; it revalidates the same context under FOR UPDATE before SUBMITTING. The live spot guard checks all scope fields. Legacy no-argument callbacks fail closed. No production generic-gateway create caller was found. |
| R-58 | The current spot single-market admission guard reads process-local state plus shared Redis active/pending keys. It does not query a canonical PostgreSQL active-market reservation. If Redis returns an empty keyspace after eviction/flush while another executor still owns an active position, a peer with empty local memory has no durable active-market proof. The global submit lock serializes requests but does not by itself reject a previously ACKNOWLEDGED order/position. | **OPEN / RESILIENCE NOT PROVEN** — add a durable cross-instance market-exposure reservation or an equivalent transactionally checked canonical gate before claiming Redis-loss safety. Do not solve this by blocking de-risking. |

### Current order-path classification

- Spot BUY and futures SELL with `reduceOnly=False` remain exposure-increasing and require durable PREPARED/SUBMITTING plus the shared PostgreSQL session advisory fence.
- Futures hedge submission remains tied to the parent spot fill and durable hedge-generation claim; it must not be treated as an unrelated new market entry or blocked by a duplicate-position guard for the parent pair.
- Spot SELL exits/rollback/force-close and futures BUY `reduceOnly=True` remain de-risking operations outside the entry STOP fence. This follow-up did not change those production paths.
- `MutationGateway.execute_create_order` has no production caller in the inspected branch paths and is not yet the sole mutation boundary. The architecture's intended gateway centralization must not be represented as completed wiring.
- Indodax TAPIv2 continues to funnel its raw order POST through `_create_order`; production entry still reaches it through the spot wrapper. No new adapter create-order caller was introduced by this follow-up.

### Verification status for this follow-up

- Source fixes: `203d7448` (LIVE registry gate) and `b69d82cf` (generic venue/risk-lane binding).
- Regression tests: `1e68e26f`, `b10ae10a`, and `e83fa8ec`.
- GitHub combined status for the earlier branch head `8167cefe` returned no status entries, and the available commit-workflow lookup returned no PR-triggered runs. Therefore no CI result is claimed for these follow-up commits until a check run is observed on the resulting branch head.
- A local clone attempt failed with `Could not resolve host: github.com`; therefore no local test execution was possible in this run.
- No merge, deployment, production migration, cutover, or live order was performed.

Remaining gates: clone-wide/runtime-instrumented create-order inventory; scoped durable active-market admission resilient to Redis loss; production wiring and lifecycle registration for MutationGateway; operator identity and HMAC secret custody/rotation; dual approval and manual-resolution runbook; repeated PostgreSQL multi-process disconnect/fault injection on the actual VPS topology; and per-venue sandbox/paper exact-ID/eventual-consistency tests. Status remains PARTIAL / NOT LIVE-CERTIFIED.


## V2 order-path follow-up — 2026-11-23

Reviewed branch source/test head: `8fffeda582f9f4b09765b22c77ffe0ecd3969f3f`.

### Order call-site inventory evidence

The recursive Git tree contains 276 files, including 102 `executor/*.py` files and 151 Python files repository-wide. The tree was enumerated and the order-bearing lifecycle, adapter, recovery, script, and test files were inspected. This is **not** a claim that every Python file has received a full local grep: a local clone remains unavailable because DNS resolution for github.com fails.

Inspected create-order surfaces and their risk classification:

- `executor/exchange_orders.py`: `place_local_limit_buy` -> spot BUY (exposure-increasing); `place_local_limit_sell` and `place_local_market_sell` -> exit/rollback/force-close (de-risking).
- `executor/exchange_futures.py`: `open_global_short_market` -> futures market SELL with `reduceOnly=False` (exposure-increasing hedge); `close_global_short_market` -> futures market BUY with `reduceOnly=True` (de-risking).
- `executor/indodax_v2.py`: limit BUY, limit SELL, and market SELL wrappers all funnel through raw `_create_order` / `POST /api/v2/order`; production entry reaches the BUY wrapper through the fenced spot lifecycle.
- `executor/mutation_gateway.py`: dynamic `create_order_direct` / `create_order` generic entry boundary. No production create caller was found in the inspected branch paths; it is not yet the sole mutation boundary.
- `scripts/resolve_ai_position.py`: direct Tokocrypto market SELL and OKX market BUY with `reduceOnly=True`; both are explicitly de-risk-only and were not moved behind the entry STOP fence.
- `executor/paper_exchange_client.py`: simulated orders only.
- The inspected `executor/venues/*` modular adapters and recovery/order-sync modules showed no direct venue create-order side effects; recovery paths inspected are lookup/adoption/reconciliation paths.

Spot BUY and futures short SELL remain required to use durable PREPARED/SUBMITTING plus the shared PostgreSQL session advisory fence. Exit, close, rollback, force-close, and cancel remain separate risk-reducing paths.

### R-58 — Historical Redis-loss admission gap (pre-reservation fix; recovery gate remains OPEN)

The code evidence confirms the previously recorded risk:

1. `EngineSignalMixin._has_active_or_pending_market` checks process memory and Redis active/pending keys; it does not read a canonical PostgreSQL active-market reservation.
2. `SupabasePositionMixin.position_opened` enqueues the position row into the local SQLite outbox. Delivery to Supabase is asynchronous and the outbox is local to each executor process/volume.
3. The inspected Supabase query API exposes durable open-order registry reads, but no canonical active-position read used by entry admission.
4. Startup restores active positions from Redis. `GlobalStopService.order_submit_fence` blocks unresolved SUBMITTING/UNKNOWN attempts, but an ACKNOWLEDGED attempt is not a durable representation of an open position.

Therefore, after Redis active/pending state is lost, a peer with empty local memory can see an empty Redis keyspace and cannot distinguish it from a genuinely flat market. If the position outbox has not yet reached Supabase, the peer has no durable active-position evidence and the current submit fence alone does not prevent a second market entry. This is a **confirmed resilience gap**, not a claim that an ordinary healthy Redis path is currently bypassing the fence.

This paragraph records the pre-fix assessment and is superseded by the 2026-11-24 durable-reservation implementation below. The branch now has a PostgreSQL local-market reservation created atomically with spot BUY SUBMITTING under the shared session advisory fence, with startup backfill from PostgreSQL positions, unresolved spot BUY attempts, open spot BUY registry rows, and restored Redis state. The remaining R-58 gate is proof of complete backfill/recovery when Redis keys and/or the process-local SQLite outbox volume are lost, plus repeated testing on the actual VPS topology. De-risking remains outside entry STOP admission.

### R-57 — generic admission callback scope FIXED (2026-11-26)

The generic gateway and active spot entry now receive an immutable SubmitAdmissionContext built from the durable PREPARED row. The callback is bound to client order ID, exchange, market type, symbol, side, order type, quantity, price, pair key and an intent fingerprint covering amount specification and recovery context. The service re-reads the intent under FOR UPDATE before SUBMITTING; a legacy no-argument callback fails closed. PostgreSQL market reservation remains the canonical cross-process uniqueness authority. No production create caller for the generic gateway was found, so this closes the API contract rather than changing the active mutation boundary.

### CI correction and evidence

- Run `45000129249` on `9ba44b1a` failed: 7 tests failed, 782 passed, 10 skipped. The failing MutationGateway tests used bare `AsyncMock` objects; dynamic attribute access made `for_venue` appear callable and return an un-awaited mock coroutine, so the strict venue resolver correctly rejected the fake before reaching the lifecycle assertions.
- Test-only correction: commit `8fffeda582f9f4b09765b22c77ffe0ecd3969f3f` introduced a strict fake venue object with an explicit `.id` and only the intended async create method.
- Workflow `45132361737` on `8fffeda`: **SUCCESS, 5/5 jobs**. Python: **789 passed, 10 skipped, 117 warnings**. PostgreSQL schema/integration: **11 passed**. Go race tests and `go vet`: passed. VPS migration-runner validation and scanner/executor Docker builds: passed.
- The PostgreSQL tests used disposable CI PostgreSQL, not the actual VPS topology. Local tests were not run because `git clone` failed with `Could not resolve host: github.com`.

No source-code behavior changed in this follow-up; only the test fake was corrected. No merge, deployment, production migration, cutover, or live order was performed. Overall status remains **PARTIAL / NOT LIVE-CERTIFIED**.


## R-59 — exact-venue recovery fallback bypass CONFIRMED / FIXED IN SOURCE

A follow-up call-chain check found that `RecoveryDiscoveryMixin._client_for_exchange()` correctly returns `None` for an unavailable/unconfigured venue, but `RecoveryRegistryMixin._fetch_order_by_client_id()` and `_fetch_order_by_role()` then fell back to `self.client` (the configured base pair facade). This undid the exact venue/market selection at the final lookup boundary. A MEXC spot/futures record with no matching exact client could therefore be queried against the default Indodax/OKX facade, producing a false NOT_FOUND or a misleading symbol error. It did not create a new order, but it violated exact-client-ID reconciliation and could delay or misclassify an already accepted order.

The minimal source fix removes both fallbacks and raises before any venue lookup when the exact exchange/market client cannot be resolved. Mock mode retains the universal paper-client fallback only; LIVE mode raises before lookup when the exact venue/market client is unavailable. A regression test covers both spot and futures paths and asserts that none of the default facade lookup methods are called. Verified by workflow `45133454526` on source/test head `cf8edbbb`: 5/5 jobs succeeded; Python 790 passed/10 skipped/117 warnings; PostgreSQL schema/integration 11 passed; Go race/vet, Docker builds, and migration-runner validation passed.


## 2026-11-23 clone-wide runtime order-call scan and R-59 verification

The production source scan is now complete for the branch tree: all 102 `executor/*.py` files were inspected with create-order patterns, all 43 non-test Go files were inspected, and the only Python utility under `scripts/` was inspected. The second utility is a shell migration runner. Tests were not counted as runtime call-sites.

Confirmed runtime create surfaces:

1. `executor/exchange_orders.py`: spot BUY limit; spot SELL limit; spot SELL market. BUY is entry; SELLs are exit/rollback/force-close.
2. `executor/exchange_futures.py`: futures SELL market with `reduceOnly=False` opens the short hedge; futures BUY market with `reduceOnly=True` closes it.
3. `executor/indodax_v2.py`: public limit BUY, limit SELL, and market SELL wrappers converge on raw `_create_order` / `POST /api/v2/order`.
4. `executor/mutation_gateway.py`: generic dynamic `create_order_direct` / `create_order` boundary. No production create caller was found in the inspected call graph; it is not yet the only mutation boundary.
5. `scripts/resolve_ai_position.py`: direct Tokocrypto market SELL and OKX market BUY with `reduceOnly=True`; both are explicitly de-risk-only.
6. `executor/paper_exchange_client.py`: simulated orders only. `executor/venues/*` contains no direct create-order implementation. `exchange_common.py` uses private open-order listing endpoints only. Recovery, adoption, order-sync, and reconciliation modules contain no create-order side effects.
7. The 43 production Go files contain no create-order call-site; the Go component is the scanner/API/Telegram side, not the CEX executor.

All exposure-increasing CEX call-sites are therefore the canonical spot BUY and futures short SELL wrappers plus the currently uncalled generic gateway. Spot/futures de-risk, cancel, and the one-off manual unwind remain outside the entry STOP fence.

R-59 final behavior: LIVE recovery now raises if exact (exchange, market) resolution returns no client and never queries the default pair client. Only mock/paper mode may use the venue-neutral simulator fallback. The first attempt (workflow `45133192762`) exposed three legacy paper-mode fixtures that relied on that simulator fallback; commit `cf8edbbb` restricted the fallback to `mock_mode` and kept LIVE fail-closed. Final workflow `45133454526` succeeded 5/5.

Remaining open: R-58 Redis/outbox-loss recovery and reservation backfill completeness; operator-authenticated manual resolution governance; real VPS PostgreSQL multi-process disconnect/fault injection; and venue sandbox contract verification. Full runtime call-site source inventory is now closed for this tree, but this does not certify venue behavior or live readiness.


## Durable market exposure reservation update — 2026-11-24

| ID | Finding | Remediation / evidence | Status |
|---|---|---|---|
| R-58 | Redis-only active/pending market admission could miss an existing local spot exposure after key loss or process restart. The Global STOP submit fence serialized requests but did not retain market ownership after ACK. | Added the PostgreSQL executor_market_exposure_reservations table with a unique active (local_exchange, base_asset, quote_asset) claim. Spot BUY creates the claim in the same PostgreSQL transaction as PREPARED -> SUBMITTING while the shared session advisory fence is held. Startup backfill scans active PostgreSQL positions, unresolved spot BUY attempts, open spot BUY registry rows, plus Redis-restored positions/pending entries. Verified exit/force-close releases only after both legs are venue-verified flat; definitive rejection releases its own claim. Ambiguous submit, ACK persistence failure, Redis loss, and database disconnect retain the claim. | IMPLEMENTED AND CI-VERIFIED on baseline `bfc69454`; disposable PostgreSQL multi-process submit-disconnect passed in workflow `45568229845`. Actual VPS topology and legacy/outbox-loss proof remain OPEN. |

**Safety boundary:** this reservation applies only to exposure-increasing spot BUY. Spot SELL, futures reduceOnly=true, cancel, rollback, force-close, and other de-risking operations remain outside the entry STOP fence. Reservation release is post-close metadata work; a release failure leaves the market blocked and does not undo a completed de-risk action.

The branch remains NOT LIVE-CERTIFIED. Operator-authenticated manual resolution, real VPS PostgreSQL disconnect/fault injection, and venue contract verification remain outstanding.


## 2026-11-25 follow-up — R-60 generic futures admission and R-61 atomic rejection cleanup

**Audited branch head:** `bfc69454c729e57b403a8d8e48e5845c0b47d23b`  
**Source/test remediation head:** `6d211b0d21bd3074c5a32d84add4054ccae610d7`

### R-60 — generic gateway could open futures exposure outside the hedge-generation lifecycle

The generic `MutationGateway.execute_create_order` accepted futures SELL and futures BUY when `reduceOnly` was false. It persisted PREPARED/SUBMITTING and used the global fence, but it did not own the durable parent spot-fill hedge-generation claim enforced by `EntryHedgeMixin`. A future caller could therefore create a naked futures short or long through the generic path. No production create caller was found; this was an exposed API boundary, not an observed live caller bypass.

**Fix:** generic futures exposure-increasing creates now fail closed before PREPARED, slot reservation, or venue I/O. Futures reduceOnly remains rejected to the independent de-risk path. The only enabled LIVE futures entry is `EntryHedgeMixin._submit_entry_hedge_order`, which binds the order to the parent spot fill and durable hedge-generation claim. Generic spot BUY remains protected by the PostgreSQL local-market reservation created atomically with SUBMITTING. The intent-scoped SubmitAdmissionContext guard is now verified; the PostgreSQL market reservation remains the canonical market uniqueness control.

### R-61 — definitive rejection and market-reservation release were not atomic

`mark_submit_rejected` previously committed the submit-attempt transition and released the reservation in a second database operation. A process crash between them could leave a REJECTED intent with an ACTIVE reservation indefinitely. This was a stale-claim/liveness defect, not an exposure-opening bypass.

**Fix:** submit status transition and reservation release now execute in one PostgreSQL transaction. Callers already inside the submit fence reuse its yielded connection; post-boundary recovery callers acquire one connection for both writes. If reservation release fails, the REJECTED transition rolls back too. A fault-injection regression covers rollback and successful paired commit.

### Verification and remaining gates

- Baseline workflow [45568229845](https://github.com/nzf210/nafaz_arb/actions/runs/45568229845) on `bfc69454` succeeded 5/5 jobs. Python: **809 passed, 11 skipped**. Disposable PostgreSQL integration: **12 passed**, including backend termination during a fake venue request and peer blocking with durable `SUBMITTING` / `ACTIVE` reservation.
- R-60/R-61 source/test head `6d211b0d` completed workflow [45571240202](https://github.com/nzf210/nafaz_arb/actions/runs/45571240202) **SUCCESS, 5/5 jobs**: Python **811 passed, 11 skipped, 11 warnings**; disposable PostgreSQL integration **12 passed**; Go tests/race/vet, Docker builds, and migration-runner checks passed. Documentation head `45910f22` also completed [45571374728](https://github.com/nzf210/nafaz_arb/actions/runs/45571374728) **SUCCESS, 5/5 jobs**.
- R-57 FIXED: the generic gateway and spot-entry guard now use durable-intent-scoped SubmitAdmissionContext; legacy no-argument callbacks fail closed. No production generic-gateway create caller was found.
- Operator resolution has HMAC signature, nonce/replay protection, two distinct evidence references, state precondition, and append-only audit persistence. Operator identity/provisioning, secret custody/rotation, dual approval, audit retrieval, and runbook remain OPEN.
- Disposable PostgreSQL multi-process disconnect/fault injection is CI-verified, but repeated testing against the actual VPS PostgreSQL topology and legacy/outbox-loss recovery remain OPEN.
- Per-venue sandbox/paper exact-client-ID idempotency/visibility, eventual consistency, pending/partial hedge, cancel/fill race, and reduceOnly semantics remain OPEN.
- Minimum-notional overhedge/delta-drift policy and durable de-risk persistence during Redis/registry-writer outage remain OPEN.

**Overall status: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.


### R-62 — manual de-risk utility retry is not exact-client-ID reconciled

`scripts/resolve_ai_position.py` is deliberately outside the entry STOP fence: it submits a Tokocrypto spot market SELL and an OKX futures market BUY with `reduceOnly=True`. It uses fixed client IDs (`resolveaispotv1`, `resolveaifuturesv1`) and, before a new POST, does not perform an exact-client-ID lookup to adopt a prior order. It fetches by exchange order ID only after receiving an acknowledgement that contains an ID. A timeout/lost acknowledgement followed by rerunning the utility can therefore repeat the same client-ID create request; whether each configured venue treats that as idempotent has not been proven by sandbox contract tests.

**No source change was made:** these are de-risk-only operations and must not be moved behind the entry STOP fence. Until venue idempotency/exact-ID semantics are verified and the utility has a guarded retry/resolution flow, operators must inspect the venue before rerunning after any ambiguous result. Spot SELL remains bounded by the current free balance; futures BUY remains `reduceOnly=True`, so this is not an entry-lane bypass, but duplicate close semantics remain unverified.

### Manual STOP/operator authentication boundary

`resolve_submit_attempt_signed` verifies HMAC, timestamp, nonce, two distinct evidence references, unresolved state, and writes an audit row. The signed payload's `operator_id` is still a claimed string; there is no identity-provider binding, dual approval, or secret custody/rotation workflow in this repository. `acknowledge_resume` accepts an operator string and expected epoch but has no signature check and no production command caller was found. Do not expose either API as an operator-authenticated workflow until those controls are implemented.

## 2026-11-26 follow-up — R-57 intent-scoped admission contract

**Finding:** the optional pre-submit callback was invoked with no arguments before the durable intent was loaded. This allowed a callback to return True without receiving any verifiable order scope. The PostgreSQL reservation was already the canonical uniqueness control, so this was an admission-contract/auditability defect rather than a proven production reservation bypass.

**Fix:**
- SubmitAdmissionContext is built from the durable PREPARED row while the shared session advisory lock is held.
- The context includes client order ID, exchange, market type, symbol, side, order type, quantity, price, pair key, and a SHA-256 fingerprint covering amount_spec and recovery_context.
- The callback receives that context. The row is then re-read FOR UPDATE; any field/fingerprint change rejects before SUBMITTING.
- The active spot-entry guard compares the full context with the entry being submitted before consulting active/pending pair state.
- A legacy no-argument callback fails closed and leaves PREPARED; fake-gateway and disposable PostgreSQL integration fixtures now exercise the scoped contract.

**Scope:** no de-risk path was changed. Generic futures create remains disabled; no production create caller for the generic gateway was found.

**Remaining release gates:** R-58 Redis/outbox-loss recovery and reservation backfill completeness; operator identity/authentication, dual approval and secret custody; repeated fault injection on the actual VPS PostgreSQL topology; per-venue sandbox idempotency/visibility/eventual-consistency contracts; manual de-risk exact-client-ID retry resolution.

**Overall status: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.

### Verification — R-57 scoped admission source/test head

Source/test commit `a5d7c05f8a217c565a91dc007874dcb1e83c4f79` passed GitHub Actions workflow [45777304013](https://github.com/nzf210/nafaz_arb/actions/runs/45777304013), **5/5 jobs SUCCESS**. Python executor suite: **812 passed, 11 skipped, 11 warnings**. Disposable PostgreSQL schema/integration job: **12 passed**, including the real PostgreSQL multi-process submit-disconnect scenario. Go tests, Go race tests, Go vet, scanner/executor Docker builds, and isolated VPS migration-runner validation all passed. The pytest warnings are unregistered `integration` marks; no test failed. This is CI evidence, not repeated testing against the actual VPS PostgreSQL topology or real CEX sandbox certification.


## 2026-11-27 follow-up — R-63 pre-submit hedge failure could suppress spot rollback

| ID | Finding | Remediation | Status |
|---|---|---|---|
| R-63 | `EntryHedgeMixin._execute_entry_hedge` referenced local `hedge_coid` in its exception handler even though that variable is assigned only when `_submit_entry_hedge_order` returns. If STOP/PREPARED/DB failure occurred after a durable hedge-generation claim but before the futures venue boundary, the exception handler could itself raise `UnboundLocalError` while abandoning the claim. That could prevent the already-required risk-reducing spot rollback from executing. | Resolve the exact claim client ID from `order_info.pending_hedge_client_order_id`; clear stale claim metadata at the start of a new generation; make ABANDONED persistence best-effort and ensure its failure cannot block spot rollback. If the DB write fails, the CLAIMED row remains blocking for reconciliation. Added fake-claim regression tests for correct ID, stale-generation isolation, and DB cleanup failure with rollback continuation. | FIXED & CI-VERIFIED on source/test head `70507e392129ffb6cad1f1afc7637c99d7a793b3`; workflow [45957394891](https://github.com/nzf210/nafaz_arb/actions/runs/45957394891) succeeded 5/5 jobs. Python 815 passed/11 skipped/11 warnings; disposable PostgreSQL integration 12 passed; Go tests/race/vet, Docker builds, and isolated migration-runner validation passed. |

This is not a new futures create-order bypass: the failure occurs before the venue boundary. It is a confirmed rollback/recovery defect that could leave a filled spot leg unhedged after a pre-submit STOP/DB failure. No risk-reducing operation was moved behind entry STOP, and no venue retry was added.

**Release state remains PARTIAL / NOT LIVE-CERTIFIED.** Operator-authenticated manual resolution, actual VPS PostgreSQL multi-process disconnect/fault injection, Redis/outbox-loss recovery proof, and per-venue sandbox contracts remain open. No merge, deployment, production migration, cutover, or live order was performed.


**R-63 verification detail:** the new fake-claim tests ran as part of the full `pytest -q` job and passed. The disposable PostgreSQL multi-process submit-disconnect suite also passed (12 tests); this remains CI disposable-PostgreSQL evidence, not repeated fault injection on the actual VPS topology.


## 2026-11-28 follow-up — R-64 hedge-claim outage and R-65 de-risk fence fallback

| ID | Finding | Remediation | Status |
|---|---|---|---|
| R-64 | HedgeIntentClaimService.claim_generation returned None both for a legitimate peer-owned/unresolved generation and for PostgreSQL pool/connection/transaction failure. _submit_entry_hedge_order treated both as contention and returned short_order=None; _execute_entry_hedge then treated every None as a below-minimum wait and returned without invoking the existing spot rollback. A PostgreSQL outage during pre-submit claim admission could therefore leave an already-filled spot leg unhedged while being misreported as ordinary minimum-notional deferral. This was a claim-authority/reconciliation classification failure, not a futures create-order bypass. | Added HedgeClaimUnavailableError: None now means a DB-confirmed peer/unresolved claim only; unavailable pool or failed/indeterminate claim transaction raises. The exception now halts the pair as RECONCILIATION_REQUIRED, retains the active spot market reservation, and records the deterministic claim key; it does not submit futures or automatically roll back spot while the claim commit outcome is ambiguous. A peer may already own the generation or have submitted the hedge. Exact claim-row and venue client-ID reconciliation must establish whether a hedge exists before choosing rollback. A DB-confirmed peer-owned claim remains pending without duplicate submit or competing rollback. Added pool-acquire fault, missing-authority, fake-venue, reconciliation-halt, peer-contention, and no-rollback regressions. | IMPLEMENTED; CI verification pending for this head. |
| R-65 | derisk_fence only treated a narrow connection-error set or the exact text "serialization is unavailable" as a missing advisory-lock authority. A missing Global STOP singleton or an asyncpg schema/grant error during fence acquisition propagated and could block rollback, normal futures close, or force-close even though the failure was in optional de-risk serialization, not the venue operation. | The de-risk wrapper now treats GlobalStopError and asyncpg exceptions raised while entering/leaving the fence as unavailable serialization and yields None so the risk-reducing venue operation can proceed unfenced with a critical log. Invalid client IDs are still rejected before fallback. Exceptions raised inside the yielded venue/caller block are not classified or swallowed; ambiguous venue outcomes still propagate for exact-ID reconciliation. Added missing-row, schema-error, venue-timeout propagation, and invalid-ID regressions. | IMPLEMENTED; CI verification pending for this head. |

**De-risk impact analysis:** R-64 deliberately does not auto-run spot rollback when the claim transaction outcome is ambiguous, because a peer may already have submitted the hedge; it halts the pair and requires exact claim/client-ID reconciliation first. Manual/independent de-risk remains available and is not placed behind entry STOP. R-65 covers the affected callers RollbackMixin._liquidate_unhedged_spot (spot market SELL), ExitExecutionMixin (futures close with reduceOnly), and ForceCloseLegMixin (futures reduceOnly close and spot market SELL). These remain outside entry Global STOP admission. The change only removes the optional PostgreSQL serialization prerequisite when that authority cannot be acquired; it does not disable entry STOP, alter order side/reduceOnly flags, or swallow venue errors.

**Changed source/test files:**
- executor/hedge_claims.py
- executor/entry_hedge.py
- executor/derisk_fence.py
- tests/test_hedge_claims.py
- tests/test_hedge_pre_submit_recovery.py
- tests/test_derisk_fence.py

Source/test commits: 7346bf1, ceed3a4, fb06268, eba1396, 86007bc, 35b06ee, 0f66b3a, 736b60c, d324b7a, e4d72ff, b39de42, a2763ba, b2379c1, a28180c, 8b687ee.

**CI evidence:** the last verified pre-change documentation head a4a6af72 passed workflow [45957800613](https://github.com/nzf210/nafaz_arb/actions/runs/45957800613), 5/5 jobs. The current source/test head 35b06ee7c073c669341745e3e520bf938872dbfe has no workflow run exposed by the connected GitHub Actions read endpoint (which returns PR-triggered runs only; no PR exists for this branch), and its combined commit status contains no status contexts. Therefore R-64/R-65 tests and the current full suite are **not yet CI-verified**; no PASS is claimed for this head.

**Remaining release gates:** operator-authenticated manual resolution and dual approval; actual VPS PostgreSQL multi-process disconnect/fault injection; Redis/local-outbox loss recovery and startup backfill proof; per-venue sandbox client-ID idempotency/eventual consistency; manual de-risk exact-client-ID retry; minimum-notional overhedge/delta-drift policy; and durable post-close state persistence.

**Overall status: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.

## 2026-11-28 follow-up — R-66 unresolved hedge-claim startup recovery gap

| ID | Finding | Evidence / impact | Remediation | Status |
|---|---|---|---|---|
| R-66 | Hedge-generation claims are not included in startup reconciliation. | `HedgeIntentClaimService.claim_generation` commits a `CLAIMED` row before the futures submit-attempt row is prepared. If the claim transaction commits but its response is lost, `HedgeClaimUnavailableError` carries the deterministic `claim_key`; `_execute_entry_hedge` halts the pair, retains the market reservation, and correctly does not submit Futures or race an automatic Spot rollback. However, `EngineRecoveryMixin._reconcile_durable_submit_attempts` enumerates only `executor_submit_attempts`, and `Engine.initialize` invokes that reconciliation after normal startup recovery. There is no corresponding startup enumeration of unresolved `executor_hedge_intent_claims`. The peer-contention query also selects only `claim_key,status`; `claim_generation` returns `None` without exposing the existing claim's exact futures client order ID. Consequently, a pre-submit claim with no submit-attempt row is not independently covered by the exact-client-ID startup reconciliation path. If Redis/order-registry state is also missing, startup has no claim-specific signal from this table to keep the affected exposure gated. This is a recovery-coverage gap, not evidence that a Futures create-order bypass occurred. | Add a durable unresolved-claim reader and startup reconciliation by the exact stored `hedge_client_order_id` through the exact futures venue client. A lookup result of NOT_FOUND, timeout, missing venue client, or eventual-consistency window must remain unresolved; it must not mark the claim ABANDONED or authorize rollback. Until a complete claim/order/position reconciliation and operator-authenticated resolution exist, startup must retain an entry halt. Add fake-venue tests and a PostgreSQL commit-response-loss fault boundary. | OPEN — no source change in this execution. |

### R-66 audit details

- Verified: the R-64 runtime exception path stores `hedge_claim_key`, sets `HEDGE_CLAIM_AUTHORITY_UNAVAILABLE`, marks the pair `RECONCILIATION_REQUIRED`, retains the existing reservation, and does not call the futures venue or automatic Spot rollback.
- Verified: `HedgeClaimUnavailableError` currently carries `claim_key` only. The persisted claim row owns the authoritative `hedge_client_order_id`; deriving a fresh ID from the base claim key is not always safe because terminal zero-fill recovery rotates the stored ID before a later claim retry.
- Verified: normal durable submit-attempt startup recovery resolves exact venue/client IDs and preserves NOT_FOUND as unresolved. That path does not enumerate claim rows created before `prepare_submit_attempt`.
- Verified: peer contention returns `None` after finding an unresolved claim, but the selected row does not expose the stored futures client ID to the waiting caller.
- No order, reservation, or claim was modified during this audit. No manual resolution or venue request was performed.

### De-risk boundary revalidation

R-65 remains an intentional risk-reduction availability tradeoff. `derisk_fence` validates a non-empty stable client order ID before attempting the optional PostgreSQL de-risk lock. If the lock authority cannot be entered because of `GlobalStopError`, asyncpg, connection, timeout, or OS-level database errors, it logs CRITICAL and yields without shared serialization. Exceptions raised inside the yielded venue call are propagated; cleanup errors do not replace the original ambiguous venue error. This does not route Spot SELL, Futures `reduceOnly=True`, rollback, or force-close through the entry STOP fence. It does mean concurrent de-risk calls are not cross-process serialized during database unavailability, so exact-ID adoption and post-order position/balance verification remain mandatory.

The standalone `scripts/resolve_ai_position.py` still contains direct Tokocrypto market SELL and OKX `reduceOnly=True` market BUY calls with fixed client IDs and no exact-client-ID lookup before POST. These are de-risk-only calls, not exposure-increasing entry bypasses. R-62 remains OPEN; do not rerun the utility after an ambiguous result without checking both venue order histories and actual balances/positions.

### Verification for this follow-up

- Branch head inspected before this documentation update: `cbf30ffc31b78221be656349883db3861b1dc696`.
- Source/test head recorded by the current checklist: `35b06ee7c073c669341745e3e520bf938872dbfe`.
- `fetch_commit_workflow_runs` returned no PR-triggered runs for either head, and combined commit status returned no status contexts. The connected workflow-run reader exposes PR-triggered runs only; this is not proof that no push workflow exists, and it is not a CI pass.
- Local clone/test execution was attempted but blocked by DNS resolution for `github.com`. No tests are claimed as run or passed in this follow-up.
- The previously recorded workflow `45957800613` predates R-64/R-65 and is not evidence for the current source/test head.

**Release gates remain open:** R-66 claim-row startup reconciliation; operator-authenticated manual resolution and dual approval; HMAC secret custody/rotation; actual VPS PostgreSQL multi-process disconnect/fault injection; Redis/local-outbox loss recovery; per-venue exact-ID idempotency and eventual-consistency contracts; manual de-risk exact-ID retry; minimum-notional overhedge/delta-drift policy; and durable post-close state persistence.

**Overall status: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.


## 2026-11-29 branch re-audit — R-66 implementation status correction

**Supersedes the 2026-11-28 statement that no startup enumeration of `executor_hedge_intent_claims` exists.** Re-reading the current branch source (head `9f7f0c99063b3439799ef664402d35d4803b61d7`) shows that the R-66 implementation has since been added.

### Verified implementation

- `HedgeIntentClaimService.list_unresolved_claims(limit=1000)` enumerates persisted `CLAIMED` and `SUBMITTED` rows and returns the stored hedge client order ID, parent Spot identity, futures venue/symbol, quantities, ratio, status, and version.
- `Engine.initialize()` invokes both `_reconcile_durable_submit_attempts()` and `_reconcile_durable_hedge_claims()` after normal startup recovery and before `EngineRuntimeMixin.start()` starts signal/listener tasks. If either reconciliation is incomplete, `_recovery_complete` is false and the global entry scope is halted.
- `EngineRecoveryMixin._reconcile_durable_hedge_claims()` selects the exact futures client with `for_venue(futures_exchange, "futures")` and looks up the **stored** claim client order ID. It cross-checks any submit attempt's exchange, futures market type, symbol, SELL/MARKET intent, and parent/claim recovery context.
- A found venue order is adopted into the durable order registry before submit ACK reconciliation. Open/partial orders remain `SUBMITTED`; full terminal fills may become `CONFIRMED`; terminal zero-fill can rotate the claim client ID. Partial terminal fills, malformed responses, missing submit intent, rejected/aborted attempts without verified flat Spot exposure, lookup failures, and NOT_FOUND remain unresolved and halt new entries.
- `NOT_FOUND` is recorded only as lookup evidence; it does not release a claim or prove rejection.

### Remaining R-66 gaps

- Peer contention in `claim_generation()` still selects only `claim_key,status` and returns `None`; the waiting executor does not receive the peer row's stored client order ID. This does not permit a duplicate submit or competing rollback, but it limits immediate runtime adoption/observability.
- Claim reconciliation is invoked only when normal `_run_startup_recovery()` returns complete. If normal recovery is incomplete, startup skips the claim lookup but keeps the global entry gate halted. This is fail-closed, but claim-specific diagnosis is deferred until normal recovery succeeds.
- The six tests in `tests/test_hedge_claim_recovery.py` cover exact-ID open-order adoption, NOT_FOUND retention, full terminal fill, partial terminal fill, REJECTED/ABORTED retention, and parent-intent mismatch. Missing regression cases remain: claim row with no submit-attempt row, missing exact futures client, lookup timeout, malformed/wrong-client-ID response, missing parent order-registry record, and PostgreSQL commit-success/response-loss followed by restart.
- The futures adapter explicitly sends `reduceOnly=False` for short entry and `reduceOnly=True` for close, but `executor_submit_attempts` has no dedicated persisted `reduce_only` intent field. The current hedge recovery checks SELL/MARKET and claim context, not a durable reduceOnly field. Add a schema/API field and adapter-contract test before treating that flag as independently proven by the ledger.

### Verification for this re-audit

- Source/test head read through GitHub before documentation-only commits: `9f7f0c99063b3439799ef664402d35d4803b61d7`; subsequent commits in this run are documentation-only; use the current branch ref for the latest docs head.
- Comparing `968beed` to the branch showed eight later commits, including `engine_recovery.py` startup claim reconciliation and `tests/test_hedge_claim_recovery.py`; the prior audit documentation had not been updated to reflect them.
- Combined commit status returned no status contexts. The connected workflow-run reader exposes PR-triggered runs only and returned no runs for this head. The repository's `.github/workflows/test.yml` does declare push triggers for `feat/**`, but this connector cannot retrieve those push-run records; no CI PASS is claimed.
- A local clone/test attempt failed because the runtime could not resolve `github.com`. No tests were run in this execution.

**R-66 status: startup enumeration and exact-ID reconciliation IMPLEMENTED; remaining regression/real-fault evidence OPEN. Overall: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.


## 2026-11-30 follow-up — R-67 explicit futures reduceOnly intent

- [x] Confirmed the durable submit-attempt schema and PREPARED intent API previously omitted the futures `reduceOnly` bit. The adapter sent `reduceOnly=False` for short entry, but the immutable PostgreSQL intent could not independently prove that exact value.
- [x] Added nullable `reduce_only` to the durable submit ledger through additive migration `20261130000100_add_submit_reduce_only_intent.sql`. Existing rows are intentionally left NULL; no unsafe backfill is performed.
- [x] Enforced: spot/local intents require NULL; futures/perpetual entry intents require the actual boolean `False`; `True` is rejected from the entry ledger because reduce-only close belongs to the independent de-risk path.
- [x] Included `reduce_only` in client-ID collision checks, immutable admission context/fingerprint, locked PREPARED re-read, unresolved-attempt reads, and exact attempt reads.
- [x] Futures hedge now persists explicit `reduce_only=False`; spot entry and generic spot gateway explicitly persist NULL.
- [x] Startup recovery refuses legacy/invalid unresolved futures intents whose reduceOnly value is NULL or not False. Such attempts remain unresolved and keep entry fenced until evidence-based resolution; they are not guessed or auto-retried.
- [x] Added fake-DB unit regressions for missing/true futures flag, false flag in scoped admission, and invalid spot flag; added startup legacy-intent rejection and real-PostgreSQL migration/persistence integration coverage.
- [x] **CI evidence (2026-11-30):** source/test head `50b5545f8f07ee0fe230e80b8094d79b05f2df08`, GitHub Actions run [46378078440](https://github.com/nzf210/nafaz_arb/actions/runs/46378078440) completed **5/5 jobs successfully**. Python: **835 passed, 12 skipped, 12 warnings**. Disposable PostgreSQL schema/integration: **13 passed, 12 warnings**, including the multi-process disconnect test and the new reduce_only persistence test. Go tests, Go race tests and go vet passed. Scanner/executor Docker builds passed. The migration-runner job applied/replayed all 17 migrations only against its isolated CI Docker PostgreSQL and verified backup/restore; no production database was touched.
- [ ] Review and resolve any legacy unresolved futures rows with NULL reduce_only using exact venue/order evidence and the authenticated operator workflow; do not bulk backfill.
- [ ] Keep risk-reducing Spot SELL, Futures reduceOnly BUY, cancel, rollback and force-close outside the entry STOP fence. No de-risk call path was changed in this follow-up.

**R-67 status:** source, migration, regression tests and CI evidence committed. Existing unresolved futures attempts with NULL reduce_only intentionally fail closed and require evidence-based resolution. Overall status remains PARTIAL / NOT LIVE-CERTIFIED.


## 2026-11-30 follow-up — R-68 restrict durable entry intent shapes

- [x] Static call-site pass repeated across all 102 Python files under `executor/`, the sole Python script `scripts/resolve_ai_position.py`, and all 43 production Go files. No Go production create-order endpoint/caller was found; the Go scanner remains market-data/operations infrastructure.
- [x] Traced the live spot BUY path: `EngineEntrySubmissionMixin` -> PREPARED ledger -> scoped shared-session fence -> `ExchangeOrderMixin.place_local_limit_buy` -> Indodax/CCXT order wrapper -> raw `POST /api/v2/order`. The non-fenced compatibility branch is guarded against LIVE mode; it remains mock-only.
- [x] Traced futures hedge path: `EntryHedgeMixin` -> durable hedge-generation claim -> PREPARED ledger with `reduce_only=False` -> shared-session fence -> `ExchangeFuturesMixin.open_global_short_market` -> venue `create_market_sell_order`. LIVE mode refuses missing Global STOP or claim authority.
- [x] Traced de-risk paths separately: spot SELL limit/market, futures BUY `reduceOnly=True`, rollback, force-close and cancel. They do not enter the entry ledger and were not moved behind entry STOP.
- [x] Found the generic GlobalStop API still admitted unsupported exposure shapes (for example futures BUY with reduceOnly=False, futures SELL LIMIT, or spot SELL) even though no current production caller was found using those shapes. Added fail-closed validation at PREPARED and again after the locked intent re-read: spot/local only BUY LIMIT/MARKET with reduce_only NULL; futures/perpetual only SELL MARKET with explicit reduce_only FALSE.
- [x] Startup generic futures reconciliation also refuses unresolved futures rows that do not prove SELL MARKET + reduce_only FALSE. It keeps them unresolved; it does not retry or guess.
- [x] Added regression tests for unsupported shapes, futures venue wrappers (MEXC/OKX entry reduceOnly=False; OKX close reduceOnly=True), PostgreSQL persistence, and legacy unresolved futures intent rejection.
- [x] **R-68 CI evidence (2026-11-30):** source/test head `98e15de947bc7ea0e265b269f271a300ec8425cc`, GitHub Actions run [46378939346](https://github.com/nzf210/nafaz_arb/actions/runs/46378939346) completed **5/5 jobs successfully**. Python: **837 passed, 12 skipped, 12 warnings**. Disposable PostgreSQL schema/integration: **13 passed, 12 warnings**. Go tests, Go race tests and go vet passed. Scanner/executor Docker builds passed. The migration-runner test applied/replayed migrations only in its isolated CI Docker PostgreSQL; no production database was touched.
- [ ] Complete runtime instrumentation on every production process/venue configuration and per-venue sandbox idempotency/eventual-consistency certification.
- [ ] Complete operator-authenticated manual resolution and exact-ID retry for `scripts/resolve_ai_position.py`.
- [ ] Repeat PostgreSQL multi-process disconnect/fault injection against the actual VPS topology; CI disposable PostgreSQL is not a substitute for this.
- [ ] Resolve legacy unresolved futures submit rows with NULL `reduce_only` only through exact venue evidence and authenticated operator resolution; no bulk backfill.

**R-68 status:** implemented and CI-verified. No production caller bypass was demonstrated; the generic API boundary is now constrained. Overall remains PARTIAL / NOT LIVE-CERTIFIED.



## 2026-12-01 follow-up — R-69 HTTP 503 body text must remain ambiguous

**Status: FIXED; source/test CI verified on 2026-12-01.**

### Proven classification defect

- IndodaxTAPIv2._request maps both HTTP 429 and HTTP 503 to IndodaxRateLimitError so the caller can apply a venue cooldown.
- is_explicit_rate_limit_rejection documented HTTP 429 as the only generic retryable response, but its free-text fallback also accepted the phrase "too many requests" without requiring a 429 status. A generic HTTP 503 error with a WAF/proxy body containing that phrase could therefore be treated as a definitive rejection by MutationGateway and by retry callers.
- EngineEntrySubmissionMixin._is_definitive_order_rejection independently included "too many requests" as a definitive message. Consequently, an Indodax HTTP 503 IndodaxRateLimitError whose body contained that phrase could be marked REJECTED after the POST boundary; the spot/futures submit path could skip exact-client-ID reconciliation and release its admission reservation.
- The generic retry predicate is also used by rollback and force-close spot market SELL. Treating an HTTP 503 body as an explicit 429 could repeat a risk-reducing market order whose first request may already have been accepted.

This was a source-level classification bypass; no live venue incident or duplicate order was observed.

### Remediation

- Added is_ambiguous_http_503, checking the exception status/code and common HTTP 503 response markers.
- HTTP 503 is now rejected as a definitive rate-limit signal before exception-class or free-text matching.
- Removed the standalone "too many requests" phrase as sufficient proof of an explicit 429. Explicit HTTP 429 and the existing known venue rate-limit code remain recognized.
- Spot/futures entry and generic gateway definitive-rejection classifiers now explicitly keep HTTP 503 ambiguous.
- After a 503 following the venue boundary, entry remains UNKNOWN/SUBMITTING and exact-client-ID reconciliation is attempted; an inconclusive lookup does not authorize a retry.
- Rollback/force-close remain available outside the entry STOP fence. The correction only prevents a blind retry on ambiguous 503; it does not block de-risking behind Global STOP.

### Regression coverage

- test_http_503_too_many_requests_body_stays_ambiguous_for_submit_classifiers: generic and Indodax 503 errors remain ambiguous; explicit Indodax 429 remains definitive.
- test_generic_http503_too_many_requests_is_not_retried: the shared retry predicate performs one attempt only.
- test_generic_create_keeps_http503_too_many_requests_unknown: fake venue confirms MutationGateway returns SUBMISSION_UNKNOWN, retains its slot, and does not mark REJECTED.
- Existing HTTP 429 retry tests remain in the suite.

### Full mutation inventory re-check

The branch tree at source/test head 524d8f2e1c384ec7b7538fa706ede6a99cb1aff3 contains 102 Python files under executor/, one Python operator script, 51 Python test files, 43 production Go files, and 26 Go test files (69 Go files total). The 102 executor Python files, the operator script, and all 43 production Go files were checked for direct/indirect order mutation names; the 69 Go files were also searched for CreateOrder/createOrder symbols. No Go production create-order path and no direct create call in executor/venues/{indodax,mexc,okx,tokocrypto}.py were found.

| Path | Actual call chain | Classification / required control |
|---|---|---|
| Spot entry | EngineEntrySubmissionMixin._submit_entry_order → place_local_limit_buy → ExchangeOrdersMixin.place_local_limit_buy → CCXT create_limit_buy_order; Indodax routes through IndodaxTAPIv2._create_order → signed POST /api/v2/order | Exposure-increasing; durable PREPARED/SUBMITTING + shared session fence required and present. |
| Futures hedge entry | EntryHedgeMixin._submit_entry_hedge_order → open_global_short_market → ExchangeFuturesMixin.open_global_short_market → CCXT create_market_sell_order with reduceOnly=False | Exposure-increasing; durable hedge-generation claim + PREPARED/SUBMITTING + shared session fence required and present. |
| Generic create gateway | MutationGateway.execute_create_order → create_order_direct or create_order | Spot BUY only; durable ledger/fence required. No production caller was found; CommandProcessor calls only execute_cancel_order. Generic futures creates remain disabled. |
| Spot exit | ExitOrdersMixin → place_local_limit_sell / place_local_market_sell → create_limit_sell_order / create_market_sell_order | Risk reduction; separate exact-ID/ambiguity handling, not entry STOP-fenced. |
| Rollback / force-close | RollbackMixin and ForceCloseLegMixin → place_local_market_sell → create_market_sell_order | De-risk; separate stable-ID and retry predicate. HTTP 503 is never blind-retried. |
| Futures close | ExitExecutionMixin / ForceCloseLegMixin → close_global_short_market → create_market_buy_order with reduceOnly=True | Risk reduction; separate de-risk lane, not entry STOP-fenced. |
| Manual unwind script | scripts/resolve_ai_position.py → Tokocrypto create_market_sell_order and OKX create_market_buy_order with reduceOnly=True | De-risk-only; fixed IDs and no exact-ID lookup before POST remain an open manual-retry blocker. |
| Cancel | CommandProcessor → MutationGateway.execute_cancel_order | Cancel, not create; not blocked by entry STOP. |

The executor/venues/* modules remain formatting/read/recovery adapters; raw Indodax order creation is centralized in _create_order. Runtime instrumentation across every deployed venue/configuration is still open.

### Global STOP API and futures caller re-check

The current call signatures match the implementation:

- prepare_submit_attempt(..., reduce_only=None) persists the supported intent shape.
- order_submit_fence(client_order_id, pre_submit_guard=None, scope_exchange=None, scope_symbol=None) requires a durable PREPARED row and revalidates the intent under the shared PostgreSQL session lock.
- mark_submit_acknowledged(client_order_id, order), mark_submit_rejected(client_order_id, error, conn=None), mark_submit_unknown(client_order_id, error), and mark_submit_aborted(client_order_id, reason) match their current callers.
- request_stop(reason, source, metadata) and request_stop_in_transaction(conn, reason, source, metadata) match the spot/futures IP-ban paths.
- Futures entry persists explicit reduce_only=False and sends reduceOnly=False; futures close sends reduceOnly=True. No entry/exit signature mismatch was found.

### CI evidence for source/test head

GitHub Actions workflow [46604114875](https://github.com/nzf210/nafaz_arb/actions/runs/46604114875) completed **5/5 jobs successfully** for source/test head 524d8f2e1c384ec7b7538fa706ede6a99cb1aff3 on 2026-12-01:

- Full Python suite: **840 passed, 12 skipped, 12 warnings**.
- Dedicated disposable-PostgreSQL integration suite: **13 passed, 12 warnings**, including the multi-process backend-disconnect/fake-venue boundary.
- Go tests, Go race tests, and go vet: passed.
- Scanner and executor Docker builds: passed.
- Migration-runner validation: passed against isolated CI Docker PostgreSQL only; no production migration was run.

The PostgreSQL fault-injection test is verified against disposable CI PostgreSQL. Repeated validation on the actual VPS topology remains open; CI is not a VPS-topology sign-off.

### Remaining release gates

- Operator identity is still not independently authenticated: submit resolution uses one shared HMAC secret and a payload-supplied operator_id; acknowledge_resume(operator, expected_epoch) still accepts an operator string. Per-operator identity binding, dual approval, secret custody/rotation, and the runbook remain OPEN.
- scripts/resolve_ai_position.py still needs exact-client-ID adoption before any manual rerun after an ambiguous response.
- Runtime instrumentation and venue sandbox proof for client-ID idempotency, pending/partial order visibility, eventual consistency, cancel/fill races, and reduceOnly semantics remain OPEN.
- Redis/local SQLite outbox-loss recovery and startup backfill remain OPEN.
- Legacy unresolved futures attempts with reduce_only=NULL must be resolved from exact venue evidence; no bulk backfill.
- Minimum-notional overhedge/delta-drift policy and durable post-close state persistence remain OPEN.
- Repeat the PostgreSQL multi-process disconnect/fault-injection scenario against the actual VPS topology.

**R-69 status: FIXED AND CI-VERIFIED. Overall: PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order was performed.

## 2026-12-01 follow-up verification — CCXT-shaped 503 exception

The follow-up source trace confirmed the R-69 remediation remains present in spot entry, futures hedge, and MutationGateway. The broad `_is_entry_rate_limited()` string check is only used by the pre-submit failure reporter; it is not the post-venue definitive-rejection decision and does not trigger a create retry. After the venue boundary, HTTP 503 stays unresolved and exact-client-ID reconciliation is required.

Added a fake CCXT-shaped exception regression in `tests/test_global_stop_fencing.py`: a `RateLimitExceeded` carrying `status=503` must be ambiguous, while the same exception carrying `status=429` remains definitive. Test commit: `929efbbb93b66a95d28bc4346e6c5d78fd133872`.

The parent source/test head `524d8f2e1c384ec7b7538fa706ede6a99cb1aff3` has verified workflow [46604114875](https://github.com/nzf210/nafaz_arb/actions/runs/46604114875), 5/5 jobs successful. That run predates the additional regression commit. CI for `929efbbb` and the documentation commits in this follow-up has not been verified; do not treat parent CI as evidence for them.

No additional create-order bypass was proven and no source/de-risk behavior changed. Operator identity binding/dual approval, exact-ID manual de-risk retry, deployed-process instrumentation, per-venue sandbox idempotency/eventual-consistency proof, Redis/outbox-loss recovery, and actual-VPS PostgreSQL multi-process fault injection remain OPEN. **Overall: PARTIAL / NOT LIVE-CERTIFIED.**

## 2026-12-01 — R-70: hedge NOT_FOUND plus flat position was insufficient proof for rollback

**Finding (source-level, fixed; CI for fix/test head not yet verified):** `RollbackMixin._verify_ambiguous_hedge_absent()` previously treated a single exact futures client-order-ID lookup returning `None` as compatible with absence, then relied on a flat futures position snapshot to authorize automatic Spot rollback. This is unsafe when an accepted futures SELL order is still open/unfilled and the venue's order lookup is eventually consistent: positions can be flat while the pending short order can still fill after Spot is sold.

**Minimal fail-closed fix:** a single exact-ID NOT_FOUND now returns unresolved immediately. It does not query positions, mark the submit attempt REJECTED, abandon the hedge claim, release the market reservation, or authorize automatic Spot rollback. Automatic rollback is allowed only when the exact futures order is found with an authoritative terminal zero-fill status and the futures position is independently confirmed flat.

**De-risk impact analysis:** this does not put Spot SELL, Futures reduceOnly close, cancel, manual unwind, or force-close behind Global STOP. It withholds only the automatic rollback that follows an ambiguous futures submit, because selling Spot while a possibly-live short order remains pending can create an unhedged short if that order later fills. Independent operator-controlled de-risk remains available; the pair/claim/reservation stay reconciliation-required until exact evidence is available.

**Regression tests added in `tests/test_order_submit_audit_regressions.py`:**
- `test_single_futures_client_id_not_found_does_not_authorize_spot_rollback` — fake venue returns NOT_FOUND and flat positions; rollback remains blocked and no position query is treated as proof.
- `test_exact_terminal_zero_fill_futures_order_and_flat_position_allow_rollback` — exact terminal zero-fill order plus flat position still permits the guarded rollback.
- `test_open_futures_order_blocks_automatic_spot_rollback_even_if_position_flat` — an open order blocks rollback even when no position is yet visible.

Source commit: `c2b348f055847d2c6f14f7bcec2354c13330f5c3`. Test commit: `62f06a3a7f37826aa45ad064265e84966dfb5a63`. Local clone/test execution was attempted but blocked by DNS resolution for github.com; no local tests are claimed. The last verified parent source head is `524d8f2e1c384ec7b7538fa706ede6a99cb1aff3`, workflow [46604114875](https://github.com/nzf210/nafaz_arb/actions/runs/46604114875), 5/5 jobs successful. That workflow predates R-70 and is not evidence for the fix/tests; CI for the R-70 head remains unverified.

**R-70 status: SOURCE FIX + REGRESSION TESTS COMMITTED; CI PENDING/UNVERIFIED.** Overall remains **PARTIAL / NOT LIVE-CERTIFIED**. Operator-authenticated manual resolution, per-venue exact-ID eventual-consistency contracts, runtime instrumentation, Redis/outbox-loss recovery, and repeated PostgreSQL fault injection on the actual VPS topology remain OPEN.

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


## 2026-12-03 scheduled follow-up — audit execution record

- Branch ref checked: `feat/v2-bootstrap-config-stop-fencing` at `9a228d8fe6620daa38bb903bddc227c262f34ba3` (unchanged from the R-71 documentation head).
- Targeted source re-trace: `executor/rollback.py`, `executor/entry_hedge.py`, `executor/global_stop.py`, `executor/derisk_fence.py`, and `scripts/resolve_ai_position.py`.
- R-70/R-71 invariants remain present: NOT_FOUND is not absence proof; terminal zero-fill requires exact client-ID match, explicit finite zero fill, an accepted no-execution terminal status, and independently verified flat futures position. Ambiguous or malformed outcomes retain reconciliation state and do not authorize automatic Spot rollback.
- Entry fence still fails closed on missing PostgreSQL and commits SUBMITTING under the shared session advisory fence before the venue boundary. De-risk uses a distinct fence and intentionally is not rejected by entry STOP; PostgreSQL loss may permit an unfenced de-risk attempt, leaving duplicate-close risk to operator/runbook controls.
- Known open finding: `scripts/resolve_ai_position.py` posts fixed-client-ID Spot SELL / Futures reduceOnly BUY before exact-ID lookup on rerun. No change made because this is a de-risk-only path and changing it without dedicated exposure-impact tests could impair emergency unwind.
- No new entry bypass was proven in the targeted review. A fresh exhaustive line-by-line scan of all 170 Python/Go source files under executor/scripts/internal and all indirect raw HTTP call-sites was not completed; do not represent the call-site audit as closed.
- Current HEAD workflow [46833586704](https://github.com/nzf210/nafaz_arb/actions/runs/46833586704) is verified **5/5 jobs successful**. It validates the existing R-71 head; no source/test changes were made in this execution.
- Remaining blockers: exhaustive runtime call-site inventory/instrumentation; independently authenticated operator identity, authorization and dual approval; exact-client-ID manual de-risk adoption; per-venue idempotency/eventual-consistency proof; Redis/outbox-loss recovery; legacy `reduce_only=NULL` adjudication; and real VPS PostgreSQL multi-process disconnect/fault-injection.

**Execution result:** documentation-only status record; no code changes. **PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order.


## 2026-12-04 scheduled audit execution — verified branch workflow

- Re-read the current branch implementations of `executor/rollback.py`, `executor/global_stop.py`, `executor/entry_hedge.py`, `executor/engine_recovery.py`, and `scripts/resolve_ai_position.py`, plus the current CI workflow definition.
- R-70/R-71 remain present in source: a single exact-client-ID NOT_FOUND is not absence proof; rollback requires exact returned client ID, an explicit no-execution terminal status, explicit finite zero fill, and independently verified futures exposure consistent with the durable hedge watermark. Missing/malformed lookup evidence remains unresolved.
- Rechecked rollback retry classification: retry is restricted to recognized explicit HTTP 429 or known settlement-rejection signatures; HTTP 503 is explicitly excluded from rate-limit retry classification. This is a source-level classification review, not a live venue contract proof.
- Reconfirmed the entry fence contract in source: PostgreSQL-backed durable intent and the shared session advisory fence are required before the venue boundary; entry STOP is not applied to the distinct de-risk path. The de-risk path may proceed without PostgreSQL serialization under its emergency policy, leaving duplicate-close coordination as a separate residual risk.
- Reconfirmed a concrete de-risk-only gap in `scripts/resolve_ai_position.py`: the utility sends Tokocrypto Spot SELL and OKX Futures `reduceOnly=True` BUY with fixed client IDs before exact-ID lookup on a rerun. No change was made; this path needs dedicated retry/partial-close exposure tests and must not be blocked by entry STOP.
- No new entry bypass was proven in this targeted re-trace. A fresh exhaustive source-wide scan of every Python/Go file and indirect raw HTTP dispatch was not completed; global call-site inventory remains OPEN.
- Verified push-triggered GitHub Actions run [47061201080](https://github.com/nzf210/nafaz_arb/actions/runs/47061201080) for commit `55ba8f7266d7e949d4c384c594b8c63f52eac9a0`: all five jobs completed successfully (Python, Go, PostgreSQL schema/integration, Docker images, VPS migration-runner validation). The PostgreSQL and migration checks use disposable CI containers, not the production VPS. No production migration was run.
- No source or test files changed in this execution. Documentation-only status update; no new test command was run locally.

**Remaining blockers:** exhaustive call-site/runtime instrumentation; independent operator identity and authorization/dual approval; exact-ID manual de-risk adoption; per-venue idempotency/eventual-consistency certification; Redis/outbox-loss recovery; legacy `reduce_only=NULL` adjudication; and real VPS multi-process PostgreSQL disconnect/fault injection. **PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order.


## 2026-12-05 branch-head and call-site re-trace

The live GitHub branch ref was read directly before this audit. Its actual HEAD is `2d8bd0958de4570f1cd9fbe2fe47c87b08c4c916` (parent `b5bc9b8adbbae4f6e9c4a07cc90a62269c1c2f72`). Earlier text in this file referring to `55ba8f72` as the branch HEAD is stale and must not be used as the current ref. Push workflow [47287747186](https://github.com/nzf210/nafaz_arb/actions/runs/47287747186) ran for the actual HEAD and completed successfully: 5/5 jobs. Python log: 849 passed, 12 skipped, 12 warnings. PostgreSQL job includes the CI multi-process submit-disconnect test and disposable-container schema checks; it is not a fault-injection run on the production VPS. No production migration was performed.

### Critical-path call-site trace (targeted, not exhaustive)

- Spot entry: `EngineEntrySubmissionMixin` persists PREPARED, then invokes `ExchangeOrderMixin.place_local_limit_buy` inside `GlobalStopService.order_submit_fence`; the facade reaches the local client's `create_limit_buy_order`. The separate no-GlobalStop compatibility branch is present in the method. Normal LIVE startup rejects `global_stop is None` in `ArbitrageEngine.initialize`; that branch is therefore intended for mock/compatibility operation, but direct invocation outside the normal startup lifecycle remains a defense-in-depth concern. Do not treat this targeted trace as proof that all external callers are impossible.
- Futures hedge entry: `EntryHedgeMixin` persists the durable hedge intent/claim and, when Global STOP is present, calls `open_global_short_market` inside the shared submit fence. The facade reaches `global_fut.create_market_sell_order` with `reduceOnly=False` and stable venue client ID. A no-GlobalStop compatibility branch also exists; normal LIVE startup rejects this configuration. The branch should remain mock-only and must not be reachable from an alternate live bootstrap.
- Futures close: `close_global_short_market` calls `create_market_buy_order` with `reduceOnly=True`. This is de-risking and must not be routed through the entry STOP.
- Spot exits/de-risk: `place_local_limit_sell` and `place_local_market_sell` reach local create-order methods and are called by exit/rollback/force-close code. They remain separate from entry admission.
- Indodax adapter: `create_limit_buy_order`, `create_limit_sell_order`, and `create_market_sell_order` delegate to `IndodaxTAPIv2._create_order`, which issues the raw POST. The call-site's lifecycle classification, not the adapter method name, determines whether durable entry fencing is required.
- Generic `MutationGateway.execute_create_order` persists PREPARED and uses the shared session fence; it rejects generic futures creates and directs hedge entry through `EntryHedgeMixin`. Risk-reducing spot sells/futures reduceOnly creates are rejected from this entry lane.

The recursive Git tree contains 281 files, including 170 Python/Go source files under `executor/`, `scripts/`, and `internal/`. This run traced the critical Python order facade, entry/hedge, generic gateway, and selected de-risk callers; it did **not** inspect every one of those 170 files or every dynamic/raw-HTTP dispatch. Therefore the exhaustive all-call-site audit remains OPEN. No source or test files were changed in this run; no new bypass in the normal LIVE startup path was proven. The mock/compatibility no-GlobalStop branches are recorded as residual call-boundary hardening work, not certified as production-safe.

### Global STOP and recovery checks

The inspected implementation still commits SUBMITTING before venue create, holds the session advisory fence across the venue await, keeps unresolved SUBMITTING/UNKNOWN rows blocking after ACK persistence failure/disconnect, and routes futures ambiguity through exact-client-ID lookup. R-70 NOT_FOUND remains non-authoritative; R-71 requires explicit finite zero fill and an allowed terminal zero-fill status before rollback, followed by independent flat-position verification. This run did not re-run targeted tests locally and did not certify all venue-specific eventual-consistency behavior.

**Remaining blockers:** exhaustive Python/Go and dynamic/raw HTTP call-site inventory; ensuring the no-GlobalStop compatibility branches cannot be reached by any alternate LIVE invocation; independently authenticated operator identity/authorization and dual approval; exact-ID adoption for manual de-risk retries; per-venue idempotency/eventual-consistency certification; outbox-loss and legacy-intent recovery; and actual production-VPS PostgreSQL multi-process disconnect/fault injection. **PARTIAL / NOT LIVE-CERTIFIED.** No merge, deployment, production migration, cutover, or live order.


## Scheduled order-path audit — 2026-12-06

Branch ref verified during this execution: `feat/v2-bootstrap-config-stop-fencing` at `088f6cc1c76b312d2672aff03e1bfd64be99db47`. Earlier audit prose naming `2d8bd095` or `55ba8f72` as the live branch HEAD is not supported by the current branch API response; treat those references as historical/reporting errors, not verified branch state.

### Findings confirmed from branch source

- Spot LIVE submission in `executor/engine_entry_submission.py` checks that GlobalStop exists, prepares the durable intent, enters `order_submit_fence`, and calls the spot BUY facade while the fence is held. Ambiguous submission performs exact local client-ID lookup; absent/unverifiable lookup leaves the attempt unresolved. ACK persistence failure deliberately retains the durable SUBMITTING guard and halts admission.
- Futures LIVE hedge in `executor/entry_hedge.py` requires enabled GlobalStop and hedge-claim authority. Its durable intent is perpetual SELL MARKET with explicit `reduce_only=False`; venue submission is inside the shared fence. The no-GlobalStop branch is reachable only when `mock_mode` is true under the function's current guard. This differs from the older report's claim that this function had a generally reachable compatibility bypass.
- `executor/engine.py:initialize` refuses non-mock startup without GlobalStop and starts PostgreSQL control before recovery/readiness.
- `executor/global_stop.py:prepare_submit_attempt` compares exchange, market type, symbol, side, order type, quantity, price, pair key, amount_spec, recovery_context and reduce_only when reusing PREPARED client IDs.
- `executor/derisk_fence.py` intentionally allows risk-reducing work to proceed when optional DB serialization cannot be established, with CRITICAL logging. This avoids stranding existing exposure but leaves concurrent de-risk serialization as a residual risk; it is not an entry STOP bypass.
- Spot entry error reporting currently classifies strings containing `http_503` as rate-limited in `_is_entry_rate_limited`. Separately, `_is_definitive_order_rejection` explicitly treats ambiguous HTTP 503 as non-definitive, and the submit exception path retains UNKNOWN/unresolved state rather than blindly resubmitting. This is a telemetry/cooldown classification inconsistency, not evidence of a duplicate-submit bypass. Fix should be isolated with tests for HTTP 429 vs ambiguous HTTP 503 before changing behavior.

### Scope limitation

This execution read the branch tree, core entry/hedge/GlobalStop/de-risk/recovery/adapter files and selected call paths. It did not complete a line-by-line, transitive call-graph proof for every Python/Go file, dynamically dispatched adapter, raw HTTP mutation, optional venue configuration, or all recovery/retry call-sites. No claim of exhaustive call-site closure is made. No source/test change was made in this execution.

### CI evidence

GitHub Actions push run `47493796525` was fetched for exact HEAD `088f6cc1c76b312d2672aff03e1bfd64be99db47`; all five jobs completed successfully: docker-images, python, vps-migration-runner, go, and supabase-schema. The schema job's completed steps include real PostgreSQL multi-process submit-disconnect test. This is CI disposable PostgreSQL evidence, not a test on the user's VPS. Python job completed successfully; this audit did not extract a final pytest pass/skip count from its log, so no numeric test count is asserted here.

### Remaining blockers

1. Exhaustive direct/indirect create-order and raw HTTP call-site inventory with caller-to-lifecycle classification.
2. Operator-authenticated manual resolution, authorization/dual approval and key custody.
3. Real VPS PostgreSQL multi-process disconnect/fault-injection and venue-request-active proof.
4. Venue-specific client-ID idempotency, delayed visibility and lookup-not-found behavior.
5. Manual de-risk exact-client-ID adoption and concurrent de-risk coordination.
6. Redis/SQLite outbox-loss and startup reconciliation coverage; legacy nullable reduce_only adjudication.

Status remains PARTIAL / NOT LIVE-CERTIFIED. No merge, deployment, production migration or cutover.

## 2026-12-07 scheduled execution — rate-limit classification correction

- [x] Verified branch ref before edits: `28c6f996fca7e2ff2df339f6ee5f73c9c6455fdb`; the branch ref, not the default-branch commit list, is the authority for this audit.
- [x] Re-read `executor/engine_entry_submission.py`, `executor/helpers.py`, `executor/entry_hedge.py`, `executor/global_stop.py`, `executor/derisk_fence.py`, and `scripts/resolve_ai_position.py`.
- [x] Confirmed a classification inconsistency: entry cooldown code overrode the shared definitive-rejection classifier with raw `http_503`, `rate limit`, and `too many requests` text matches. A proxy/WAF 503 body can contain those words after the exchange may already have accepted an order POST.
- [x] Applied the minimal correction: `EngineEntrySubmissionMixin._is_entry_rate_limited()` now delegates only to `is_explicit_rate_limit_rejection()`. That shared helper rejects ambiguous HTTP 503 first and recognizes explicit 429 / supported definitive venue rate-limit codes.
- [x] Added regression coverage in `tests/test_order_submit_audit_regressions.py`: explicit HTTP 429 is classified as rate-limited; HTTP 503 with “Too Many Requests” wording is not.
- [ ] Tests were not run locally in this execution environment. The new push-triggered CI for the resulting HEAD must be checked before claiming the regression passes.
- [ ] This correction changes cooldown/reporting classification only; it does not change submit retry, UNKNOWN handling, durable ledger transitions, or de-risk order behavior. No new duplicate-order bypass was proven.
- [ ] The recursive Git tree contains 170 Python/Go files under executor/scripts/internal. This run inspected targeted critical files and inventoried tree paths, but did not complete line-by-line/transitive inspection of every dynamic adapter and raw HTTP mutation. Exhaustive call-site audit remains OPEN.
- [ ] Operator-authenticated manual resolution/dual approval/key custody; manual de-risk exact-client-ID adoption; venue idempotency/eventual-consistency certification; Redis/outbox-loss recovery; legacy nullable reduce_only adjudication; and actual-VPS PostgreSQL multi-process disconnect/fault injection remain OPEN.

Source commit: `df32835c630bad0ab6808f41e3e2997acb3124cd`. Regression-test commit: `8695701ddcb0b442dc8764925897f5b7304beceb`. No migration, merge, deployment, cutover, or live order. Overall remains PARTIAL / NOT LIVE-CERTIFIED.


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


## Audit execution — 2026-12-10: recovered-submit mutation atomicity

- Reviewed the 2026-12-09 generic exact-client-ID adoption guard. It correctly required explicit finite/nonnegative `filled`, but assigned `exchange_order_id` and `status=open` to the in-memory registry record before validating fill metadata. A malformed response therefore left a partially mutated record even though `register()` was not called.
- Moved all registry-record assignments until after the venue snapshot's required fill metadata and derived quantities are validated. On validation failure, exchange order ID, status, fill, and remaining quantity remain unchanged; caller retains the submit attempt as UNKNOWN. This is limited to recovery adoption and does not change de-risk operations.
- The first CI run for the prior state failed: Python 848 passed, 12 skipped, 5 failed. Four existing exact-ID recovery fixtures omitted `filled` and were updated to model explicit venue fill evidence; the new negative regression now asserts the record remains wholly unchanged. Go, PostgreSQL, Docker, and migration-runner jobs passed in that run.
- Follow-up source/test commits: `cba6a90d`, `9d0dc815`, `51803eed`. New CI for these commits is not yet verified. Do not infer a pass from the earlier run.
- Branch inventory remains incomplete: all direct/indirect create-order and raw HTTP dispatch paths have not been exhaustively enumerated. Operator-authenticated manual resolution and real VPS-topology PostgreSQL multi-process disconnect/fault-injection remain OPEN. Disposable CI PostgreSQL coverage is not a substitute for the VPS test. No merge, deployment, production migration, cutover, or live order.

## Audit execution — 2026-12-11: reject mismatched client-ID adoption

- Re-read the branch's current `executor/engine_recovery.py`. The exact-client-ID resolver's result was checked for an exchange order ID and fill metadata, but a non-empty returned `clientOrderId`/`client_order_id` that differed from the durable intent ID was not rejected. The record was then adopted and the durable submit could be acknowledged. This is a concrete identity-binding gap at the recovery boundary; it does not prove the venue resolver itself returned the wrong order in production, but the caller failed to defend against that response.
- Fixed the smallest boundary: if the venue response includes a client ID, it must equal the requested durable client ID before any registry mutation. Empty client-ID fields remain accepted only because the lookup adapter is invoked with the exact ID; adapter-level evidence/certification remains an open item.
- Added a fake-registry regression proving a mismatched returned client ID leaves exchange order ID, status, fill and remaining quantities unchanged and does not register the order.
- Source commit: `f0c6c5549889304ff86dd5457686d3219e2077df`; test commit: `8039ecc47cfe7dc6f013771bffebb54e428ba431`. Test/CI outcome is pending; no pass is claimed.
- Scope remains OPEN for exhaustive direct/indirect create-order and raw HTTP dispatch inventory, operator-authenticated manual resolution, and real VPS PostgreSQL multi-process disconnect/fault-injection. No merge, deployment, production migration, cutover, or live order.

## Audit execution — 2026-12-11: client-ID mismatch guard and CI fixture correction

- The first push workflow for the guard reported Python **2 failed, 852 passed, 12 skipped**. Both failures were stale fixtures: one exact-ID lookup fake omitted the now-required explicit `filled` field; another returned `clientOrderId=venue-client-id-99` for a request keyed by `client-id-123`. The latter is intentionally rejected by the new identity guard, so the fixture was corrected to represent the requested order, not the old mismatched response.
- Updated the matching-ID fixture and added explicit `filled=0.0` to the open-order fixture. Also persist the venue client-ID alias when it is present and verified equal to the durable intent; mismatches are rejected before registry mutation.
- Follow-up commits: test fixture `e3a29d67`; verified matching-ID persistence `a490edbf`. Workflow runs for these corrective commits were observed as in-progress/queued at report time; no passing result is claimed.
- The original source guard remains in `f0c6c554`, and mismatch regression in `8039ecc4`. Scope remains incomplete: exhaustive direct/indirect order-call inventory, operator-authenticated manual resolution, and real VPS PostgreSQL multi-process fault-injection are OPEN. No merge/deploy/production migration/cutover/live order.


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


### Audit execution — 2026-12-14 (branch HEAD 1407d24a)

**Fresh branch verification:** Git ref `feat/v2-bootstrap-config-stop-fencing` resolves to `1407d24a37b63d48182d5b1f70428851bcf3ba34`. Recursive tree contains 281 repository files and 135 Python/Go source files under `executor/`, `scripts/`, and `internal/exchange/`. This is a file-scope inventory, not proof that every call-site and dynamic dispatch has been traced.

**CI result for HEAD:** workflow [49084457533](https://github.com/nzf210/nafaz_arb/actions/runs/49084457533) completed FAILURE. Python job failed at “Run executor tests”; Go tests/race/vet, disposable PostgreSQL schema/integration (including “Exercise real PostgreSQL multi-process submit disconnect”), Docker image builds, and VPS migration-runner validation completed SUCCESS. Exact Python failing assertion was not recoverable from the available job summary, so no failure cause is inferred. This run is for HEAD 1407d24a; there is no newer source/test commit in this execution.

**Additional source review:** `executor/cancel.py` validates exact exchange order ID, explicit finite nonnegative fill, and terminal status before force-close continues. This is a protective gate; it does not add entry STOP to close operations. `executor/global_stop.py` derives immutable admission scope from exchange, market type, symbol, side, type, reduce_only, quantity, price, pair key, amount_spec and recovery_context; spot BUY and futures SELL MARKET with reduce_only=False are the only admitted exposure-increasing shapes. `executor/entry_hedge.py` rejects missing/NULL/non-finite/negative fill snapshots and moves the position to RECONCILIATION_REQUIRED rather than hedging from an invalid snapshot.

**R-76 — manual de-risk retry remains OPEN:** `scripts/resolve_ai_position.py` directly submits Tokocrypto Spot market SELL with stable client ID `resolveaispotv1` and OKX Futures reduceOnly close with `resolveaifuturesv1`. The script does not first adopt/reconcile an existing order by exact client ID before a rerun. This is a duplicate-close/idempotency risk, not an entry STOP bypass. Do not block the emergency de-risk path; add venue-specific exact-ID adoption and position re-check before any retry, with partial-fill and delayed-visibility tests. No source change made because the adapter capability/venue semantics have not yet been certified.

**No changes to source/tests today.** The three audit documents record this execution and the CI failure. No merge, deployment, production migration, cutover or live order. Status remains PARTIAL / NOT LIVE-CERTIFIED.

**OPEN:** exhaustive direct/indirect create-order call-site and runtime dispatch tracing across the 135 source files; R-76 operator/manual de-risk exact-ID retry; operator-authenticated manual resolution/dual approval/secret custody; per-venue client-ID idempotency and eventual consistency; actual VPS topology PostgreSQL multi-process disconnect/fault injection (CI disposable PostgreSQL is not a substitute); outbox-loss and legacy intent adjudication.


## Execution report — 2026-12-15 (automation audit)

Repository branch was read directly from GitHub. HEAD at start: `eab435d0146582e9bb03178f94f05fa6ebceb383` (2026-12-14 07:51:23Z). No source or test changes were made in this execution.

### Verified current findings
- `executor/entry_hedge.py::_handle_entry_fills` rejects missing/NULL/non-finite/negative `filled` and missing status; it preserves the monotonic fill watermark and routes invalid snapshots to reconciliation-required. This is a reviewed implementation, not a newly run test.
- `executor/global_stop.py` fingerprints exchange, market_type, symbol, side, order_type, reduce_only, quantity, price, pair_key, amount_spec and recovery_context. The shared submit-fence design holds the PostgreSQL transaction-scoped advisory lock across the venue request; exchange side effects remain non-atomic and require stable client IDs/reconciliation.
- `executor/exchange_futures.py::open_global_short_market` submits SELL with `reduceOnly=False`; the method itself is a venue adapter, so the lifecycle caller must be audited to prove durable claim + GlobalStop fence on every invocation.
- `executor/derisk_fence.py` deliberately allows risk-reducing operations to proceed if optional DB serialization cannot be acquired. This is an explicit availability/safety tradeoff; it must not be silently changed into entry STOP behavior.
- `scripts/resolve_ai_position.py` is a confirmed manual de-risk idempotency gap: it issues Tokocrypto Spot SELL and OKX Futures reduceOnly BUY using fixed client IDs on each invocation, without an exact-client-ID lookup/adoption before POST. Its subsequent fetch by exchange order ID only helps when the POST response supplied an order ID. This is not an entry STOP bypass. No patch was made because venue-specific exact-client-ID lookup, partial-fill semantics and delayed visibility are not yet certified; blindly adding a lookup or blocking emergency de-risk would be unsafe.

### CI evidence
GitHub Actions run [49238803212](https://github.com/nzf210/nafaz_arb/actions/runs/49238803212), head `eab435d0146582e9bb03178f94f05fa6ebceb383`, event push, completed 2026-12-14 07:53:31Z, conclusion FAILURE. Jobs inspected: `python` FAILED at step `Run executor tests`; `go`, `supabase-schema`, `vps-migration-runner`, and `docker-images` SUCCEEDED. The PostgreSQL job's step `Exercise real PostgreSQL multi-process submit disconnect` succeeded against disposable CI PostgreSQL. The exact Python assertion/traceback was not exposed by the job summary fetched in this run; do not infer its cause. No tests were run locally and no rerun was triggered.

### Additional repository controls
The branch API reports `protected=false` and no required status checks. HEAD commit verification is unsigned. This does not prove a code defect, but it means branch-level enforcement/signature guarantees are not established by repository settings.

### Scope and classification
Exposure-increasing Spot BUY and Futures SELL (`reduceOnly=False`) require durable PREPARED/SUBMITTING intent and the shared PostgreSQL session advisory fence on every runtime path. Spot SELL, Futures reduceOnly close, cancel, rollback and force-close remain de-risk operations; do not gate them behind entry STOP without a separate concurrency/failure analysis. The current tree contains distinct facade/adapter methods and legacy/manual scripts, so searching only for generic `create_order` is insufficient.

**Still OPEN:** exhaustive direct/indirect create-order/raw HTTP/dynamic dispatch inventory and caller-to-bootstrap proof; R-76 manual resolver exact-ID adoption; operator-authenticated manual resolution, dual approval and secret custody; per-venue client-ID idempotency and eventual-consistency evidence; actual VPS-topology multi-process PostgreSQL disconnect/fault injection; outbox-loss and legacy-intent adjudication. Status remains PARTIAL / NOT LIVE-CERTIFIED. No merge, deployment, production migration, cutover or live order.

Correction after the initial 2026-12-15 note: the failed Python job from run `49238803212` was re-run using GitHub Actions `rerun_failed_workflow_run_jobs`. GitHub accepted the request; the run is now attempt 2 and was QUEUED at the last status read (2026-12-15 07:49:35Z). No result is available yet. This rerun tests the old source/test HEAD `eab435d0146582e9bb03178f94f05fa6ebceb383`, not the documentation-only HEAD `9475c5845d24804ad9c35821fdb03d3b7f9db8df`. The earlier statement that no rerun was triggered is superseded. No source/test change was made.


## Audit execution — 2026-12-16: Redis pending-entry persistence is on the live hedge critical path

**Source reviewed:** `executor/entry_hedge.py` at this branch ref (blob `dd3fefd7aecf7c951f164d0f7a749815946a9b6f`). No source/test change was made in this execution.

**R-77 — confirmed fault-boundary gap:** `EntryHedgeMixin._handle_entry_fills` validates a positive cumulative Spot fill, updates the in-memory fill watermark, then awaits Redis `setex`/`set` for `arb:pending_entry:<pair>` before it reaches `_record_spot_entry_fill` and `_execute_entry_hedge`. The Redis write is not locally caught. If Redis is unavailable or the write raises after the Spot order has filled, control exits before the Futures hedge path. This can strand confirmed Spot exposure without advancing the hedge. This is not a GlobalStop bypass; it is a dependency/fault-boundary hazard in the spot-fill-to-hedge lifecycle.

**Required remediation before closing R-77:** make the durable PostgreSQL spot-fill/hedge obligation authoritative before treating the Redis pending key as a cache; a Redis cache failure must not silently skip the hedge for an already confirmed fill. Preserve the prior monotonic fill watermark and idempotent hedge-generation claim. If durable spot-fill persistence itself fails, explicitly enter reconciliation-required and retain the exposure halt; never submit an untracked hedge or assume the fill is zero. Add fake-Redis tests for setex/set exception both before and after a simulated write, verify exactly one durable spot-fill record and at-most-one hedge submit, and test restart recovery with Redis absent. This change was not made because the complete persistence contract and suitable test execution are not yet verified in this run.

**Other source observations:** `_submit_entry_hedge_order` requires enabled GlobalStop and hedge-claim services in non-mock mode; the adapter `open_global_short_market` submits Futures SELL with `reduceOnly=False`, while `close_global_short_market` submits BUY with `reduceOnly=True`. `GlobalStopService.order_submit_fence` obtains a PostgreSQL session advisory lock, commits SUBMITTING before yielding to the external venue request, and treats unavailable PostgreSQL as a blocked create-order. Generic `MutationGateway.execute_create_order` rejects Futures exposure-increasing creates and directs them to the parent-linked hedge lifecycle; it rejects risk-reducing shapes from the entry lane. These are source inspections, not fresh test results.

**Manual de-risk remains OPEN:** `scripts/resolve_ai_position.py` still sends Tokocrypto Spot SELL and OKX Futures reduceOnly BUY with fixed IDs without exact-ID adoption before POST. Do not put these protective operations behind entry STOP; add venue-specific lookup/adoption and position reconciliation separately.

**Inventory limitation:** this execution did not prove exhaustive caller-to-bootstrap tracing for every direct/indirect create-order, raw HTTP mutation or dynamic dispatch across all configured venues. The existing `docs/ORDER-RUNTIME-VENUE-RECOVERY-MATRIX.md` is a useful source inventory but explicitly distinguishes fake contracts from live venue evidence.

**Tests/CI:** no local tests were run in this execution. No new CI result for the reviewed branch HEAD was obtained. The 2026-12-15 run `49238803212` remains documented as Python FAILED, with other listed jobs passing; its accepted rerun outcome was not re-verified here. Do not claim a pass.

**Remaining blockers:** R-77 Redis failure boundary; exhaustive call-site/runtime dispatch inventory; operator-authenticated resolution/dual approval/secret custody; R-76 manual de-risk exact-ID adoption; per-venue idempotency and eventual-consistency probes; actual VPS PostgreSQL multi-process disconnect/fault injection; outbox-loss and legacy intent adjudication. Status remains PARTIAL / NOT LIVE-CERTIFIED. No merge, deployment, production migration, cutover or live order.


### CI traceback recovered — 2026-12-16 follow-up

Fetched the Python job log for workflow `49238803212` (job `152358984249`). The rerun did not pass: **2 failed, 867 passed, 12 skipped, 12 warnings**. Both failures are stale fake-venue fixtures exposed by the strict explicit-fill guard, not evidence that the guard should be weakened:

- `tests/test_force_close.py::test_force_close_directive`: canceled exit-order fixture `501` omitted `filled`; force-close correctly stopped before Futures close.
- `tests/test_recovery.py::test_emergency_cancel_on_negative_funding`: canceled entry-order fixture `401` omitted `filled`; emergency cancel correctly retained pending/reconciliation state.

Updated those two fixtures to return explicit `filled: 0.0` in commits `262309bf` and `051eddff`. This preserves the production fail-closed behavior and makes the fake venue satisfy the contract. A new CI result for these fixture commits is not yet available; no pass is claimed. PostgreSQL integration, including the disposable-CI multi-process submit-disconnect step, Go/race/vet, Docker and migration-runner jobs passed in the prior run. This does not close the real-VPS fault-injection requirement.

R-77 Redis fill-to-hedge failure boundary is separately recorded above. No production source fix was made in this execution. Remaining blockers and NOT LIVE-CERTIFIED status are unchanged.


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


## Audit execution — 2026-12-19 (fresh branch-source and CI verification)

**Branch:** `feat/v2-bootstrap-config-stop-fencing`. Branch existence was confirmed. The last previously documented branch HEAD is `8ed5b9dbb6e3662409096b6f3168a0d24252c2e2`; GitHub returned successful push workflow [50249929487](https://github.com/nzf210/nafaz_arb/actions/runs/50249929487) for that commit. The branch-search endpoint exposes the branch name but not its current SHA, so this execution does not claim a newly fetched HEAD SHA.

### R-77 refined: below-threshold Spot fills have no durable parent-fill obligation in this handler

Re-read branch-current `executor/entry_hedge.py` (blob `dd3fefd7aecf7c951f164d0f7a749815946a9b6f`) and `tests/test_entry.py` (blob `8feaa4aabbc236e40265301bd19a38e9fcf64010`). In `_handle_entry_fills`, a positive cumulative fill first updates only the in-memory `order_info` watermark and awaits Redis `setex`/`set`. The call to `_record_spot_entry_fill` is inside the later `should_hedge` branch. A below-threshold, nonterminal partial fill takes the `ENTRY_PARTIAL` branch and returns without calling that durable fill-recording method. The corresponding test `test_pending_partial_fill_progress_is_persisted_for_restart` asserts that the snapshot is stored in fake Redis and describes it as durable, but it does not prove PostgreSQL durable parent-fill persistence.

Therefore R-77 is broader than a Redis exception: Redis currently carries restart-critical pending-entry/fill progress for below-threshold partial fills, while this handler does not create a durable PostgreSQL fill obligation for that branch. A Redis write failure can interrupt a positive-fill handler before any later hedge logic; Redis loss/restart can also erase the below-threshold fill progress represented by this path. This is an exposure-reconciliation and recovery gap. It is not evidence of a direct STOP-fence bypass.

**No source patch made.** Before changing the sequence, trace the complete durable Spot order/position registry contract, schema uniqueness, startup reconstruction, and how cumulative order snapshots are converted to idempotent fill deltas. The remediation must persist every newly observed cumulative Spot fill (including below-threshold partials) as an idempotent durable parent-fill obligation before relying on Redis. Redis must become a cache. PostgreSQL persistence failure must halt exposure-increasing activity and mark reconciliation required; a hedge must not be sent without durable parent-fill evidence and an idempotent hedge-generation claim. Add fake Redis fail-before-write/fail-after-write, DB failure, duplicate snapshot, cumulative regression, below-threshold restart with Redis absent, and at-most-one hedge tests.

### Other verified paths

- The entry fill parser rejects missing/NULL/non-finite/negative `filled` and missing status, preserving the previous in-memory watermark.
- Main Futures entry hedge remains exposure-increasing: SELL with `reduceOnly=False`; it must use durable PREPARED/SUBMITTING intent and shared PostgreSQL session advisory fence.
- Futures close remains BUY with `reduceOnly=True`; Spot SELL, cancel, rollback and force-close remain risk-reducing/protective and must not be placed behind entry STOP without explicit impact analysis.
- `GlobalStopService` fingerprints exchange, market type, symbol, side, order type, reduce-only, quantity, price, pair key, amount specification and recovery context.
- Startup hedge-claim recovery uses exact client order ID and keeps NOT_FOUND, missing intent, malformed result and partial/unresolved states open rather than treating them as proof of absence.
- `scripts/resolve_ai_position.py` still sends Tokocrypto Spot SELL (`resolveaispotv1`) and OKX Futures reduceOnly BUY (`resolveaifuturesv1`) without exact-client-ID adoption before rerun. This remains a de-risk idempotency gap, not an entry STOP bypass. Preserve emergency de-risk availability.

### Call-site inventory boundary

The available branch evidence still does not close every direct/indirect `create_order`, `create_market_order`, `create_limit_order`, raw HTTP mutation, dynamic dispatch, optional venue, retry/recovery caller, and caller-to-bootstrap path. The principal runtime matrix is not proof of exhaustive coverage. Keep the gate OPEN.

### CI verified

Workflow [50249929487](https://github.com/nzf210/nafaz_arb/actions/runs/50249929487) is complete with all five jobs successful: Python executor tests, Go tests/race/vet, disposable PostgreSQL schema/integration, Docker image builds, and VPS migration-runner validation. The PostgreSQL job's `Exercise real PostgreSQL multi-process submit disconnect` step passed against isolated CI PostgreSQL. This is not the actual VPS topology and does not test an R-77 source fix (none was made). No local tests were run in this execution.

**Remaining blockers:** R-77 durable partial-fill obligation and Redis-independent restart recovery; exhaustive order-call/runtime dispatch inventory; operator-authenticated manual resolution, dual approval and secret custody; R-76 manual de-risk exact-ID adoption; venue idempotency/eventual-consistency certification; actual VPS PostgreSQL multi-process disconnect/fault injection; outbox-loss and legacy-intent adjudication. Status remains **PARTIAL / NOT LIVE-CERTIFIED**. No merge, deployment, production migration, cutover or live order.

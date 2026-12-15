# Changelog

## 0.3.13 — Broker-confirmed portfolio stop-risk resolution
- Resolve protective stop prices from the full OANDA Trade resource (`/accounts/{account}/trades/{trade}`), because `/openTrades` returns TradeSummary records and may not include nested dependent-order prices.
- Keep the existing order-ID lookup as a fallback when full trade details contain only the dependent order ID.
- Treat valid stops at break-even or moved into profit as protected positions instead of marking aggregate stop risk UNKNOWN; adverse stop distance is floored at zero.
- Continue to block new entries if a position truly lacks a verifiable protective stop, invalid price metadata, or an account-currency conversion path. Broker-side SL/TP remains authoritative.

 0.3.12 — OANDA candle outage recovery
- Increase the HTTP request timeout to 30 seconds while keeping an 8-second connection timeout and TCP keepalive.
- Retry candle fetches up to five times for transient HTTP 408, 429 and 5xx responses (including 504), plus transport/timeout failures. Use exponential backoff, honor numeric Retry-After with a 120-second ceiling, and emit pair-specific retry diagnostics.
- Keep the trading engine process alive after a failed cycle; use a separate escalating cycle-level backoff (5 seconds to 120 seconds) instead of the old fixed 10-second pause followed by another 30-second sleep. Reset backoff after a successful cycle.
- Execution remains disarmed after a failed market-data cycle and only re-arms according to the existing safety configuration after a fully successful cycle. No stale-quote order path is introduced.
- Residual learner thresholds and chronological holdout criteria are unchanged: per-pair independent observations persist across restarts; collection reaches the 358-sample training gate only after sufficient non-overlapping 5-minute samples. This release does not claim the learner is active before validation passes.


## 0.3.11 — persistent rolling performance guard
- Add persistent per-pair (latest 20 outcomes) and portfolio (latest 30 outcomes) performance windows using broker-confirmed CTT-owned closes only.
- Report net account-currency P/L, profit factor, win rate, expectancy, maximum drawdown, early-half vs recent-half net and recent-tail P/L so a good startup followed by later deterioration is visible. Add a separate current-engine-session view, counting only trades opened after that engine session began.
- Pause only new entries when the minimum sample is met and negative net P/L, PF below 0.80 and a deteriorating recent half coincide. Pair pauses are isolated; a portfolio pause blocks all new entries. No daily trade quota or global position-count cap is added.
- Persist pause state across restarts. A timer cannot resume a pause. After validated recovery, persist an outcome-row baseline and collect a fresh live-outcome window so the old losing sample cannot immediately re-trigger the pause.
- Add non-executed shadow recovery signals during a pause. Replay uses CTT-rounded broker-side SL/TP, executable bid/ask, and the strategy timeout/max-hold policy. Recovery requires at least 15 fresh matured pair outcomes or 30 portfolio entry-time buckets, positive net return, PF at least 1.10, win rate at least 55% and a positive recent tail.
- Keep existing broker positions and their attached protective orders untouched during a pause. Manual/external trades are excluded from strategy-performance statistics but remain in account risk/exposure checks.
- Add unit tests for early-winning/later-losing deterioration, insufficient sample protection, persistent pause state, shadow quote maturity, evidence-based recovery, and exclusion of positions opened before engine startup from current-run metrics.
- Shadow recovery uses quoted bid/ask but does not simulate actual fill slippage, financing or every broker fee; this limitation is explicit in the UI and documentation.
- Rust compilation, Rust unit tests and OANDA runtime are not verified in this authoring environment; run the SUSE 16 verification commands before arming Practice execution.

## 0.3.10 — Portfolio controls, measured CTT correlation and reconciliation hardening
- Block a new entry when OANDA's authoritative `openTrades` already contains that instrument. No global position-count cap and no daily order quota were introduced.
- Resolve broker-attached stop-loss prices from their dependent OANDA order IDs. If an existing position's stop or currency conversion cannot be verified, aggregate risk is treated as unknown and new entries are blocked.
- Add aggregate open-trade stop-risk control, defaulting to 2% of account balance, matching the original strategy's `MAX_TOTAL_RISK`. Add configurable per-currency net (2x balance) and gross (8x balance) exposure limits.
- Port the original nine-pair correlation matrix's Pearson correlation plus CTT temporal-resonance adjustment, and the Python `calculate_gravity_impact` equation. The residual learner now receives measured correlation impact instead of a constant `1.0` fallback.
- Version the residual feature schema. Existing Rust observations with the former constant correlation value are preserved for audit but excluded from model training; imported Python history with measured correlation data remains eligible. The first new-schema model is forced to retrain once its independent sample threshold is reached.
- Reconcile OANDA transaction updates before and after order submission. A fill is not marked reconciled while its referenced closed trade lacks entry metadata; pending fills are retried from the local transaction ledger. Incomplete open-fill payloads can be completed from broker-seeded openTrades metadata.
- Distinguish CTT-originated trades (positive recorded P(t)) from broker-discovered/manual trades. Only CTT-originated trades receive CTT time exits or AI outcome feedback; manual trades remain part of portfolio risk and same-pair blocking but are not automatically closed.
- Add regression tests for feature-schema migration, broker-stop risk, currency exposure, missing-stop fail-closed behavior, and exclusion of manual trades from AI outcome feedback.
- Remaining limits: general attached-order modification/trailing management, full account-level realised-P&L ledger parity and full numerical parity with every original Python simulation component are not claimed. Live execution remains locked.

## 0.3.9 — Residual quote-tape correction
- Forward residual labels now mature against a dedicated, persistent market-quote tape rather than requiring a future residual-feature row. This removes the sparse-row dependency that left otherwise mature observations unlabelled.
- Existing 0.3.8 `rust_ticks` are backfilled into the quote tape on startup, preserving prior data and allowing outstanding observations to mature after upgrade.
- Pair diagnostics now report raw observations, forward-labelled observations, and non-overlapping independent samples separately; `raw` no longer displays the matured-label count.
- Corrected the minimum independent-sample threshold to 358: a 70/30 split needs at least 250 training samples and 100 holdout samples. The previous 350 threshold could never supply 250 samples to the training partition.
- Residual learning runs for every valid pair/cycle regardless of whether the CTT entry-eligibility gates pass. It does not require a trade to be placed.
- Added a regression test proving that a future quote can mature a residual label without a second residual-feature observation.

## 0.3.8 — Native Rust trader + residual AI
- Rebased on the native Rust trading application (0.2.8), not the 0.3.7 Python-sidecar runtime.
- Kept the OANDA Rust client, CTT signal/triangle engine, dynamic account-currency sizing, FOK order submission and broker-side SL/TP attachment.
- Added a Rust-native residual learner using residual z-score, velocity, acceleration, volatility, CTT signal inputs and all 33 CTT layer features.
- Added pair-specific 5-minute forward labels, de-overlapped samples, chronological purged holdout validation, ridge regression and cost-aware activation criteria.
- Wired only fresh validated models into the original P(t)/convergence thresholds with a ±15% bound; no model means unchanged CTT thresholds.
- Added persisted residual observations, model versions and adaptive decision audit tables to the existing SQLite WAL database.
- Added a Residual AI dashboard tab with per-pair learning state.
- Removed the 15-minute timer cooldown and replaced it with persistent signal-episode consumption/rearming. No fixed daily entry quota is used.
- Removed the Python runtime setup/sidecar requirement. Python and PDF originals remain preserved as reference material only. The Rust executable now resolves the project root itself; no shell wrapper is required.
- Added one-day/unprofitable timeout closes, OANDA since-ID transaction polling, idempotent partial-close accumulation and per-trade realized-outcome feedback.
- Live execution remains locked; this build is for OANDA Practice validation. General attached-order modification/trailing logic and complete account-level realized-P&L reconciliation remain outstanding. Rust compilation/runtime verification must still be performed on SUSE 16.

## Preserved baseline

The 0.2.8 Rust baseline's existing account, pricing, instrument, position, CTT signal, triangle, position-sizing, execution and desktop credential flows were retained as the foundation.

# CTT-FOREX Rust — Native Trading + Residual AI (0.3.13)

CTT-FOREX is a native Rust desktop trading application for OANDA v20. The desktop UI, market-data loop, CTT signal calculations, residual learner, SQLite persistence, risk sizing, performance guard and order submission all run in the Rust process. **There is no Python trading subprocess, no observer-only mode masquerading as a trader, and no first-launch Python environment setup.**

The preserved original Python source and the CTT trading-system PDF remain in `reference/` as the strategy reference. They are not runtime dependencies.

## What the application does

- Connects directly to an OANDA Practice account through the v20 REST API.
- Reads the broker account balance, available margin, instrument specifications, live bid/ask pricing, completed S30 candles and broker-confirmed open positions and individual open trades.
- Runs the Rust CTT 33-layer temporal-resonance signal calculations and the three original triangular consistency checks.
- Submits actual OANDA FOK market orders when execution is explicitly armed and all strategy, quote, sizing, exposure, performance and broker checks pass.
- Attaches broker-side stop-loss and take-profit orders to each filled entry.
- Uses account-currency conversion and OANDA margin/instrument limits to calculate units from the live account balance and each trade's stop distance.
- Has no arbitrary daily trade-count cap and no global open-position-count cap. It blocks a new entry when OANDA already reports an open trade for that same instrument; the persistent CTT signal-episode gate is an additional duplicate guard.
- Disarming stops new entries. It does not close broker positions or cancel their attached protective orders.
- Polls OANDA `transactions/sinceid` from a per-account persisted cursor before and after order submission, records broker transactions, and reconciles trade-open/trade-close fills (including broker-side TP/SL closes) when entry metadata is available. Unresolved close fills remain pending for retry; partial reductions are accumulated idempotently until the trade is fully closed.
- Applies the original one-day maximum-hold and unprofitable timeout exits only to trades positively journaled as CTT-originated. Broker-discovered/manual trades are never closed by the strategy timeout manager; all broker trades still count toward portfolio exposure and same-pair blocking. Broker-side SL/TP remains the primary price-protection mechanism.
- Persists ticks, market quotes, triangles, signals, events, executions, broker transactions, trade entries/outcomes, slippage, latency, residual observations, model runs, adaptive decisions, performance guard state and simulated recovery trades in `data/ctt-forex.sqlite` using SQLite WAL. Runtime tables are namespaced `rust_*`; older audit tables remain untouched.

## Rolling performance and regime guard

The performance guard addresses the observed pattern of strong early results followed by deterioration during a longer run. It is independent of the residual model: it does not need the AI model to activate. The monitor uses only broker-confirmed closed outcomes whose trade-entry records identify them as CTT-originated. Manual/external trades are excluded from CTT strategy-performance statistics, while they remain included in account-level exposure checks.

- Each pair is evaluated on its latest 20 CTT-owned closed trades. The portfolio is evaluated on its latest 30 CTT-owned closed trades. Both windows are ordered by actual close time and persist across application restarts.
- The UI reports net P/L in account currency, profit factor, win rate, expectancy, maximum drawdown, and the early-half versus recent-half net result. It separately reports CURRENT RUN metrics from this engine start; only trades opened after that session began are counted in that diagnostic. This makes a profitable beginning followed by a losing tail visible instead of reporting only a lifetime total.
- A pair or the portfolio is paused only when the sample minimum is met, rolling net P/L is negative, profit factor is below 0.80, and the recent half is negative with evidence of deterioration. The pair pause blocks new entries for that pair; a portfolio pause blocks all new entries. This is not a daily trade quota or an arbitrary position-count limit.
- A pause does not close, reverse, resize or modify existing broker trades. Existing broker-side SL/TP orders remain active.
- While paused, eligible CTT signals that pass the original strategy, quote, sizing and portfolio-risk gates are recorded as non-executed shadow trades. Their exits are replayed against subsequent executable bid/ask quotes using the same rounded SL/TP levels and the CTT one-day/unprofitable-timeout rules. No OANDA order is submitted for a shadow trade.
- Recovery requires fresh shadow outcomes after the pause: at least 15 matured non-overlapping outcomes for a pair or 30 portfolio entry-time buckets, positive net return, profit factor at least 1.10, win rate at least 55%, and a positive recent tail. On resume, the engine records the current broker-outcome row baseline and starts a fresh live-performance window; the old losing window cannot immediately re-trigger the same pause. A timer or application restart cannot release a pause.
- Shadow replay includes quoted spread by entering on ask for buys / bid for sells and exiting on bid for buys / ask for sells. It does not reproduce actual fill slippage, financing or every broker fee. Recovery is therefore a cautious filter, not a guarantee of future profitability. The dashboard identifies this limitation.

The uploaded 0.3.9 database contained only 15 CTT-owned closed outcomes at inspection time. The guard therefore starts in **COLLECTING** state on that history and will not infer a performance collapse from an insufficient sample. The database does not, by itself, prove the reported startup-versus-long-run pattern; 0.3.11 records current-run outcomes separately from rolling history so it can measure this going forward.

## Native residual-based AI

The residual learner is implemented in `src/residual_ai.rs` and runs inside the Rust trading engine. Every pair is modelled separately. Its 42 input features are:

1. Residual z-score (`live mid - CTT converged price`, normalized by the candle-window standard deviation)
2. Residual velocity
3. Residual acceleration
4. Volatility
5. Standard deviation
6. CTT P(t)
7. Spread
8. CTT delta
9. Measured CTT cross-pair correlation impact (Pearson matrix with temporal-resonance enhancement)
10. All 33 original CTT layer signals

The learner labels matured observations with the pair's 5-minute forward return, adjusted for the strategy's direction. Overlapping 5-minute outcomes are de-overlapped before validation. It uses a chronological 70/30 split, purges training labels that could overlap the holdout, fits a ridge model, and scores it against a constant-mean baseline.

A model is activated only when the untouched holdout satisfies all of these conditions:

- At least 250 independent training samples and 100 independent holdout samples
- At least 5% improvement in holdout mean-squared error over the baseline
- At least 55% directional accuracy
- At least 30 cost-qualified selections
- At least 0.15 bps mean net edge and 55% net hit rate
- At least 10 selected outcomes in each chronological holdout half, with both halves positive

Estimated spread cost is converted from pips to basis points at the observed mid-price; a 0.10 bps slippage allowance is added. This is a conservative proxy, not a complete financing/commission model.

Closed broker-trade outcomes are also persisted. Once at least ten realised outcomes exist for a pair, their mean realised bps and hit rate temper the model overlay; they cannot activate an unvalidated model. Only a fresh `ADAPTIVE_ACTIVE` pair model can adjust the original CTT P(t) and convergence thresholds, bounded to ±15%. The overlay cannot bypass the triangle, spread, wedge, future-displacement, quote freshness, sizing, margin or broker-side stop/target checks. If a model is missing, stale, invalid or fails validation, the original CTT thresholds are used unchanged. The AI never places or closes orders independently.

The 5-minute label horizon and de-overlap requirement mean activation takes sustained data collection; it is not expected to become active after a few minutes. The Residual AI tab shows per-pair collection/validation state and the total observation count. The app does not fabricate an active model when the evidence is insufficient.

### 0.3.11 rolling performance guard

Adds a persistent per-pair and portfolio regime/performance guard. Pair monitoring uses the most recent 20 CTT-owned closed outcomes; portfolio monitoring uses the most recent 30. Both report early/late-half net P/L and pause new entries only after a minimum-sized deteriorating sample. The dashboard also separates outcomes opened during the current engine session from rolling history, excluding positions that were already open before startup. Paused scopes use quote-replayed CTT shadow trades to validate recovery; all guard state survives restarts. Existing broker positions and attached protection are untouched.

### 0.3.10 portfolio, correlation and feature-schema corrections

New entries are blocked while an OANDA open trade exists in the same instrument. The engine totals actual stop-loss risk of all broker-reported open trades and applies a default 2% account-balance ceiling. It also limits each currency's directional net exposure (default 2x balance) and gross exposure (default 8x balance), all expressed in account-currency equivalents. These are risk/exposure controls, not daily trade-count or global position-count quotas. If any open trade has no resolvable protective stop or the required conversion route is unavailable, total portfolio risk is marked unknown and new entries are blocked.

The former constant correlation feature is replaced with measured nine-pair CTT correlation impact. Existing Rust observations from 0.3.9 and earlier are retained but marked as the legacy constant-correlation schema and excluded from model training; new observations use the measured schema. Compatible imported Python history retains its measured correlation input. Old-schema active models are not used, and the learner rebuilds a model when enough eligible new-schema independent samples exist.

The transaction cursor is polled before and after order submission. Unresolved close transactions remain in the local pending ledger and are retried until trade-entry metadata permits reconciliation. Broker-discovered trades are tagged separately from CTT-originated trades: only CTT-originated entries receive strategy time exits or contribute realised-outcome feedback to the adaptive learner. Manual/external trades are not automatically closed or used as CTT training labels, but they remain included in all broker-authoritative portfolio-risk and currency-exposure checks.

### 0.3.9 residual-learning correction

The learner stores a separate timestamped quote tape for each pair. Five-minute forward labels are matured from the quote nearest the target horizon (within a bounded tolerance), not from the next residual observation. On startup, prior `rust_ticks` are backfilled into this tape; existing residual observations and broker history are preserved. Pair diagnostics distinguish all raw history, legacy rows excluded from measured-correlation training, current-schema labelled rows, and de-overlapped independent samples. The 70/30 chronological validation split requires 358 independent samples to provide at least 250 training and 100 holdout observations. Learning continues on valid market cycles even when entry eligibility is false.

## Upgrade from 0.3.10 without losing data

Close the 0.3.10 application before copying its database. The new archive does not contain a user database or credentials. Extract it beside the old project and follow [`UPGRADE-0.3.11.md`](UPGRADE-0.3.11.md) to copy `data/ctt-forex.sqlite` and its SQLite WAL companions into the new project before first launch. The 0.3.11 migration is additive and creates performance-guard and shadow-replay tables; it does not delete prior trades, residuals or market quotes.

## Build and run on SUSE 16

Install the system build prerequisites for Rust, a C/C++ linker, GTK/Wayland/X11 development libraries and D-Bus/keyring support. Then, from the project root:

```bash
cargo fmt --check
cargo test
cargo build --release
cargo run --release
```

The desktop application opens the OANDA credential screen. It resolves the project root from its executable path (or the optional `CTT_PROJECT_DIR` environment variable), so the app does not depend on the launch working directory or a shell wrapper. Credentials can be stored in the desktop OS keyring; they are not written to `.env` or the project database.

## Trading controls

- The app starts in signal-only mode.
- Connect to an OANDA Practice account first.
- After the first successful market-data cycle, explicitly arm Practice execution in the desktop UI and confirm the order warning.
- The current build deliberately locks Live execution. It is not a validated live-money release.
- Default per-entry stop-risk budget is 0.05% of balance (bounded in code); default margin utilization is 50% of available margin. OANDA instrument maximum order units and minimum trade size are also enforced.
- Default aggregate attached-stop risk limit is 2% of balance. Currency concentration defaults are 2x balance net and 8x balance gross per currency. Override with `CTT_MAX_PORTFOLIO_RISK_FRACTION`, `CTT_MAX_CURRENCY_NET_MULTIPLE` and `CTT_MAX_CURRENCY_GROSS_MULTIPLE`.
- Same-pair entries are blocked while an OANDA open trade exists for that instrument. If an open trade's attached stop cannot be read, the engine blocks all new entries until the portfolio risk is quantifiable.
- No daily order quota is applied. `TRADES TODAY` is an informational counter only.
- A pair performance pause blocks only that pair; a portfolio pause blocks all new entries. Neither closes existing trades. Recovery is based on post-pause shadow outcomes, not a timer.
- An order rejection or failed market-data/account cycle disarms new entries. API errors are not treated as an empty position book.

## Important implementation boundary

This is a native Rust execution build with real OANDA Practice order submission, not a research-only observer. It has same-pair re-entry prevention, aggregate attached-stop risk and currency exposure controls, a persistent performance guard, measured CTT correlation, and transaction polling. It is still **not a complete parity port of every original Python component**: general attached SL/TP modification/trailing management and full account-level realised-P&L ledger reconciliation remain incomplete, and full numerical parity with every original CTT simulation component has not been demonstrated. Performance-shadow recovery does not reproduce live order slippage, financing or every broker fee. Broker-side SL/TP protection remains attached at OANDA after the app disarms or exits. Do not use this build with Live funds; Live execution remains locked.

## Project layout

- `src/` — native Rust desktop app, OANDA client, CTT engine, residual AI, performance guard and SQLite store
- `reference/ — strategy PDF only; original Python removed from public tree (contained a hard-coded credential — rotate it)
- `reference/CTT-FOREX Trading System.pdf` — preserved original strategy document
- `deploy/ctt-forex.service` — optional systemd unit for the Rust headless service mode
- `data/` — created automatically for the SQLite database

## Verification

Run `cargo test`, `cargo fmt --check` and `cargo build --release` on the target SUSE 16 machine. Then validate Practice orders and broker-side protective orders against the OANDA account transaction history. A source ZIP or static check is not a substitute for a successful local Rust build and broker runtime test.

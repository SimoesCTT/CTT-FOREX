# Practice execution test — 0.3.11

## Safety boundary

The desktop app can submit automatic orders only to an OANDA Practice account. Live order execution is locked in this build. The GUI starts in signal-only mode.

## Start

```bash
cargo fmt --check
cargo test
cargo build --release
cargo run --release
```

Connect with the Practice account ID and token. Wait until the header reports `CONNECTED` and market data is current. Check the Triangular geometry tab: an order candidate must belong to a triangle marked `CONSISTENT · PASSES GATE`, and it must pass the CTT signals tab eligibility gates.

## Arm execution

Click **Enable Practice orders…**, read the confirmation and select **Arm Practice execution**. The Rust engine can then submit an OANDA FOK `OPEN_ONLY` market order when all gates pass. The order must return an actual `orderFillTransaction`, the exact requested filled units and a newly opened trade ID before it is counted as a fill. Each entry requests broker-side stop-loss and take-profit orders.

## Entry controls

- No fixed daily strategy-entry quota. `TRADES TODAY` is informational only.
- No account-wide concurrent-position count cap.
- No fixed time cooldown. A persisted signal-episode record is an additional guard, and OANDA's authoritative open-trade book prevents any new entry while that same pair is already open.
- No fixed unit-count ceiling. Units are calculated per trade from account balance, stop distance, quote-to-account conversion and broker margin data.
- OANDA `marginAvailable`, instrument `marginRate`, `maximumOrderUnits`, `minimumTradeSize` and `tradeUnitsPrecision` constrain submitted units.
- Default per-entry stop-risk budget is 0.05% of balance; default margin allocation is 50% of currently available margin. Aggregate open-trade stop risk is capped at 2% of balance by default; per-currency net and gross exposure defaults are 2x and 8x balance.
- Stale/invalid quotes, missing conversion routes, failed broker inventory reads and failed account/cycle operations block new entries. An order rejection or failed cycle disarms execution.
- Broker-discovered/manual trades count toward same-pair blocking, aggregate stop-risk and currency exposure. They are never closed by CTT one-day/unprofitable timeout rules and their outcomes are excluded from CTT AI feedback. Only positively journaled CTT-originated trades are managed by those time exits and included in that feedback.

## Rolling performance guard verification

The Performance guard tab reports rolling pair windows (up to 20 CTT-owned closed trades) and a portfolio window (up to 30). Inspect net account-currency P/L, profit factor, win rate, expectancy, maximum drawdown, early-half vs recent-half net and the recent tail. The `CURRENT RUN` line resets its diagnostic boundary on each engine start and counts only CTT trades opened after that start; positions already open before startup are excluded from that run view but remain in the persistent rolling guard. The per-pair rows show both rolling history and current-run closes. This data is intended to reveal a good startup phase followed by deterioration; it does not claim that this pattern is present until the sample supports it.

The pair guard requires at least 20 closed outcomes and pauses a pair only when net P/L is negative, PF is below 0.80 and the latter half has deteriorated. The portfolio guard applies the same logic after at least 30 portfolio CTT closes. Manual/external trades are excluded from strategy statistics. A pair pause leaves other pairs available; a portfolio pause blocks new entries across the account. Existing positions and their OANDA SL/TP orders are untouched.

While paused, eligible CTT signals are saved as non-executed shadow trades only after the original signal, triangle, quote, sizing and portfolio-risk checks pass. The store replays subsequent executable bid/ask quotes using the same rounded SL/TP and timeout/max-hold rules. Recovery requires at least 15 fresh matured pair outcomes or 30 portfolio 5-minute entry-time buckets, positive net, PF at least 1.10, win rate at least 55% and a positive recent tail. A pause does not clear because the app restarts or enough time elapses. On validated recovery, a persistent rowid baseline starts a fresh live-outcome window so the previous losing window cannot immediately re-pause the strategy. Shadow replay includes spread but does not simulate actual live fill slippage, financing or every broker fee; check this limitation before relying on recovery.

Regression tests cover the early-win/later-loss pattern, insufficient sample protection, pause persistence across restart, shadow quote maturity, evidence-based recovery, and the current-run boundary (pre-existing positions must not be counted as trades opened during the new run). No Rust test result is claimed until these tests are executed with Cargo on SUSE 16.

## Residual AI verification

The Residual AI tab must show per-pair collection status and counts. Each `raw` count includes retained historical rows; `legacy-excluded` identifies older Rust rows whose correlation feature was a constant and which are not valid input to the new model. The learner records residual z-score, velocity, acceleration, volatility, standard deviation, P(t), spread, delta, measured CTT cross-pair correlation impact and all 33 layer signals. Legacy Rust rows whose correlation feature was a constant 1.0 remain in the database but are excluded from new-schema model training; the original Python audit history is imported with its measured correlation field. Broker `transactions/sinceid` updates record TP/SL and other close fills; closed trade P/L feeds the pair outcome feedback once ten realised outcomes are available. It matures 5-minute forward labels, de-overlaps samples, trains pair-specific ridge models and applies chronological cost-aware validation.

Do not expect an active residual model immediately. A pair needs at least 250 independent training observations and 100 independent holdout observations, plus all skill, accuracy and net-edge conditions. Until a pair's model status is `ADAPTIVE_ACTIVE`, its original CTT thresholds remain unchanged. Verify the persisted `rust_residual_observations`, `rust_adaptive_model_runs`, `rust_adaptive_decisions` and `rust_trade_outcomes` tables.

## Verify each fill

1. The dashboard's `Latest execution` field should report `FILLED` with instrument, side, units and OANDA transaction ID.
2. Confirm the trade and attached stop-loss/take-profit orders in the OANDA Practice account.
3. Confirm the position appears in CTT's broker-confirmed open-position count.
4. Inspect `data/ctt-forex.sqlite` for matching `rust_executions`, `rust_events` and `rust_trade_outcomes` rows.
5. Disarm new entries to stop further entries. Disarming does not close existing positions; broker-side protective orders remain active.

## Known gaps

This is a native Rust Practice execution build, not a Live-ready release. General attached SL/TP modification/trailing management and complete account-level realised-P&L ledger reconciliation remain incomplete. Full numerical parity with every original Python strategy/simulation component has not been demonstrated. Shadow recovery does not reproduce all real execution costs. The original Python source and PDF are preserved as references; the Python bot is not launched by this application.

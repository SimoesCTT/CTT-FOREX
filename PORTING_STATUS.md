# Porting status — 0.3.11

## Implemented in native Rust

- Desktop GUI and OANDA credential/keyring handling.
- OANDA account, pricing, instrument, candle and open-position reads.
- CTT 33-layer calculations and triangular consistency checks.
- Dynamic position sizing from account balance, stop distance, quote-currency conversion, broker margin rate, available margin and instrument limits.
- FOK market orders requiring an actual fill transaction and newly opened trade ID.
- Broker-side stop-loss and take-profit attachment on entry.
- Persistent event, signal, tick and execution audit.
- Residual feature capture; import of prior 0.3.7 Python residual/signal/layer history.
- Pair-specific 5-minute forward labels matured from a separate persistent quote tape; legacy `rust_ticks` are backfilled once on upgrade.
- Raw, matured and de-overlapped residual sample counts; corrected 358-sample minimum for the 250-row train / 100-row holdout split.
- Bounded adaptive threshold overlay, with original CTT fallback when no validated fresh model exists; realised broker outcomes temper the overlay after ten pair-specific closes.
- Persistent signal-episode deduplication plus a broker-authoritative same-pair open-trade guard, without arbitrary time cooldown, daily quota or global position-count cap.
- Broker `transactions/sinceid` polling before and after order submission, per-account cursor, open-trade metadata seeding, pending-close retry and per-trade realised outcome capture. CTT timeout exits and AI outcome feedback are restricted to positively journaled CTT-originated trades; external/manual trades are risk-accounted but not strategy-closed.
- Aggregate broker-stop risk limit (2% of balance by default) and per-currency net/gross exposure limits (2x/8x balance by default); new entries fail closed if any open trade risk cannot be quantified.
- Nine-pair Pearson correlation with CTT temporal-resonance enhancement and the original Python `calculate_gravity_impact` formula.
- Versioned residual feature schema; legacy constant-correlation Rust observations are preserved but not fed into the measured-correlation model.
- **New in 0.3.11:** persistent rolling performance guard using the latest 20 CTT closes per pair and 30 across the portfolio; early/late-half diagnostics; sample-gated pause criteria; per-pair vs global new-entry blocking; non-executed shadow replay for evidence-based recovery; guard state and post-recovery broker-outcome baselines survive restarts. Separate current-engine-session metrics count only CTT trades opened after that session began, so positions carried over from a prior run do not contaminate the startup-versus-late-run diagnostic.

## Not yet complete

- Full numerical parity against every original Python strategy function has not been demonstrated. The correlation matrix and `calculate_gravity_impact` equation are ported, but the full gravitational-potential and timeline simulation is not.
- The one-day and unprofitable timeout close rules are implemented. General attached-order modification/trailing management is not fully implemented.
- OANDA since-ID transaction polling and per-trade realised outcome capture are implemented. Partial trade reductions are accumulated idempotently into the final per-trade outcome. Full account-level realised-P&L ledger reconciliation remains incomplete.
- Performance shadow replay includes executable bid/ask and strategy stop/target/time exits, but does not reproduce real market-order slippage, financing or every broker fee. A shadow recovery signal is not a profitability guarantee.
- Live execution remains locked until the remaining lifecycle and portfolio-risk controls are completed and tested.

## Required verification

The authoring environment does not have `cargo`, `rustc` or `rustfmt`, so no Rust compilation or Rust test result is claimed for this archive. On SUSE 16, run:

```bash
cargo fmt --check
cargo test
cargo build --release
cargo run --release
```

Then connect an OANDA Practice account, verify account balance/positions, arm Practice execution, inspect the actual OANDA fill transaction and confirm attached SL/TP orders. Verify that the Performance guard tab initially reports `COLLECTING`, that it does not pause before the minimum sample, that a pair-only pause leaves other pairs enabled, that a portfolio pause blocks all new entries, that existing broker positions are not closed, and that only sufficient fresh shadow outcomes release a pause.

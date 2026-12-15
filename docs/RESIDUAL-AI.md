# Native residual AI design (0.3.11)

## Data flow

`OANDA quote + completed S30 candle window -> original CTT signal -> residual/layer feature vector -> SQLite observation -> matured 5-minute directional label -> pair-specific ridge model -> chronological holdout validation -> bounded threshold overlay -> original Rust CTT gates -> Rust OANDA execution path`.

## Feature definition

The residual is `live_mid - converged_price`. The normalized residual is residual divided by the standard deviation of the current completed-candle window. Velocity and acceleration are finite differences against the previous persisted observation for the same instrument. The 33 layer features reproduce the original Python `ctt_layers_signal` definition: `exp(-ALPHA_SI * d) * sum(price_i * temporal_resonance(time_i * d))` for each layer `d=1..33`.

## Labels and costs

For each observation, the learner searches the independent same-pair quote tape for the quote nearest `observed_at + 300 seconds`, within +/-60 seconds. The target is the forward mid-price return in basis points multiplied by the CTT side sign. Samples less than one horizon apart are de-overlapped. Spread pips are converted to bps using the pair's pip size and observed mid; 0.10 bps is added as a slippage allowance.

## Validation and activation

Training is chronological. The final 30% is holdout; training observations whose forward label reaches the holdout start are purged. Ridge regression uses alpha 20. The holdout must beat the constant-mean baseline by at least 5%, reach at least 55% directional accuracy, produce at least 30 cost-qualified selections, achieve at least 0.15 bps mean net edge and 55% hit rate, and show positive net mean in both holdout halves with at least 10 selections per half. The final inference model is refit on all matured samples only after holdout scoring.

## Strategy boundary

The AI has no broker client and cannot submit or close orders. Closed broker-trade outcomes are stored from OANDA transaction fills; partial reductions are accumulated by trade ID and included once the trade is fully closed. Once at least ten realised outcomes exist for a pair, the mean realised bps and win rate temper the bounded threshold adjustment; they do not promote a model that failed forward-return validation. It adjusts only the original CTT probability and convergence thresholds, by at most ±15%. The triangle, spread, wedge, future displacement, quote validity, sizing, margin and broker protective-order checks remain mandatory. Missing, stale, invalid or non-active models mean exact fallback to the original CTT thresholds.

## Persistence

Residual observations, matured labels, versioned pair models and every adaptive decision are stored in the namespaced `rust_residual_observations`, `rust_adaptive_model_runs` and `rust_adaptive_decisions` tables in `data/ctt-forex.sqlite`. If the database contains 0.3.7 Python audit tables, the old residual/signal/layer rows are imported once into the Rust feature schema; the original tables are left intact. The database uses WAL and full synchronous writes. Existing trading/execution tables are preserved; the AI tables are additive.


## 0.3.9 quote-tape and sample-count correction

Feature observations and market quotes are now separate streams. Each valid pair/cycle contributes a residual feature row independently of entry eligibility; each market quote is persisted to `rust_market_quotes`. A 300-second label is matured from the quote nearest the target time within +/-60 seconds. It no longer depends on another residual row existing near that time. On upgrade, historical `rust_ticks` and compatible legacy `ticks` tables (including the separate research database) are imported without deleting or rewriting their source rows.

The dashboard distinguishes raw feature rows, matured forward labels, and de-overlapped independent samples. The required independent sample count is 358 because the chronological 70/30 split must contain at least 250 training rows and 100 holdout rows. This is a collection/validation threshold, not an arbitrary trade-count limit.


## 0.3.10 feature-schema continuity

The 0.3.9 Rust learner wrote a constant `1.0` into the correlation feature. Those rows remain in SQLite under `legacy_constant_corr_v1` for audit and label history, but are excluded from current model training and from the velocity/acceleration predecessor state. New Rust rows use `ctt_corr_v2` and measured cross-pair correlation. Compatible legacy Python observation rows are imported as `ctt_corr_v2` because their recorded correlation-impact field comes from the original Python correlation matrix. When a stored model has the older feature-name schema, the engine rebuilds it once the current-schema 358 independent sample threshold is met.


## 0.3.10 legacy-history quality gate

Legacy Python residual history is imported into the measured-correlation schema only when the matching signal row supplies real correlation and the complete 33-layer contribution set is present. Missing or non-finite feature inputs are skipped; the importer does not substitute zeroes for absent signal or layer values. Existing Rust rows carrying the former constant-correlation feature remain preserved under the legacy schema and excluded from model training.


## Separate 0.3.11 performance guard

The rolling performance guard is separate from the residual learner. It does not wait for a residual model to activate. It uses broker-confirmed CTT-owned closed outcomes to identify a deteriorating recent half, then pauses new entries at pair or portfolio scope. Recovery is checked with non-executed CTT shadow trades from the quote tape. The guard's thresholds, pause state and shadow outcomes are persisted independently in `rust_performance_guards` and `rust_guard_shadow_trades`.

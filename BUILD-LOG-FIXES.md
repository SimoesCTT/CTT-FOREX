# Build log fixes

## 0.3.11 — persistent performance / regime guard

Added rolling outcome monitoring with a 20-close pair window and 30-close portfolio window. It compares the early and recent halves and blocks only new entries when minimum evidence, negative net P/L, PF below 0.80 and a deteriorating recent half coincide. Guard state persists in SQLite. Paused signals are shadow-replayed against executable quote-tape prices using CTT stop/target/time-exit rules; recovery requires fresh non-overlapping positive shadow outcomes. The UI exposes trend metrics and the shadow-cost limitation. Regression tests cover deterioration, persistence, sample gating, shadow maturity and recovery.

The authoring environment does not contain `cargo`, `rustc` or `rustfmt`. Rust compilation and tests are unverified; execute the documented commands on SUSE 16.

## 0.2.6 — floating-point inference

The historical 0.2.5 Fedora build reported E0689 at `src/engine.rs` in `quote_currency_to_account`: the `rate` binding popped from an inferred `VecDeque` had an ambiguous `{float}` type when calling `is_finite()`.

The queue is now explicitly declared as `std::collections::VecDeque<(String, f64)>`. This preserves the intended f64 exchange-rate arithmetic and does not change the conversion algorithm.

The log also began with `unzip` and `cd` commands issued while already inside the extracted 0.2.5 project directory. Those commands failed to find the archive and nested directory; subsequent Cargo commands nevertheless ran in the existing project directory and produced the E0689 error.

Compilation and tests were not run in that historical authoring environment. The current supported build/verification host is SUSE 16; run `cargo fmt --check`, `cargo test`, and `cargo build --release` there.

## 0.3.8 — native execution and residual feedback

The 0.3.7 runtime was not a native Rust trader: it spawned the original Python process and presented a separate Rust observer. The 0.3.8 source is rebuilt from the 0.2.8 Rust execution baseline and contains no Python runtime launcher. Residual observations, 33 layer features, pair-specific 5-minute labels, chronological ridge-model validation and bounded policy inference now run in Rust. OANDA since-ID transaction polling captures broker-side close fills, accumulates partial reductions idempotently, and records realised per-trade P/L for the residual learner. Compatible legacy residual/layer and trade-close history is imported into namespaced Rust tables without modifying the source audit tables. A persistent signal-episode record replaces the fixed 15-minute cooldown.

This archive was prepared without `cargo` or `rustc` in the authoring environment. No Rust compile or test pass is claimed; run `cargo fmt --check`, `cargo test` and `cargo build --release` on SUSE 16 before Practice runtime validation.


## 0.3.9 — residual quote-tape and diagnostics correction

The 0.3.8 learner matured a five-minute label by looking for a later row in `rust_residual_observations`. This coupled the label stream to feature-observation cadence and left observations unlabelled when a future feature row was absent. 0.3.9 persists every market quote independently in `rust_market_quotes` and matures each residual from the nearest same-pair quote around the five-minute target. Existing `rust_ticks`, same-database legacy `ticks`, and compatible external research-database `ticks` are imported once on startup; no prior observations or audit rows are deleted.

The dashboard now distinguishes raw feature observations, matured labels and de-overlapped independent samples. The 350 threshold was also inconsistent with the 70/30 split: 350 rows yield only 245 training rows. The minimum is now 358, providing 250 train and 108 holdout rows. A quote-only maturity regression test and a legacy tick-backfill test were added.

Compilation and Rust tests remain unverified in this authoring environment because `cargo` and `rustc` are not installed.

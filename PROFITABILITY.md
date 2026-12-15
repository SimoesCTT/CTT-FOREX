# Profitability assessment (2026-12-15)

**No evidence yet that this strategy is profitable. Do not trade live money on it.**

- Live execution is locked in code; Practice (OANDA demo) only.
- Known history at inspection: ~15 CTT-owned closed outcomes — far below the
  250 train / 100 holdout independent samples the residual model itself
  requires, and below the 20/30-trade windows the performance guard needs.
- Triangular consistency is real arithmetic, but retail spreads on three legs
  usually exceed the mispricing; the gate correctly rejects most candidates.
  Edge, if any, must come from the CTT signal + residual model after spread,
  slippage and financing — unproven.
- Path to proof: (1) run Practice continuously, collect shadow + closed
  outcomes; (2) require profit factor >1.10, win rate, expectancy >0 after
  costs over 100+ independent trades, out-of-sample; (3) walk-forward test
  on historical OANDA candles with spread/slippage; (4) only then consider
  tiny live size. Selling the software (itch) is separate from trading profit
  and must never promise returns.

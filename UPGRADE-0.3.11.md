# Upgrade to CTT-FOREX Rust 0.3.11 on SUSE 16

1. **Disarm Practice execution and stop the old app completely.** Do not copy a live SQLite database while the app is writing to it. Existing OANDA positions remain at the broker with their attached SL/TP orders; stopping the app does not close them.
2. Extract this archive beside the 0.3.10 project directory.
3. Copy the SQLite database and WAL companions into the new project before the first launch (adjust the old path if your folder name differs):

   ```bash
   mkdir -p data
   cp -a ../CTT-FOREX-Rust-0.3.10/data/ctt-forex.sqlite* data/
   ```

   The copy includes the main DB and any `-wal` / `-shm` files. The source folder is not modified. If the database is stored elsewhere, copy that exact database and its SQLite companion files instead.

4. If you separately maintain `data/ctt-research.sqlite` and want that older Python audit history imported, copy it too:

   ```bash
   cp -a ../CTT-FOREX-Rust-0.3.10/data/ctt-research.sqlite* data/ 2>/dev/null || true
   ```

5. Do not copy `target/`. Keep `.env` credentials private; GUI credentials are stored in the desktop keyring. This archive contains no user database or credentials.
6. Build and test on SUSE 16:

   ```bash
   cargo fmt --check
   cargo test
   cargo build --release
   cargo run --release
   ```

## Database migration

The migration is additive. On first launch 0.3.11 creates `rust_performance_guards` and `rust_guard_shadow_trades`. Existing trades, outcomes, residual observations, market quotes and legacy audit tables are retained. No historical outcome is fabricated or deleted.

The performance guard starts by collecting historical CTT-owned outcomes. The CURRENT RUN diagnostic starts at the 0.3.11 engine-session boundary and only counts positions opened after that boundary; older positions that happen to close during this run remain in rolling broker history but are not attributed to the new run. It needs at least 20 closed outcomes for a pair or 30 for the portfolio before it can pause new entries. With only 15 CTT-owned closes in the previously inspected database, it should initially report `COLLECTING`; it must not infer a collapse from insufficient evidence.

## Behavior

- Pair deterioration pauses new entries only for that pair. Portfolio deterioration pauses all new entries. Neither scope closes, reverses, resizes or modifies existing broker positions or attached SL/TP orders.
- Pauses persist across restarts. A pause is released only after the required fresh shadow outcomes pass the recovery thresholds; elapsed time alone cannot resume trading. On recovery, the engine records a broker-outcome row baseline so the old losing window does not immediately trigger the same pause again. It collects a fresh pair/portfolio outcome window before judging a subsequent deterioration.
- Shadow recovery is simulated on executable bid/ask quotes using CTT SL/TP/time-exit rules. It does not reproduce live order slippage, financing or every broker fee.
- No fixed daily trade-count quota or global position-count cap is added.

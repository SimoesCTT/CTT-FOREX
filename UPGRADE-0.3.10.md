> Historical upgrade note for 0.3.10. For the current release, follow [UPGRADE-0.3.11.md](UPGRADE-0.3.11.md).

# Upgrade to CTT-FOREX Rust 0.3.10 on SUSE 16

1. Disarm new Practice entries in 0.3.9, then close the application completely. Existing OANDA trades are not closed by disarming or exiting the app; their broker-side SL/TP orders remain at OANDA.
2. Extract this archive beside the 0.3.9 project folder.
3. From the new `CTT-FOREX-Rust-0.3.10` directory, preserve the existing SQLite database before the first launch:

   ```bash
   mkdir -p data
   cp -a ../CTT-FOREX-Rust-0.3.9/data/ctt-forex.sqlite* data/
   ```

   This copies the main database and any SQLite WAL/SHM companions. The old project is left untouched. Adjust the source path if your 0.3.9 directory is elsewhere. If your existing database is stored at a different path, copy that database and its SQLite WAL companion files instead.

4. If you have a separate `data/ctt-research.sqlite` file and want the older Python audit history imported, copy it too:

   ```bash
   cp -a ../CTT-FOREX-Rust-0.3.9/data/ctt-research.sqlite* data/ 2>/dev/null || true
   ```

5. Do not copy the old `target/` directory. Keep any `.env` credentials private; GUI credentials are stored in the desktop keyring. The archive intentionally contains no database or credentials.
6. Build and test on SUSE 16:

   ```bash
   cargo fmt --check
   cargo test
   cargo build --release
   cargo run --release
   ```

## Database migration notes

On first launch, 0.3.10 adds the residual feature-schema marker to older Rust residual rows. Those rows are preserved and labelled `legacy_constant_corr_v1` because their correlation feature was a constant rather than a measured value. They remain visible in historical counts but are excluded from current-model training. New observations use the measured-correlation schema. The model must recollect enough independent observations to pass its unchanged chronological validation criteria.

No daily trade-count cap or global position-count cap is added. Open trades in the existing OANDA account remain open; all are included in the new same-pair and portfolio-risk checks. Manual/external trades are not closed by CTT time-exit rules.

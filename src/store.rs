use anyhow::{anyhow, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::{env, path::Path, sync::{Mutex, MutexGuard}};

use crate::{ctt::{Quote, Signal, TriangleCheck}, performance::{self, GuardState, PerformanceReport, PerformanceStats}};

#[derive(Clone, Debug)]
pub struct ResidualRow {
    pub observed_at_ms: i64,
    pub mid: f64,
    pub spread_pips: f64,
    pub features: Vec<f64>,
    pub target_bps: f64,
}

#[derive(Clone, Debug)]
pub struct TradeEntry {
    pub trade_id: String,
    pub pair: String,
    pub side: String,
    pub units: f64,
    pub entry_price: f64,
    pub entry_p_t: f64,
    pub opened_at: String,
}

#[derive(Clone, Debug)]
pub struct PendingOutcomeConversion {
    pub trade_id: String,
    pub pair: String,
    pub units: f64,
    pub entry_price: f64,
    pub realized_pl: f64,
}

/// SQLite is accessed synchronously on the engine task. The mutex makes the
/// connection shareable across Tokio's Send future without holding a lock
/// across any broker/network await.
pub struct Store {
    db: Mutex<Connection>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ExecutionStats {
    pub samples: i64,
    pub buy_slippage: f64,
    pub sell_slippage: f64,
    pub buy_latency: f64,
    pub sell_latency: f64,
}

impl Store {
    pub fn open(path: &str) -> Result<Self> {
        if let Some(parent) = Path::new(path).parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut db = Connection::open(path)?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=FULL;
             CREATE TABLE IF NOT EXISTS rust_ticks(ts TEXT,pair TEXT,bid REAL,ask REAL);
             CREATE TABLE IF NOT EXISTS rust_market_quotes(
               observed_at_ms INTEGER NOT NULL, pair TEXT NOT NULL,
               bid REAL NOT NULL, ask REAL NOT NULL,
               PRIMARY KEY(pair,observed_at_ms)
             );
             CREATE INDEX IF NOT EXISTS idx_rust_market_quotes_pair_time ON rust_market_quotes(pair,observed_at_ms);
             CREATE TABLE IF NOT EXISTS rust_triangle_checks(ts TEXT,name TEXT,deviation REAL,consistent INTEGER);
             CREATE TABLE IF NOT EXISTS rust_signals(ts TEXT,pair TEXT,side TEXT,p_t REAL,delta REAL,converged REAL,eligible INTEGER);
             CREATE TABLE IF NOT EXISTS rust_events(ts TEXT,level TEXT,message TEXT);
             CREATE TABLE IF NOT EXISTS rust_executions(ts TEXT,pair TEXT,kind TEXT,units INTEGER,reference_price REAL,fill_price REAL,slippage_pips REAL,latency_ms INTEGER,details TEXT);
             CREATE TABLE IF NOT EXISTS rust_residual_observations(
               id INTEGER PRIMARY KEY, observed_at_ms INTEGER NOT NULL, pair TEXT NOT NULL,
               mid REAL NOT NULL, side_sign REAL NOT NULL, spread_pips REAL NOT NULL,
               features_json TEXT NOT NULL, target_300_bps REAL,
               feature_schema TEXT NOT NULL DEFAULT 'legacy_constant_corr_v1'
             );
             CREATE INDEX IF NOT EXISTS idx_rust_residual_pair_time ON rust_residual_observations(pair,observed_at_ms);
             CREATE TABLE IF NOT EXISTS rust_adaptive_model_runs(
               id INTEGER PRIMARY KEY, created_at_ms INTEGER NOT NULL, pair TEXT NOT NULL,
               horizon_seconds INTEGER NOT NULL, samples INTEGER NOT NULL, status TEXT NOT NULL,
               metrics_json TEXT NOT NULL, model_json TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_rust_adaptive_pair_horizon ON rust_adaptive_model_runs(pair,horizon_seconds,id);
             CREATE TABLE IF NOT EXISTS rust_adaptive_decisions(
               ts TEXT NOT NULL, pair TEXT NOT NULL, model_id INTEGER NOT NULL, active INTEGER NOT NULL,
               prediction_bps REAL NOT NULL, cost_bps REAL NOT NULL, net_edge_bps REAL NOT NULL,
               threshold_adjustment REAL NOT NULL, status TEXT NOT NULL, eligible INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS rust_signal_episodes(
               pair TEXT PRIMARY KEY, side TEXT NOT NULL, consumed INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS rust_trade_entries(
               trade_id TEXT PRIMARY KEY, pair TEXT NOT NULL, side TEXT NOT NULL, units REAL NOT NULL,
               entry_price REAL NOT NULL, entry_p_t REAL NOT NULL DEFAULT 0, opened_at TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS rust_trade_outcomes(
               trade_id TEXT PRIMARY KEY, pair TEXT NOT NULL, side TEXT NOT NULL, units REAL NOT NULL,
               entry_price REAL NOT NULL, exit_price REAL, realized_pl REAL NOT NULL, realized_bps REAL,
               reason TEXT NOT NULL, opened_at TEXT NOT NULL, closed_at TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS rust_broker_transactions(
               transaction_id TEXT PRIMARY KEY, transaction_type TEXT NOT NULL, instrument TEXT,
               reason TEXT, occurred_at TEXT, raw_json TEXT NOT NULL, processed INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE IF NOT EXISTS rust_trade_reduction_events(
               transaction_id TEXT PRIMARY KEY, trade_id TEXT NOT NULL, realized_pl REAL NOT NULL,
               units_closed REAL NOT NULL
             );
             CREATE TABLE IF NOT EXISTS rust_broker_state(key TEXT PRIMARY KEY,value TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS rust_performance_guards(
               scope TEXT PRIMARY KEY, paused INTEGER NOT NULL DEFAULT 0,
               paused_at_ms INTEGER, reason TEXT NOT NULL DEFAULT '',
               updated_at_ms INTEGER NOT NULL, resume_count INTEGER NOT NULL DEFAULT 0,
               baseline_outcome_rowid INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE IF NOT EXISTS rust_engine_sessions(
               id INTEGER PRIMARY KEY AUTOINCREMENT, started_at_ms INTEGER NOT NULL,
               ended_at_ms INTEGER, outcome_rowid_start INTEGER NOT NULL, outcome_rowid_end INTEGER
             );
             CREATE TABLE IF NOT EXISTS rust_guard_shadow_trades(
               id INTEGER PRIMARY KEY AUTOINCREMENT, pair TEXT NOT NULL, side TEXT NOT NULL,
               observed_at_ms INTEGER NOT NULL, last_checked_ms INTEGER NOT NULL,
               entry_bid REAL NOT NULL, entry_ask REAL NOT NULL,
               stop_loss_price REAL NOT NULL, take_profit_price REAL NOT NULL, p_t REAL NOT NULL,
               exit_at_ms INTEGER, exit_bid REAL, exit_ask REAL, realized_bps REAL, exit_reason TEXT,
               status TEXT NOT NULL DEFAULT 'PENDING', UNIQUE(pair,observed_at_ms)
             );
             CREATE INDEX IF NOT EXISTS idx_rust_guard_shadow_pair_time ON rust_guard_shadow_trades(pair,observed_at_ms);
             CREATE INDEX IF NOT EXISTS idx_rust_guard_shadow_status_time ON rust_guard_shadow_trades(status,observed_at_ms);
             CREATE TABLE IF NOT EXISTS rust_migrations(name TEXT PRIMARY KEY,applied_at TEXT NOT NULL);",
        )?;
        let performance_columns = table_columns(&db, "rust_performance_guards")?;
        if !performance_columns.contains("baseline_outcome_rowid") {
            db.execute(
                "ALTER TABLE rust_performance_guards ADD COLUMN baseline_outcome_rowid INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        // Databases created by 0.3.9 and earlier have no feature-schema marker.
        // Mark their Rust-generated constant-correlation rows as legacy; keep
        // them for audit/history, but never mix them into the measured-feature model.
        let residual_columns = table_columns(&db, "rust_residual_observations")?;
        if !residual_columns.contains("feature_schema") {
            db.execute(
                "ALTER TABLE rust_residual_observations ADD COLUMN feature_schema TEXT NOT NULL DEFAULT 'legacy_constant_corr_v1'",
                [],
            )?;
        }
        import_existing_rust_ticks(&mut db)?;
        import_legacy_market_quotes(&mut db)?;
        import_legacy_rust_tables(&mut db)?;
        import_legacy_residuals(&mut db)?;
        import_legacy_trades(&mut db)?;
        let research_path=env::var("CTT_RESEARCH_DB").unwrap_or_else(|_|"data/ctt-research.sqlite".into());
        let same_database=Path::new(&research_path).canonicalize().ok()==Path::new(path).canonicalize().ok();
        if Path::new(&research_path).exists() && !same_database {
            let legacy=Connection::open_with_flags(&research_path,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            import_external_market_quotes(&legacy,&mut db)?;
            import_external_legacy_residuals(&legacy,&mut db)?;
            import_external_legacy_trades(&legacy,&mut db)?;
        }
        Ok(Self { db: Mutex::new(db) })
    }

    fn conn(&self) -> Result<MutexGuard<'_, Connection>> {
        self.db
            .lock()
            .map_err(|_| anyhow!("SQLite connection mutex poisoned"))
    }

    pub fn tick(&self, quote: &Quote) -> Result<()> {
        let mut db = self.conn()?;
        let tx = db.transaction()?;
        tx.execute(
            "INSERT INTO rust_ticks VALUES(?1,?2,?3,?4)",
            params![quote.time.to_rfc3339(), quote.instrument, quote.bid, quote.ask],
        )?;
        // Keep a dense quote tape independently of residual/signal observations.
        // Forward labels must mature from market data, not from the next AI row.
        tx.execute(
            "INSERT OR IGNORE INTO rust_market_quotes(observed_at_ms,pair,bid,ask) VALUES(?1,?2,?3,?4)",
            params![quote.time.timestamp_millis(), quote.instrument, quote.bid, quote.ask],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn triangle(&self, triangle: &TriangleCheck) -> Result<()> {
        self.conn()?.execute(
            "INSERT INTO rust_triangle_checks VALUES(datetime('now'),?1,?2,?3)",
            params![triangle.name, triangle.deviation, triangle.consistent as i32],
        )?;
        Ok(())
    }

    pub fn signal(&self, signal: &Signal) -> Result<()> {
        self.conn()?.execute(
            "INSERT INTO rust_signals VALUES(datetime('now'),?1,?2,?3,?4,?5,?6)",
            params![
                signal.instrument,
                format!("{:?}", signal.side),
                signal.p_t,
                signal.delta,
                signal.converged_price,
                signal.eligible as i32
            ],
        )?;
        Ok(())
    }

    pub fn event(&self, level: &str, message: &str) -> Result<()> {
        self.conn()?.execute(
            "INSERT INTO rust_events VALUES(datetime('now'),?1,?2)",
            params![level, message],
        )?;
        Ok(())
    }

    pub fn execution(
        &self,
        pair: &str,
        kind: &str,
        units: i64,
        reference: f64,
        fill: Option<f64>,
        slippage_pips: Option<f64>,
        latency_ms: u128,
        details: &str,
    ) -> Result<()> {
        self.conn()?.execute(
            "INSERT INTO rust_executions VALUES(datetime('now'),?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                pair,
                kind,
                units,
                reference,
                fill,
                slippage_pips,
                latency_ms.min(i64::MAX as u128) as i64,
                details
            ],
        )?;
        Ok(())
    }

    pub fn daily_orders(&self) -> Result<u32> {
        let db = self.conn()?;
        let count: i64 = db.query_row(
            "SELECT COUNT(*) FROM rust_executions
             WHERE kind IN ('STRATEGY_BUY','STRATEGY_SELL') AND date(ts)=date('now')",
            [],
            |row| row.get(0),
        )?;
        Ok(count.max(0) as u32)
    }

    pub fn execution_stats(&self) -> Result<ExecutionStats> {
        let db = self.conn()?;
        let (buy_samples, buy_slippage, buy_latency): (i64, f64, f64) = db.query_row(
            "SELECT COUNT(*),COALESCE(AVG(slippage_pips),0),COALESCE(AVG(latency_ms),0)
             FROM rust_executions WHERE kind='STRATEGY_BUY'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        let (sell_samples, sell_slippage, sell_latency): (i64, f64, f64) = db.query_row(
            "SELECT COUNT(*),COALESCE(AVG(slippage_pips),0),COALESCE(AVG(latency_ms),0)
             FROM rust_executions WHERE kind='STRATEGY_SELL'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        Ok(ExecutionStats {
            samples: buy_samples + sell_samples,
            buy_slippage,
            sell_slippage,
            buy_latency,
            sell_latency,
        })
    }

    pub fn latest_residual_state(&self, pair: &str) -> Result<Option<(i64, Vec<f64>)>> {
        let db = self.conn()?;
        let row = db.query_row(
            "SELECT observed_at_ms,features_json FROM rust_residual_observations WHERE pair=?1 AND feature_schema='ctt_corr_v2' ORDER BY observed_at_ms DESC LIMIT 1",
            params![pair], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        ).optional()?;
        row.map(|(ts, raw)| Ok((ts, serde_json::from_str::<Vec<f64>>(&raw)?))).transpose()
    }

    pub fn record_residual(&self, pair: &str, observed_at_ms: i64, mid: f64, side_sign: f64, spread_pips: f64, features: &[f64]) -> Result<()> {
        self.conn()?.execute(
            "INSERT INTO rust_residual_observations(observed_at_ms,pair,mid,side_sign,spread_pips,features_json,feature_schema) VALUES(?1,?2,?3,?4,?5,?6,'ctt_corr_v2')",
            params![observed_at_ms, pair, mid, side_sign, spread_pips, serde_json::to_string(features)?],
        )?;
        Ok(())
    }

    pub fn mature_residuals(&self, now_ms: i64, horizon_seconds: i64) -> Result<()> {
        let horizon_ms = horizon_seconds * 1000;
        // Quotes are sampled independently of residual rows. A +/-60s window
        // tolerates broker quote cadence without requiring a matching AI row.
        let tolerance_ms = 60_000_i64.max((horizon_ms as f64 * 0.20) as i64);
        let db = self.conn()?;
        let candidates = {
            let mut stmt = db.prepare(
                "SELECT id,pair,mid,side_sign,observed_at_ms
                 FROM rust_residual_observations
                 WHERE target_300_bps IS NULL AND observed_at_ms<=?1
                   AND EXISTS (
                     SELECT 1 FROM rust_market_quotes q
                     WHERE q.pair=rust_residual_observations.pair
                       AND q.observed_at_ms BETWEEN rust_residual_observations.observed_at_ms+?2-?3
                                                AND rust_residual_observations.observed_at_ms+?2+?3
                   )
                 ORDER BY observed_at_ms"
            )?;
            let rows = stmt.query_map(params![now_ms-horizon_ms,horizon_ms,tolerance_ms], |r| {
                Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,f64>(2)?,
                    r.get::<_,f64>(3)?,r.get::<_,i64>(4)?))
            })?;
            let mut values=Vec::new();
            for row in rows { values.push(row?); }
            values
        };
        for (id,pair,mid,side_sign,observed_at_ms) in candidates {
            let target_ms=observed_at_ms+horizon_ms;
            let future: Option<f64> = db.query_row(
                "SELECT (bid+ask)*0.5 FROM rust_market_quotes
                 WHERE pair=?1 AND observed_at_ms BETWEEN ?2 AND ?3
                 ORDER BY ABS(observed_at_ms-?4) LIMIT 1",
                params![pair,target_ms-tolerance_ms,target_ms+tolerance_ms,target_ms],
                |r| r.get(0),
            ).optional()?;
            if let Some(future_mid)=future {
                if mid.is_finite()&&mid>0.0&&future_mid.is_finite()&&future_mid>0.0
                    && (side_sign==1.0 || side_sign == -1.0) {
                    let target_bps=(future_mid/mid-1.0)*10_000.0*side_sign;
                    db.execute(
                        "UPDATE rust_residual_observations SET target_300_bps=?2 WHERE id=?1 AND target_300_bps IS NULL",
                        params![id,target_bps],
                    )?;
                }
            }
        }
        Ok(())
    }

    pub fn residual_training_rows(&self, pair: &str) -> Result<Vec<ResidualRow>> {
        let db = self.conn()?;
        let mut stmt = db.prepare("SELECT observed_at_ms,mid,spread_pips,features_json,target_300_bps FROM rust_residual_observations WHERE pair=?1 AND feature_schema='ctt_corr_v2' AND target_300_bps IS NOT NULL ORDER BY observed_at_ms")?;
        let rows = stmt.query_map(params![pair], |r| {
            let raw: String = r.get(3)?;
            let features = serde_json::from_str::<Vec<f64>>(&raw).map_err(|e| rusqlite::Error::FromSqlConversionFailure(3, rusqlite::types::Type::Text, Box::new(e)))?;
            Ok(ResidualRow { observed_at_ms: r.get(0)?, mid: r.get(1)?, spread_pips: r.get(2)?, features, target_bps: r.get(4)? })
        })?;
        let mut out = Vec::new();
        for row in rows { out.push(row?); }
        Ok(out)
    }

    pub fn latest_model_sample_count(&self, pair: &str) -> Result<i64> {
        let count = self.conn()?.query_row(
            "SELECT COALESCE(MAX(samples),0) FROM rust_adaptive_model_runs WHERE pair=?1 AND horizon_seconds=300",
            params![pair], |r| r.get(0),
        )?;
        Ok(count)
    }

    pub fn save_adaptive_model(&self, pair: &str, horizon_seconds: i64, status: &str, samples: i64, metrics_json: &str, model_json: &str) -> Result<()> {
        self.conn()?.execute(
            "INSERT INTO rust_adaptive_model_runs(created_at_ms,pair,horizon_seconds,samples,status,metrics_json,model_json) VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![chrono::Utc::now().timestamp_millis(), pair, horizon_seconds, samples, status, metrics_json, model_json],
        )?;
        Ok(())
    }

    pub fn latest_adaptive_model(&self, pair: &str, horizon_seconds: i64) -> Result<Option<(i64, String, i64, String, String)>> {
        let row = self.conn()?.query_row(
            "SELECT id,status,created_at_ms,metrics_json,model_json FROM rust_adaptive_model_runs WHERE pair=?1 AND horizon_seconds=?2 ORDER BY id DESC LIMIT 1",
            params![pair, horizon_seconds], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)),
        ).optional()?;
        Ok(row)
    }

    pub fn adaptive_decision(&self, pair: &str, model_id: i64, active: bool, prediction_bps: f64, cost_bps: f64, net_edge_bps: f64, adjustment: f64, status: &str, eligible: bool) -> Result<()> {
        self.conn()?.execute(
            "INSERT INTO rust_adaptive_decisions VALUES(datetime('now'),?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![pair, model_id, active as i32, prediction_bps, cost_bps, net_edge_bps, adjustment, status, eligible as i32],
        )?;
        Ok(())
    }

    pub fn broker_cursor(&self, account_id: &str) -> Result<Option<String>> {
        let key = format!("last_transaction_id:{account_id}");
        Ok(self.conn()?.query_row("SELECT value FROM rust_broker_state WHERE key=?1", params![key], |r| r.get(0)).optional()?)
    }

    pub fn set_broker_cursor(&self, account_id: &str, value: &str) -> Result<()> {
        let key = format!("last_transaction_id:{account_id}");
        self.conn()?.execute("INSERT INTO rust_broker_state(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value", params![key,value])?;
        Ok(())
    }

    pub fn record_broker_transaction(&self, id: &str, kind: &str, instrument: Option<&str>, reason: Option<&str>, occurred_at: Option<&str>, raw_json: &str) -> Result<bool> {
        let db=self.conn()?;
        db.execute("INSERT OR IGNORE INTO rust_broker_transactions(transaction_id,transaction_type,instrument,reason,occurred_at,raw_json,processed) VALUES(?1,?2,?3,?4,?5,?6,0)", params![id,kind,instrument,reason,occurred_at,raw_json])?;
        let processed:i64=db.query_row("SELECT processed FROM rust_broker_transactions WHERE transaction_id=?1",params![id],|r|r.get(0))?;
        Ok(processed==0)
    }

    pub fn mark_broker_transaction_processed(&self,id:&str)->Result<()> {
        self.conn()?.execute("UPDATE rust_broker_transactions SET processed=1 WHERE transaction_id=?1",params![id])?;
        Ok(())
    }

    /// Return locally persisted transactions which still need reconciliation.
    /// This is essential when an ORDER_FILL refers to a trade whose entry
    /// metadata has not yet been seeded; advancing the API cursor must not lose it.
    pub fn pending_broker_transactions(&self) -> Result<Vec<serde_json::Value>> {
        let db = self.conn()?;
        let mut stmt = db.prepare("SELECT raw_json FROM rust_broker_transactions WHERE processed=0 ORDER BY CAST(transaction_id AS INTEGER)")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows { out.push(serde_json::from_str(&row?)?); }
        Ok(out)
    }

    pub fn record_trade_entry(&self, trade_id: &str, pair: &str, side: &str, units: f64, entry_price: f64, entry_p_t: f64, opened_at: &str) -> Result<()> {
        self.conn()?.execute("INSERT OR IGNORE INTO rust_trade_entries(trade_id,pair,side,units,entry_price,entry_p_t,opened_at) VALUES(?1,?2,?3,?4,?5,?6,?7)", params![trade_id,pair,side,units,entry_price,entry_p_t,opened_at])?;
        Ok(())
    }

    pub fn trade_entry(&self, trade_id: &str) -> Result<Option<TradeEntry>> {
        Ok(self.conn()?.query_row("SELECT trade_id,pair,side,units,entry_price,entry_p_t,opened_at FROM rust_trade_entries WHERE trade_id=?1", params![trade_id], |r| Ok(TradeEntry { trade_id:r.get(0)?,pair:r.get(1)?,side:r.get(2)?,units:r.get(3)?,entry_price:r.get(4)?,entry_p_t:r.get(5)?,opened_at:r.get(6)? })).optional()?)
    }

    pub fn accumulate_trade_reduction(&self, trade_id:&str, realized_pl:f64, units_closed:f64, transaction_id:&str) -> Result<()> {
        self.conn()?.execute("INSERT OR IGNORE INTO rust_trade_reduction_events(transaction_id,trade_id,realized_pl,units_closed) VALUES(?1,?2,?3,?4)",params![transaction_id,trade_id,realized_pl,units_closed.abs()])?;
        Ok(())
    }

    pub fn trade_reduction(&self, trade_id:&str) -> Result<(f64,f64)> {
        Ok(self.conn()?.query_row("SELECT COALESCE(SUM(realized_pl),0),COALESCE(SUM(units_closed),0) FROM rust_trade_reduction_events WHERE trade_id=?1",params![trade_id],|r|Ok((r.get(0)?,r.get(1)?)))?)
    }

    pub fn clear_trade_reduction(&self, trade_id:&str) -> Result<()> {
        self.conn()?.execute("DELETE FROM rust_trade_reduction_events WHERE trade_id=?1",params![trade_id])?;
        Ok(())
    }

    pub fn record_trade_outcome(&self, trade_id: &str, pair: &str, side: &str, units: f64, entry_price: f64, exit_price: Option<f64>, realized_pl: f64, realized_bps: Option<f64>, reason: &str, opened_at: &str) -> Result<()> {
        self.conn()?.execute(
            "INSERT OR IGNORE INTO rust_trade_outcomes(trade_id,pair,side,units,entry_price,exit_price,realized_pl,realized_bps,reason,opened_at,closed_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,datetime('now'))",
            params![trade_id,pair,side,units,entry_price,exit_price,realized_pl,realized_bps,reason,opened_at],
        )?;
        Ok(())
    }

    pub fn trade_outcome_stats(&self, pair: &str) -> Result<(i64, f64, f64)> {
        // Outcome feedback is training evidence only for fills that were
        // positively journaled by the CTT strategy. Manual/external broker
        // trades remain in the audit ledger but must not train the model.
        Ok(self.conn()?.query_row(
            "SELECT COUNT(*),COALESCE(AVG(o.realized_bps),0),COALESCE(AVG(CASE WHEN o.realized_pl>0 THEN 1.0 ELSE 0.0 END),0) FROM rust_trade_outcomes o INNER JOIN rust_trade_entries e ON e.trade_id=o.trade_id WHERE o.pair=?1 AND o.realized_bps IS NOT NULL AND e.entry_p_t>0",
            params![pair], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        )?)
    }

    pub fn pending_outcome_conversions(&self) -> Result<Vec<PendingOutcomeConversion>> {
        let db=self.conn()?;
        let mut stmt=db.prepare("SELECT trade_id,pair,units,entry_price,realized_pl FROM rust_trade_outcomes WHERE realized_bps IS NULL")?;
        let rows=stmt.query_map([],|r|Ok(PendingOutcomeConversion{trade_id:r.get(0)?,pair:r.get(1)?,units:r.get(2)?,entry_price:r.get(3)?,realized_pl:r.get(4)?}))?;
        let mut out=Vec::new();for row in rows{out.push(row?);}Ok(out)
    }

    pub fn set_trade_outcome_bps(&self, trade_id:&str, realized_bps:f64) -> Result<()> {
        self.conn()?.execute("UPDATE rust_trade_outcomes SET realized_bps=?2 WHERE trade_id=?1 AND realized_bps IS NULL",params![trade_id,realized_bps])?;
        Ok(())
    }

    pub fn residual_observation_count(&self) -> Result<i64> {
        Ok(self.conn()?.query_row("SELECT COUNT(*) FROM rust_residual_observations", [], |r| r.get(0))?)
    }

    pub fn residual_counts(&self, pair: &str) -> Result<(i64, i64, i64)> {
        let db = self.conn()?;
        Ok(db.query_row(
            "SELECT COUNT(*),
                    COALESCE(SUM(CASE WHEN feature_schema='ctt_corr_v2' AND target_300_bps IS NOT NULL THEN 1 ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN feature_schema<>'ctt_corr_v2' THEN 1 ELSE 0 END),0)
             FROM rust_residual_observations WHERE pair=?1",
            params![pair], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?)
    }

    /// A signal episode can create one entry, then remains consumed until the
    /// original CTT + triangle gates turn false. This replaces an arbitrary timer
    /// cooldown while preventing duplicate orders on an unchanged signal.
    pub fn signal_episode_available(&self, pair: &str, side: &str, eligible: bool, now_ms: i64) -> Result<bool> {
        let db = self.conn()?;
        if !eligible {
            db.execute("INSERT INTO rust_signal_episodes(pair,side,consumed,updated_at_ms) VALUES(?1,?2,0,?3) ON CONFLICT(pair) DO UPDATE SET side=excluded.side,consumed=0,updated_at_ms=excluded.updated_at_ms", params![pair,side,now_ms])?;
            return Ok(false);
        }
        let existing: Option<(String,i64)> = db.query_row("SELECT side,consumed FROM rust_signal_episodes WHERE pair=?1", params![pair], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        match existing {
            Some((old_side, consumed)) if old_side == side => Ok(consumed == 0),
            _ => {
                db.execute("INSERT INTO rust_signal_episodes(pair,side,consumed,updated_at_ms) VALUES(?1,?2,0,?3) ON CONFLICT(pair) DO UPDATE SET side=excluded.side,consumed=0,updated_at_ms=excluded.updated_at_ms", params![pair,side,now_ms])?;
                Ok(true)
            }
        }
    }

    pub fn mark_signal_episode_consumed(&self, pair: &str, side: &str, now_ms: i64) -> Result<()> {
        self.conn()?.execute("INSERT INTO rust_signal_episodes(pair,side,consumed,updated_at_ms) VALUES(?1,?2,1,?3) ON CONFLICT(pair) DO UPDATE SET side=excluded.side,consumed=1,updated_at_ms=excluded.updated_at_ms", params![pair,side,now_ms])?;
        Ok(())
    }


    /// Save one simulated CTT signal while a performance guard is paused.
    /// The same SL/TP distances and time-exit policy used for real entries are
    /// replayed against executable bid/ask quotes; no broker order is sent.
    pub fn record_guard_shadow_signal(&self, pair: &str, side: &str, observed_at_ms: i64, bid: f64, ask: f64, stop_loss: f64, take_profit: f64, p_t: f64) -> Result<bool> {
        if !bid.is_finite() || !ask.is_finite() || bid <= 0.0 || ask <= bid || !["Buy", "Sell"].contains(&side)
            || !stop_loss.is_finite() || !take_profit.is_finite() || !p_t.is_finite() || p_t <= 0.0 {
            return Ok(false);
        }
        let prices_valid = if side == "Buy" { stop_loss < ask && take_profit > ask } else { stop_loss > bid && take_profit < bid };
        if !prices_valid { return Ok(false); }
        let db = self.conn()?;
        let pending: i64 = db.query_row(
            "SELECT COUNT(*) FROM rust_guard_shadow_trades WHERE pair=?1 AND status='PENDING'",
            params![pair], |r| r.get(0),
        )?;
        if pending > 0 { return Ok(false); }
        let last: Option<i64> = db.query_row(
            "SELECT MAX(observed_at_ms) FROM rust_guard_shadow_trades WHERE pair=?1 AND status='MATURED'",
            params![pair], |r| r.get(0),
        )?;
        if last.map(|t| observed_at_ms.saturating_sub(t) < 300_000).unwrap_or(false) {
            return Ok(false);
        }
        let changed = db.execute(
            "INSERT OR IGNORE INTO rust_guard_shadow_trades(pair,side,observed_at_ms,last_checked_ms,entry_bid,entry_ask,stop_loss_price,take_profit_price,p_t,status) VALUES(?1,?2,?3,?3,?4,?5,?6,?7,?8,'PENDING')",
            params![pair, side, observed_at_ms, bid, ask, stop_loss, take_profit, p_t],
        )?;
        Ok(changed == 1)
    }

    /// Starts a new diagnostic session. Any orphaned prior session is closed at
    /// this boundary so outcomes can be grouped by the run in which they closed.
    pub fn start_engine_session(&self, started_at_ms: i64) -> Result<i64> {
        let db = self.conn()?;
        let outcome_rowid: i64 = db.query_row(
            "SELECT COALESCE(MAX(o.rowid),0) FROM rust_trade_outcomes o INNER JOIN rust_trade_entries e ON e.trade_id=o.trade_id WHERE e.entry_p_t>0",
            [], |r| r.get(0),
        )?;
        db.execute(
            "UPDATE rust_engine_sessions SET ended_at_ms=?1,outcome_rowid_end=?2 WHERE ended_at_ms IS NULL",
            params![started_at_ms, outcome_rowid],
        )?;
        db.execute(
            "INSERT INTO rust_engine_sessions(started_at_ms,outcome_rowid_start) VALUES(?1,?2)",
            params![started_at_ms, outcome_rowid],
        )?;
        Ok(db.last_insert_rowid())
    }

    pub fn end_engine_session(&self, session_id: i64, ended_at_ms: i64) -> Result<()> {
        let db = self.conn()?;
        let outcome_rowid: i64 = db.query_row(
            "SELECT COALESCE(MAX(o.rowid),0) FROM rust_trade_outcomes o INNER JOIN rust_trade_entries e ON e.trade_id=o.trade_id WHERE e.entry_p_t>0",
            [], |r| r.get(0),
        )?;
        db.execute(
            "UPDATE rust_engine_sessions SET ended_at_ms=?2,outcome_rowid_end=?3 WHERE id=?1 AND ended_at_ms IS NULL",
            params![session_id, ended_at_ms, outcome_rowid],
        )?;
        Ok(())
    }

    /// Mature pending shadow signals, then update persistent pair and portfolio
    /// guards from broker-confirmed CTT outcomes. Also report results closed in
    /// the current process session separately from persistent rolling windows.
    pub fn evaluate_performance(&self, pairs: &[&str], now_ms: i64, session_id: i64) -> Result<PerformanceReport> {
        let db = self.conn()?;
        mature_guard_shadow_trades(&db, now_ms)?;

        let portfolio_values = recent_owned_outcomes(&db, None, 30)?;
        let portfolio = PerformanceStats::from_chronological(&portfolio_values);
        let portfolio_guard = update_performance_guard(&db, "__PORTFOLIO__", &portfolio, now_ms, true)?;

        let mut pair_stats = std::collections::HashMap::new();
        let mut pair_guards = std::collections::HashMap::new();
        let mut session_pairs = std::collections::HashMap::new();
        for pair in pairs {
            let values = recent_owned_outcomes(&db, Some(pair), 20)?;
            let stats = PerformanceStats::from_chronological(&values);
            let guard = update_performance_guard(&db, pair, &stats, now_ms, false)?;
            let run_values = session_owned_outcomes(&db, session_id, Some(pair))?;
            session_pairs.insert((*pair).to_string(), PerformanceStats::from_chronological(&run_values));
            pair_stats.insert((*pair).to_string(), stats);
            pair_guards.insert((*pair).to_string(), guard);
        }
        let session_started_at_ms: i64 = db.query_row(
            "SELECT started_at_ms FROM rust_engine_sessions WHERE id=?1",
            params![session_id], |r| r.get(0),
        )?;
        let session_values = session_owned_outcomes(&db, session_id, None)?;
        let session = PerformanceStats::from_chronological(&session_values);

        Ok(PerformanceReport { portfolio, portfolio_guard, pairs: pair_stats, pair_guards, session_started_at_ms, session, session_pairs })
    }

    pub fn counts(&self) -> Result<(i64, i64, i64)> {
        let db = self.conn()?;
        Ok((
            db.query_row("SELECT count(*) FROM rust_ticks", [], |row| row.get(0))?,
            db.query_row("SELECT count(*) FROM rust_signals", [], |row| row.get(0))?,
            db.query_row("SELECT count(*) FROM rust_executions", [], |row| row.get(0))?,
        ))
    }
}


const PERFORMANCE_PAIR_MIN_TRADES: usize = 20;
const PERFORMANCE_PORTFOLIO_MIN_TRADES: usize = 30;
const PERFORMANCE_PAUSE_PROFIT_FACTOR: f64 = 0.80;
const PERFORMANCE_PAIR_RECOVERY_TRADES: usize = 15;
const PERFORMANCE_PORTFOLIO_RECOVERY_TRADES: usize = 30;
const PERFORMANCE_RECOVERY_PROFIT_FACTOR: f64 = 1.10;

fn session_owned_outcomes(db: &Connection, session_id: i64, pair: Option<&str>) -> Result<Vec<f64>> {
    let (baseline, started_at_ms): (i64, i64) = db.query_row(
        "SELECT outcome_rowid_start,started_at_ms FROM rust_engine_sessions WHERE id=?1",
        params![session_id], |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let mut values = Vec::new();
    if let Some(pair) = pair {
        let mut stmt = db.prepare(
            "SELECT o.realized_pl FROM rust_trade_outcomes o
             INNER JOIN rust_trade_entries e ON e.trade_id=o.trade_id
             WHERE e.entry_p_t>0 AND o.realized_pl IS NOT NULL AND o.pair=?1 AND o.rowid>?2
               AND julianday(e.opened_at)>=julianday(?3/1000.0,'unixepoch')
             ORDER BY COALESCE(julianday(o.closed_at),julianday(o.opened_at),0) ASC,o.rowid ASC",
        )?;
        let rows = stmt.query_map(params![pair, baseline, started_at_ms], |r| r.get::<_, f64>(0))?;
        for row in rows { values.push(row?); }
    } else {
        let mut stmt = db.prepare(
            "SELECT o.realized_pl FROM rust_trade_outcomes o
             INNER JOIN rust_trade_entries e ON e.trade_id=o.trade_id
             WHERE e.entry_p_t>0 AND o.realized_pl IS NOT NULL AND o.rowid>?1
               AND julianday(e.opened_at)>=julianday(?2/1000.0,'unixepoch')
             ORDER BY COALESCE(julianday(o.closed_at),julianday(o.opened_at),0) ASC,o.rowid ASC",
        )?;
        let rows = stmt.query_map(params![baseline, started_at_ms], |r| r.get::<_, f64>(0))?;
        for row in rows { values.push(row?); }
    }
    Ok(values)
}

fn recent_owned_outcomes(db: &Connection, pair: Option<&str>, limit: i64) -> Result<Vec<f64>> {
    let scope = pair.unwrap_or("__PORTFOLIO__");
    let baseline: i64 = db
        .query_row(
            "SELECT baseline_outcome_rowid FROM rust_performance_guards WHERE scope=?1",
            params![scope],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    let mut values = Vec::new();
    if let Some(pair) = pair {
        let mut stmt = db.prepare(
            "SELECT o.realized_pl FROM rust_trade_outcomes o
             INNER JOIN rust_trade_entries e ON e.trade_id=o.trade_id
             WHERE e.entry_p_t>0 AND o.realized_pl IS NOT NULL AND o.pair=?1 AND o.rowid>?2
             ORDER BY COALESCE(julianday(o.closed_at),julianday(o.opened_at),0) DESC,o.rowid DESC LIMIT ?3",
        )?;
        let rows = stmt.query_map(params![pair, baseline, limit], |r| r.get::<_, f64>(0))?;
        for row in rows { values.push(row?); }
    } else {
        let mut stmt = db.prepare(
            "SELECT o.realized_pl FROM rust_trade_outcomes o
             INNER JOIN rust_trade_entries e ON e.trade_id=o.trade_id
             WHERE e.entry_p_t>0 AND o.realized_pl IS NOT NULL AND o.rowid>?1
             ORDER BY COALESCE(julianday(o.closed_at),julianday(o.opened_at),0) DESC,o.rowid DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![baseline, limit], |r| r.get::<_, f64>(0))?;
        for row in rows { values.push(row?); }
    }
    values.reverse();
    Ok(values)
}

fn mature_guard_shadow_trades(db: &Connection, now_ms: i64) -> Result<()> {
    let pending = {
        let mut stmt = db.prepare(
            "SELECT id,pair,side,observed_at_ms,last_checked_ms,entry_bid,entry_ask,stop_loss_price,take_profit_price,p_t
             FROM rust_guard_shadow_trades WHERE status='PENDING' AND observed_at_ms<=?1 ORDER BY observed_at_ms",
        )?;
        let rows = stmt.query_map(params![now_ms], |r| Ok((
            r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?,
            r.get::<_, i64>(3)?, r.get::<_, i64>(4)?, r.get::<_, f64>(5)?, r.get::<_, f64>(6)?,
            r.get::<_, f64>(7)?, r.get::<_, f64>(8)?, r.get::<_, f64>(9)?,
        )))?;
        let mut values = Vec::new();
        for row in rows { values.push(row?); }
        values
    };

    for (id, pair, side, opened_ms, last_checked_ms, entry_bid, entry_ask, stop_loss, take_profit, p_t) in pending {
        let entry = if side == "Buy" { entry_ask } else { entry_bid };
        let timeout_ms = ((4.0 + 4.0 * p_t).min(24.0) * 3_600_000.0) as i64;
        let maximum_hold_ms = 24 * 3_600_000_i64;
        let quotes = {
            let mut stmt = db.prepare(
                "SELECT observed_at_ms,bid,ask FROM rust_market_quotes
                 WHERE pair=?1 AND observed_at_ms>?2 AND observed_at_ms<=?3 ORDER BY observed_at_ms ASC",
            )?;
            let rows = stmt.query_map(params![pair, last_checked_ms.max(opened_ms), now_ms], |r| Ok((
                r.get::<_, i64>(0)?, r.get::<_, f64>(1)?, r.get::<_, f64>(2)?,
            )))?;
            let mut values = Vec::new();
            for row in rows { values.push(row?); }
            values
        };

        let scanned_through_ms = quotes.last().map(|q| q.0).unwrap_or(last_checked_ms);
        let mut settled: Option<(i64, f64, f64, f64, &'static str)> = None;
        for (quote_ms, bid, ask) in quotes {
            if !bid.is_finite() || !ask.is_finite() || bid <= 0.0 || ask <= bid { continue; }
            let exit = if side == "Buy" { bid } else { ask };
            let signed_return = if side == "Buy" { (exit - entry) / entry } else { (entry - exit) / entry };
            let stop_hit = if side == "Buy" { bid <= stop_loss } else { ask >= stop_loss };
            let target_hit = if side == "Buy" { bid >= take_profit } else { ask <= take_profit };
            let elapsed = quote_ms.saturating_sub(opened_ms);
            let timeout_hit = elapsed >= timeout_ms && signed_return < 0.0;
            let hold_hit = elapsed >= maximum_hold_ms;
            let reason = if stop_hit { Some("STOP_LOSS") }
                else if target_hit { Some("TAKE_PROFIT") }
                else if timeout_hit { Some("UNPROFITABLE_TIMEOUT") }
                else if hold_hit { Some("MAX_HOLD_24H") }
                else { None };
            if let Some(reason) = reason {
                settled = Some((quote_ms, bid, ask, signed_return * 10_000.0, reason));
                break;
            }
        }

        if let Some((exit_ms, exit_bid, exit_ask, realized_bps, reason)) = settled {
            if realized_bps.is_finite() {
                db.execute(
                    "UPDATE rust_guard_shadow_trades SET exit_at_ms=?2,exit_bid=?3,exit_ask=?4,realized_bps=?5,exit_reason=?6,status='MATURED' WHERE id=?1 AND status='PENDING'",
                    params![id, exit_ms, exit_bid, exit_ask, realized_bps, reason],
                )?;
            }
        } else if now_ms > opened_ms + maximum_hold_ms + 120_000 {
            db.execute("UPDATE rust_guard_shadow_trades SET status='EXPIRED',exit_reason='NO_QUOTE_AT_MAX_HOLD',last_checked_ms=?2 WHERE id=?1", params![id, now_ms])?;
        } else {
            db.execute("UPDATE rust_guard_shadow_trades SET last_checked_ms=?2 WHERE id=?1 AND status='PENDING'", params![id, scanned_through_ms])?;
        }
    }
    Ok(())
}

fn shadow_outcomes(db: &Connection, scope: &str, since_ms: i64, limit: i64) -> Result<Vec<f64>> {
    let mut values = Vec::new();
    if scope == "__PORTFOLIO__" {
        // Multiple pairs can signal in the same market interval. Average their
        // completed strategy-simulation returns into one entry-time bucket so
        // portfolio recovery does not count simultaneous signals as independent.
        let mut stmt = db.prepare(
            "SELECT AVG(realized_bps) FROM rust_guard_shadow_trades
             WHERE status='MATURED' AND observed_at_ms>=?1
             GROUP BY CAST(observed_at_ms/300000 AS INTEGER)
             ORDER BY CAST(observed_at_ms/300000 AS INTEGER) DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![since_ms, limit], |r| r.get::<_, f64>(0))?;
        for row in rows { values.push(row?); }
    } else {
        let mut stmt = db.prepare(
            "SELECT realized_bps FROM rust_guard_shadow_trades
             WHERE status='MATURED' AND pair=?1 AND observed_at_ms>=?2
             ORDER BY observed_at_ms DESC LIMIT ?3",
        )?;
        let rows = stmt.query_map(params![scope, since_ms, limit], |r| r.get::<_, f64>(0))?;
        for row in rows { values.push(row?); }
    }
    values.reverse();
    Ok(values)
}

fn update_performance_guard(
    db: &Connection,
    scope: &str,
    stats: &PerformanceStats,
    now_ms: i64,
    portfolio_scope: bool,
) -> Result<GuardState> {
    let current: Option<(i64, Option<i64>, String)> = db.query_row(
        "SELECT paused,paused_at_ms,reason FROM rust_performance_guards WHERE scope=?1",
        params![scope],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).optional()?;
    let (mut paused, mut paused_at_ms, mut reason) = current
        .map(|(p, since, why)| (p != 0, since, why))
        .unwrap_or((false, None, String::new()));

    let minimum_actual = if portfolio_scope { PERFORMANCE_PORTFOLIO_MIN_TRADES } else { PERFORMANCE_PAIR_MIN_TRADES };
    if !paused && performance::should_pause(stats, minimum_actual, PERFORMANCE_PAUSE_PROFIT_FACTOR) {
        paused = true;
        paused_at_ms = Some(now_ms);
        reason = format!(
            "Deterioration: {} closed trades, net {:.2}, PF {:.2}, recent-half {:.2}",
            stats.samples, stats.net, stats.profit_factor, stats.recent_half_net,
        );
        db.execute(
            "INSERT INTO rust_performance_guards(scope,paused,paused_at_ms,reason,updated_at_ms,resume_count)
             VALUES(?1,1,?2,?3,?4,0)
             ON CONFLICT(scope) DO UPDATE SET paused=1,paused_at_ms=excluded.paused_at_ms,reason=excluded.reason,updated_at_ms=excluded.updated_at_ms",
            params![scope, now_ms, reason, now_ms],
        )?;
        db.execute("INSERT INTO rust_events(ts,level,message) VALUES(datetime('now'),'PERFORMANCE_GUARD_PAUSE',?1)",
            params![format!("{scope}: new entries paused; {reason}")])?;
    }

    let mut shadow = PerformanceStats::default();
    if paused {
        let since = paused_at_ms.unwrap_or(now_ms);
        let minimum_shadow = if portfolio_scope { PERFORMANCE_PORTFOLIO_RECOVERY_TRADES } else { PERFORMANCE_PAIR_RECOVERY_TRADES };
        let values = shadow_outcomes(db, scope, since, minimum_shadow as i64)?;
        shadow = PerformanceStats::from_chronological(&values);
        if performance::shadow_recovery_sufficient(&shadow, minimum_shadow, PERFORMANCE_RECOVERY_PROFIT_FACTOR, portfolio_scope) {
            let baseline_outcome_rowid: i64 = if portfolio_scope {
                db.query_row("SELECT COALESCE(MAX(o.rowid),0) FROM rust_trade_outcomes o INNER JOIN rust_trade_entries e ON e.trade_id=o.trade_id WHERE e.entry_p_t>0", [], |r| r.get(0))?
            } else {
                db.query_row("SELECT COALESCE(MAX(o.rowid),0) FROM rust_trade_outcomes o INNER JOIN rust_trade_entries e ON e.trade_id=o.trade_id WHERE e.entry_p_t>0 AND o.pair=?1", params![scope], |r| r.get(0))?
            };
            paused = false;
            paused_at_ms = None;
            reason = format!("RECOVERED: {} fresh shadow outcomes, net {:.2} bps, PF {:.2}; collecting new broker closes", shadow.samples, shadow.net, shadow.profit_factor);
            db.execute(
                "UPDATE rust_performance_guards SET paused=0,paused_at_ms=NULL,reason=?2,updated_at_ms=?3,resume_count=resume_count+1,baseline_outcome_rowid=?4 WHERE scope=?1",
                params![scope, reason, now_ms, baseline_outcome_rowid],
            )?;
            db.execute("INSERT INTO rust_events(ts,level,message) VALUES(datetime('now'),'PERFORMANCE_GUARD_RESUME',?1)",
                params![format!("{scope}: new entries re-enabled after shadow validation; {reason}")])?;
        } else {
            reason = format!("PAUSED: {}; shadow recovery {}/{}", reason, shadow.samples, minimum_shadow);
        }
    } else if reason.is_empty() {
        reason = if stats.samples < minimum_actual {
            format!("COLLECTING: {}/{} closed outcomes", stats.samples, minimum_actual)
        } else {
            "MONITORING: rolling performance has not breached the guard".to_string()
        };
    }

    Ok(GuardState { paused, paused_at_ms, reason, shadow })
}

fn import_existing_rust_ticks(db: &mut Connection) -> Result<()> {
    // Upgrade 0.3.8 databases in place: their historical rust_ticks become
    // the quote tape used to mature already-persisted residual observations.
    let migration = "rust_market_quote_tape_from_ticks_v1";
    if migration_done(db, migration)? { return Ok(()); }
    let rows = {
        let mut stmt = db.prepare("SELECT ts,pair,bid,ask FROM rust_ticks")?;
        let mapped = stmt.query_map([], |r| Ok((
            r.get::<_,String>(0)?, r.get::<_,String>(1)?,
            r.get::<_,f64>(2)?, r.get::<_,f64>(3)?,
        )))?;
        let mut values = Vec::new();
        for row in mapped { values.push(row?); }
        values
    };
    let tx = db.transaction()?;
    for (timestamp,pair,bid,ask) in rows {
        if let Ok(parsed) = chrono::DateTime::parse_from_rfc3339(&timestamp) {
            let ms = parsed.timestamp_millis();
            if bid.is_finite() && ask.is_finite() && bid > 0.0 && ask >= bid {
                tx.execute(
                    "INSERT OR IGNORE INTO rust_market_quotes(observed_at_ms,pair,bid,ask) VALUES(?1,?2,?3,?4)",
                    params![ms,pair,bid,ask],
                )?;
            }
        }
    }
    tx.execute("INSERT INTO rust_migrations(name,applied_at) VALUES(?1,datetime('now'))", params![migration])?;
    tx.commit()?;
    Ok(())
}

fn import_legacy_market_quotes(db: &mut Connection) -> Result<()> {
    let migration = "legacy_market_quotes_from_ticks_v1";
    if migration_done(db, migration)? { return Ok(()); }
    let columns = table_columns(db, "ticks")?;
    if !["ts", "pair", "bid", "ask"].iter().all(|c| columns.contains(*c)) { return Ok(()); }
    let rows = {
        let mut stmt = db.prepare("SELECT ts,pair,bid,ask FROM ticks")?;
        let mapped = stmt.query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,f64>(2)?,r.get::<_,f64>(3)?)))?;
        let mut values=Vec::new(); for row in mapped { values.push(row?); } values
    };
    let tx = db.transaction()?;
    for (timestamp,pair,bid,ask) in rows {
        if let Ok(parsed) = chrono::DateTime::parse_from_rfc3339(&timestamp) {
            if bid.is_finite() && ask.is_finite() && bid > 0.0 && ask >= bid {
                tx.execute("INSERT OR IGNORE INTO rust_market_quotes(observed_at_ms,pair,bid,ask) VALUES(?1,?2,?3,?4)",
                    params![parsed.timestamp_millis(),pair,bid,ask])?;
            }
        }
    }
    tx.execute("INSERT INTO rust_migrations(name,applied_at) VALUES(?1,datetime('now'))",params![migration])?;
    tx.commit()?;
    Ok(())
}

fn import_external_market_quotes(source: &Connection, target: &mut Connection) -> Result<()> {
    let migration = "legacy_external_market_quotes_v1";
    if migration_done(target, migration)? { return Ok(()); }
    let columns = table_columns(source, "ticks")?;
    if !["ts", "pair", "bid", "ask"].iter().all(|c| columns.contains(*c)) { return Ok(()); }
    let rows = {
        let mut stmt = source.prepare("SELECT ts,pair,bid,ask FROM ticks")?;
        let mapped = stmt.query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,f64>(2)?,r.get::<_,f64>(3)?)))?;
        let mut values=Vec::new(); for row in mapped { values.push(row?); } values
    };
    let tx = target.transaction()?;
    for (timestamp,pair,bid,ask) in rows {
        if let Ok(parsed) = chrono::DateTime::parse_from_rfc3339(&timestamp) {
            if bid.is_finite() && ask.is_finite() && bid > 0.0 && ask >= bid {
                tx.execute("INSERT OR IGNORE INTO rust_market_quotes(observed_at_ms,pair,bid,ask) VALUES(?1,?2,?3,?4)",
                    params![parsed.timestamp_millis(),pair,bid,ask])?;
            }
        }
    }
    tx.execute("INSERT INTO rust_migrations(name,applied_at) VALUES(?1,datetime('now'))",params![migration])?;
    tx.commit()?;
    Ok(())
}

fn table_columns(db: &Connection, table: &str) -> Result<std::collections::HashSet<String>> {
    let mut stmt = db.prepare(&format!("PRAGMA table_info({table})"))?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(1))?;
    let mut columns = std::collections::HashSet::new();
    for row in rows { columns.insert(row?); }
    Ok(columns)
}

fn migration_done(db: &Connection, name: &str) -> Result<bool> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM rust_migrations WHERE name=?1)", params![name], |r| r.get::<_, i64>(0))? != 0)
}

/// Import compatible 0.2.x native tables once. Existing Python audit tables
/// have different schemas and are left untouched; all new runtime tables are
/// namespaced `rust_*` so both histories can safely coexist in one SQLite file.
fn import_legacy_rust_tables(db: &mut Connection) -> Result<()> {
    let specs: [(&str,&str,&str,&[&str]);5] = [
        ("ticks","rust_ticks","ts,pair,bid,ask", &["ts","pair","bid","ask"]),
        ("triangle_checks","rust_triangle_checks","ts,name,deviation,consistent", &["ts","name","deviation","consistent"]),
        ("signals","rust_signals","ts,pair,side,p_t,delta,converged,eligible", &["ts","pair","side","p_t","delta","converged","eligible"]),
        ("events","rust_events","ts,level,message", &["ts","level","message"]),
        ("executions","rust_executions","ts,pair,kind,units,reference_price,fill_price,slippage_pips,latency_ms,details", &["ts","pair","kind","units","reference_price","fill_price","slippage_pips","latency_ms","details"]),
    ];
    for (source,target,columns,required) in specs {
        let migration = format!("legacy_native_{source}_v1");
        if migration_done(db,&migration)? { continue; }
        let available = table_columns(db,source)?;
        if !required.iter().all(|c|available.contains(*c)) { continue; }
        let tx = db.transaction()?;
        tx.execute_batch(&format!("INSERT INTO {target}({columns}) SELECT {columns} FROM {source}"))?;
        tx.execute("INSERT INTO rust_migrations(name,applied_at) VALUES(?1,datetime('now'))",params![migration])?;
        tx.commit()?;
    }
    Ok(())
}

/// Bring forward the 0.3.7 Python observer's residual history without changing
/// its tables. The original residual, signal and 33-layer records are joined
/// into the native 42-feature schema, so the Rust learner can continue from
/// previously collected observations rather than starting with an empty model.
fn import_legacy_residuals(db: &mut Connection) -> Result<()> {
    let migration = "legacy_python_residuals_v1";
    if migration_done(db,migration)? { return Ok(()); }
    let residual_cols = table_columns(db,"residual_observations")?;
    let signal_cols = table_columns(db,"signal_observations")?;
    let layer_cols = table_columns(db,"layer_contributions")?;
    let residual_required = ["cycle_id","observed_at","instrument","live_price","residual_z","velocity","acceleration","stddev"];
    let signal_required = ["cycle_id","instrument","volatility","p_t","spread_pips","delta","correlation_impact"];
    let layer_required = ["cycle_id","instrument","layer","contribution"];
    if !residual_required.iter().all(|c|residual_cols.contains(*c))
        || !signal_required.iter().all(|c|signal_cols.contains(*c))
        || !layer_required.iter().all(|c|layer_cols.contains(*c)) { return Ok(()); }

    let tx = db.transaction()?;
    let base_rows = {
        let mut stmt = tx.prepare(r#"SELECT r.cycle_id,r.observed_at,r.instrument,r.live_price,r.residual_z,r.velocity,r.acceleration,r.stddev,
            s.volatility,s.p_t,s.spread_pips,s.delta,s.correlation_impact
            FROM residual_observations r INNER JOIN signal_observations s
              ON s.cycle_id=r.cycle_id AND s.instrument=r.instrument
            ORDER BY r.observed_at"#)?;
        let rows = stmt.query_map([], |r| Ok((
            r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,
            r.get::<_,Option<f64>>(3)?,r.get::<_,Option<f64>>(4)?,r.get::<_,Option<f64>>(5)?,
            r.get::<_,Option<f64>>(6)?,r.get::<_,Option<f64>>(7)?,r.get::<_,Option<f64>>(8)?,
            r.get::<_,Option<f64>>(9)?,r.get::<_,Option<f64>>(10)?,r.get::<_,Option<f64>>(11)?,r.get::<_,Option<f64>>(12)?,
        )))?;
        let mut values=Vec::new(); for row in rows { values.push(row?); } values
    };
    let mut imported = 0usize;
    for (cycle_id,observed_at,pair,mid,residual_z,velocity,acceleration,stddev,volatility,p_t,spread,delta,correlation) in base_rows {
        let (Some(mid),Some(residual_z),Some(velocity),Some(acceleration),Some(stddev),Some(volatility),Some(p_t),Some(spread),Some(delta),Some(correlation)) =
            (mid,residual_z,velocity,acceleration,stddev,volatility,p_t,spread,delta,correlation) else {continue;};
        let required=[mid,residual_z,velocity,acceleration,stddev,volatility,p_t,spread,delta,correlation];
        if required.iter().any(|v|!v.is_finite()) || mid<=0.0 || stddev<0.0 || spread<0.0 {continue;}
        let Ok(parsed)=chrono::DateTime::parse_from_rfc3339(&observed_at) else {continue;};
        let side_sign = if ["AUD_USD","AUD_SGD","EUR_USD","EUR_CHF","GBP_USD","GBP_JPY"].contains(&pair.as_str()) {1.0}
            else if ["USD_CHF","USD_JPY","USD_SGD"].contains(&pair.as_str()) {-1.0}
            else {continue;};
        let mut features=vec![residual_z,velocity,acceleration,volatility,stddev,p_t,spread,delta,correlation];
        let layer_values = {
            let mut layer_stmt=tx.prepare("SELECT layer,contribution FROM layer_contributions WHERE cycle_id=?1 AND instrument=?2")?;
            let layer_rows=layer_stmt.query_map(params![cycle_id,pair],|r|Ok((r.get::<_,usize>(0)?,r.get::<_,f64>(1)?)))?;
            let mut values=vec![0.0f64;33];
            let mut seen=[false;33];
            for layer in layer_rows { let (index,value)=layer?; if (1..=33).contains(&index) && value.is_finite() {values[index-1]=value;seen[index-1]=true;} }
            if seen.iter().any(|present| !present) {continue;}
            values
        };
        features.extend(layer_values);
        tx.execute("INSERT INTO rust_residual_observations(observed_at_ms,pair,mid,side_sign,spread_pips,features_json,feature_schema) VALUES(?1,?2,?3,?4,?5,?6,'ctt_corr_v2')",
            params![parsed.with_timezone(&chrono::Utc).timestamp_millis(),pair,mid,side_sign,spread,serde_json::to_string(&features)?])?;
        imported+=1;
    }
    tx.execute("INSERT INTO rust_migrations(name,applied_at) VALUES(?1,datetime('now'))",params![migration])?;
    tx.commit()?;
    if imported>0 { tracing::info!("Imported {imported} legacy Python residual observations into native Rust learner tables"); }
    Ok(())
}

/// Import broker-confirmed legacy fills and closures from the 0.3.7 audit DB.
/// `realizedPL` came from OANDA trade details/fill responses; basis-point
/// conversion is deferred until live account-currency quotes are available.
fn import_legacy_trades(db: &mut Connection) -> Result<()> {
    let migration="legacy_python_trade_outcomes_v1";
    if migration_done(db,migration)? {return Ok(());}
    let order_cols=table_columns(db,"orders")?;
    let closure_cols=table_columns(db,"closures")?;
    let order_required=["trade_id","instrument","action","units","fill_price","requested_price","observed_at","status","is_decoy"];
    let closure_required=["trade_id","instrument","action","units","entry_price","exit_price","realized_pl","close_reason","observed_at"];
    let has_orders=order_required.iter().all(|c|order_cols.contains(*c));
    let has_closures=closure_required.iter().all(|c|closure_cols.contains(*c));
    if !has_orders && !has_closures {return Ok(());}
    let tx=db.transaction()?;
    if has_orders {
        let order_rows = {
            let mut stmt=tx.prepare("SELECT trade_id,instrument,action,units,COALESCE(fill_price,requested_price),observed_at FROM orders WHERE trade_id IS NOT NULL AND trade_id<>'' AND status LIKE 'FILLED%' AND is_decoy=0 AND COALESCE(fill_price,requested_price) IS NOT NULL")?;
            let rows=stmt.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,f64>(3)?,r.get::<_,f64>(4)?,r.get::<_,String>(5)?)))?;
            let mut values=Vec::new();for row in rows{values.push(row?);}values
        };
        for (trade_id,pair,action,units,price,opened_at) in order_rows {
            let side=if action.to_ascii_lowercase().contains("buy"){"Buy"}else{"Sell"};
            tx.execute("INSERT OR IGNORE INTO rust_trade_entries(trade_id,pair,side,units,entry_price,entry_p_t,opened_at) VALUES(?1,?2,?3,?4,?5,0,?6)",params![trade_id,pair,side,units.abs(),price,opened_at])?;
        }
    }
    if has_closures {
        let closure_rows = {
            let mut stmt=tx.prepare("SELECT trade_id,instrument,action,units,entry_price,exit_price,realized_pl,close_reason,observed_at FROM closures WHERE trade_id IS NOT NULL AND trade_id<>'' AND realized_pl IS NOT NULL AND entry_price IS NOT NULL")?;
            let rows=stmt.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,Option<f64>>(3)?,r.get::<_,f64>(4)?,r.get::<_,Option<f64>>(5)?,r.get::<_,f64>(6)?,r.get::<_,Option<String>>(7)?,r.get::<_,String>(8)?)))?;
            let mut values=Vec::new();for row in rows{values.push(row?);}values
        };
        for (trade_id,pair,action,units,entry_price,exit_price,realized_pl,reason,closed_at) in closure_rows {
            let side=if action.as_deref().unwrap_or("buy").to_ascii_lowercase().contains("buy"){"Buy"}else{"Sell"};
            let opened_at=tx.query_row("SELECT opened_at FROM rust_trade_entries WHERE trade_id=?1",params![trade_id],|r|r.get::<_,String>(0)).unwrap_or_else(|_|closed_at.clone());
            tx.execute("INSERT OR IGNORE INTO rust_trade_outcomes(trade_id,pair,side,units,entry_price,exit_price,realized_pl,realized_bps,reason,opened_at,closed_at) VALUES(?1,?2,?3,?4,?5,?6,?7,NULL,?8,?9,?10)",
                params![trade_id,pair,side,units.unwrap_or(0.0).abs(),entry_price,exit_price,realized_pl,reason.unwrap_or_else(||"LEGACY_OANDA_CLOSURE".into()),opened_at,closed_at])?;
        }
    }
    tx.execute("INSERT INTO rust_migrations(name,applied_at) VALUES(?1,datetime('now'))",params![migration])?;
    tx.commit()?;
    Ok(())
}

/// Import the default 0.3.7 `data/ctt-research.sqlite` when it is separate from
/// the execution database. The source connection is read-only by convention;
/// all imported rows are committed only to the native Rust database.
fn import_external_legacy_residuals(source:&Connection,target:&mut Connection)->Result<()> {
    let migration="legacy_external_python_residuals_v1";
    if migration_done(target,migration)? {return Ok(());}
    let residual_cols=table_columns(source,"residual_observations")?;
    let signal_cols=table_columns(source,"signal_observations")?;
    let layer_cols=table_columns(source,"layer_contributions")?;
    let residual_required=["cycle_id","observed_at","instrument","live_price","residual_z","velocity","acceleration","stddev"];
    let signal_required=["cycle_id","instrument","volatility","p_t","spread_pips","delta","correlation_impact"];
    let layer_required=["cycle_id","instrument","layer","contribution"];
    if !residual_required.iter().all(|c|residual_cols.contains(*c)) || !signal_required.iter().all(|c|signal_cols.contains(*c)) || !layer_required.iter().all(|c|layer_cols.contains(*c)) {return Ok(());}
    let base_rows={
        let mut stmt=source.prepare(r#"SELECT r.cycle_id,r.observed_at,r.instrument,r.live_price,r.residual_z,r.velocity,r.acceleration,r.stddev,
            s.volatility,s.p_t,s.spread_pips,s.delta,s.correlation_impact
            FROM residual_observations r INNER JOIN signal_observations s ON s.cycle_id=r.cycle_id AND s.instrument=r.instrument ORDER BY r.observed_at"#)?;
        let rows=stmt.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,Option<f64>>(3)?,r.get::<_,Option<f64>>(4)?,r.get::<_,Option<f64>>(5)?,r.get::<_,Option<f64>>(6)?,r.get::<_,Option<f64>>(7)?,r.get::<_,Option<f64>>(8)?,r.get::<_,Option<f64>>(9)?,r.get::<_,Option<f64>>(10)?,r.get::<_,Option<f64>>(11)?,r.get::<_,Option<f64>>(12)?)))?;
        let mut out=Vec::new();for row in rows{out.push(row?);}out
    };
    let tx=target.transaction()?;
    for (cycle_id,observed_at,pair,mid,residual_z,velocity,acceleration,stddev,volatility,p_t,spread,delta,correlation) in base_rows {
        let (Some(mid),Some(residual_z),Some(velocity),Some(acceleration),Some(stddev),Some(volatility),Some(p_t),Some(spread),Some(delta),Some(correlation)) =
            (mid,residual_z,velocity,acceleration,stddev,volatility,p_t,spread,delta,correlation) else {continue;};
        let required=[mid,residual_z,velocity,acceleration,stddev,volatility,p_t,spread,delta,correlation];
        if required.iter().any(|v|!v.is_finite()) || mid<=0.0 || stddev<0.0 || spread<0.0 {continue;}
        let Ok(parsed)=chrono::DateTime::parse_from_rfc3339(&observed_at) else {continue;};
        let side_sign=if ["AUD_USD","AUD_SGD","EUR_USD","EUR_CHF","GBP_USD","GBP_JPY"].contains(&pair.as_str()){1.0}else if ["USD_CHF","USD_JPY","USD_SGD"].contains(&pair.as_str()){-1.0}else{continue;};
        let mut features=vec![residual_z,velocity,acceleration,volatility,stddev,p_t,spread,delta,correlation];
        let layers={
            let mut stmt=source.prepare("SELECT layer,contribution FROM layer_contributions WHERE cycle_id=?1 AND instrument=?2")?;
            let rows=stmt.query_map(params![cycle_id,pair],|r|Ok((r.get::<_,usize>(0)?,r.get::<_,f64>(1)?)))?;
            let mut values=vec![0.0f64;33];let mut seen=[false;33];
            for row in rows{let (i,v)=row?;if (1..=33).contains(&i) && v.is_finite(){values[i-1]=v;seen[i-1]=true;}}
            if seen.iter().any(|present| !present){continue;} values
        };
        features.extend(layers);
        tx.execute("INSERT INTO rust_residual_observations(observed_at_ms,pair,mid,side_sign,spread_pips,features_json,feature_schema) VALUES(?1,?2,?3,?4,?5,?6,'ctt_corr_v2')",params![parsed.with_timezone(&chrono::Utc).timestamp_millis(),pair,mid,side_sign,spread,serde_json::to_string(&features)?])?;
    }
    tx.execute("INSERT INTO rust_migrations(name,applied_at) VALUES(?1,datetime('now'))",params![migration])?;
    tx.commit()?;
    Ok(())
}

fn import_external_legacy_trades(source:&Connection,target:&mut Connection)->Result<()> {
    let migration="legacy_external_python_trades_v1";
    if migration_done(target,migration)? {return Ok(());}
    let order_cols=table_columns(source,"orders")?;
    let closure_cols=table_columns(source,"closures")?;
    let order_required=["trade_id","instrument","action","units","fill_price","requested_price","observed_at","status","is_decoy"];
    let closure_required=["trade_id","instrument","action","units","entry_price","exit_price","realized_pl","close_reason","observed_at"];
    let has_orders=order_required.iter().all(|c|order_cols.contains(*c));
    let has_closures=closure_required.iter().all(|c|closure_cols.contains(*c));
    if !has_orders&&!has_closures{return Ok(());}
    let order_rows=if has_orders {
        let mut stmt=source.prepare("SELECT trade_id,instrument,action,units,COALESCE(fill_price,requested_price),observed_at FROM orders WHERE trade_id IS NOT NULL AND trade_id<>'' AND status LIKE 'FILLED%' AND is_decoy=0 AND COALESCE(fill_price,requested_price) IS NOT NULL")?;
        let rows=stmt.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,f64>(3)?,r.get::<_,f64>(4)?,r.get::<_,String>(5)?)))?;
        let mut out=Vec::new();for row in rows{out.push(row?);}out
    }else{Vec::new()};
    let closure_rows=if has_closures {
        let mut stmt=source.prepare("SELECT trade_id,instrument,action,units,entry_price,exit_price,realized_pl,close_reason,observed_at FROM closures WHERE trade_id IS NOT NULL AND trade_id<>'' AND realized_pl IS NOT NULL AND entry_price IS NOT NULL")?;
        let rows=stmt.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,Option<f64>>(3)?,r.get::<_,f64>(4)?,r.get::<_,Option<f64>>(5)?,r.get::<_,f64>(6)?,r.get::<_,Option<String>>(7)?,r.get::<_,String>(8)?)))?;
        let mut out=Vec::new();for row in rows{out.push(row?);}out
    }else{Vec::new()};
    let tx=target.transaction()?;
    for (trade_id,pair,action,units,price,opened_at) in order_rows {
        let side=if action.to_ascii_lowercase().contains("buy"){"Buy"}else{"Sell"};
        tx.execute("INSERT OR IGNORE INTO rust_trade_entries(trade_id,pair,side,units,entry_price,entry_p_t,opened_at) VALUES(?1,?2,?3,?4,?5,0,?6)",params![trade_id,pair,side,units.abs(),price,opened_at])?;
    }
    for (trade_id,pair,action,units,entry_price,exit_price,pl,reason,closed_at) in closure_rows {
        let side=if action.as_deref().unwrap_or("buy").to_ascii_lowercase().contains("buy"){"Buy"}else{"Sell"};
        let opened_at=tx.query_row("SELECT opened_at FROM rust_trade_entries WHERE trade_id=?1",params![trade_id],|r|r.get::<_,String>(0)).unwrap_or_else(|_|closed_at.clone());
        tx.execute("INSERT OR IGNORE INTO rust_trade_outcomes(trade_id,pair,side,units,entry_price,exit_price,realized_pl,realized_bps,reason,opened_at,closed_at) VALUES(?1,?2,?3,?4,?5,?6,?7,NULL,?8,?9,?10)",params![trade_id,pair,side,units.unwrap_or(0.0).abs(),entry_price,exit_price,pl,reason.unwrap_or_else(||"LEGACY_OANDA_CLOSURE".into()),opened_at,closed_at])?;
    }
    tx.execute("INSERT INTO rust_migrations(name,applied_at) VALUES(?1,datetime('now'))",params![migration])?;
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::Store;

    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn store_is_send_and_sync_for_tokio_service() {
        assert_send_sync::<Store>();
    }

    #[test]
    fn store_creates_and_queries_empty_database() {
        let path = std::env::temp_dir().join(format!("ctt-store-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        let store = Store::open(&path_string).expect("open store");
        assert_eq!(store.counts().expect("counts"), (0, 0, 0));
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }
    #[test]
    fn upgrade_backfills_existing_rust_ticks_once() {
        use rusqlite::Connection;
        let path = std::env::temp_dir().join(format!("ctt-tick-upgrade-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        {
            let legacy = Connection::open(&path).unwrap();
            legacy.execute_batch("CREATE TABLE rust_ticks(ts TEXT,pair TEXT,bid REAL,ask REAL);").unwrap();
            legacy.execute("INSERT INTO rust_ticks VALUES(?1,'EUR_USD',1.1000,1.1002)",
                ["2026-12-02T12:00:00.000+00:00"]).unwrap();
        }
        let store = Store::open(&path_string).unwrap();
        let count: i64 = store.conn().unwrap().query_row("SELECT COUNT(*) FROM rust_market_quotes", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 1);
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }

    #[test]
    fn legacy_constant_correlation_rows_are_preserved_but_not_trained() {
        use rusqlite::Connection;
        let path = std::env::temp_dir().join(format!("ctt-feature-schema-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        {
            let legacy = Connection::open(&path).unwrap();
            legacy.execute_batch(
                "CREATE TABLE rust_residual_observations(                   id INTEGER PRIMARY KEY, observed_at_ms INTEGER NOT NULL, pair TEXT NOT NULL,                   mid REAL NOT NULL, side_sign REAL NOT NULL, spread_pips REAL NOT NULL,                   features_json TEXT NOT NULL, target_300_bps REAL                 );"
            ).unwrap();
            legacy.execute(
                "INSERT INTO rust_residual_observations(observed_at_ms,pair,mid,side_sign,spread_pips,features_json,target_300_bps) VALUES(1,'EUR_USD',1.1,1.0,0.8,?1,1.5)",
                [serde_json::to_string(&vec![1.0; 42]).unwrap()],
            ).unwrap();
        }
        let store = Store::open(&path_string).unwrap();
        let legacy_count: i64 = store.conn().unwrap().query_row(
            "SELECT COUNT(*) FROM rust_residual_observations WHERE feature_schema='legacy_constant_corr_v1'", [], |r| r.get(0)
        ).unwrap();
        assert_eq!(legacy_count, 1);
        store.record_residual("EUR_USD", 2, 1.1001, 1.0, 0.8, &[0.0; 42]).unwrap();
        let current_count: i64 = store.conn().unwrap().query_row(
            "SELECT COUNT(*) FROM rust_residual_observations WHERE feature_schema='ctt_corr_v2'", [], |r| r.get(0)
        ).unwrap();
        assert_eq!(current_count, 1);
        assert_eq!(store.residual_counts("EUR_USD").unwrap(), (2, 0, 1));
        assert!(store.residual_training_rows("EUR_USD").unwrap().is_empty());
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }

    #[test]
    fn legacy_python_rows_require_measured_signal_and_all_33_layers() {
        use rusqlite::{params, Connection};
        let path = std::env::temp_dir().join(format!("ctt-legacy-import-quality-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        {
            let legacy = Connection::open(&path).unwrap();
            legacy.execute_batch(
                "CREATE TABLE residual_observations(cycle_id TEXT,observed_at TEXT,instrument TEXT,live_price REAL,residual_z REAL,velocity REAL,acceleration REAL,stddev REAL);
                 CREATE TABLE signal_observations(cycle_id TEXT,instrument TEXT,volatility REAL,p_t REAL,spread_pips REAL,delta REAL,correlation_impact REAL);
                 CREATE TABLE layer_contributions(cycle_id TEXT,instrument TEXT,layer INTEGER,contribution REAL);"
            ).unwrap();
            legacy.execute(
                "INSERT INTO residual_observations VALUES('good','2026-12-03T00:00:00Z','EUR_USD',1.1,0.2,0.01,0.001,0.0003)", []
            ).unwrap();
            legacy.execute(
                "INSERT INTO signal_observations VALUES('good','EUR_USD',0.0003,0.12,0.8,0.4,0.63)", []
            ).unwrap();
            legacy.execute(
                "INSERT INTO residual_observations VALUES('no-signal','2026-12-03T00:01:00Z','EUR_USD',1.1001,0.3,0.01,0.001,0.0003)", []
            ).unwrap();
            for layer in 1..=33 {
                legacy.execute(
                    "INSERT INTO layer_contributions VALUES('good','EUR_USD',?1,?2)",
                    params![layer, layer as f64 * 0.01],
                ).unwrap();
            }
        }
        let store = Store::open(&path_string).unwrap();
        let rows = store.residual_training_rows("EUR_USD").unwrap();
        let imported: i64 = store.conn().unwrap().query_row(
            "SELECT COUNT(*) FROM rust_residual_observations WHERE feature_schema='ctt_corr_v2'", [], |r| r.get(0)
        ).unwrap();
        assert_eq!(imported, 1);
        let features_json: String = store.conn().unwrap().query_row(
            "SELECT features_json FROM rust_residual_observations WHERE feature_schema='ctt_corr_v2'", [], |r| r.get(0)
        ).unwrap();
        let features: Vec<f64> = serde_json::from_str(&features_json).unwrap();
        assert_eq!(features.len(), 42);
        assert!((features[8] - 0.63).abs() < 1e-12);
        assert_eq!(rows.len(), 0); // the valid row is not yet five-minute labelled
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }

    #[test]
    fn manual_broker_trades_are_not_used_as_ctt_outcome_feedback() {
        let path = std::env::temp_dir().join(format!("ctt-outcome-origin-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        let store = Store::open(&path_string).unwrap();
        store.record_trade_entry("ctt-1", "EUR_USD", "Buy", 1000.0, 1.1, 0.72, "2026-12-03T00:00:00Z").unwrap();
        store.record_trade_entry("manual-1", "EUR_USD", "Buy", 1000.0, 1.1, -1.0, "2026-12-03T00:01:00Z").unwrap();
        store.record_trade_outcome("ctt-1", "EUR_USD", "Buy", 1000.0, 1.1, Some(1.101), 10.0, Some(9.0), "TAKE_PROFIT", "2026-12-03T00:00:00Z").unwrap();
        store.record_trade_outcome("manual-1", "EUR_USD", "Buy", 1000.0, 1.1, Some(1.099), -10.0, Some(-9.0), "STOP_LOSS", "2026-12-03T00:01:00Z").unwrap();
        assert_eq!(store.trade_outcome_stats("EUR_USD").unwrap(), (1, 9.0, 1.0));
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }

    #[test]
    fn residual_labels_mature_from_independent_market_quotes() {
        use crate::ctt::Quote;
        use chrono::{TimeZone, Utc};
        let path = std::env::temp_dir().join(format!("ctt-maturity-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        let store = Store::open(&path_string).unwrap();
        let start = Utc.timestamp_millis_opt(1_800_000_000_000).unwrap();
        store.record_residual("EUR_USD", start.timestamp_millis(), 1.1000, 1.0, 0.8, &[0.0; 42]).unwrap();
        // This quote is deliberately not accompanied by another residual row.
        let future = start + chrono::Duration::seconds(300);
        store.tick(&Quote { instrument: "EUR_USD".into(), bid: 1.1010, ask: 1.1012, time: future }).unwrap();
        store.mature_residuals((future + chrono::Duration::seconds(60)).timestamp_millis(), 300).unwrap();
        let rows = store.residual_training_rows("EUR_USD").unwrap();
        assert_eq!(rows.len(), 1);
        assert!((rows[0].target_bps - ((1.1011 / 1.1000 - 1.0) * 10_000.0)).abs() < 1e-6);
        assert_eq!(store.residual_counts("EUR_USD").unwrap(), (1, 1, 0));
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }

    #[test]
    fn broker_transactions_remain_pending_until_explicitly_processed() {
        let path = std::env::temp_dir().join(format!("ctt-pending-tx-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        let store = Store::open(&path_string).unwrap();
        let raw = r#"{"id":"30001","type":"ORDER_FILL","instrument":"EUR_USD"}"#;
        assert!(store.record_broker_transaction("30001", "ORDER_FILL", Some("EUR_USD"), None, None, raw).unwrap());
        assert_eq!(store.pending_broker_transactions().unwrap().len(), 1);
        // Re-inserting the same unprocessed ID must keep it eligible for retry.
        assert!(store.record_broker_transaction("30001", "ORDER_FILL", Some("EUR_USD"), None, None, raw).unwrap());
        assert_eq!(store.pending_broker_transactions().unwrap().len(), 1);
        store.mark_broker_transaction_processed("30001").unwrap();
        assert!(!store.record_broker_transaction("30001", "ORDER_FILL", Some("EUR_USD"), None, None, raw).unwrap());
        assert!(store.pending_broker_transactions().unwrap().is_empty());
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }

    #[test]
    fn performance_guard_uses_ctt_outcomes_and_persists_pause() {
        let path = std::env::temp_dir().join(format!("ctt-performance-persist-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        {
            let store = Store::open(&path_string).unwrap();
            for i in 0..20 {
                let id = format!("ctt-perf-{i}");
                let pl = if i < 10 { 10.0 } else { -15.0 };
                store.record_trade_entry(&id, "EUR_USD", "Buy", 1000.0, 1.1, 0.5, "2026-12-03T00:00:00Z").unwrap();
                store.record_trade_outcome(&id, "EUR_USD", "Buy", 1000.0, 1.1, Some(1.1), pl, Some(pl), "TEST", "2026-12-03T00:00:00Z").unwrap();
            }
            let session_id = store.start_engine_session(1_800_000_000_000).unwrap();
            let report = store.evaluate_performance(&["EUR_USD"], 1_800_000_000_000, session_id).unwrap();
            assert_eq!(report.pairs["EUR_USD"].samples, 20);
            assert!(report.pair_guards["EUR_USD"].paused);
            assert!(!report.portfolio_guard.paused); // portfolio threshold is 30 outcomes
        }
        {
            let store = Store::open(&path_string).unwrap();
            let session_id = store.start_engine_session(1_800_000_030_000).unwrap();
            let report = store.evaluate_performance(&["EUR_USD"], 1_800_000_030_000, session_id).unwrap();
            assert!(report.pair_guards["EUR_USD"].paused);
        }
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }

    #[test]
    fn current_run_metrics_exclude_positions_opened_before_engine_start() {
        use chrono::{TimeZone, Utc};
        let path = std::env::temp_dir().join(format!("ctt-session-metrics-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        let store = Store::open(&path_string).unwrap();

        store.record_trade_entry("before-run", "EUR_USD", "Buy", 1000.0, 1.1, 0.5, "2026-12-01T00:00:00Z").unwrap();
        store.record_trade_outcome("before-run", "EUR_USD", "Buy", 1000.0, 1.1, Some(1.099), -10.0, Some(-9.0), "STOP_LOSS", "2026-12-01T00:00:00Z").unwrap();

        let started_at_ms = 1_800_000_000_000_i64;
        let session_id = store.start_engine_session(started_at_ms).unwrap();
        let opened_at = Utc.timestamp_millis_opt(started_at_ms + 60_000).unwrap().to_rfc3339();
        store.record_trade_entry("during-run", "EUR_USD", "Buy", 1000.0, 1.1, 0.5, &opened_at).unwrap();
        store.record_trade_outcome("during-run", "EUR_USD", "Buy", 1000.0, 1.1, Some(1.101), 5.0, Some(4.0), "TAKE_PROFIT", &opened_at).unwrap();

        let report = store.evaluate_performance(&["EUR_USD"], started_at_ms + 120_000, session_id).unwrap();
        assert_eq!(report.session.samples, 1);
        assert!((report.session.net - 5.0).abs() < 1e-9);
        assert_eq!(report.session_pairs["EUR_USD"].samples, 1);
        assert!((report.session_pairs["EUR_USD"].net - 5.0).abs() < 1e-9);

        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }

    #[test]
    fn portfolio_guard_pauses_all_pairs_only_after_thirty_outcomes() {
        let path = std::env::temp_dir().join(format!("ctt-portfolio-performance-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        let store = Store::open(&path_string).unwrap();
        let pairs = ["EUR_USD", "GBP_USD", "USD_CHF"];
        for i in 0..30 {
            let id = format!("portfolio-perf-{i}");
            let pair = pairs[i % pairs.len()];
            let pl = if i < 15 { 10.0 } else { -15.0 };
            store.record_trade_entry(&id, pair, "Buy", 1000.0, 1.1, 0.5, "2026-12-03T00:00:00Z").unwrap();
            store.record_trade_outcome(&id, pair, "Buy", 1000.0, 1.1, Some(1.1), pl, Some(pl), "TEST", "2026-12-03T00:00:00Z").unwrap();
        }
        let session_id = store.start_engine_session(1_800_000_000_000).unwrap();
        let report = store.evaluate_performance(&pairs, 1_800_000_000_000, session_id).unwrap();
        assert_eq!(report.portfolio.samples, 30);
        assert!(report.portfolio_guard.paused);
        for pair in pairs {
            assert_eq!(report.pairs[pair].samples, 10);
            assert!(!report.pair_guards[pair].paused);
        }
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }

    #[test]
    fn pair_guard_resumes_only_after_fresh_shadow_validation() {
        let path = std::env::temp_dir().join(format!("ctt-performance-recovery-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        let pause_time = 1_800_000_000_000_i64;
        {
            let store = Store::open(&path_string).unwrap();
            for i in 0..20 {
                let id = format!("recovery-perf-{i}");
                let pl = if i < 10 { 10.0 } else { -15.0 };
                store.record_trade_entry(&id, "EUR_USD", "Buy", 1000.0, 1.1, 0.5, "2026-12-03T00:00:00Z").unwrap();
                store.record_trade_outcome(&id, "EUR_USD", "Buy", 1000.0, 1.1, Some(1.1), pl, Some(pl), "TEST", "2026-12-03T00:00:00Z").unwrap();
            }
            let session_id = store.start_engine_session(pause_time).unwrap();
            let report = store.evaluate_performance(&["EUR_USD"], pause_time, session_id).unwrap();
            assert!(report.pair_guards["EUR_USD"].paused);
            // A pause cannot expire merely because time passes. It remains active
            // until the required fresh, matured shadow evidence exists.
            let still_paused = store.evaluate_performance(&["EUR_USD"], pause_time + 86_400_000, session_id).unwrap();
            assert!(still_paused.pair_guards["EUR_USD"].paused);
            {
                let db = store.conn().unwrap();
                for i in 0..15 {
                    db.execute(
                        "INSERT INTO rust_guard_shadow_trades(pair,side,observed_at_ms,last_checked_ms,entry_bid,entry_ask,stop_loss_price,take_profit_price,p_t,exit_at_ms,exit_bid,exit_ask,realized_bps,exit_reason,status) VALUES('EUR_USD','Buy',?1,?1,1.1,1.1002,1.09,1.12,0.5,?2,1.101,1.1012,2.0,'TAKE_PROFIT','MATURED')",
                        rusqlite::params![pause_time + 90_000_000 + i * 600_000, pause_time + 90_300_000 + i * 600_000],
                    ).unwrap();
                }
            }
            let recovered = store.evaluate_performance(&["EUR_USD"], pause_time + 100_000_000, session_id).unwrap();
            assert!(!recovered.pair_guards["EUR_USD"].paused);
            assert_eq!(recovered.pair_guards["EUR_USD"].shadow.samples, 15);
        }
        {
            let store = Store::open(&path_string).unwrap();
            let session_id = store.start_engine_session(pause_time + 100_030_000).unwrap();
            let report = store.evaluate_performance(&["EUR_USD"], pause_time + 100_030_000, session_id).unwrap();
            assert!(!report.pair_guards["EUR_USD"].paused);
            assert_eq!(report.pairs["EUR_USD"].samples, 0); // Old losing closes are behind the persisted resume baseline.
            assert_eq!(report.session.samples, 0); // The fresh process session has its own outcome baseline.
            for i in 0..20 {
                let id = format!("post-recovery-{i}");
                let pl = if i < 10 { 8.0 } else { -14.0 };
                store.record_trade_entry(&id, "EUR_USD", "Buy", 1000.0, 1.1, 0.5, "2026-12-04T00:00:00Z").unwrap();
                store.record_trade_outcome(&id, "EUR_USD", "Buy", 1000.0, 1.1, Some(1.1), pl, Some(pl), "TEST", "2026-12-04T00:00:00Z").unwrap();
            }
            let deteriorated_again = store.evaluate_performance(&["EUR_USD"], pause_time + 100_060_000, session_id).unwrap();
            assert_eq!(deteriorated_again.pairs["EUR_USD"].samples, 20);
            assert!(deteriorated_again.pair_guards["EUR_USD"].paused);
        }
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }

    #[test]
    fn paused_shadow_signal_matures_from_executable_quote_tape() {
        use rusqlite::params;
        let path = std::env::temp_dir().join(format!("ctt-shadow-maturity-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        let store = Store::open(&path_string).unwrap();
        let start_ms = 1_800_000_000_000_i64;
        assert!(store.record_guard_shadow_signal("EUR_USD", "Buy", start_ms, 1.1000, 1.1002, 1.0990, 1.1020, 0.1).unwrap());
        assert!(!store.record_guard_shadow_signal("EUR_USD", "Buy", start_ms + 30_000, 1.1000, 1.1002, 1.0990, 1.1020, 0.1).unwrap());
        {
            let db = store.conn().unwrap();
            db.execute(
                "INSERT INTO rust_market_quotes(observed_at_ms,pair,bid,ask) VALUES(?1,'EUR_USD',1.1010,1.1012)",
                params![start_ms + 300_000],
            ).unwrap();
        }
        // This later executable quote crosses the attached take-profit level.
        {
            let db = store.conn().unwrap();
            db.execute("INSERT INTO rust_market_quotes(observed_at_ms,pair,bid,ask) VALUES(?1,'EUR_USD',1.1021,1.1023)", params![start_ms + 600_000]).unwrap();
        }
        let session_id = store.start_engine_session(start_ms).unwrap();
        store.evaluate_performance(&["EUR_USD"], start_ms + 600_000, session_id).unwrap();
        let (status, result): (String, f64) = store.conn().unwrap().query_row(
            "SELECT status,realized_bps FROM rust_guard_shadow_trades WHERE pair='EUR_USD'",
            [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!(status, "MATURED");
        assert!(result > 0.0);
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }

    #[test]
    fn signal_episode_rearms_only_after_gate_turns_false() {
        let path = std::env::temp_dir().join(format!("ctt-episode-{}.sqlite", std::process::id()));
        let path_string = path.to_string_lossy().into_owned();
        let store = Store::open(&path_string).unwrap();
        assert!(store.signal_episode_available("EUR_USD", "Buy", true, 1).unwrap());
        store.mark_signal_episode_consumed("EUR_USD", "Buy", 2).unwrap();
        assert!(!store.signal_episode_available("EUR_USD", "Buy", true, 3).unwrap());
        assert!(!store.signal_episode_available("EUR_USD", "Buy", false, 4).unwrap());
        assert!(store.signal_episode_available("EUR_USD", "Buy", true, 5).unwrap());
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_string}-shm"));
        let _ = std::fs::remove_file(format!("{path_string}-wal"));
    }

}

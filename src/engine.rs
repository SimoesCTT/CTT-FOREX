use anyhow::Result; use chrono::Utc; use std::{collections::{HashMap,HashSet},sync::{Arc,Mutex,atomic::{AtomicBool,Ordering}},time::Duration}; use tokio::time::sleep; use tracing::{info,warn,error};
use crate::{broker::Oanda,credentials::OandaCredentials,ctt::{self,Quote,Signal,TriangleCheck,TRIANGLES,PAIRS,Side},residual_ai,store::Store};
#[derive(Clone,Default)] pub struct Snapshot{pub connected:bool,pub mode:String,pub balance:f64,pub currency:String,pub quotes:HashMap<String,Quote>,pub triangles:Vec<TriangleCheck>,pub signals:Vec<Signal>,pub status:String,pub last_cycle:String,pub trades_today:u32,pub ticks:u64,pub errors:u64,pub open_positions:u32,pub unrealized_pl:f64,pub portfolio_stop_risk:f64,pub portfolio_stop_risk_limit:f64,pub portfolio_risk_complete:bool,pub execution_samples:i64,pub buy_slippage:f64,pub sell_slippage:f64,pub buy_latency:f64,pub sell_latency:f64,pub execution_enabled:bool,pub last_order:String,pub ai_active_models:u32,pub residual_observations:u64,pub ai_pairs:HashMap<String,String>,pub performance_summary:String,pub performance_pairs:HashMap<String,String>,pub performance_paused:bool,pub session_summary:String}
pub type Shared=Arc<Mutex<Snapshot>>;
pub async fn run_service(stop:Arc<AtomicBool>)->Result<()> {
 let state=Arc::new(Mutex::new(Snapshot{mode:"SERVICE".into(),status:"Starting".into(),..Default::default()}));
 let broker=Oanda::from_env()?;
 let environment=std::env::var("OANDA_ENVIRONMENT").unwrap_or_else(|_|"practice".into());
 let requested=env_bool("CTT_ENABLE_TRADING",false);
 let enabled=execution_allowed(&environment,requested);
 if requested && environment=="live" { warn!("Live execution is hard-blocked in this build; use an OANDA Practice account for execution tests"); }
 run_loop(state,stop,broker,environment,Arc::new(AtomicBool::new(enabled))).await
}
pub async fn run_gui_worker(state:Shared,stop:Arc<AtomicBool>,credentials:OandaCredentials,execution_enabled:Arc<AtomicBool>){
 let result=match Oanda::from_credentials(&credentials){
  Ok(broker)=>{
   if credentials.environment!="practice" { execution_enabled.store(false,Ordering::Release); }
   run_loop(state.clone(),stop,broker,credentials.environment.clone(),execution_enabled.clone()).await
  },
  Err(error)=>Err(error),
 };
 if let Err(e)=result{execution_enabled.store(false,Ordering::Release);error!("engine stopped: {e:#}");if let Ok(mut s)=state.lock(){s.status=format!("Stopped: {e}");}}
}
async fn run_loop(state:Shared,stop:Arc<AtomicBool>,broker:Oanda,environment:String,execution_enabled:Arc<AtomicBool>)->Result<()> {
 let store=Store::open("data/ctt-forex.sqlite")?;
 {let mut s=state.lock().unwrap();s.mode=format!("{} · SIGNAL ONLY",environment.to_uppercase());s.execution_enabled=false;s.status="Connecting to OANDA".into();}
 info!("CTT native Rust engine starting: environment={environment}, execution_enabled={}",execution_enabled.load(Ordering::Acquire));
 let mut day=Utc::now().date_naive();
 let mut trades=store.daily_orders()?;
 let mut consecutive_cycle_failures=0u32;
 let session_id=store.start_engine_session(Utc::now().timestamp_millis())?;
 while !stop.load(Ordering::Relaxed){
  let cycle=async {
   let account=broker.account().await?;
   let balance=account.balance;
   let currency=account.currency.clone();
   let mut margin_remaining=account.margin_available;
   let instrument_specs=broker.instruments().await?;
   let quotes=broker.quotes().await?;
   // Seed entries from the broker's authoritative open-trade book before
   // attempting to reconcile close transactions from this same cycle.
   let mut open_trades=broker.open_trades().await?;
   for trade in &open_trades {
    store.record_trade_entry(&trade.id,&trade.instrument,if trade.current_units>=0.0{"Buy"}else{"Sell"},trade.current_units.abs(),trade.entry_price,-1.0,&trade.open_time.to_rfc3339())?;
   }
   // Recover broker transactions from the persisted since-ID cursor. This
   // captures TP/SL fills and external closes even if they happen between cycles.
   let account_id=broker.account_id().to_string();
   let mut transactions=store.pending_broker_transactions()?;
   let cursor_to_commit=if let Some(cursor)=store.broker_cursor(&account_id)? {
    let updates=broker.transactions_since(&cursor).await?;
    transactions.extend(updates.transactions);
    Some(updates.last_transaction_id)
   } else { Some(account.last_transaction_id.clone()) };
   transactions.sort_by_key(|tx|tx["id"].as_str().and_then(|v|v.parse::<i64>().ok()).unwrap_or(i64::MAX));
   sync_transaction_updates(&store,&transactions,&quotes,&currency)?;
   if let Some(cursor)=cursor_to_commit { store.set_broker_cursor(&account_id,&cursor)?; }
   // Convert imported/previously unconvertible realised outcomes once a live
   // quote path into the account currency is available.
   for outcome in store.pending_outcome_conversions()? {
    if let Some(rate)=quote_currency_to_account(&outcome.pair,&currency,&quotes) {
     let notional=outcome.entry_price*outcome.units*rate;
     if notional.is_finite()&&notional>0.0 {
      store.set_trade_outcome_bps(&outcome.trade_id,outcome.realized_pl/notional*10_000.0)?;
     }
    }
   }
   // Evaluate persistent rolling performance after broker-confirmed outcomes
   // have been reconciled. The guard history is not reset by an engine restart.
   let performance=store.evaluate_performance(&PAIRS,Utc::now().timestamp_millis(),session_id)?;
   // Individual open trades, not aggregated instrument positions, drive the
   // same-pair lockout and risk calculation. The count therefore includes
   // every separately open OANDA trade, including multiple trades on one pair.
   let mut open_count=open_trades.len() as u32;
   let mut unrealized_pl=open_trades.iter().map(|trade|trade.unrealized_pl).sum::<f64>();
   let mut checks=Vec::new();
   let mut signals=Vec::new();
   let mut histories=HashMap::new();
   let mut ai_pairs=HashMap::new();
   let mut ai_active_models=0u32;

   // Fetch the full nine-pair candle matrix first. Original CTT correlation
   // and gravity calculations are cross-pair operations and cannot be
   // faithfully replaced by a per-pair constant.
   for pair in PAIRS {
    if let Some(q)=quotes.get(pair) {
     store.tick(q)?;
     let prices=broker.candles(pair,90).await?;
     if prices.len()>=30 { histories.insert(pair.to_string(),prices); }
    }
   }
   let (minimum_correlation,correlation_impact)=ctt::correlation_metrics(&histories);
   for pair in PAIRS {
    if let (Some(q),Some(prices))=(quotes.get(pair),histories.get(pair)) {
     let times:Vec<f64>=(0..prices.len()).map(|i|i as f64).collect();
     let future=forecast(prices,6).unwrap_or_else(||prices.last().copied().unwrap_or(q.mid()));
     if let Some(mut sig)=ctt::signal(pair,prices,q,&times,future,minimum_correlation,correlation_impact) {
      // Collect every valid pair/cycle; entry eligibility is only a trading gate.
      let ai=residual_ai::observe_and_predict(&store,pair,q,prices,&sig,correlation_impact)?;
      if ai.active {
       sig.eligible=ctt::adaptive_eligible(&sig,q,ai.threshold_adjustment,minimum_correlation);
       ai_active_models+=1;
      }
      store.adaptive_decision(pair,ai.model_id,ai.active,ai.prediction_bps,ai.estimated_cost_bps,
         ai.net_edge_bps,ai.threshold_adjustment,&ai.model_status,sig.eligible)?;
      ai_pairs.insert(pair.to_string(),format!("{} · raw={} · legacy-excluded={} · labelled={} · independent={} · corr={:.3} · edge={:.3} bps · Δ={:.1}%",ai.model_status,ai.observations,ai.legacy_observations,ai.matured_observations,ai.independent_samples,correlation_impact,ai.net_edge_bps,ai.threshold_adjustment*100.0));
      store.signal(&sig)?;
      signals.push(sig);
     }
    }
   }
   let gravity_impact=ctt::gravity_impact(&signals,minimum_correlation);
   for tri in TRIANGLES { if let Some(c)=ctt::triangle_consistency_prices(tri,&histories) { store.triangle(&c)?; checks.push(c); } }
   let passed_triangles:Vec<_>=checks.iter().filter(|x|x.consistent).map(|x|x.name.clone()).collect();
   let mut pair_triangle_ok:HashMap<&str,bool>=HashMap::new();
   for tri in TRIANGLES {
    let passed=passed_triangles.iter().any(|n|n==tri.name);
    for pair in [tri.leg_a,tri.leg_b,tri.cross] { pair_triangle_ok.insert(pair,passed); }
   }
   let now_ms=Utc::now().timestamp_millis();
   let mut episode_ready:HashMap<String,bool>=HashMap::new();
   for sig in &signals {
    let triangle_ok=pair_triangle_ok.get(sig.instrument.as_str()).copied().unwrap_or(false);
    let eligible=sig.eligible && triangle_ok;
    let side=if sig.side==Side::Buy {"Buy"} else {"Sell"};
    let ready=store.signal_episode_available(&sig.instrument,side,eligible,now_ms)?;
    episode_ready.insert(sig.instrument.clone(),ready);
   }

   // Port the original CTT lifecycle time exits. Broker-side SL/TP remains
   // attached and handles price protection; the Rust engine closes only trades
   // that exceed the original one-day hold or unprofitable timeout conditions.
   let mut closed_any=false;
   for trade in &open_trades {
    let age_hours=Utc::now().signed_duration_since(trade.open_time.clone()).num_seconds().max(0) as f64 / 3600.0;
    // Only trades submitted and journaled by this CTT process have a positive
    // entry P(t). Broker-discovered/manual trades are tagged -1 and must never
    // be closed by the strategy's time-exit policy.
    let Some(entry)=store.trade_entry(&trade.id)? else { continue; };
    if !entry.entry_p_t.is_finite() || entry.entry_p_t <= 0.0 { continue; }
    let p_t=entry.entry_p_t;
    let hold_expired=age_hours >= 24.0;
    let unprofitable_timeout=trade.unrealized_pl < 0.0 && age_hours > 4.0 && age_hours > 4.0 + 4.0*p_t;
    let reason=if hold_expired {Some("MAX_HOLD_24H")} else if unprofitable_timeout {Some("UNPROFITABLE_TIMEOUT")} else {None};
    if let Some(reason)=reason {
     let started=std::time::Instant::now();
     let close=match broker.close_trade(&trade.id).await {
      Ok(report)=>report,
      Err(close_error)=>{
       // TP/SL may have filled between openTrades and the timeout request.
       // Confirm broker state before deciding that the close actually failed.
       let still_open=broker.open_trades().await?.iter().any(|t|t.id==trade.id);
       if still_open { return Err(close_error); }
       store.event("TRADE_ALREADY_CLOSED",&format!("{} trade {} disappeared from broker openTrades during timeout close; transaction/P&L reconciliation pending",trade.instrument,trade.id))?;
       closed_any=true;
       continue;
      }
     };
     let units=close.closed_units.unwrap_or(trade.current_units).abs();
     let side=if trade.current_units>=0.0 {"Buy"} else {"Sell"};
     store.execution(&trade.instrument,"STRATEGY_CLOSE",if side=="Buy"{units as i64}else{-(units as i64)},trade.entry_price,close.fill_price,None,started.elapsed().as_millis(),&format!("trade_id={}; close_transaction={}; realized_pl={:?}; reason={reason}",trade.id,close.transaction_id,close.realized_pl))?;
     store.event("TRADE_CLOSE",&format!("{} {side} trade {} closed by {reason}; OANDA transaction {}; realized P/L {:?}",trade.instrument,trade.id,close.transaction_id,close.realized_pl))?;
     if let Ok(mut snapshot)=state.lock(){snapshot.last_order=format!("CLOSED: {} {side} trade {} · {reason} · transaction {} · P/L {:?}",trade.instrument,trade.id,close.transaction_id,close.realized_pl);}
     closed_any=true;
    }
   }
   if closed_any {
    open_trades=broker.open_trades().await?;
    for trade in &open_trades {
     store.record_trade_entry(&trade.id,&trade.instrument,if trade.current_units>=0.0{"Buy"}else{"Sell"},trade.current_units.abs(),trade.entry_price,-1.0,&trade.open_time.to_rfc3339())?;
    }
    open_count=open_trades.len() as u32;
    unrealized_pl=open_trades.iter().map(|trade|trade.unrealized_pl).sum::<f64>();
   }

   // Build a broker-authoritative portfolio risk picture. A position without
   // a verifiable attached stop or a currency conversion path makes total risk
   // unknown; new orders are then blocked rather than assuming zero exposure.
   let mut portfolio_risk=assess_portfolio_risk(&open_trades,&quotes,&currency);
   let max_portfolio_risk=balance*env_f64("CTT_MAX_PORTFOLIO_RISK_FRACTION",0.02).clamp(0.001,0.05);
   let max_currency_net=balance*env_f64("CTT_MAX_CURRENCY_NET_MULTIPLE",2.0).clamp(0.25,10.0);
   let max_currency_gross=balance*env_f64("CTT_MAX_CURRENCY_GROSS_MULTIPLE",8.0).clamp(1.0,20.0);
   if !portfolio_risk.unknown.is_empty() {
    store.event("PORTFOLIO_RISK_UNKNOWN",&format!("New entries blocked: {}",portfolio_risk.unknown.join("; ")))?;
   }

   // Original CTT signal + triangle gates remain authoritative. The adaptive
   // overlay can move only the original P(t)/convergence thresholds by <=15%.
   // It cannot bypass spread, wedge, future-displacement, quote, margin or SL/TP checks.
   let mut attempted_pairs=HashSet::new();
   for tri in TRIANGLES {
    let passed=passed_triangles.iter().any(|n|n==tri.name);
    if !passed { continue; }
    for pair in [tri.leg_a,tri.leg_b,tri.cross] {
     let Some(sig)=signals.iter().find(|s|s.instrument==pair) else {continue;};
     if !sig.eligible || !episode_ready.get(pair).copied().unwrap_or(false) {continue;}
     if !attempted_pairs.insert(pair.to_string()) { continue; }
     let pair_performance_paused=performance.pair_guards.get(pair).map(|g|g.paused).unwrap_or(false);
     let performance_guard_active=performance.portfolio_guard.paused || pair_performance_paused;
     if !performance_guard_active && !execution_enabled.load(Ordering::Acquire) { continue; }
     if portfolio_risk.open_pairs.contains(pair) {
      store.event("PAIR_ALREADY_OPEN",&format!("{pair}: entry blocked because OANDA already reports an open trade in this pair"))?;
      continue;
     }
     if !portfolio_risk.unknown.is_empty() { continue; }
     let Some(q)=quotes.get(pair) else {continue;};
     let quote_age=Utc::now().signed_duration_since(q.time).num_seconds().abs();
     if quote_age>90 || !q.bid.is_finite() || !q.ask.is_finite() || q.bid<=0.0 || q.ask<=q.bid {
      store.event("RISK_BLOCK",&format!("{pair}: stale or invalid executable quote (age={quote_age}s)"))?;continue;
     }
     let ref_price=if sig.side==Side::Buy {q.ask} else {q.bid};
     // Use the original CTT portfolio gravity calculation to adjust SL/TP
     // distances; no neutral impact constant is injected here.
     let Some((sl_pct,tp_pct))=ctt::risk_targets(ref_price,sig.converged_price,gravity_impact,false) else {continue;};
     let (sl,tp)=if sig.side==Side::Buy {(ref_price*(1.0-sl_pct),ref_price*(1.0+tp_pct))} else {(ref_price*(1.0+sl_pct),ref_price*(1.0-tp_pct))};
     let Some(quote_to_account)=quote_currency_to_account(pair,&currency,&quotes) else {store.event("RISK_BLOCK",&format!("{pair}: no conversion path from quote currency to account currency {currency}"))?;continue;};
     let stop_distance=(ref_price-sl).abs();
     let risk_fraction=env_f64("CTT_RISK_FRACTION",0.0005).clamp(0.00001,0.0005);
     let margin_utilization=env_f64("CTT_MARGIN_UTILIZATION",0.5).clamp(0.05,0.8);
     let Some(spec)=instrument_specs.get(pair) else {store.event("RISK_BLOCK",&format!("{pair}: OANDA instrument trading specification unavailable"))?;continue;};
     if spec.trade_units_precision!=0 {store.event("RISK_BLOCK",&format!("{pair}: unsupported trade unit precision {}",spec.trade_units_precision))?;continue;}
     let Some(units)=calculate_position_units(balance,margin_remaining,spec.margin_rate,risk_fraction,margin_utilization,ref_price,stop_distance,quote_to_account,spec.maximum_order_units,spec.minimum_trade_size) else {
      store.event("RISK_BLOCK",&format!("{pair}: calculated position is below broker minimum or invalid; balance={balance:.2} {}, available_margin={margin_remaining:.2}, stop_distance={stop_distance}",currency))?;continue;
     };
     let base_currency=&pair[0..3];
     let Some(base_to_account)=currency_to_account(base_currency,&currency,&quotes) else {
      store.event("RISK_BLOCK",&format!("{pair}: no conversion path for base currency {base_currency} into {currency}"))?;continue;
     };
     let candidate_stop_risk=units as f64*stop_distance*quote_to_account;
     if portfolio_risk.stop_risk+candidate_stop_risk>max_portfolio_risk {
      store.event("PORTFOLIO_RISK_BLOCK",&format!("{pair}: candidate stop risk {candidate_stop_risk:.2} plus existing {:.2} exceeds {:.2} {} portfolio limit",portfolio_risk.stop_risk,max_portfolio_risk,currency))?;continue;
     }
     let direction=if sig.side==Side::Buy {1.0}else{-1.0};
     let candidate_base_net=direction*units as f64*base_to_account;
     let candidate_quote_net=-direction*units as f64*ref_price*quote_to_account;
     let base_net=portfolio_risk.currency_net.get(base_currency).copied().unwrap_or(0.0)+candidate_base_net;
     let quote_currency=&pair[4..7];
     let quote_net=portfolio_risk.currency_net.get(quote_currency).copied().unwrap_or(0.0)+candidate_quote_net;
     let base_gross=portfolio_risk.currency_gross.get(base_currency).copied().unwrap_or(0.0)+candidate_base_net.abs();
     let quote_gross=portfolio_risk.currency_gross.get(quote_currency).copied().unwrap_or(0.0)+candidate_quote_net.abs();
     if base_net.abs()>max_currency_net || quote_net.abs()>max_currency_net || base_gross>max_currency_gross || quote_gross>max_currency_gross {
      store.event("CURRENCY_EXPOSURE_BLOCK",&format!("{pair}: projected {base_currency} net/gross={base_net:.2}/{base_gross:.2}, {quote_currency} net/gross={quote_net:.2}/{quote_gross:.2}; limits net={max_currency_net:.2}, gross={max_currency_gross:.2} {currency}"))?;continue;
     }
     if performance_guard_active {
      let precision=if pair.ends_with("JPY"){3}else{5};
      let scale=10_f64.powi(precision);
      let shadow_sl=(sl*scale).round()/scale;
      let shadow_tp=(tp*scale).round()/scale;
      let recorded=store.record_guard_shadow_signal(pair,if sig.side==Side::Buy{"Buy"}else{"Sell"},q.time.timestamp_millis(),q.bid,q.ask,shadow_sl,shadow_tp,sig.p_t)?;
      if recorded {
       let guard_reason=if performance.portfolio_guard.paused {performance.portfolio_guard.reason.as_str()} else {performance.pair_guards.get(pair).map(|g|g.reason.as_str()).unwrap_or("pair performance guard")};
       store.event("PERFORMANCE_SHADOW_SIGNAL",&format!("{pair}: eligible non-executed CTT shadow trade recorded after all other entry/risk gates; {guard_reason}"))?;
      }
      store.mark_signal_episode_consumed(pair,if sig.side==Side::Buy{"Buy"}else{"Sell"},Utc::now().timestamp_millis())?;
      store.event("PERFORMANCE_GUARD_BLOCK",&format!("{pair}: new order suppressed by performance guard"))?;
      continue;
     }
     if !execution_enabled.load(Ordering::Acquire) { continue; }
     let estimated_margin=units as f64*ref_price*quote_to_account*spec.margin_rate;
     let started=std::time::Instant::now();
     match broker.market_order_report(pair,sig.side.units(units),sl,tp,if pair.ends_with("JPY"){3}else{5}).await {
      Ok(report)=>{
       margin_remaining=(margin_remaining-estimated_margin).max(0.0);
       trades+=1;
       let fill=report.fill_price;
       let slip=fill.map(|f|if sig.side==Side::Buy{(f-ref_price)/ctt::pip_size(pair)}else{(ref_price-f)/ctt::pip_size(pair)});
       store.execution(pair,if sig.side==Side::Buy{"STRATEGY_BUY"}else{"STRATEGY_SELL"},sig.side.units(units),ref_price,fill,slip,started.elapsed().as_millis(),&format!("transaction={}; trade_id={}; filled_units={:?}; realized_pl={:?}",report.transaction_id,report.trade_id,report.filled_units,report.realized_pl))?;
       store.record_trade_entry(&report.trade_id,pair,if sig.side==Side::Buy{"Buy"}else{"Sell"},units as f64,fill.unwrap_or(ref_price),sig.p_t,&Utc::now().to_rfc3339())?;
       let actual_stop_risk=units as f64*(fill.unwrap_or(ref_price)-sl).abs()*quote_to_account;
       portfolio_risk.add_position(pair,if sig.side==Side::Buy {1.0}else{-1.0},units as f64,fill.unwrap_or(ref_price),quote_to_account,base_to_account,actual_stop_risk);
       store.mark_signal_episode_consumed(pair,if sig.side==Side::Buy{"Buy"}else{"Sell"},Utc::now().timestamp_millis())?;
       store.event("ORDER",&format!("{pair} {:?} {units} units; OANDA transaction {}; elapsed {}ms",sig.side,report.transaction_id,started.elapsed().as_millis()))?;
       if let Ok(mut snapshot)=state.lock(){snapshot.last_order=format!("FILLED: {pair} {:?} {units} units · trade {} · transaction {}",sig.side,report.trade_id,report.transaction_id);}
       info!("CTT order filled {pair} {:?} units={units} id={}",sig.side,report.transaction_id);
      },
      Err(e)=>{
       execution_enabled.store(false,Ordering::Release);
       store.event("ERROR",&format!("Order {pair} failed; execution disarmed: {e}"))?;
       if let Ok(mut snapshot)=state.lock(){snapshot.execution_enabled=false;snapshot.mode=format!("{} · SIGNAL ONLY",environment.to_uppercase());snapshot.last_order=format!("REJECTED · EXECUTION DISARMED: {pair}: {e}");}
       warn!("order failed {pair}; execution disarmed: {e}");
      }
     }
    }
   }
   // Re-poll after our own order submissions so the transaction cursor and
   // broker transaction ledger include fills created during this cycle.
   if let Some(cursor)=store.broker_cursor(&account_id)? {
    let updates=broker.transactions_since(&cursor).await?;
    let mut all=store.pending_broker_transactions()?;
    all.extend(updates.transactions);
    all.sort_by_key(|tx|tx["id"].as_str().and_then(|v|v.parse::<i64>().ok()).unwrap_or(i64::MAX));
    sync_transaction_updates(&store,&all,&quotes,&currency)?;
    store.set_broker_cursor(&account_id,&updates.last_transaction_id)?;
   }
   let residual_observations=store.residual_observation_count()? as u64;
   let pf=&performance.portfolio;
   let guard_label=if performance.portfolio_guard.paused {"PAUSED"} else if pf.samples<30 {"COLLECTING"} else {"MONITORING"};
   let performance_summary=format!("{guard_label} · last {}/30 CTT closes · net {:.2} {} · PF {:.2} · win {:.1}% · expectancy {:.2} · early/late half {:.2}/{:.2} · last 10 {:.2} · max DD {:.2} · shadow {}/30 · {}",pf.samples,pf.net,currency,pf.profit_factor,pf.win_rate*100.0,pf.expectancy,pf.previous_half_net,pf.recent_half_net,pf.last_ten_net,pf.max_drawdown,performance.portfolio_guard.shadow.samples,performance.portfolio_guard.reason);
   let mut performance_pairs=HashMap::new();
   for pair in PAIRS {
    let stats=performance.pairs.get(pair).cloned().unwrap_or_default();
    let guard=performance.pair_guards.get(pair).cloned().unwrap_or_default();
    let label=if guard.paused {"PAIR PAUSED"} else if performance.portfolio_guard.paused {"GLOBAL PAUSE"} else if stats.samples<20 {"COLLECTING"} else {"MONITORING"};
    performance_pairs.insert(pair.to_string(),format!("{label} · {}/20 closes · net {:.2} {} · PF {:.2} · win {:.1}% · expectancy {:.2} · early/late {:.2}/{:.2} · last 5 {:.2} · max DD {:.2} · {} · shadow {}/15",stats.samples,stats.net,currency,stats.profit_factor,stats.win_rate*100.0,stats.expectancy,stats.previous_half_net,stats.recent_half_net,stats.last_five_net,stats.max_drawdown,guard.reason,guard.shadow.samples));
   }
   let performance_paused=performance.portfolio_guard.paused;
   let session_minutes=Utc::now().timestamp_millis().saturating_sub(performance.session_started_at_ms).max(0)/60_000;
   let run=&performance.session;
   let session_summary=format!("CURRENT RUN · {session_minutes} min · {} closes · net {:.2} {} · PF {:.2} · win {:.1}% · expectancy {:.2} · early/late {:.2}/{:.2} · last 10 {:.2}",run.samples,run.net,currency,run.profit_factor,run.win_rate*100.0,run.expectancy,run.previous_half_net,run.recent_half_net,run.last_ten_net);
   for pair in PAIRS {
    let stats=performance_pairs.get_mut(pair);
    let run=performance.session_pairs.get(pair).cloned().unwrap_or_default();
    if let Some(value)=stats { value.push_str(&format!(" · THIS RUN {} closes / {:.2} {} · PF {:.2} · early/late {:.2}/{:.2}",run.samples,run.net,currency,run.profit_factor,run.previous_half_net,run.recent_half_net)); }
   }
   Ok::<_,anyhow::Error>((balance,currency,quotes,checks,signals,open_count,unrealized_pl,ai_pairs,ai_active_models,residual_observations,portfolio_risk.stop_risk,max_portfolio_risk,portfolio_risk.unknown.is_empty(),performance_summary,performance_pairs,performance_paused,session_summary))
  };
  match cycle.await {
   Ok((balance,currency,quotes,triangles,signals,open_count,unrealized_pl,ai_pairs,ai_active_models,residual_observations,portfolio_stop_risk,portfolio_stop_risk_limit,portfolio_risk_complete,performance_summary,performance_pairs,performance_paused,session_summary))=>{
    consecutive_cycle_failures=0;
    if Utc::now().date_naive()!=day {day=Utc::now().date_naive();trades=store.daily_orders()?;}
    let mut s=state.lock().unwrap();
    s.connected=true;s.balance=balance;s.currency=currency;s.quotes=quotes;s.triangles=triangles;s.signals=signals;
    s.trades_today=trades;s.open_positions=open_count;s.unrealized_pl=unrealized_pl;s.ai_pairs=ai_pairs;
    s.performance_summary=performance_summary;s.performance_pairs=performance_pairs;s.performance_paused=performance_paused;s.session_summary=session_summary;
    s.portfolio_stop_risk=portfolio_stop_risk;s.portfolio_stop_risk_limit=portfolio_stop_risk_limit;s.portfolio_risk_complete=portfolio_risk_complete;
    s.ai_active_models=ai_active_models;s.residual_observations=residual_observations;
    s.execution_enabled=execution_enabled.load(Ordering::Acquire);
    s.mode=if s.execution_enabled{format!("{} · EXECUTION ARMED",environment.to_uppercase())}else{format!("{} · SIGNAL ONLY",environment.to_uppercase())};
    let es=store.execution_stats()?;s.execution_samples=es.samples;s.buy_slippage=es.buy_slippage;s.sell_slippage=es.sell_slippage;
    s.buy_latency=es.buy_latency;s.sell_latency=es.sell_latency;s.ticks+=1;s.last_cycle=Utc::now().to_rfc3339();
    s.status="Running · native Rust trader · market data current".into();
   },
   Err(e)=>{
    execution_enabled.store(false,Ordering::Release);
    {let mut s=state.lock().unwrap();s.connected=false;s.errors+=1;s.execution_enabled=false;s.mode=format!("{} · SIGNAL ONLY",environment.to_uppercase());s.status=format!("Recovering after error; execution disarmed: {e}");}
    consecutive_cycle_failures=consecutive_cycle_failures.saturating_add(1);
    let retry_secs=(5u64.saturating_mul(1u64 << consecutive_cycle_failures.saturating_sub(1).min(5))).min(120);
    warn!("cycle failed; execution disarmed; retrying after {}s backoff (consecutive failures={}): {e:#}",retry_secs,consecutive_cycle_failures);
    let _=store.event("ERROR",&format!("cycle failure #{}; retry in {}s: {e:#}",consecutive_cycle_failures,retry_secs));
    sleep(Duration::from_secs(retry_secs)).await;
    continue;
   }
  }
  sleep(Duration::from_secs(30)).await;
 }
 store.end_engine_session(session_id,Utc::now().timestamp_millis())?;
 info!("CTT native Rust engine shutdown requested");Ok(())
}

fn transaction_number(value:&serde_json::Value)->Option<f64>{
 value.as_str().and_then(|s|s.parse::<f64>().ok()).or_else(||value.as_f64()).filter(|v|v.is_finite())
}

fn sync_transaction_updates(store:&Store,transactions:&[serde_json::Value],quotes:&HashMap<String,Quote>,account_currency:&str)->Result<()> {
 for tx in transactions {
  let id=tx["id"].as_str().unwrap_or_default();
  let kind=tx["type"].as_str().unwrap_or("UNKNOWN");
  let pair=tx["instrument"].as_str();
  let reason=tx["reason"].as_str();
  let occurred_at=tx["time"].as_str();
  if id.is_empty(){continue;}
  // This returns true for every locally unprocessed transaction, including an
  // existing pending row. Retrying it is intentional; processed rows are skipped.
  let should_process=store.record_broker_transaction(id,kind,pair,reason,occurred_at,&serde_json::to_string(tx)?)?;
  if !should_process {continue;}
  if kind!="ORDER_FILL" {
   store.mark_broker_transaction_processed(id)?;
   continue;
  }
  let mut fully_reconciled=true;

  // Register fills that opened a trade. Also retain an incomplete opening fill
  // until a later openTrades seed or transaction page supplies its metadata.
  if let Some(opened)=tx.get("tradeOpened") {
   let trade_id=opened["tradeID"].as_str().unwrap_or_default();
   if let (Some(pair),Some(price),Some(units),Some(time))=(pair,transaction_number(&tx["price"]),transaction_number(&opened["units"]).or_else(||transaction_number(&tx["units"])),occurred_at) {
    if !trade_id.is_empty() {
     // Direct strategy fills are journaled with positive P(t) immediately
     // after the broker response. A transaction-only discovery is not enough
     // to claim strategy ownership, so it is tagged as broker-discovered.
     store.record_trade_entry(trade_id,pair,if units>=0.0{"Buy"}else{"Sell"},units.abs(),price,-1.0,time)?;
    } else { fully_reconciled=false; }
   } else if trade_id.is_empty() || store.trade_entry(trade_id)?.is_none() {
    // openTrades may already have seeded a broker-discovered entry. In that
    // case the incomplete ORDER_FILL can be safely marked reconciled; otherwise
    // retain it for retry until entry metadata is available.
    fully_reconciled=false;
   }
  }

  // Partial close fills arrive as tradeReduced. Accumulate them idempotently;
  // if the payload is incomplete, leave the transaction pending for another pass.
  if let Some(reduced)=tx.get("tradeReduced") {
   let trade_id=reduced["tradeID"].as_str().unwrap_or_default();
   if let (Some(pl),Some(units))=(transaction_number(&reduced["realizedPL"]),transaction_number(&reduced["units"])) {
    if !trade_id.is_empty() {
     store.accumulate_trade_reduction(trade_id,pl,units.abs(),id)?;
    } else { fully_reconciled=false; }
   } else { fully_reconciled=false; }
  }

  // OANDA exposes realised P/L per fully closed trade in tradesClosed. Include
  // all earlier partial reductions in the final outcome label.
  if let Some(closed)=tx["tradesClosed"].as_array() {
   for item in closed {
    let trade_id=item["tradeID"].as_str().unwrap_or_default();
    if trade_id.is_empty(){fully_reconciled=false;continue;}
    let Some(entry)=store.trade_entry(trade_id)? else {
     // Keep the raw transaction pending. The open-trade seed or an earlier
     // ORDER_FILL in a later page may provide the missing entry metadata.
     fully_reconciled=false;
     continue;
    };
    let Some(final_pl)=transaction_number(&item["realizedPL"]) else {fully_reconciled=false;continue;};
    let final_units=transaction_number(&item["units"]).unwrap_or(entry.units).abs();
    let (partial_pl,partial_units)=store.trade_reduction(trade_id)?;
    let pl=final_pl+partial_pl;
    let units=final_units+partial_units;
    let exit_price=transaction_number(&tx["price"]);
    let conversion=quote_currency_to_account(&entry.pair,account_currency,quotes);
    let realized_bps=conversion.and_then(|rate|{
     let notional=entry.entry_price*units*rate;
     (notional.is_finite()&&notional>0.0).then_some(pl/notional*10_000.0)
    });
    store.record_trade_outcome(trade_id,&entry.pair,&entry.side,units,entry.entry_price,exit_price,pl,realized_bps,reason.unwrap_or("BROKER_ORDER_FILL"),&entry.opened_at)?;
    store.clear_trade_reduction(trade_id)?;
    store.event("TRADE_OUTCOME",&format!("Broker closed trade {trade_id} {} {} total units; realised P/L {pl:.4} account currency including partial reductions; reason {}",entry.pair,units,reason.unwrap_or("unknown")))?;
   }
  }
  if fully_reconciled { store.mark_broker_transaction_processed(id)?; }
 }
 Ok(())
}

fn env_bool(k:&str,d:bool)->bool{std::env::var(k).ok().map(|v|v.eq_ignore_ascii_case("true")).unwrap_or(d)}
fn execution_allowed(environment:&str,requested:bool)->bool{requested && environment=="practice"}
fn env_f64(k:&str,d:f64)->f64{std::env::var(k).ok().and_then(|v|v.parse::<f64>().ok()).filter(|v|v.is_finite()).unwrap_or(d)}

#[derive(Clone,Default)]
struct PortfolioRisk {
    stop_risk: f64,
    currency_net: HashMap<String,f64>,
    currency_gross: HashMap<String,f64>,
    open_pairs: HashSet<String>,
    unknown: Vec<String>,
}

impl PortfolioRisk {
    fn add_position(&mut self,pair:&str,direction:f64,units:f64,entry:f64,
        quote_to_account:f64,base_to_account:f64,stop_risk:f64) {
        let Some(base)=pair.get(0..3) else { return; };
        let Some(quote)=pair.get(4..7) else { return; };
        let base_value=units*base_to_account;
        let quote_value=units*entry*quote_to_account;
        *self.currency_net.entry(base.to_string()).or_insert(0.0)+=direction*base_value;
        *self.currency_net.entry(quote.to_string()).or_insert(0.0)-=direction*quote_value;
        *self.currency_gross.entry(base.to_string()).or_insert(0.0)+=base_value.abs();
        *self.currency_gross.entry(quote.to_string()).or_insert(0.0)+=quote_value.abs();
        self.stop_risk+=stop_risk;
        self.open_pairs.insert(pair.to_string());
    }
}

fn assess_portfolio_risk(open_trades:&[crate::broker::BrokerTrade],quotes:&HashMap<String,Quote>,account_currency:&str)->PortfolioRisk {
    let mut risk=PortfolioRisk::default();
    for trade in open_trades {
        let pair=trade.instrument.as_str();
        risk.open_pairs.insert(pair.to_string());
        if trade.current_units.abs()<=0.0 { continue; }
        let Some(stop)=trade.stop_loss_price else {
            risk.unknown.push(format!("{} trade {} has no broker-confirmed stop-loss",pair,trade.id));
            continue;
        };
        let long=trade.current_units>0.0;
        if !stop.is_finite() || stop<=0.0 || !trade.entry_price.is_finite() || trade.entry_price<=0.0 {
            risk.unknown.push(format!("{} trade {} has an invalid stop-loss or entry price",pair,trade.id));
            continue;
        }
        let (Some(base),Some(quote))=(pair.get(0..3),pair.get(4..7)) else {
            risk.unknown.push(format!("{} trade {} has an unrecognised instrument",pair,trade.id));
            continue;
        };
        let (Some(base_rate),Some(quote_rate))=(currency_to_account(base,account_currency,quotes),currency_to_account(quote,account_currency,quotes)) else {
            risk.unknown.push(format!("{} trade {} cannot be converted into {}",pair,trade.id,account_currency));
            continue;
        };
        let units=trade.current_units.abs();
        // A stop moved to break-even or into profit is still a valid
        // broker-confirmed protective stop. Only the adverse distance from
        // entry contributes to modeled downside risk (gap/slippage risk remains
        // outside this stop-distance estimate).
        let adverse_stop_distance=if long {
            (trade.entry_price-stop).max(0.0)
        } else {
            (stop-trade.entry_price).max(0.0)
        };
        let stop_risk=adverse_stop_distance*units*quote_rate;
        if !stop_risk.is_finite() || stop_risk<0.0 {
            risk.unknown.push(format!("{} trade {} has non-finite stop risk",pair,trade.id));
            continue;
        }
        risk.add_position(pair,if long {1.0}else{-1.0},units,trade.entry_price,quote_rate,base_rate,stop_risk);
    }
    risk
}

/// Least-squares short-horizon extrapolation used as the source bot's future-price input.
fn forecast(values:&[f64],horizon:usize)->Option<f64>{if values.len()<3{return None;}let n=values.len() as f64;let mean_x=(n-1.0)*0.5;let mean_y=values.iter().sum::<f64>()/n;let mut num=0.0;let mut den=0.0;for (i,y) in values.iter().enumerate(){let x=i as f64-mean_x;num+=x*(y-mean_y);den+=x*x;}if den<=0.0{return None;}Some(mean_y+(num/den)*(values.len()-1+horizon) as f64-mean_x*(num/den))}


/// Size an FX order from the account's live balance, this trade's actual stop
/// distance, quote-to-home conversion, and broker-reported available margin.
/// The risk fraction is a percentage of balance, not a fixed unit quantity.
/// Returns None rather than forcing a minimum order when the calculated size is < 1.
fn calculate_position_units(balance:f64, margin_available:f64, instrument_margin_rate:f64, risk_fraction:f64, margin_utilization:f64, entry:f64, stop_distance:f64, quote_to_account:f64, maximum_order_units:f64, minimum_trade_size:f64)->Option<i64>{
    let values=[balance,margin_available,instrument_margin_rate,risk_fraction,margin_utilization,entry,stop_distance,quote_to_account,maximum_order_units,minimum_trade_size];
    if values.iter().any(|v|!v.is_finite()) || balance<=0.0 || margin_available<=0.0 || instrument_margin_rate<=0.0 || risk_fraction<=0.0 || !(0.0..=1.0).contains(&margin_utilization) || entry<=0.0 || stop_distance<=0.0 || quote_to_account<=0.0 || maximum_order_units<1.0 || minimum_trade_size<=0.0 { return None; }
    let risk_per_unit=stop_distance*quote_to_account;
    let margin_per_unit=entry*quote_to_account*instrument_margin_rate;
    if !risk_per_unit.is_finite() || !margin_per_unit.is_finite() || risk_per_unit<=0.0 || margin_per_unit<=0.0 { return None; }
    let risk_units=(balance*risk_fraction/risk_per_unit).floor();
    let margin_units=(margin_available*margin_utilization/margin_per_unit).floor();
    let broker_units=maximum_order_units.floor();
    let units=risk_units.min(margin_units).min(broker_units);
    if !units.is_finite() || units<minimum_trade_size || units<1.0 || units>i64::MAX as f64 { return None; }
    Some(units as i64)
}

/// Convert the quote-currency value of a pip into the account currency using
/// the live pair graph. Mid-rates are used for sizing approximation; a missing
/// route blocks entry rather than silently assuming USD account currency.
fn quote_currency_to_account(pair:&str, account:&str, quotes:&HashMap<String,Quote>)->Option<f64>{
    let quote=pair.get(4..7)?;
    currency_to_account(quote,account,quotes)
}

/// Convert any currency into the OANDA account currency using the live pair
/// graph. Each edge is formed from actual current mid quotes.
fn currency_to_account(currency:&str,account:&str,quotes:&HashMap<String,Quote>)->Option<f64>{
    if currency==account{return Some(1.0);}
    let mut edges:HashMap<String,Vec<(String,f64)>>=HashMap::new();
    for (symbol,q) in quotes {
        let (Some(a),Some(b))=(symbol.get(0..3),symbol.get(4..7)) else {continue;};
        if symbol.len()!=7 || !q.mid().is_finite() || q.mid()<=0.0{continue;}
        let a=a.to_string();let b=b.to_string();let r=q.mid();
        edges.entry(a.clone()).or_default().push((b.clone(),r));
        edges.entry(b).or_default().push((a,1.0/r));
    }
    for routes in edges.values_mut() { routes.sort_by(|left,right| left.0.cmp(&right.0)); }
    let mut queue:std::collections::VecDeque<(String,f64)>=std::collections::VecDeque::new();let mut seen=std::collections::HashSet::new();
    queue.push_back((currency.to_string(),1.0));seen.insert(currency.to_string());
    while let Some((ccy,rate))=queue.pop_front(){
        if ccy==account{return (rate.is_finite() && rate>0.0).then_some(rate);}
        if let Some(next)=edges.get(&ccy){for (to,r) in next{if seen.insert(to.clone()){queue.push_back((to.clone(),rate*r));}}}
    }
    None
}


#[cfg(test)]
mod risk_conversion_tests {
    use super::*;
    #[test]
    fn execution_gate_defaults_off_and_hard_blocks_live() {
        assert!(!execution_allowed("practice", false));
        assert!(execution_allowed("practice", true));
        assert!(!execution_allowed("live", true));
        assert!(!execution_allowed("unknown", true));
    }
    #[test]
    fn portfolio_risk_uses_broker_stops_and_account_currency_exposure() {
        use crate::broker::BrokerTrade;
        let now = Utc::now();
        let mut quotes = HashMap::new();
        quotes.insert("AUD_SGD".into(), Quote { instrument: "AUD_SGD".into(), bid: 0.8999, ask: 0.9001, time: now });
        quotes.insert("USD_SGD".into(), Quote { instrument: "USD_SGD".into(), bid: 1.3499, ask: 1.3501, time: now });
        let trades = vec![BrokerTrade {
            id: "t1".into(), instrument: "AUD_USD".into(), current_units: 1_000.0,
            entry_price: 1.1, open_time: now, unrealized_pl: 0.0, stop_loss_price: Some(1.09),
        }];
        let risk = assess_portfolio_risk(&trades, &quotes, "SGD");
        assert!(risk.unknown.is_empty());
        assert!(risk.open_pairs.contains("AUD_USD"));
        assert!((risk.stop_risk - 13.5).abs() < 0.02);
        assert!((risk.currency_net["AUD"] - 900.0).abs() < 0.2);
        assert!((risk.currency_net["USD"] + 1_485.0).abs() < 0.2);
        assert!((risk.currency_gross["USD"] - 1_485.0).abs() < 0.2);
    }

    #[test]
    fn break_even_or_profit_protecting_stop_is_valid_with_zero_adverse_distance() {
        use crate::broker::BrokerTrade;
        let now = Utc::now();
        let mut quotes = HashMap::new();
        quotes.insert("AUD_SGD".into(), Quote { instrument: "AUD_SGD".into(), bid: 0.8999, ask: 0.9001, time: now });
        quotes.insert("USD_SGD".into(), Quote { instrument: "USD_SGD".into(), bid: 1.3499, ask: 1.3501, time: now });
        let trades = vec![
            BrokerTrade { id: "long-profit-stop".into(), instrument: "AUD_USD".into(), current_units: 1_000.0,
                entry_price: 1.1, open_time: now, unrealized_pl: 0.0, stop_loss_price: Some(1.11) },
            BrokerTrade { id: "short-profit-stop".into(), instrument: "AUD_USD".into(), current_units: -1_000.0,
                entry_price: 1.1, open_time: now, unrealized_pl: 0.0, stop_loss_price: Some(1.09) },
        ];
        let risk = assess_portfolio_risk(&trades, &quotes, "SGD");
        assert!(risk.unknown.is_empty());
        assert!(risk.stop_risk.abs() < 0.0001);
    }

    #[test]
    fn missing_broker_stop_makes_portfolio_risk_unknown() {
        use crate::broker::BrokerTrade;
        let now = Utc::now();
        let trades = vec![BrokerTrade {
            id: "t-missing-stop".into(), instrument: "EUR_USD".into(), current_units: 1_000.0,
            entry_price: 1.1, open_time: now, unrealized_pl: 0.0, stop_loss_price: None,
        }];
        let risk = assess_portfolio_risk(&trades, &HashMap::new(), "SGD");
        assert!(!risk.unknown.is_empty());
        assert!(risk.open_pairs.contains("EUR_USD"));
    }

    #[test]
    fn position_size_scales_with_account_balance(){
        let small=calculate_position_units(10_000.0,100_000.0,0.05,0.0005,0.5,1.10,0.0005,1.0,1_000_000.0,1.0).unwrap();
        let large=calculate_position_units(20_000.0,200_000.0,0.05,0.0005,0.5,1.10,0.0005,1.0,1_000_000.0,1.0).unwrap();
        assert_eq!(large,small*2);
    }
    #[test]
    fn wider_trade_stop_reduces_units_for_same_risk_budget(){
        let tight=calculate_position_units(10_000.0,100_000.0,0.05,0.0005,0.5,1.10,0.0005,1.0,1_000_000.0,1.0).unwrap();
        let wide=calculate_position_units(10_000.0,100_000.0,0.05,0.0005,0.5,1.10,0.0010,1.0,1_000_000.0,1.0).unwrap();
        assert!(wide<tight);
    }
    #[test]
    fn available_margin_limits_position_size(){
        let units=calculate_position_units(1_000_000.0,100.0,0.05,0.0005,0.5,1.10,0.00001,1.0,1_000_000.0,1.0).unwrap();
        assert!(units as f64*1.10*0.05<=50.0+1e-8);
    }
    #[test]
    fn broker_instrument_order_limit_is_respected(){
        let units=calculate_position_units(1_000_000.0,1_000_000.0,0.05,0.0005,0.5,1.10,0.00001,1.0,2_500.0,1.0).unwrap();
        assert_eq!(units,2_500);
    }
    #[test]
    fn broker_minimum_trade_size_is_respected(){
        assert_eq!(calculate_position_units(10.0,100.0,0.05,0.0005,0.5,1.10,0.001,1.0,1_000.0,100.0),None);
    }
    #[test]
    fn invalid_or_insufficient_sizing_inputs_block_order(){
        assert_eq!(calculate_position_units(10_000.0,100_000.0,0.05,0.0005,0.5,1.1,0.0,1.0,1_000_000.0,1.0),None);
        assert_eq!(calculate_position_units(10_000.0,0.0,0.05,0.0005,0.5,1.1,0.0005,1.0,1_000_000.0,1.0),None);
    }
    use chrono::Utc;
    #[test]
    fn quote_currency_conversion_uses_direct_rate() {
        let mut q=HashMap::new();
        q.insert("USD_SGD".into(),Quote{instrument:"USD_SGD".into(),bid:1.34,ask:1.341,time:Utc::now()});
        assert!((quote_currency_to_account("EUR_USD","SGD",&q).unwrap()-1.3405).abs()<1e-9);
    }
    #[test]
    fn quote_currency_conversion_finds_indirect_path() {
        let mut q=HashMap::new();
        q.insert("USD_CHF".into(),Quote{instrument:"USD_CHF".into(),bid:0.88,ask:0.881,time:Utc::now()});
        q.insert("CHF_SGD".into(),Quote{instrument:"CHF_SGD".into(),bid:1.51,ask:1.511,time:Utc::now()});
        let rate=quote_currency_to_account("EUR_USD","SGD",&q).unwrap();
        assert!(rate>1.32 && rate<1.34);
    }
}

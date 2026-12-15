//! CTT mathematics and the original three geometric currency triangles.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::f64::consts::TAU;

pub const ALPHA_SI: f64 = 0.0302011;
pub const ALPHA_RH: f64 = 0.0765872;
pub const TAU_W: f64 = 11e-9;
pub const OMEGA_0: f64 = 5.87e5;
pub const LAYERS: usize = 33;
pub const TRIANGLE_THRESHOLD: f64 = 0.0080;
pub const ALPHA_RH_2PI: f64 = ALPHA_RH / TAU;
pub const VOLATILITY_THRESHOLD: f64 = 0.0002;
pub const MAX_SPREAD_PIPS: f64 = 2.5;
pub const BUY_P_THRESHOLD: f64 = ALPHA_RH_2PI;
pub const BUY_PRICE_THRESHOLD: f64 = 0.00005;
pub const STOP_LOSS_PCT_BASE: f64 = 0.0005;
pub const STOP_LOSS_PCT_MAX: f64 = 0.0007;
pub const TAKE_PROFIT_PCT_BASE: f64 = 0.0004;
pub const TAKE_PROFIT_PCT_MAX: f64 = 0.0006;
pub const LOW_LIQUIDITY_TP_MULTIPLIER: f64 = 1.2;
pub const LOW_LIQUIDITY_SL_MULTIPLIER: f64 = 1.2;
// Constants used by the original Python calculate_gravity_impact routine.
pub const MIN_CORRELATION: f64 = 0.5;
pub const SLIPPAGE_ESTIMATE: f64 = 0.00015;
pub const INTERP_ERROR_ESTIMATE: f64 = 0.00005;
pub const BROKER_LIMIT_FLAG: f64 = 0.01;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Side { Buy, Sell }
impl Side { pub fn units(self, n: i64) -> i64 { if self == Side::Buy { n } else { -n } } }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Triangle { pub name: &'static str, pub leg_a: &'static str, pub leg_b: &'static str, pub cross: &'static str }
pub const TRIANGLES: [Triangle; 3] = [
    Triangle { name: "AUD / USD / SGD", leg_a: "AUD_USD", leg_b: "USD_SGD", cross: "AUD_SGD" },
    Triangle { name: "EUR / USD / CHF", leg_a: "EUR_USD", leg_b: "USD_CHF", cross: "EUR_CHF" },
    Triangle { name: "GBP / USD / JPY", leg_a: "GBP_USD", leg_b: "USD_JPY", cross: "GBP_JPY" },
];
pub const PAIRS: [&str; 9] = ["AUD_USD","USD_SGD","AUD_SGD","EUR_USD","USD_CHF","EUR_CHF","GBP_USD","USD_JPY","GBP_JPY"];

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Quote { pub instrument: String, pub bid: f64, pub ask: f64, pub time: DateTime<Utc> }
impl Quote { pub fn mid(&self) -> f64 { (self.bid+self.ask)*0.5 } pub fn spread_pips(&self) -> f64 { (self.ask-self.bid)/pip_size(&self.instrument) } }
pub fn pip_size(pair: &str) -> f64 { if pair.ends_with("JPY") { 0.01 } else { 0.0001 } }
pub fn temporal_decay(d: usize) -> f64 { (-ALPHA_SI*d as f64).exp() }
pub fn temporal_resonance(t: f64) -> f64 { (ALPHA_RH*t*TAU_W).cos() }
pub fn wedge_filter(omega: f64) -> bool { temporal_resonance(omega) > ALPHA_RH_2PI }

/// Original 33-layer weighted phase sum, retaining the supplied CTT constants.
/// Exact per-layer CTT diagnostic used by the original Python implementation.
pub fn layer_signals(prices: &[f64], times_seconds: &[f64]) -> Vec<f64> {
    (1..=LAYERS).map(|d| {
        let weight = temporal_decay(d);
        prices.iter().enumerate().filter_map(|(i, price)| {
            times_seconds.get(i).map(|t| weight * price * temporal_resonance(*t * d as f64))
        }).sum::<f64>()
    }).collect()
}

pub fn converge(prices: &[f64], times_seconds: &[f64]) -> f64 {
    if prices.is_empty() { return 0.0; }
    let mut weighted=0.0; let mut norm=0.0;
    for d in 1..=LAYERS {
        let w=temporal_decay(d); let mut phase_sum=0.0;
        for (i,p) in prices.iter().enumerate() { if let Some(t)=times_seconds.get(i) { phase_sum += p*temporal_resonance(t*d as f64); } }
        weighted += w*phase_sum/prices.len() as f64; norm += w;
    }
    if norm > 0.0 { weighted/norm } else { *prices.last().unwrap() }
}


/// Port of the source bot's CTT temporal-resonance stop/target equations.
/// gravity_impact is supplied by the full CTT market-interaction model; callers
/// must not fabricate it. Until that model is ported, 0.5 yields the documented
/// base stop/target distances (dynamic_factor = 0).
pub fn risk_targets(price: f64, converged_price: f64, gravity_impact: f64, slow_market: bool) -> Option<(f64,f64)> {
    if !price.is_finite() || price <= 0.0 || !gravity_impact.is_finite() { return None; }
    let dynamic_factor=(0.5-gravity_impact).max(0.0);
    let psi=(converged_price-price).abs()/price;
    let resonance=temporal_resonance(price/TAU_W);
    let mut tp=TAKE_PROFIT_PCT_BASE+(TAKE_PROFIT_PCT_MAX-TAKE_PROFIT_PCT_BASE)*dynamic_factor*(1.0+psi)*(1.0+ALPHA_SI*resonance);
    let mut sl=STOP_LOSS_PCT_BASE+(STOP_LOSS_PCT_MAX-STOP_LOSS_PCT_BASE)*dynamic_factor*(1.0+psi)*(1.0+ALPHA_SI*resonance);
    if slow_market { tp*=LOW_LIQUIDITY_TP_MULTIPLIER; sl*=LOW_LIQUIDITY_SL_MULTIPLIER; }
    Some((sl,tp))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TriangleCheck { pub name: String, pub implied_cross: f64, pub direct_cross: f64, pub deviation: f64, pub consistent: bool }
/// Preserves the paper's Δtri = |(Pbase*Pquote)/Pcross - 1| < 0.0080 test.
pub fn triangle_consistency(t: Triangle, quotes: &std::collections::HashMap<String, Quote>) -> Option<TriangleCheck> {
    let a=quotes.get(t.leg_a)?; let b=quotes.get(t.leg_b)?; let c=quotes.get(t.cross)?;
    let implied=a.mid()*b.mid(); let direct=c.mid();
    if direct <= 0.0 { return None; }
    let deviation=(implied/direct-1.0).abs();
    Some(TriangleCheck { name:t.name.into(), implied_cross:implied, direct_cross:direct, deviation, consistent:deviation < TRIANGLE_THRESHOLD })
}


/// Source-faithful triangular check: uses the latest completed candle close
/// for each leg, matching CTT_forex_bot.py::check_triangular_consistency.
pub fn triangle_consistency_prices(t: Triangle, prices: &std::collections::HashMap<String, Vec<f64>>) -> Option<TriangleCheck> {
    let a = prices.get(t.leg_a)?.last().copied()?;
    let b = prices.get(t.leg_b)?.last().copied()?;
    let c = prices.get(t.cross)?.last().copied()?;
    if !a.is_finite() || !b.is_finite() || !c.is_finite() || c <= 0.0 { return None; }
    let implied = a * b;
    let deviation = (implied / c - 1.0).abs();
    Some(TriangleCheck { name: t.name.into(), implied_cross: implied, direct_cross: c, deviation, consistent: deviation < TRIANGLE_THRESHOLD })
}

/// Reproduce the original Python correlation-matrix calculation over the nine
/// configured currency pairs. Candle windows are tail-aligned, then Pearson
/// correlations are enhanced by the original CTT temporal-resonance factor.
/// Returns the minimum off-diagonal correlation and its absolute impact.
/// Insufficient or incomplete data returns neutral zeroes, never a fabricated
/// positive correlation.
pub fn correlation_metrics(prices: &std::collections::HashMap<String, Vec<f64>>) -> (f64, f64) {
    let mut lengths = Vec::with_capacity(PAIRS.len());
    for pair in PAIRS {
        let Some(values) = prices.get(pair) else { return (0.0, 0.0); };
        if values.iter().any(|value| !value.is_finite() || *value <= 0.0) {
            return (0.0, 0.0);
        }
        lengths.push(values.len());
    }
    let Some(min_len) = lengths.into_iter().min() else { return (0.0, 0.0); };
    if min_len < 10 { return (0.0, 0.0); }

    let mut min_corr = f64::INFINITY;
    for i in 0..PAIRS.len() {
        for j in (i + 1)..PAIRS.len() {
            let Some(a) = prices.get(PAIRS[i]) else { return (0.0, 0.0); };
            let Some(b) = prices.get(PAIRS[j]) else { return (0.0, 0.0); };
            let a = &a[a.len() - min_len..];
            let b = &b[b.len() - min_len..];
            let n = min_len as f64;
            let mean_a = a.iter().sum::<f64>() / n;
            let mean_b = b.iter().sum::<f64>() / n;
            let mut covariance = 0.0;
            let mut variance_a = 0.0;
            let mut variance_b = 0.0;
            for (x, y) in a.iter().zip(b.iter()) {
                let dx = x - mean_a;
                let dy = y - mean_b;
                covariance += dx * dy;
                variance_a += dx * dx;
                variance_b += dy * dy;
            }
            let denominator = (variance_a * variance_b).sqrt();
            let pearson = if denominator > 1e-18 { covariance / denominator } else { 0.0 };
            // temporal_resonance(i*j*TAU_W_INV) = cos(ALPHA_RH*i*j).
            let temporal = temporal_resonance((i * j) as f64 / TAU_W);
            let enhanced = (pearson * (1.0 + ALPHA_SI * temporal)).clamp(-1.0, 1.0);
            min_corr = min_corr.min(enhanced);
        }
    }
    if min_corr.is_finite() { (min_corr, min_corr.abs()) } else { (0.0, 0.0) }
}

/// Port of the original Python calculate_gravity_impact equation. The result
/// drives the source CTT stop/target expansion instead of using the old 0.5
/// neutral fallback. `signals` contains the currently observed pair signals.
pub fn gravity_impact(signals: &[Signal], min_correlation: f64) -> f64 {
    let noise = signals.iter().map(|s| s.volatility).filter(|v| v.is_finite())
        .fold(0.0_f64, f64::max) / VOLATILITY_THRESHOLD;
    let spread_values: Vec<f64> = signals.iter().map(|s| s.spread_pips)
        .filter(|v| v.is_finite() && *v >= 0.0).collect();
    let spread_cost = if spread_values.is_empty() { 0.5 } else {
        spread_values.iter().sum::<f64>() / spread_values.len() as f64 / MAX_SPREAD_PIPS
    };
    let slippage = SLIPPAGE_ESTIMATE / 0.0001;
    let corr_deviation = (MIN_CORRELATION - min_correlation.abs()).max(0.0) / MIN_CORRELATION;
    let interp_error = INTERP_ERROR_ESTIMATE / 0.00005;
    let temporal_factor = temporal_decay(PAIRS.len());
    let impact = (noise + spread_cost + slippage + corr_deviation + interp_error + BROKER_LIMIT_FLAG) / 6.0
        * (1.0 + ALPHA_SI * temporal_factor);
    if impact.is_finite() { impact.clamp(0.0, 1.0) } else { 1.0 }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Signal { pub instrument:String, pub side:Side, pub delta:f64, pub p_t:f64, pub converged_price:f64, pub volatility:f64, pub spread_pips:f64, pub future_price:f64, pub wedge_ok:bool, pub eligible:bool }
/// CTT probability and convergence signal; no RSI/MACD substitution.
pub fn signal(pair:&str, prices:&[f64], quote:&Quote, times:&[f64], future_price:f64, correlation_factor:f64, correlation_impact:f64)->Option<Signal> {
    if prices.len()<3 || quote.mid()<=0.0 { return None; }
    let mean=prices.iter().sum::<f64>()/prices.len() as f64;
    let variance=prices.iter().map(|p|(p-mean).powi(2)).sum::<f64>()/prices.len() as f64;
    let std=variance.sqrt(); let delta=if std>0.0 {0.5*(quote.mid()-mean)/std} else {0.0};
    let resonance=temporal_resonance(prices.len() as f64/TAU_W);
    let mut p_t=(-2.0*delta*delta).exp()*(1.0+ALPHA_SI*resonance);
    let volatility=std/mean.max(f64::MIN_POSITIVE);
    if volatility<VOLATILITY_THRESHOLD { p_t=(p_t*1.5).min(1.0); }
    if future_price>quote.mid(){p_t*=1.1;}
    // Original source uses a neutral sentiment fallback of 0.50.
    p_t *= 1.05;
    // Original Python boosts P(t) only at resonance and when the measured
    // cross-pair correlation impact is material.
    if delta.abs() > 1.0 && correlation_impact.is_finite() && correlation_impact > 0.3 {
        p_t *= 1.0 + ALPHA_SI * correlation_impact;
    }
    let conv=converge(prices,times);
    // compute_ctt_metrics applies a probability penalty at the moving mean;
    // _check_triangle_signals independently gates on the live executable price.
    if !wedge_filter(mean) {p_t*=0.5;}
    let wedge=wedge_filter(quote.mid());
    let positive_pairs=["AUD_USD","AUD_SGD","EUR_USD","EUR_CHF","GBP_USD","GBP_JPY"];
    let side=if positive_pairs.contains(&pair){Side::Buy}else{Side::Sell};
    let price_ok=if side==Side::Buy {conv>quote.mid()*(1.0+BUY_PRICE_THRESHOLD*correlation_factor)} else {conv<quote.mid()*(1.0-BUY_PRICE_THRESHOLD*correlation_factor)};
    let future_ok=(future_price-quote.mid()).abs()/quote.mid()>0.00005;
    let eligible=p_t>BUY_P_THRESHOLD && price_ok && quote.spread_pips()<=MAX_SPREAD_PIPS && future_ok && wedge;
    Some(Signal{instrument:pair.into(),side,delta,p_t,converged_price:conv,volatility,spread_pips:quote.spread_pips(),future_price,wedge_ok:wedge,eligible})
}

/// Re-evaluate only the two original adaptive CTT thresholds. The original
/// spread, future-displacement and temporal-wedge gates remain mandatory.
pub fn adaptive_eligible(signal: &Signal, quote: &Quote, threshold_adjustment: f64, correlation_factor: f64) -> bool {
    let adjustment = if threshold_adjustment.is_finite() { threshold_adjustment.clamp(-0.15, 0.15) } else { 0.0 };
    let correlation_factor = if correlation_factor.is_finite() { correlation_factor.clamp(-1.0, 1.0) } else { 0.0 };
    let p_threshold = BUY_P_THRESHOLD * (1.0 - adjustment);
    let price_threshold = BUY_PRICE_THRESHOLD * correlation_factor * (1.0 - adjustment);
    let positive_pairs = ["AUD_USD", "AUD_SGD", "EUR_USD", "EUR_CHF", "GBP_USD", "GBP_JPY"];
    let price_ok = if positive_pairs.contains(&signal.instrument.as_str()) {
        signal.converged_price > quote.mid() * (1.0 + price_threshold)
    } else {
        signal.converged_price < quote.mid() * (1.0 - price_threshold)
    };
    let future_ok = (signal.future_price - quote.mid()).abs() / quote.mid().max(f64::MIN_POSITIVE) > 0.00005;
    signal.p_t > p_threshold && price_ok && signal.spread_pips <= MAX_SPREAD_PIPS && future_ok && signal.wedge_ok
}

#[cfg(test)] mod tests {
 use super::*; use chrono::Utc; use std::collections::HashMap;
 #[test] fn all_three_original_triangles_are_present(){assert_eq!(TRIANGLES.len(),3);assert_eq!(TRIANGLES[0].cross,"AUD_SGD");assert_eq!(TRIANGLES[1].cross,"EUR_CHF");assert_eq!(TRIANGLES[2].cross,"GBP_JPY");}
 #[test] fn triangle_threshold_matches_ctt_paper(){let mut q=HashMap::new(); for (p,v) in [("AUD_USD",0.65),("USD_SGD",1.35),("AUD_SGD",0.8775)] {q.insert(p.into(),Quote{instrument:p.into(),bid:v,ask:v,time:Utc::now()});} let c=triangle_consistency(TRIANGLES[0],&q).unwrap();assert!(c.consistent);assert!(c.deviation<TRIANGLE_THRESHOLD);}
 #[test] fn neutral_gravity_uses_original_base_exit_levels(){let (sl,tp)=risk_targets(1.1,1.1001,0.5,false).unwrap();assert!((sl-STOP_LOSS_PCT_BASE).abs()<1e-12);assert!((tp-TAKE_PROFIT_PCT_BASE).abs()<1e-12);}
 #[test] fn correlation_impact_is_measured_from_all_nine_pairs() {
     let mut prices = std::collections::HashMap::new();
     for (index, pair) in PAIRS.iter().enumerate() {
         let series = (0..40).map(|n| 1.0 + (n as f64 * (index as f64 + 1.0) * 0.013).sin() * 0.001
             + n as f64 * 0.00001).collect::<Vec<_>>();
         prices.insert((*pair).to_string(), series);
     }
     let (minimum, impact) = correlation_metrics(&prices);
     assert!(minimum.is_finite() && (-1.0..=1.0).contains(&minimum));
     assert_eq!(impact, minimum.abs());
 }
 #[test] fn missing_correlation_history_is_neutral_not_fabricated() {
     let prices = std::collections::HashMap::new();
     assert_eq!(correlation_metrics(&prices), (0.0, 0.0));
 }
 #[test] fn gravity_impact_is_finite_and_bounded() {
     let signals = vec![Signal { instrument:"EUR_USD".into(), side:Side::Buy, delta:1.2, p_t:0.1,
         converged_price:1.1, volatility:0.0003, spread_pips:0.8, future_price:1.101,
         wedge_ok:true, eligible:true }];
     let impact = gravity_impact(&signals, -0.2);
     assert!(impact.is_finite() && (0.0..=1.0).contains(&impact));
 }
 #[test] fn candle_triangle_check_matches_original_formula(){let mut p=std::collections::HashMap::new();p.insert("AUD_USD".into(),vec![0.65]);p.insert("USD_SGD".into(),vec![1.35]);p.insert("AUD_SGD".into(),vec![0.8775]);let c=triangle_consistency_prices(TRIANGLES[0],&p).unwrap();assert!(c.consistent);assert!((c.implied_cross-0.8775).abs()<1e-9);}
 #[test] fn jpy_pip_is_correct(){assert_eq!(pip_size("USD_JPY"),0.01);assert_eq!(pip_size("EUR_USD"),0.0001);}
 #[test] fn convergence_is_finite(){let p=[1.1,1.1001,1.1002];let t=[1.0,2.0,3.0];assert!(converge(&p,&t).is_finite());}
    #[test] fn layer_signals_returns_all_33_original_layers() {
        let values = layer_signals(&[1.1, 1.1001, 1.1002], &[0.0, 1.0, 2.0]);
        assert_eq!(values.len(), 33);
        assert!(values.iter().all(|v| v.is_finite()));
    }
    #[test] fn adaptive_overlay_is_bounded_and_only_changes_original_thresholds() {
        let quote=Quote{instrument:"AUD_USD".into(),bid:0.999995,ask:1.000005,time:Utc::now()};
        let signal=Signal{instrument:"AUD_USD".into(),side:Side::Buy,delta:0.0,p_t:BUY_P_THRESHOLD*1.05,
            converged_price:1.000052,volatility:0.001,spread_pips:0.1,future_price:1.0001,wedge_ok:true,eligible:true};
        assert!(adaptive_eligible(&signal,&quote,0.0,1.0));
        assert!(!adaptive_eligible(&signal,&quote,-0.15,1.0));
        assert!(adaptive_eligible(&signal,&quote,0.15,1.0));
    }
}

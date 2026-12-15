//! Native Rust residual learner. It observes the original CTT signal inputs,
//! learns pair-specific forward directional returns, and only publishes a
//! bounded threshold overlay after chronological, cost-aware validation.
use anyhow::Result;
use chrono::Utc;
use serde::{Deserialize, Serialize};

use crate::{ctt::{self, Quote, Signal, Side}, store::{ResidualRow, Store}};

pub const HORIZON_SECONDS: i64 = 300;
const FEATURE_COUNT: usize = 42; // 9 base features + all 33 CTT layer signals
const RIDGE_ALPHA: f64 = 20.0;
const MIN_TRAIN: usize = 250;
const MIN_TEST: usize = 100;
const MIN_SELECTED: usize = 30;
// A 70/30 chronological split needs at least 250 rows in the first 70% and
// 100 in the holdout. 350 total is insufficient (it yields only 245 train rows).
const MIN_INDEPENDENT: usize = 358;
const MAX_MODEL_AGE_SECONDS: i64 = 30 * 60;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct AdaptiveModel {
    pub features: Vec<String>,
    pub medians: Vec<f64>,
    pub means: Vec<f64>,
    pub scales: Vec<f64>,
    pub coefficients: Vec<f64>,
    pub intercept: f64,
    pub trained_through_ms: i64,
}

#[derive(Clone, Debug, Default)]
pub struct AdaptiveDecision {
    pub active: bool,
    pub model_id: i64,
    pub prediction_bps: f64,
    pub estimated_cost_bps: f64,
    pub net_edge_bps: f64,
    pub threshold_adjustment: f64,
    pub observations: i64,
    pub matured_observations: i64,
    pub legacy_observations: i64,
    pub independent_samples: i64,
    pub outcome_samples: i64,
    pub outcome_mean_bps: f64,
    pub outcome_hit_rate: f64,
    pub model_status: String,
}

pub fn observe_and_predict(store: &Store, pair: &str, quote: &Quote, prices: &[f64], signal: &Signal, correlation_impact: f64) -> Result<AdaptiveDecision> {
    if prices.len() < 3 || !quote.mid().is_finite() || quote.mid() <= 0.0 {
        return Ok(AdaptiveDecision { model_status: "COLLECTING · insufficient price window".into(), ..Default::default() });
    }
    let n = prices.len() as f64;
    let mean = prices.iter().sum::<f64>() / n;
    let variance = prices.iter().map(|p| (p - mean).powi(2)).sum::<f64>() / n;
    let stddev = variance.sqrt();
    let residual = quote.mid() - signal.converged_price;
    let residual_z = if stddev > 1e-15 { residual / stddev } else { 0.0 };
    let observed_at_ms = quote.time.timestamp_millis();
    let now_ms = Utc::now().timestamp_millis();
    let quote_age = (now_ms - observed_at_ms).abs() / 1000;
    if quote_age > 90 {
        return Ok(AdaptiveDecision { model_status: format!("STALE QUOTE · {quote_age}s · observation skipped"), ..Default::default() });
    }
    let previous = store.latest_residual_state(pair)?;
    if let Some((prev_ms,_)) = &previous {
        if observed_at_ms <= *prev_ms {
            return Ok(AdaptiveDecision { model_status: "OUT-OF-ORDER QUOTE · observation skipped".into(), ..Default::default() });
        }
    }
    let (velocity, acceleration) = if let Some((prev_ms, prev_features)) = previous {
        let dt = ((observed_at_ms - prev_ms) as f64 / 1000.0).max(1e-3);
        let prev_z = prev_features.first().copied().unwrap_or(0.0);
        let prev_velocity = prev_features.get(1).copied().unwrap_or(0.0);
        let v = (residual_z - prev_z) / dt;
        (v, (v - prev_velocity) / dt)
    } else { (0.0, 0.0) };

    // Match the original Python CTT layer diagnostic: exp(-alpha*d) times
    // the temporal-resonance weighted price sum for each of 33 layers.
    let times: Vec<f64> = (0..prices.len()).map(|i| i as f64).collect();
    let layers = ctt::layer_signals(prices, &times);
    let mut features = Vec::with_capacity(FEATURE_COUNT);
    features.extend([
        residual_z,
        velocity,
        acceleration,
        stddev / mean.abs().max(1e-15),
        stddev,
        signal.p_t,
        signal.spread_pips,
        signal.delta,
        if correlation_impact.is_finite() { correlation_impact.clamp(0.0, 1.0) } else { 0.0 },
    ]);
    features.extend(layers);
    if features.len() != FEATURE_COUNT || features.iter().any(|v| !v.is_finite()) {
        return Ok(AdaptiveDecision { model_status: "COLLECTING · invalid feature vector".into(), ..Default::default() });
    }
    let side_sign = if signal.side == Side::Buy { 1.0 } else { -1.0 };
    store.record_residual(pair, observed_at_ms, quote.mid(), side_sign, signal.spread_pips, &features)?;
    store.mature_residuals(now_ms, HORIZON_SECONDS)?;
    let rows = store.residual_training_rows(pair)?;
    let (raw_count, matured_count, legacy_count) = store.residual_counts(pair)?;
    let independent_count = deoverlap(&rows).len() as i64;
    if independent_count >= MIN_INDEPENDENT as i64 {
        let previous_training_count = store.latest_model_sample_count(pair)?;
        let latest = store.latest_adaptive_model(pair, HORIZON_SECONDS)?;
        let existing_schema_is_current = latest.as_ref().and_then(|row| {
            serde_json::from_str::<AdaptiveModel>(&row.4).ok()
        }).map(|model| model.features == feature_names()).unwrap_or(false);
        let schema_needs_rebuild = latest.is_some() && !existing_schema_is_current;
        let no_model_yet = latest.is_none();
        let new_sample_batch = independent_count.saturating_sub(previous_training_count) >= 10;
        if no_model_yet || schema_needs_rebuild || new_sample_batch {
            let (status, model, metrics) = fit_validate(&rows, pair)?;
            store.save_adaptive_model(pair, HORIZON_SECONDS, &status, independent_count,
                &serde_json::to_string(&metrics)?, &serde_json::to_string(&model)?)?;
        }
    }
    let mut decision = infer(store, pair, HORIZON_SECONDS, now_ms, &features, quote, raw_count, independent_count)?;
    decision.observations = raw_count;
    decision.matured_observations = matured_count;
    decision.legacy_observations = legacy_count;
    decision.independent_samples = independent_count;
    Ok(decision)
}

fn infer(store: &Store, pair: &str, horizon: i64, now_ms: i64, features: &[f64], quote: &Quote, observations: i64, independent_samples: i64) -> Result<AdaptiveDecision> {
    let Some((model_id, status, _created_ms, metrics_json, model_json)) = store.latest_adaptive_model(pair, horizon)? else {
        return Ok(AdaptiveDecision { observations, independent_samples, model_status: format!("COLLECTING · {independent_samples}/{} independent", MIN_INDEPENDENT), ..Default::default() });
    };
    if status != "ADAPTIVE_ACTIVE" {
        return Ok(AdaptiveDecision { model_id, observations, independent_samples, model_status: format!("{status} · {independent_samples}/{} independent", MIN_INDEPENDENT), ..Default::default() });
    }
    let model: AdaptiveModel = serde_json::from_str(&model_json)?;
    // Feature semantics changed in 0.3.10: the former constant 1.0 fallback
    // is now a measured CTT cross-pair correlation impact. Never apply a model
    // trained with the old constant feature as though it used measured data.
    if model.features != feature_names() {
        return Ok(AdaptiveDecision { model_id, observations, independent_samples,
            model_status: "MODEL FEATURE VERSION MISMATCH · retraining required".into(), ..Default::default() });
    }
    if model.trained_through_ms <= 0 || now_ms - model.trained_through_ms > MAX_MODEL_AGE_SECONDS * 1000 {
        return Ok(AdaptiveDecision { model_id, observations, independent_samples, model_status: format!("STALE · {independent_samples}/{} independent", MIN_INDEPENDENT), ..Default::default() });
    }
    if model.coefficients.len() != FEATURE_COUNT || model.means.len() != FEATURE_COUNT
        || model.scales.len() != FEATURE_COUNT || model.medians.len() != FEATURE_COUNT {
        return Ok(AdaptiveDecision { model_id, observations, independent_samples, model_status: "INVALID MODEL · original CTT thresholds retained".into(), ..Default::default() });
    }
    let prediction = predict(features, &model.medians, &model.means, &model.scales, &model.coefficients, model.intercept);
    let spread_bps = (quote.spread_pips() * ctt::pip_size(pair) / quote.mid() * 10_000.0).clamp(0.0, 20.0);
    let estimated_cost_bps = spread_bps + 0.10;
    let net_edge_bps = prediction - estimated_cost_bps;
    // Realized broker outcomes provide a second, slower feedback channel. They
    // cannot activate an unvalidated residual model, but they can temper its
    // threshold overlay after at least ten closed trades for this pair.
    let (outcome_samples, outcome_mean_bps, outcome_hit_rate) = store.trade_outcome_stats(pair)?;
    let outcome_adjustment = if outcome_samples >= 10 {
        (outcome_mean_bps.tanh() * 0.025 + (outcome_hit_rate - 0.5) * 0.10).clamp(-0.05, 0.05)
    } else { 0.0 };
    let adjustment = (net_edge_bps.tanh() * 0.12 + outcome_adjustment).clamp(-0.15, 0.15);
    let metrics: Metrics = serde_json::from_str(&metrics_json).unwrap_or(Metrics {
        skill: 0.0, directional_accuracy: 0.0, net_mean_bps: 0.0, net_hit_rate: 0.0,
        selected_count: 0, first_half_net_bps: 0.0, second_half_net_bps: 0.0,
    });
    Ok(AdaptiveDecision {
        active: true, model_id, prediction_bps: prediction, estimated_cost_bps, net_edge_bps,
        threshold_adjustment: adjustment, observations, matured_observations: 0, independent_samples, outcome_samples, outcome_mean_bps, outcome_hit_rate,
        model_status: format!("ACTIVE · skill {:.3} · accuracy {:.1}% · independent {} · closed trades {}", metrics.skill, metrics.directional_accuracy * 100.0, independent_samples, outcome_samples),
        ..Default::default()
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Metrics {
    skill: f64,
    directional_accuracy: f64,
    net_mean_bps: f64,
    net_hit_rate: f64,
    selected_count: usize,
    first_half_net_bps: f64,
    second_half_net_bps: f64,
}

fn fit_validate(rows: &[ResidualRow], pair: &str) -> Result<(String, AdaptiveModel, Metrics)> {
    // De-overlap forward labels: adjacent observations inside the same 5-minute
    // outcome window are not treated as independent evidence.
    let independent = deoverlap(rows);
    let split = independent.len() * 70 / 100;
    let test_start = independent.get(split).map(|r| r.observed_at_ms).unwrap_or(i64::MAX);
    let train: Vec<_> = independent[..split].iter()
        .filter(|r| r.observed_at_ms + HORIZON_SECONDS * 1000 <= test_start)
        .cloned().collect();
    let test = &independent[split..];
    let empty_metrics = Metrics { skill: 0.0, directional_accuracy: 0.0, net_mean_bps: 0.0,
        net_hit_rate: 0.0, selected_count: 0, first_half_net_bps: 0.0, second_half_net_bps: 0.0 };
    if train.len() < MIN_TRAIN || test.len() < MIN_TEST {
        return Ok(("RESEARCH_ONLY".into(), AdaptiveModel::default(), empty_metrics));
    }
    let (medians, means, scales) = normalization(&train);
    let (beta, intercept) = ridge_fit(&train, &medians, &means, &scales)?;
    let predictions: Vec<f64> = test.iter().map(|r| predict(&r.features, &medians, &means, &scales, &beta, intercept)).collect();
    let actual: Vec<f64> = test.iter().map(|r| r.target_bps).collect();
    let y_mean = train.iter().map(|r| r.target_bps).sum::<f64>() / train.len() as f64;
    let model_mse = actual.iter().zip(&predictions).map(|(y,p)|(y-p).powi(2)).sum::<f64>() / actual.len() as f64;
    let baseline_mse = actual.iter().map(|y|(y-y_mean).powi(2)).sum::<f64>() / actual.len() as f64;
    let skill = if baseline_mse > 1e-15 { 1.0 - model_mse / baseline_mse } else { 0.0 };
    let directional: Vec<bool> = predictions.iter().zip(&actual).filter(|(_,y)| y.abs() > 1e-9)
        .map(|(p,y)| p.signum() == y.signum()).collect();
    let directional_accuracy = if directional.is_empty() { 0.0 } else { directional.iter().filter(|v| **v).count() as f64 / directional.len() as f64 };
    let mut selected = Vec::new();
    let half = test.len() / 2;
    let mut first = Vec::new(); let mut second = Vec::new();
    for (i, row) in test.iter().enumerate() {
        let spread_bps = (row.spread_pips * ctt::pip_size(pair) / row.mid * 10_000.0).clamp(0.0, 20.0);
        let cost = spread_bps + 0.10;
        let net = row.target_bps - cost;
        if predictions[i] > cost {
            selected.push(net);
            if i < half { first.push(net); } else { second.push(net); }
        }
    }
    let mean_or_zero = |v: &[f64]| if v.is_empty() { 0.0 } else { v.iter().sum::<f64>() / v.len() as f64 };
    let net_mean_bps = mean_or_zero(&selected);
    let net_hit_rate = if selected.is_empty() { 0.0 } else { selected.iter().filter(|v| **v > 0.0).count() as f64 / selected.len() as f64 };
    let first_half_net_bps = mean_or_zero(&first);
    let second_half_net_bps = mean_or_zero(&second);
    let metrics = Metrics { skill, directional_accuracy, net_mean_bps, net_hit_rate,
        selected_count: selected.len(), first_half_net_bps, second_half_net_bps };
    let active = skill >= 0.05 && directional_accuracy >= 0.55 && selected.len() >= MIN_SELECTED
        && net_mean_bps >= 0.15 && net_hit_rate >= 0.55
        && first.len() >= 10 && second.len() >= 10 && first_half_net_bps > 0.0 && second_half_net_bps > 0.0;

    // Refit after untouched chronological validation; this is the model used for
    // inference, while activation still depends only on the holdout metrics above.
    let (all_medians, all_means, all_scales) = normalization(&independent);
    let (all_beta, all_intercept) = ridge_fit(&independent, &all_medians, &all_means, &all_scales)?;
    let model = AdaptiveModel {
        features: feature_names(), medians: all_medians, means: all_means, scales: all_scales,
        coefficients: all_beta, intercept: all_intercept,
        trained_through_ms: independent.last().map(|r| r.observed_at_ms).unwrap_or_default(),
    };
    Ok((if active { "ADAPTIVE_ACTIVE" } else { "RESEARCH_ONLY" }.into(), model, metrics))
}

fn deoverlap(rows: &[ResidualRow]) -> Vec<ResidualRow> {
    let mut independent = Vec::new();
    let mut last_ms = i64::MIN / 2;
    for row in rows {
        if row.observed_at_ms - last_ms >= HORIZON_SECONDS * 1000 {
            independent.push(row.clone());
            last_ms = row.observed_at_ms;
        }
    }
    independent
}

fn feature_names() -> Vec<String> {
    let mut v = ["residual_z", "velocity", "acceleration", "volatility", "stddev", "p_t", "spread_pips", "delta", "ctt_correlation_impact"]
        .iter().map(|s| s.to_string()).collect::<Vec<_>>();
    v.extend((1..=33).map(|n| format!("layer_{n:02}")));
    v
}

fn normalization(rows: &[ResidualRow]) -> (Vec<f64>, Vec<f64>, Vec<f64>) {
    let mut medians = vec![0.0; FEATURE_COUNT];
    let mut means = vec![0.0; FEATURE_COUNT];
    let mut scales = vec![1.0; FEATURE_COUNT];
    for j in 0..FEATURE_COUNT {
        let mut col: Vec<f64> = rows.iter().filter_map(|r| r.features.get(j).copied()).filter(|x| x.is_finite()).collect();
        if col.is_empty() { continue; }
        col.sort_by(|a,b| a.total_cmp(b));
        medians[j] = col[col.len()/2];
        means[j] = col.iter().sum::<f64>() / col.len() as f64;
        let variance = col.iter().map(|x|(x-means[j]).powi(2)).sum::<f64>() / col.len() as f64;
        let sd = variance.sqrt();
        scales[j] = if sd > 1e-12 { sd } else { 1.0 };
    }
    (medians, means, scales)
}

fn ridge_fit(rows: &[ResidualRow], medians: &[f64], means: &[f64], scales: &[f64]) -> Result<(Vec<f64>, f64)> {
    let n = FEATURE_COUNT;
    let mut gram = vec![vec![0.0; n]; n];
    let mut rhs = vec![0.0; n];
    let intercept = rows.iter().map(|r| r.target_bps).sum::<f64>() / rows.len() as f64;
    for row in rows {
        let z: Vec<f64> = (0..n).map(|j| {
            let x = row.features.get(j).copied().filter(|v| v.is_finite()).unwrap_or(medians[j]);
            (x - means[j]) / scales[j]
        }).collect();
        let y = row.target_bps - intercept;
        for i in 0..n { rhs[i] += z[i] * y; for j in 0..n { gram[i][j] += z[i] * z[j]; } }
    }
    for i in 0..n { gram[i][i] += RIDGE_ALPHA; }
    let beta = solve_linear(gram, rhs)?;
    Ok((beta, intercept))
}

fn solve_linear(mut a: Vec<Vec<f64>>, mut b: Vec<f64>) -> Result<Vec<f64>> {
    let n = b.len();
    for i in 0..n {
        let mut pivot = i;
        for r in (i+1)..n { if a[r][i].abs() > a[pivot][i].abs() { pivot = r; } }
        anyhow::ensure!(a[pivot][i].abs() > 1e-14, "singular ridge regression matrix");
        a.swap(i, pivot); b.swap(i, pivot);
        let divisor = a[i][i];
        for c in i..n { a[i][c] /= divisor; } b[i] /= divisor;
        for r in 0..n { if r != i { let factor = a[r][i]; if factor != 0.0 { for c in i..n { a[r][c] -= factor*a[i][c]; } b[r] -= factor*b[i]; } } }
    }
    Ok(b)
}

fn predict(features: &[f64], medians: &[f64], means: &[f64], scales: &[f64], beta: &[f64], intercept: f64) -> f64 {
    let mut p = intercept;
    for j in 0..FEATURE_COUNT {
        let x = features.get(j).copied().filter(|v| v.is_finite()).unwrap_or(medians[j]);
        p += ((x - means[j]) / scales[j]) * beta[j];
    }
    p.clamp(-3.0, 3.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ridge_solver_recovers_known_solution() {
        let a = vec![vec![4.0, 1.0], vec![1.0, 3.0]];
        let x = solve_linear(a, vec![9.0, 7.0]).unwrap();
        assert!((x[0] - 1.8181818181).abs() < 1e-8);
        assert!((x[1] - 1.7272727272).abs() < 1e-8);
    }
    #[test]
    fn feature_schema_has_nine_core_and_thirty_three_layer_inputs() {
        assert_eq!(feature_names().len(), FEATURE_COUNT);
    }
    #[test]
    fn minimum_sample_count_fills_both_chronological_partitions() {
        assert_eq!(MIN_INDEPENDENT * 70 / 100, MIN_TRAIN);
        assert!(MIN_INDEPENDENT - MIN_INDEPENDENT * 70 / 100 >= MIN_TEST);
    }
}

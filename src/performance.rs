//! Persistent strategy-performance guard calculations.
//!
//! Only broker-confirmed outcomes belonging to this CTT engine are supplied
//! by Store. Manual/external broker trades are excluded from these statistics.

use std::collections::HashMap;

#[derive(Clone, Debug, Default)]
pub struct PerformanceStats {
    pub samples: usize,
    pub wins: usize,
    pub net: f64,
    pub gross_profit: f64,
    pub gross_loss: f64,
    pub profit_factor: f64,
    pub win_rate: f64,
    pub expectancy: f64,
    pub max_drawdown: f64,
    pub previous_half_net: f64,
    pub recent_half_net: f64,
    pub last_five_net: f64,
    pub last_ten_net: f64,
}

impl PerformanceStats {
    pub fn from_chronological(values: &[f64]) -> Self {
        let mut result = Self::default();
        let clean: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
        result.samples = clean.len();
        if clean.is_empty() {
            return result;
        }

        let mut equity: f64 = 0.0;
        let mut peak: f64 = 0.0;
        for value in &clean {
            result.net += *value;
            if *value > 0.0 {
                result.wins += 1;
                result.gross_profit += *value;
            } else if *value < 0.0 {
                result.gross_loss += -*value;
            }
            equity += *value;
            peak = peak.max(equity);
            result.max_drawdown = result.max_drawdown.max(peak - equity);
        }

        result.win_rate = result.wins as f64 / result.samples as f64;
        result.expectancy = result.net / result.samples as f64;
        result.profit_factor = if result.gross_loss > 0.0 {
            result.gross_profit / result.gross_loss
        } else if result.gross_profit > 0.0 {
            999.0
        } else {
            0.0
        };

        let split = clean.len() / 2;
        result.previous_half_net = clean[..split].iter().sum();
        result.recent_half_net = clean[split..].iter().sum();
        result.last_five_net = clean.iter().rev().take(5).sum();
        result.last_ten_net = clean.iter().rev().take(10).sum();
        result
    }
}

#[derive(Clone, Debug, Default)]
pub struct GuardState {
    pub paused: bool,
    pub paused_at_ms: Option<i64>,
    pub reason: String,
    pub shadow: PerformanceStats,
}

#[derive(Clone, Debug, Default)]
pub struct PerformanceReport {
    pub portfolio: PerformanceStats,
    pub portfolio_guard: GuardState,
    pub pairs: HashMap<String, PerformanceStats>,
    pub pair_guards: HashMap<String, GuardState>,
    pub session_started_at_ms: i64,
    pub session: PerformanceStats,
    pub session_pairs: HashMap<String, PerformanceStats>,
}

/// A persistent pause requires both negative rolling expectancy and evidence
/// that the latter half of the window has deteriorated. This avoids pausing on
/// a small initial loss cluster or a single isolated losing trade.
pub fn should_pause(stats: &PerformanceStats, minimum_samples: usize, min_profit_factor: f64) -> bool {
    stats.samples >= minimum_samples
        && stats.net < 0.0
        && stats.profit_factor < min_profit_factor
        && stats.recent_half_net < 0.0
        && (stats.previous_half_net > 0.0 || stats.recent_half_net < stats.previous_half_net)
}

/// A pause is released only after new, non-overlapping shadow signals have
/// matured against executable bid/ask quotes. A timer alone cannot re-arm it.
pub fn shadow_recovery_sufficient(
    stats: &PerformanceStats,
    minimum_samples: usize,
    minimum_profit_factor: f64,
    portfolio_scope: bool,
) -> bool {
    stats.samples >= minimum_samples
        && stats.net > 0.0
        && stats.profit_factor >= minimum_profit_factor
        && stats.win_rate >= 0.55
        && (if portfolio_scope { stats.last_ten_net > 0.0 } else { stats.last_five_net > 0.0 })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn early_wins_followed_by_losses_trigger_pair_pause() {
        let mut outcomes = vec![10.0; 10];
        outcomes.extend(vec![-15.0; 10]);
        let stats = PerformanceStats::from_chronological(&outcomes);
        assert!(should_pause(&stats, 20, 0.80));
        assert_eq!(stats.samples, 20);
        assert_eq!(stats.previous_half_net, 100.0);
        assert_eq!(stats.recent_half_net, -150.0);
    }

    #[test]
    fn insufficient_history_does_not_pause() {
        let outcomes = vec![10.0, 10.0, -20.0, -20.0, -20.0];
        let stats = PerformanceStats::from_chronological(&outcomes);
        assert!(!should_pause(&stats, 20, 0.80));
    }

    #[test]
    fn consistent_positive_performance_does_not_pause() {
        let stats = PerformanceStats::from_chronological(&vec![5.0; 30]);
        assert!(!should_pause(&stats, 30, 0.80));
    }

    #[test]
    fn shadow_recovery_requires_fresh_positive_evidence() {
        let not_enough = PerformanceStats::from_chronological(&vec![2.0; 14]);
        assert!(!shadow_recovery_sufficient(&not_enough, 15, 1.10, false));
        let enough = PerformanceStats::from_chronological(&vec![2.0; 15]);
        assert!(shadow_recovery_sufficient(&enough, 15, 1.10, false));
    }
}

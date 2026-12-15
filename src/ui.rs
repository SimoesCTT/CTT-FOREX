use eframe::egui;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

use crate::{
    credentials::{self, OandaCredentials},
    engine::{self, Shared, Snapshot},
};

pub struct CttApp {
    state: Shared,
    stop: Arc<AtomicBool>,
    tab: usize,
    show_credentials: bool,
    account_id: String,
    access_token: String,
    environment: String,
    save_credentials: bool,
    credentials_error: String,
    credentials_saved: bool,
    execution_enabled: Arc<AtomicBool>,
    confirm_practice_execution: bool,
}

impl CttApp {
    pub fn new(_cc: &eframe::CreationContext<'_>, stop: Arc<AtomicBool>) -> Self {
        let state = Arc::new(Mutex::new(Snapshot {
            status: "Waiting for OANDA credentials".into(),
            ..Default::default()
        }));
        let mut app = Self {
            state,
            stop,
            tab: 0,
            show_credentials: true,
            account_id: String::new(),
            access_token: String::new(),
            environment: "practice".into(),
            save_credentials: true,
            credentials_error: String::new(),
            credentials_saved: false,
            execution_enabled: Arc::new(AtomicBool::new(false)),
            confirm_practice_execution: false,
        };

        match credentials::load() {
            Ok(Some(saved)) => {
                app.account_id = saved.account_id;
                app.access_token = saved.access_token;
                app.environment = saved.environment;
                app.credentials_saved = true;
            }
            Ok(None) => {}
            Err(error) => {
                app.credentials_error = format!(
                    "Could not load saved credentials from the OS keyring: {error:#}. Enter them again below."
                );
            }
        }
        app
    }

    fn start_engine(&mut self, credentials: OandaCredentials) {
        self.stop.store(false, Ordering::Relaxed);
        if let Ok(mut snapshot) = self.state.lock() {
            snapshot.status = "Starting OANDA connection".into();
            snapshot.connected = false;
        }
        let state = self.state.clone();
        let stop = self.stop.clone();
        let execution_enabled = self.execution_enabled.clone();
        std::thread::Builder::new()
            .name("ctt-engine".into())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build();
                match runtime {
                    Ok(runtime) => runtime.block_on(engine::run_gui_worker(state.clone(), stop, credentials, execution_enabled)),
                    Err(error) => {
                        if let Ok(mut snapshot) = state.lock() {
                            snapshot.status = format!("Runtime error: {error}");
                        }
                    }
                }
            })
            .expect("spawn engine");
    }

    fn credentials_screen(&mut self, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.vertical_centered(|ui| {
                ui.add_space(48.0);
                ui.heading("Connect to OANDA");
                ui.label("Enter your broker credentials to start CTT-FOREX.");
                ui.add_space(20.0);
            });

            ui.set_max_width(620.0);
            ui.label("OANDA environment");
            ui.horizontal(|ui| {
                ui.selectable_value(&mut self.environment, "practice".into(), "Practice (recommended)");
                ui.selectable_value(&mut self.environment, "live".into(), "Live");
            });
            ui.add_space(12.0);

            ui.label("Account ID");
            ui.add(
                egui::TextEdit::singleline(&mut self.account_id)
                    .hint_text("Your OANDA account ID")
                    .desired_width(f32::INFINITY),
            );
            ui.add_space(10.0);

            ui.label("Personal access token");
            ui.add(
                egui::TextEdit::singleline(&mut self.access_token)
                    .password(true)
                    .hint_text("Paste your OANDA API access token")
                    .desired_width(f32::INFINITY),
            );
            ui.add_space(12.0);

            ui.checkbox(&mut self.save_credentials, "Save credentials securely on this device");
            if self.credentials_saved {
                ui.label(egui::RichText::new("Saved OANDA credentials were found in your OS keyring. You can update them here.").small().color(egui::Color32::LIGHT_GREEN));
                if ui.small_button("Forget saved credentials").clicked() {
                    match credentials::clear() {
                        Ok(()) => {
                            self.credentials_saved = false;
                            self.account_id.clear();
                            self.access_token.clear();
                            self.environment = "practice".into();
                            self.credentials_error.clear();
                        }
                        Err(error) => self.credentials_error = format!("Could not remove saved credentials: {error:#}"),
                    }
                }
            }
            ui.label(
                egui::RichText::new(
                    "Saved in your desktop operating system's credential store (keyring), not in the project folder or .env file.",
                )
                .small()
                .weak(),
            );
            ui.add_space(18.0);

            if !self.credentials_error.is_empty() {
                ui.colored_label(egui::Color32::LIGHT_RED, &self.credentials_error);
                ui.add_space(8.0);
            }

            let mut connect = false;
            let mut save_and_connect = false;
            ui.horizontal(|ui| {
                if ui.button("Connect").clicked() {
                    connect = true;
                }
                if self.save_credentials && ui.button("Save and connect").clicked() {
                    save_and_connect = true;
                }
            });

            if connect || save_and_connect {
                let credentials = OandaCredentials {
                    account_id: self.account_id.trim().to_string(),
                    access_token: self.access_token.trim().to_string(),
                    environment: self.environment.clone(),
                };
                match credentials.validate() {
                    Ok(()) => {
                        if save_and_connect {
                            match credentials::save(&credentials) {
                                Ok(()) => self.credentials_saved = true,
                                Err(error) => {
                                    self.credentials_error = format!(
                                        "Could not save credentials securely: {error:#}. Use Connect for this session only, or check that your desktop keyring is unlocked."
                                    );
                                    return;
                                }
                            }
                        }
                        self.credentials_error.clear();
                        self.execution_enabled.store(false, Ordering::Release);
                        self.environment = credentials.environment.clone();
                        self.show_credentials = false;
                        self.start_engine(credentials);
                    }
                    Err(error) => self.credentials_error = error.to_string(),
                }
            }

            ui.add_space(18.0);
            ui.separator();
            ui.colored_label(
                egui::Color32::YELLOW,
                "Trading remains disabled by default. Use Practice first; do not enable live execution until all risk and exit controls have been validated.",
            );
        });
    }
}

impl eframe::App for CttApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        ctx.request_repaint_after(std::time::Duration::from_secs(1));
        if self.show_credentials {
            self.credentials_screen(ctx);
            return;
        }

        let snapshot = self.state.lock().map(|state| state.clone()).unwrap_or_default();
        if self.confirm_practice_execution {
            egui::Window::new("Confirm Practice trading")
                .collapsible(false)
                .resizable(false)
                .show(ctx, |ui| {
                    ui.label("This will allow the engine to submit real market orders to your OANDA PRACTICE account automatically when a triangle and CTT signal both pass their gates.");
                    ui.separator();
                    ui.label("Practice safeguards: no daily trade quota or arbitrary position-count cap; no new entry while that pair already has an open OANDA trade; per-entry sizing uses the attached stop distance, live currency conversion, available margin and OANDA instrument limits. Portfolio stop-risk is capped at 2% of balance by default, and net/gross currency exposure limits are checked before every order.");
                    ui.label("Each entry requests broker-side stop-loss and take-profit orders. Residual AI is native Rust and only adjusts original CTT thresholds after pair-specific validation. Transactions are reconciled before and after order submission; general attached-order modification/trailing logic remains incomplete.");
                    ui.colored_label(egui::Color32::YELLOW, "Practice only. Do not use this control with a Live account. Disarming stops new entries; it does not close existing positions.");
                    ui.horizontal(|ui| {
                        if ui.button("Arm Practice execution").clicked() {
                            let connected_now = self.state.lock().map(|state| state.connected).unwrap_or(false);
                            if self.environment == "practice" && connected_now && !self.stop.load(Ordering::Relaxed) {
                                self.execution_enabled.store(true, Ordering::Release);
                            }
                            self.confirm_practice_execution = false;
                        }
                        if ui.button("Cancel").clicked() {
                            self.confirm_practice_execution = false;
                        }
                    });
                });
        }
        egui::TopBottomPanel::top("header").show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.heading("CTT-FOREX");
                ui.label("Temporal Resonance Trading System");
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    ui.colored_label(
                        if snapshot.connected { egui::Color32::LIGHT_GREEN } else { egui::Color32::LIGHT_RED },
                        if snapshot.connected { "● CONNECTED" } else { "● DISCONNECTED" },
                    );
                    ui.label(&snapshot.mode);
                });
            });
            ui.horizontal(|ui| {
                metric(ui, "ACCOUNT BALANCE", format!("{:.2} {}", snapshot.balance, snapshot.currency));
                metric(ui, "OPEN POSITIONS", snapshot.open_positions.to_string());
                metric(ui, "PORTFOLIO STOP RISK", if snapshot.portfolio_risk_complete { format!("{:.2} / {:.2} {}", snapshot.portfolio_stop_risk, snapshot.portfolio_stop_risk_limit, snapshot.currency) } else { "UNKNOWN · entries blocked".into() });
                metric(ui, "UNREALIZED P/L", format!("{:.2} {}", snapshot.unrealized_pl, snapshot.currency));
                metric(ui, "TRADES TODAY", snapshot.trades_today.to_string());
                metric(ui, "ENGINE CYCLES", snapshot.ticks.to_string());
                metric(ui, "RECOVERABLE ERRORS", snapshot.errors.to_string());
                metric(ui, "AI ACTIVE MODELS", snapshot.ai_active_models.to_string());
            });
            ui.horizontal(|ui| {
                if self.environment == "practice" {
                    if self.execution_enabled.load(Ordering::Acquire) {
                        ui.colored_label(egui::Color32::LIGHT_GREEN, "PRACTICE EXECUTION ARMED");
                        if ui.button("Disarm new entries").clicked() {
                            self.execution_enabled.store(false, Ordering::Release);
                        }
                    } else {
                        ui.colored_label(egui::Color32::YELLOW, "SIGNAL ONLY · NO ORDERS");
                        if ui.add_enabled(snapshot.connected && !self.stop.load(Ordering::Relaxed), egui::Button::new("Enable Practice orders…")).clicked() {
                            self.confirm_practice_execution = true;
                        }
                    }
                } else {
                    ui.colored_label(egui::Color32::YELLOW, "LIVE ACCOUNT · EXECUTION LOCKED IN DESKTOP GUI");
                }
            });
        });

        egui::TopBottomPanel::bottom("status").show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.label("ENGINE");
                ui.label(&snapshot.status);
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.button("Stop engine").clicked() {
                        self.execution_enabled.store(false, Ordering::Release);
                        self.stop.store(true, Ordering::Relaxed);
                    }
                    ui.label(format!("Last cycle: {}", snapshot.last_cycle));
                });
            });
        });

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.horizontal(|ui| {
                for (index, name) in [
                    "Overview",
                    "Triangular geometry",
                    "CTT signals",
                    "Broker intelligence",
                    "Residual AI",
                    "Execution safeguards",
                    "Performance guard",
                ]
                .iter()
                .enumerate()
                {
                    if ui.selectable_label(self.tab == index, *name).clicked() {
                        self.tab = index;
                    }
                }
            });
            ui.separator();

            match self.tab {
                0 => {
                    ui.heading("Live market overview");
                    ui.label(format!(
                        "Broker-confirmed open positions: {} · Unrealized P/L: {:.2} {}",
                        snapshot.open_positions, snapshot.unrealized_pl, snapshot.currency
                    ));
                    if !snapshot.last_order.is_empty() {
                        ui.label(format!("Latest execution: {}", snapshot.last_order));
                    }
                    ui.label(format!("Strategy performance: {}", snapshot.performance_summary));
                    egui::Grid::new("quotes").striped(true).show(ui, |ui| {
                        for heading in ["Instrument", "Bid", "Ask", "Spread (pips)"] {
                            ui.strong(heading);
                        }
                        ui.end_row();
                        for pair in crate::ctt::PAIRS {
                            if let Some(quote) = snapshot.quotes.get(pair) {
                                ui.label(pair);
                                ui.monospace(format!("{:.5}", quote.bid));
                                ui.monospace(format!("{:.5}", quote.ask));
                                ui.label(format!("{:.2}", quote.spread_pips()));
                                ui.end_row();
                            }
                        }
                    });
                }
                1 => {
                    ui.heading("Original CTT triangular consistency");
                    ui.label("Δtri = |(Pbase × Pquote) / Pcross − 1| < 0.0080");
                    for triangle in &snapshot.triangles {
                        ui.group(|ui| {
                            ui.horizontal(|ui| {
                                ui.strong(&triangle.name);
                                ui.colored_label(
                                    if triangle.consistent { egui::Color32::LIGHT_GREEN } else { egui::Color32::LIGHT_RED },
                                    if triangle.consistent { "CONSISTENT · PASSES GATE" } else { "OUTSIDE THRESHOLD" },
                                );
                            });
                            ui.label(format!(
                                "Implied cross: {:.6}   Direct cross: {:.6}   Deviation: {:.5}%",
                                triangle.implied_cross, triangle.direct_cross, triangle.deviation * 100.0
                            ));
                        });
                    }
                }
                2 => {
                    ui.heading("33-layer CTT signal engine");
                    egui::Grid::new("signals").striped(true).show(ui, |ui| {
                        for heading in ["Pair", "Side", "P(t)", "Delta", "Converged", "Spread", "Eligible"] {
                            ui.strong(heading);
                        }
                        ui.end_row();
                        for signal in &snapshot.signals {
                            ui.label(&signal.instrument);
                            ui.label(format!("{:?}", signal.side));
                            ui.label(format!("{:.5}", signal.p_t));
                            ui.label(format!("{:.4}", signal.delta));
                            ui.label(format!("{:.5}", signal.converged_price));
                            ui.label(format!("{:.2}", signal.spread_pips));
                            ui.colored_label(
                                if signal.eligible { egui::Color32::LIGHT_GREEN } else { egui::Color32::GRAY },
                                if signal.eligible { "YES" } else { "NO" },
                            );
                            ui.end_row();
                        }
                    });
                }
                3 => {
                    ui.heading("Adversarial broker execution fingerprint");
                    ui.label(format!("Persisted execution samples: {}", snapshot.execution_samples));
                    egui::Grid::new("broker-intel").striped(true).show(ui, |ui| {
                        ui.strong("Direction");
                        ui.strong("Mean adverse slippage (pips)");
                        ui.strong("Mean order latency (ms)");
                        ui.end_row();
                        ui.label("BUY");
                        ui.label(format!("{:.4}", snapshot.buy_slippage));
                        ui.label(format!("{:.1}", snapshot.buy_latency));
                        ui.end_row();
                        ui.label("SELL");
                        ui.label(format!("{:.4}", snapshot.sell_slippage));
                        ui.label(format!("{:.1}", snapshot.sell_latency));
                        ui.end_row();
                    });
                    ui.separator();
                    ui.label("Slippage is signed from the executable side: BUY fill minus ask; SELL bid minus fill. Positive values indicate adverse execution.");
                    ui.label("Directional differences are descriptive until enough samples exist; no broker misconduct conclusion is inferred from a small sample.");
                }
                4 => {
                    ui.heading("Native residual-based adaptive intelligence");
                    ui.label(format!("Persisted residual observations: {} · Active pair models: {}", snapshot.residual_observations, snapshot.ai_active_models));
                    ui.label("Each pair is trained independently on 5-minute side-adjusted forward returns. Raw feature observations are collected each market cycle; labels mature from the independent quote tape, not from the next residual row. The model uses residual z-score, velocity, acceleration, volatility, standard deviation, P(t), spread, delta, measured cross-pair CTT correlation impact and all 33 CTT layer signals. Actual broker-confirmed closed-trade P/L tempers the policy after ten outcomes for a pair.");
                    ui.label("Pair status reports all raw observations, legacy rows excluded from measured-correlation training, current-schema forward-labelled observations and non-overlapping independent samples separately. Activation requires chronological holdout skill, directional accuracy, spread/slippage-adjusted positive edge, hit-rate and positive results in both holdout halves. Until validation passes, original CTT thresholds are unchanged.");
                    ui.separator();
                    egui::Grid::new("residual-ai-pairs").striped(true).show(ui, |ui| {
                        ui.strong("Pair"); ui.strong("Model / learning state"); ui.end_row();
                        for pair in crate::ctt::PAIRS {
                            ui.label(pair);
                            ui.label(snapshot.ai_pairs.get(pair).map(String::as_str).unwrap_or("COLLECTING · no observation yet"));
                            ui.end_row();
                        }
                    });
                    ui.separator();
                    ui.label("AI may adjust only the original P(t) and convergence thresholds by at most ±15%. It cannot bypass triangle, spread, wedge, future-price, quote freshness, position sizing, margin, or broker-side stop/target controls.");
                    ui.label("No Python runtime or sidecar process is used. Residual observations, model versions, broker transactions and trade outcomes are persisted in namespaced rust_* tables. Compatible legacy Python residual/layer and trade-close history is imported once; original Python audit tables remain untouched. Older Rust residual rows with the former constant correlation feature remain visible as legacy history but are excluded from current-schema model training.");
                }
                5 => {
                    ui.heading("Operational safeguards");
                    for line in [
                        "Desktop execution is OFF by default and can only be armed for an OANDA Practice account.",
                        "Live-account execution remains locked in this build; the desktop arm is explicitly for OANDA Practice orders.",
                        "Disarming prevents new entries; broker-side stop-loss/take-profit orders remain attached to existing trades.",
                        "Every entry is gated by its original triangular consistency check and CTT signal eligibility.",
                        "OANDA orders request FOK execution and broker-side stop-loss / take-profit on fill.",
                        "No fixed daily trade quota and no account-wide concurrent-position count cap.",
                        "No additional trade is opened for a pair while OANDA reports an existing open trade in that pair. The episode gate also prevents repeat entries in an unchanged signal episode.",
                        "SQLite WAL journal persists ticks, triangle checks, signals, events and fill/slippage observations.",
                        "Broker open positions are refreshed every cycle for account visibility and unrealized P&L.",
                        "Order units are calculated dynamically from account balance and the actual entry-to-stop distance; available margin and OANDA instrument limits also constrain the size. Default per-entry stop-risk budget is 0.05% of balance.",
                        "Aggregate open-trade stop-risk is capped at 2% of balance by default. Currency net and gross exposure are checked before each entry; a position with missing/invalid protective-stop metadata makes portfolio risk unknown and blocks new entries.",
                        "Position sizing converts quote-currency stop risk into the account currency using the live FX pair graph and constrains notional size using OANDA marginAvailable and instrument-specific marginRate/maximumOrderUnits.",
                        "Broker transaction updates are reconciled both before and after order submissions. Unresolved close transactions remain pending rather than being silently marked processed.",
                        "HTTP failures trigger retry/backoff; broker API failure is never interpreted as an empty position book.",
                        "The service handles SIGINT/SIGTERM and should be supervised by systemd or another process manager.",
                    ] {
                        ui.label(format!("• {line}"));
                    }
                    ui.separator();
                    ui.colored_label(
                        egui::Color32::YELLOW,
                        "Important: entries are actual OANDA Practice market orders with broker-side SL/TP. Portfolio stop-risk and currency exposure gates are now enforced. Broker-side protection remains active after disarming. General attached-order modification/trailing logic is still incomplete; do not use this build for Live funds.",
                    );
                }
                _ => {
                    ui.heading("Rolling strategy performance and regime guard");
                    ui.label(&snapshot.performance_summary);
                    ui.label(&snapshot.session_summary);
                    if snapshot.performance_paused {
                        ui.colored_label(egui::Color32::LIGHT_RED, "PORTFOLIO ENTRY PAUSE ACTIVE · existing broker-side SL/TP remains in place");
                    } else {
                        ui.colored_label(egui::Color32::LIGHT_GREEN, "PORTFOLIO GUARD NOT PAUSED · pair-specific pauses are shown below");
                    }
                    ui.label("The monitor uses broker-confirmed, CTT-owned closed trades only. Pair windows use the latest 20 outcomes; the portfolio window uses the latest 30. It shows early-half versus recent-half net P/L so a winning start followed by deterioration is visible. CURRENT RUN is measured from this engine process start; rolling guard windows persist across restarts. A guard requires negative net P/L, profit factor below 0.80, and a deteriorating latter half. Manual/external trades are excluded.");
                    ui.label("A paused scope records eligible CTT signals as non-executed shadow trades using the same rounded broker-side stop/target prices and one-day / unprofitable-timeout policy. Recovery requires fresh, non-overlapping simulated trade outcomes settled from executable bid/ask quotes: at least 15 per pair or 30 portfolio entry-time buckets, positive net return, profit factor at least 1.10, win rate at least 55%, and a positive recent tail. The shadow replay includes quoted spread through executable bid/ask but does not reproduce live order slippage, financing or every broker fee; it is a recovery filter, not proof of profitability. Time alone never re-enables entries.");
                    ui.separator();
                    egui::Grid::new("performance-guard-pairs").striped(true).show(ui, |ui| {
                        ui.strong("Pair");
                        ui.strong("Rolling performance / guard");
                        ui.end_row();
                        for pair in crate::ctt::PAIRS {
                            ui.label(pair);
                            ui.label(snapshot.performance_pairs.get(pair).map(String::as_str).unwrap_or("COLLECTING · no CTT close outcomes yet"));
                            ui.end_row();
                        }
                    });
                    ui.separator();
                    ui.label("This guard blocks new entries only. It does not close, reverse, resize, or modify existing broker trades. The original CTT signal logic remains unchanged. Performance history and pause state persist in SQLite across application restarts.");
                }
            }
        });
    }

    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        self.execution_enabled.store(false, Ordering::Release);
        self.stop.store(true, Ordering::Relaxed);
    }
}

fn metric(ui: &mut egui::Ui, label: &str, value: String) {
    ui.group(|ui| {
        ui.label(egui::RichText::new(label).small().weak());
        ui.heading(value);
    });
}

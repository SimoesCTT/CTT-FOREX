mod broker;
mod ctt;
mod credentials;
mod engine;
mod performance;
mod residual_ai;
mod store;
mod ui;

use anyhow::Result;
use std::{env, path::{Path, PathBuf}, sync::{Arc, atomic::{AtomicBool, Ordering}}, thread};
use tracing_subscriber::EnvFilter;

fn main() -> Result<()> {
    let root = locate_project_root()?;
    env::set_current_dir(&root)?;
    let _ = dotenvy::from_path(root.join(".env"));
    tracing_subscriber::fmt().with_env_filter(EnvFilter::from_default_env().add_directive("ctt_forex=info".parse()?)).init();
    let stop = Arc::new(AtomicBool::new(false));
    if env::args().any(|a| a == "--service") {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
        let service_stop = stop.clone();
        rt.block_on(async move {
            let worker = tokio::spawn(engine::run_service(service_stop.clone()));
            shutdown_signal().await;
            service_stop.store(true, Ordering::Relaxed);
            worker.await??;
            Ok::<(), anyhow::Error>(())
        })?;
        return Ok(());
    }
    let stop_gui = stop.clone();
    ctrlc_guard(stop_gui);
    let options = eframe::NativeOptions { viewport: eframe::egui::ViewportBuilder::default().with_inner_size([1440.0, 900.0]).with_min_inner_size([1000.0, 700.0]), ..Default::default() };
    eframe::run_native("CTT-FOREX | Temporal Resonance", options, Box::new(|cc| Ok(Box::new(ui::CttApp::new(cc, stop)))))
        .map_err(|e| anyhow::anyhow!("GUI error: {e}"))
}
fn locate_project_root() -> Result<PathBuf> {
    let valid = |path: &Path| path.join("Cargo.toml").is_file()
        && path.join("src/main.rs").is_file()
       ;
    if let Ok(explicit) = env::var("CTT_PROJECT_DIR") {
        let path = PathBuf::from(explicit);
        anyhow::ensure!(valid(&path), "CTT_PROJECT_DIR does not point to a CTT-FOREX Rust project");
        return Ok(path.canonicalize()?);
    }
    if let Ok(executable) = env::current_exe() {
        for ancestor in executable.ancestors() {
            if valid(ancestor) { return Ok(ancestor.canonicalize()?); }
        }
    }
    let current = env::current_dir()?;
    for ancestor in current.ancestors() {
        if valid(ancestor) { return Ok(ancestor.canonicalize()?); }
    }
    anyhow::bail!("Could not locate the CTT-FOREX project root. Launch the built desktop executable from the project or set CTT_PROJECT_DIR.")
}

fn ctrlc_guard(stop: Arc<AtomicBool>) {
    let _ = thread::Builder::new().name("ctt-shutdown-listener".into()).spawn(move || {
        let _ = ctrlc::set_handler(move || { stop.store(true, Ordering::Relaxed); });
    });
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = match signal(SignalKind::terminate()) { Ok(s) => s, Err(_) => { let _ = tokio::signal::ctrl_c().await; return; } };
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
    }
    #[cfg(not(unix))]
    { let _ = tokio::signal::ctrl_c().await; }
}

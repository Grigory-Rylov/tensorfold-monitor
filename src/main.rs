mod app;
mod config;
mod db;
mod prom;
mod server;

use anyhow::Result;
use std::sync::Arc;

pub fn now_epoch() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut config_path = "config.yaml".to_string();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" | "-c" => {
                config_path = args.next().unwrap_or_else(|| config_path.clone());
            }
            "--help" | "-h" => {
                println!("usage: tensorfold-monitor [--config PATH]");
                return Ok(());
            }
            other => anyhow::bail!("unknown argument: {other}"),
        }
    }

    let cfg = config::Config::load(&config_path)?;
    let store = Arc::new(db::Store::open(&cfg.db_path)?);
    let mon = app::Monitor::new(cfg.clone(), store);

    tokio::spawn(mon.clone().scraper_loop());
    tokio::spawn(mon.clone().prune_loop());
    mon.clone().spawn_tailer();

    let addr = format!("{}:{}", cfg.bind, cfg.port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    println!(
        "tensorfold-monitor on http://{} -> {} (poll {}s)",
        addr, cfg.tf_url, cfg.poll_period_s
    );

    axum::serve(listener, server::router(mon)).await?;
    Ok(())
}

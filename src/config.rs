use serde::Deserialize;
use std::path::PathBuf;

fn default_tf_url() -> String {
    "http://192.168.1.213:8888".to_string()
}
fn default_poll() -> f64 {
    1.0
}
fn default_window() -> f64 {
    10.0
}
fn default_container() -> String {
    "dsv41-1017-exl3-tf".to_string()
}
fn default_true() -> bool {
    true
}
fn default_bind() -> String {
    "0.0.0.0".to_string()
}
fn default_port() -> u16 {
    8899
}
fn default_db() -> PathBuf {
    PathBuf::from("monitor.db")
}
fn default_samples_days() -> f64 {
    7.0
}
fn default_requests_days() -> f64 {
    30.0
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct Config {
    pub tf_url: String,
    pub poll_period_s: f64,
    pub window_s: f64,
    /// `None` (or an empty string) means no log tail: HTTP-only mode.
    pub ssh_host: Option<String>,
    pub container: String,
    pub log_tail: bool,
    pub bind: String,
    pub port: u16,
    pub db_path: PathBuf,
    pub samples_retention_days: f64,
    pub requests_retention_days: f64,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            tf_url: default_tf_url(),
            poll_period_s: default_poll(),
            window_s: default_window(),
            ssh_host: None,
            container: default_container(),
            log_tail: default_true(),
            bind: default_bind(),
            port: default_port(),
            db_path: default_db(),
            samples_retention_days: default_samples_days(),
            requests_retention_days: default_requests_days(),
        }
    }
}

impl Config {
    pub fn load(path: &str) -> anyhow::Result<Config> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("cannot read {}: {}", path, e))?;
        let mut cfg: Config =
            serde_yaml::from_str(&text).map_err(|e| anyhow::anyhow!("cannot parse {}: {}", path, e))?;
        if cfg.poll_period_s <= 0.0 {
            cfg.poll_period_s = 1.0;
        }
        if cfg.window_s < cfg.poll_period_s {
            cfg.window_s = cfg.poll_period_s;
        }
        if cfg.ssh_host.as_deref().map(str::trim).unwrap_or("").is_empty() {
            cfg.ssh_host = None;
        }
        Ok(cfg)
    }
}

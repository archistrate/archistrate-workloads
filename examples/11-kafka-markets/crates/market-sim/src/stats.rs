//! Counters, `/healthz`, `/readyz` and Prometheus `/metrics`.

use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;

#[derive(Default)]
pub struct Stats {
    pub trades: AtomicU64,
    pub quotes: AtomicU64,
    pub instruments: AtomicU64,
    pub poison: AtomicU64,
    pub delivery_errors: AtomicU64,
    pub steps: AtomicU64,
    pub runs_published: AtomicU64,
    /// 1 while producing, 0 otherwise.
    pub producing: AtomicU64,
    pub ready: AtomicBool,
}

impl Stats {
    pub fn totals(&self) -> ex11_common::control::Totals {
        ex11_common::control::Totals {
            trades: self.trades.load(Ordering::Relaxed),
            quotes: self.quotes.load(Ordering::Relaxed),
            instruments: self.instruments.load(Ordering::Relaxed),
            poison: self.poison.load(Ordering::Relaxed),
            delivery_errors: self.delivery_errors.load(Ordering::Relaxed),
        }
    }

    fn prometheus(&self) -> String {
        let mut s = String::new();
        let mut counter = |name: &str, help: &str, v: u64| {
            let _ = writeln!(s, "# HELP {name} {help}\n# TYPE {name} counter\n{name} {v}");
        };
        counter(
            "market_sim_trades_total",
            "Trades produced.",
            self.trades.load(Ordering::Relaxed),
        );
        counter(
            "market_sim_quotes_total",
            "Quotes produced.",
            self.quotes.load(Ordering::Relaxed),
        );
        counter(
            "market_sim_instruments_total",
            "Instrument records produced.",
            self.instruments.load(Ordering::Relaxed),
        );
        counter(
            "market_sim_poison_total",
            "Poison records produced.",
            self.poison.load(Ordering::Relaxed),
        );
        counter(
            "market_sim_delivery_errors_total",
            "Records not acknowledged.",
            self.delivery_errors.load(Ordering::Relaxed),
        );
        counter(
            "market_sim_steps_total",
            "Simulated seconds.",
            self.steps.load(Ordering::Relaxed),
        );
        counter(
            "market_sim_run_records_total",
            "Records published by bounded runs.",
            self.runs_published.load(Ordering::Relaxed),
        );
        let _ = writeln!(
            s,
            "# HELP market_sim_producing 1 while the continuous stream runs.\n# TYPE market_sim_producing gauge\nmarket_sim_producing {}",
            self.producing.load(Ordering::Relaxed)
        );
        s
    }
}

pub async fn serve(addr: String, stats: Arc<Stats>) -> anyhow::Result<()> {
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/readyz",
            get(|State(s): State<Arc<Stats>>| async move {
                if s.ready.load(Ordering::Relaxed) {
                    (StatusCode::OK, "ready")
                } else {
                    (StatusCode::SERVICE_UNAVAILABLE, "starting")
                }
            }),
        )
        .route(
            "/metrics",
            get(|State(s): State<Arc<Stats>>| async move { s.prometheus() }),
        )
        .with_state(stats);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

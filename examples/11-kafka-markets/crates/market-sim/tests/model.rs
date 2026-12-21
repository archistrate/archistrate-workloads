//! Statistical and determinism tests of the price and event model (K.1 "done
//! when": log-returns ≈ N((μ − σ²/2)Δ, σ²Δ), the correlation matrix is
//! recovered, a seed is deterministic).

use std::sync::Arc;

use ex11_common::schemas;
use market_sim::config::{Config, GenParams};
use market_sim::market::{Emission, Sim};
use market_sim::model::{FactorModel, StepConstants};

/// Defaults without jumps and with a flat intraday profile: the pure diffusion.
fn diffusion_config() -> Arc<Config> {
    let mut cfg = Config::defaults();
    cfg.model.jump_lambda_per_day = 0.0;
    cfg.model.intraday_a = 0.0;
    Arc::new(cfg)
}

fn params(cfg: &Config) -> GenParams {
    cfg.knobs.gen_params()
}

/// Per-step log returns of every instrument over `days` whole sessions.
fn log_returns(cfg: Arc<Config>, seed: u64, universe: u32, days: u32) -> Vec<Vec<f64>> {
    let mut sim = Sim::new(cfg.clone(), seed, universe, "test-0").unwrap();
    let p = params(&cfg);
    let mut returns = vec![Vec::new(); universe as usize];
    let mut out = Vec::new();
    for _ in 0..days {
        while !sim.day_done() {
            let before = sim.prices().to_vec();
            out.clear();
            sim.step_into(&p, &mut out);
            for (i, (b, a)) in before.iter().zip(sim.prices()).enumerate() {
                returns[i].push((a / b).ln());
            }
        }
        sim.next_day(seed, universe).unwrap();
    }
    returns
}

fn mean(x: &[f64]) -> f64 {
    x.iter().sum::<f64>() / x.len() as f64
}

fn var(x: &[f64]) -> f64 {
    let m = mean(x);
    x.iter().map(|v| (v - m).powi(2)).sum::<f64>() / (x.len() - 1) as f64
}

#[test]
fn log_returns_are_normal_with_the_gbm_moments() {
    let cfg = diffusion_config();
    let consts = StepConstants::new(&cfg.model, cfg.sim.session_seconds);
    let fm = FactorModel::new(&cfg.model).unwrap();
    let defs = market_sim::universe::universe(42, 22, &cfg.model, &fm);
    let returns = log_returns(cfg.clone(), 42, 22, 4); // 93,600 steps per name
    for (def, r) in defs.iter().zip(&returns) {
        let n = r.len() as f64;
        let expected_var = def.sigma * def.sigma * consts.dt;
        let expected_mean = (def.mu - def.sigma * def.sigma / 2.0) * consts.dt;
        // Price floors and tick rounding never apply to the mid, so the moments are exact.
        let se_mean = (expected_var / n).sqrt();
        assert!(
            (mean(r) - expected_mean).abs() < 5.0 * se_mean,
            "{}: mean {} vs {expected_mean} (se {se_mean})",
            def.ticker,
            mean(r)
        );
        let rel = var(r) / expected_var - 1.0;
        assert!(
            rel.abs() < 5.0 * (2.0 / n).sqrt(),
            "{}: variance off by {rel:.4}",
            def.ticker
        );
        // Normal: skewness ≈ 0, excess kurtosis ≈ 0.
        let m = mean(r);
        let sd = var(r).sqrt();
        let skew = r.iter().map(|v| ((v - m) / sd).powi(3)).sum::<f64>() / n;
        let kurt = r.iter().map(|v| ((v - m) / sd).powi(4)).sum::<f64>() / n - 3.0;
        assert!(
            skew.abs() < 5.0 * (6.0 / n).sqrt(),
            "{}: skewness {skew}",
            def.ticker
        );
        assert!(
            kurt.abs() < 5.0 * (24.0 / n).sqrt(),
            "{}: excess kurtosis {kurt}",
            def.ticker
        );
    }
}

#[test]
fn the_correlation_matrix_is_recovered() {
    let cfg = diffusion_config();
    let fm = FactorModel::new(&cfg.model).unwrap();
    let defs = market_sim::universe::universe(7, 22, &cfg.model, &fm);
    let returns = log_returns(cfg.clone(), 7, 22, 3);
    let n = returns[0].len() as f64;
    let sd: Vec<f64> = returns.iter().map(|r| var(r).sqrt()).collect();
    let mu: Vec<f64> = returns.iter().map(|r| mean(r)).collect();
    let mut worst: (f64, String) = (0.0, String::new());
    let (mut within, mut across) = (Vec::new(), Vec::new());
    for i in 0..defs.len() {
        for j in (i + 1)..defs.len() {
            let cov = returns[i]
                .iter()
                .zip(&returns[j])
                .map(|(a, b)| (a - mu[i]) * (b - mu[j]))
                .sum::<f64>()
                / (n - 1.0);
            let sample = cov / (sd[i] * sd[j]);
            let target = fm.quad(&defs[i].loading, &defs[j].loading);
            // Standard error of a sample correlation ≈ (1 − ρ²)/√n.
            let z = (sample - target).abs() / ((1.0 - target * target) / n.sqrt());
            if z > worst.0 {
                worst = (
                    z,
                    format!(
                        "{}~{}: {sample:.4} vs {target:.4}",
                        defs[i].ticker, defs[j].ticker
                    ),
                );
            }
            if defs[i].sector == defs[j].sector {
                within.push(target)
            } else {
                across.push(target)
            }
        }
    }
    assert!(
        worst.0 < 5.0,
        "worst pair is {:.1} standard errors off: {}",
        worst.0,
        worst.1
    );
    assert!(
        mean(&within) > mean(&across),
        "correlation is higher within a sector than across sectors"
    );
}

fn day_records(seed: u64, universe: u32, steps: u32, p: &GenParams) -> Vec<String> {
    let cfg = Arc::new(Config::defaults());
    let mut sim = Sim::new(cfg, seed, universe, "market-sim-0").unwrap();
    let mut out = Vec::new();
    for _ in 0..steps {
        sim.step_into(p, &mut out);
    }
    out.iter().map(render).collect()
}

fn render(e: &Emission) -> String {
    match e {
        Emission::Trade { event, .. } => serde_json::to_string(event).unwrap(),
        Emission::Quote { event, .. } => serde_json::to_string(event).unwrap(),
        Emission::Poison { bytes, .. } => String::from_utf8_lossy(bytes).into_owned(),
    }
}

#[test]
fn a_seed_is_deterministic() {
    let p = params(&Config::defaults());
    let a = day_records(42, 100, 600, &p);
    let b = day_records(42, 100, 600, &p);
    let c = day_records(43, 100, 600, &p);
    assert!(!a.is_empty());
    assert_eq!(a, b, "same seed, same events");
    assert_ne!(a, c, "another seed, other events");
}

#[test]
fn a_restart_replays_to_the_same_events() {
    let cfg = Arc::new(Config::defaults());
    let mut p = params(&cfg);
    // Straight through: 300 steps at one rate, 300 at another.
    let mut whole = Sim::new(cfg.clone(), 42, 100, "market-sim-0").unwrap();
    let mut tail_whole = Vec::new();
    let mut scratch = Vec::new();
    for _ in 0..300 {
        whole.step_into(&p, &mut scratch);
    }
    let first = p.clone();
    p.rate = 600.0;
    for _ in 300..450 {
        whole.step_into(&p, &mut scratch);
    }
    for _ in 450..600 {
        whole.step_into(&p, &mut tail_whole);
    }
    // A second process restores the day's open and replays the segments to step 450.
    let mut restored = Sim::restore(
        cfg.clone(),
        42,
        whole.date(),
        whole.open_prices(),
        "market-sim-0",
    )
    .unwrap();
    restored.replay(450, &[(0, first), (300, p.clone())]);
    let mut tail_restored = Vec::new();
    for _ in 450..600 {
        restored.step_into(&p, &mut tail_restored);
    }
    assert_eq!(tail_whole, tail_restored);
}

#[test]
fn speed_does_not_change_the_events() {
    // Speed is pacing only (rate semantics A): the model never sees it.
    let mut fast = Config::defaults();
    fast.knobs.speed = 60.0;
    assert_eq!(params(&fast), params(&Config::defaults()));
}

#[test]
fn the_rate_is_met_on_average_over_a_day() {
    let cfg = Arc::new(Config::defaults());
    let p = params(&cfg);
    let mut sim = Sim::new(cfg.clone(), 42, 100, "market-sim-0").unwrap();
    let mut out = Vec::new();
    while !sim.day_done() {
        sim.step_into(&p, &mut out);
    }
    let trades = out
        .iter()
        .filter(|e| matches!(e, Emission::Trade { .. }))
        .count() as f64;
    let quotes = out
        .iter()
        .filter(|e| matches!(e, Emission::Quote { .. }))
        .count() as f64;
    let per_sim_s = |n: f64| n / f64::from(cfg.sim.session_seconds);
    // rate 200 at 10x = 20 events per simulated second: 5 trades + 15 quotes.
    assert!(
        (per_sim_s(trades) - 5.0).abs() < 0.2,
        "trades per sim second {}",
        per_sim_s(trades)
    );
    assert!(
        (per_sim_s(quotes) - 15.0).abs() < 0.4,
        "quotes per sim second {}",
        per_sim_s(quotes)
    );
}

#[test]
fn every_event_matches_its_schema_and_seq_is_gapless() {
    let cfg = Arc::new(Config::defaults());
    let p = params(&cfg);
    let trade = schemas::validator("trade.v1").unwrap();
    let quote = schemas::validator("quote.v1").unwrap();
    let instrument = schemas::validator("instrument.v1").unwrap();
    let mut sim = Sim::new(cfg, 3, 150, "market-sim-0").unwrap();
    let ingest = ex11_common::now();
    for mut i in sim.instrument_events() {
        i.meta.ingest_time = ingest.clone();
        schemas::check(&instrument, &serde_json::to_value(&i).unwrap()).unwrap();
    }
    let mut out = Vec::new();
    for _ in 0..1200 {
        sim.step_into(&p, &mut out);
    }
    let mut last = std::collections::HashMap::new();
    for e in &out {
        let (v, key, seq) = match e {
            Emission::Trade { event, .. } => {
                let mut t = event.clone();
                t.meta.ingest_time = ingest.clone();
                schemas::check(&trade, &serde_json::to_value(&t).unwrap()).unwrap();
                (0, t.security_id, t.meta.seq)
            }
            Emission::Quote { event, .. } => {
                let mut q = event.clone();
                q.meta.ingest_time = ingest.clone();
                assert!(q.ask_px > q.bid_px);
                schemas::check(&quote, &serde_json::to_value(&q).unwrap()).unwrap();
                (1, q.security_id, q.meta.seq)
            }
            Emission::Poison { .. } => panic!("poison is off by default"),
        };
        let prev = last.insert((v, key), seq).unwrap_or(0);
        assert_eq!(
            seq,
            prev + 1,
            "seq is per key and topic, from 1, without gaps"
        );
    }
}

#[test]
fn experiment_knobs_inject_what_they_say() {
    let cfg = Arc::new(Config::defaults());
    let mut p = params(&cfg);
    p.poison_pct = 5.0;
    p.late_pct = 10.0;
    p.ooo_pct = 10.0;
    let mut sim = Sim::new(cfg, 42, 100, "market-sim-0").unwrap();
    let mut out = Vec::new();
    for _ in 0..600 {
        sim.step_into(&p, &mut out);
    }
    let poison = out
        .iter()
        .filter(|e| matches!(e, Emission::Poison { .. }))
        .count() as f64;
    let events = out.len() as f64 - poison;
    assert!(
        (poison / events - 0.05).abs() < 0.01,
        "poison share {}",
        poison / events
    );
    let trade = schemas::validator("trade.v1").unwrap();
    for e in &out {
        if let Emission::Poison {
            bytes,
            quote: false,
            ..
        } = e
        {
            let ok = serde_json::from_slice::<serde_json::Value>(bytes)
                .map(|v| schemas::check(&trade, &v).is_ok())
                .unwrap_or(false);
            assert!(!ok, "a poison record never validates");
        }
    }
}

#[test]
fn hot_key_skew_concentrates_trades() {
    let cfg = Arc::new(Config::defaults());
    let mut p = params(&cfg);
    p.skew = ex11_common::control::Skew {
        mode: ex11_common::control::SkewMode::HotKey,
        hot_share: Some(0.5),
    };
    let mut sim = Sim::new(cfg, 42, 100, "market-sim-0").unwrap();
    let mut out = Vec::new();
    for _ in 0..2000 {
        sim.step_into(&p, &mut out);
    }
    let trades: Vec<usize> = out
        .iter()
        .filter_map(|e| {
            if let Emission::Trade { index, .. } = e {
                Some(*index)
            } else {
                None
            }
        })
        .collect();
    let hot = sim.instruments().iter().position(|i| i.tier == 1).unwrap();
    let share = trades.iter().filter(|i| **i == hot).count() as f64 / trades.len() as f64;
    assert!(share > 0.45, "hot key carries {share:.2} of trades");
}

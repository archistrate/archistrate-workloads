//! The Git defaults (`config/default.toml`) and the effective knobs: defaults
//! overlaid with the live spec from the control topic.

use anyhow::{Context, Result, bail};
use chrono::{NaiveDate, NaiveTime};
use ex11_common::control::{Delivery, KeyMode, MarketSimSpec, Partitioner, Skew, SkewMode};
use ex11_common::kafka::{Acks, ProducerSettings};
use serde::{Deserialize, Serialize};

pub const DEFAULT_TOML: &str = include_str!("../config/default.toml");

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub sim: SimConfig,
    pub knobs: Knobs,
    pub model: ModelConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SimConfig {
    pub start_date: NaiveDate,
    pub session_open: NaiveTime,
    pub session_seconds: u32,
    pub night_gap_wall_s: u64,
    pub reference_speed: f64,
    pub tick_ms: u64,
    pub window_ms: u64,
    pub status_interval_s: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ModelConfig {
    pub trading_days_per_year: f64,
    pub mu_mean: f64,
    pub mu_sd: f64,
    pub sigma_by_tier: [f64; 3],
    pub sigma_dispersion: f64,
    pub tier_name_share: [f64; 3],
    pub tier_trade_weight: [f64; 3],
    pub market_vol: f64,
    pub sector_vol: f64,
    pub sector_correlation: f64,
    pub beta_market: [f64; 2],
    pub beta_sector: [f64; 2],
    pub max_systematic_share: f64,
    pub jump_lambda_per_day: f64,
    pub jump_mean: f64,
    pub jump_sd: f64,
    pub intraday_a: f64,
    pub intraday_b: f64,
    pub price_min: f64,
    pub price_max: f64,
    pub spread_by_tier: [f64; 3],
    pub spread_vol_k: f64,
    pub momentum: f64,
    pub lot_size: u32,
    pub size_median_lots_by_tier: [f64; 3],
    pub size_sigma: f64,
    pub venues: Vec<String>,
    pub venue_weights: Vec<f64>,
    pub currency: String,
}

/// Every live knob, resolved (no `Option`s).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Knobs {
    pub running: bool,
    pub universe: u32,
    pub speed: f64,
    pub rate: f64,
    pub seed: u64,
    pub delivery: Delivery,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acks: Option<Acks>,
    pub linger_ms: u32,
    pub partitioner: Partitioner,
    pub key_mode: KeyMode,
    pub skew: Skew,
    pub late_pct: f64,
    pub late_max_s: u32,
    pub ooo_pct: f64,
    pub poison_pct: f64,
    pub trade_share: f64,
}

/// The knobs that change which events a simulated day contains. A restart
/// replays the day with the same values (`DayState.segments`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GenParams {
    pub rate: f64,
    pub trade_share: f64,
    pub skew: Skew,
    pub late_pct: f64,
    pub late_max_s: u32,
    pub ooo_pct: f64,
    pub poison_pct: f64,
}

impl Config {
    pub fn load(path: Option<&std::path::Path>) -> Result<Self> {
        let text = match path {
            Some(p) => {
                std::fs::read_to_string(p).with_context(|| format!("reading {}", p.display()))?
            }
            None => DEFAULT_TOML.to_owned(),
        };
        let cfg: Config = toml::from_str(&text).context("parsing the market-sim config")?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn defaults() -> Self {
        Self::load(None).expect("config/default.toml is valid")
    }

    fn validate(&self) -> Result<()> {
        let m = &self.model;
        if self.sim.session_seconds == 0 || self.sim.session_seconds >= 86_400 {
            bail!("sim.session_seconds must be in 1..86400");
        }
        if (m.tier_name_share.iter().sum::<f64>() - 1.0).abs() > 1e-9 {
            bail!("model.tier_name_share must sum to 1");
        }
        if m.venues.is_empty() || m.venues.len() != m.venue_weights.len() {
            bail!("model.venues and model.venue_weights must have the same, non-zero length");
        }
        self.knobs.validate()
    }
}

impl Knobs {
    /// Git defaults overlaid with `spec`. Out-of-range values are rejected, so a
    /// bad control record leaves the previous effective knobs in force.
    pub fn apply(&self, spec: &MarketSimSpec) -> Result<Knobs> {
        let k = Knobs {
            running: spec.running.unwrap_or(self.running),
            universe: spec.universe.unwrap_or(self.universe),
            speed: spec.speed.unwrap_or(self.speed),
            rate: spec.rate.unwrap_or(self.rate),
            seed: spec.seed.unwrap_or(self.seed),
            delivery: spec.delivery.unwrap_or(self.delivery),
            acks: spec.acks.or(self.acks),
            linger_ms: spec.linger_ms.unwrap_or(self.linger_ms),
            partitioner: spec.partitioner.unwrap_or(self.partitioner),
            key_mode: spec.key_mode.unwrap_or(self.key_mode),
            skew: spec.skew.unwrap_or(self.skew),
            late_pct: spec.late_pct.unwrap_or(self.late_pct),
            late_max_s: spec.late_max_s.unwrap_or(self.late_max_s),
            ooo_pct: spec.ooo_pct.unwrap_or(self.ooo_pct),
            poison_pct: spec.poison_pct.unwrap_or(self.poison_pct),
            trade_share: spec.trade_share.unwrap_or(self.trade_share),
        };
        k.validate()?;
        Ok(k)
    }

    pub fn validate(&self) -> Result<()> {
        let pct = |name: &str, v: f64| {
            if (0.0..=100.0).contains(&v) {
                Ok(())
            } else {
                Err(anyhow::anyhow!("{name} must be in 0..100"))
            }
        };
        if !(22..=1000).contains(&self.universe) {
            bail!("universe must be in 22..1000");
        }
        if !(1.0..=60.0).contains(&self.speed) {
            bail!("speed must be in 1..60");
        }
        if !(1.0..=2000.0).contains(&self.rate) {
            bail!("rate must be in 1..2000");
        }
        if !(0.05..=0.5).contains(&self.trade_share) {
            bail!("trade_share must be in 0.05..0.5");
        }
        if self.linger_ms > 5000 {
            bail!("linger_ms must be at most 5000");
        }
        if !(1..=3600).contains(&self.late_max_s) {
            bail!("late_max_s must be in 1..3600");
        }
        if let Some(h) = self.skew.hot_share
            && !(0.0..=0.95).contains(&h)
        {
            bail!("skew.hot_share must be in 0..0.95");
        }
        pct("late_pct", self.late_pct)?;
        pct("ooo_pct", self.ooo_pct)?;
        pct("poison_pct", self.poison_pct)?;
        producer_settings(self.delivery, self.acks, self.linger_ms, None).map(|_| ())
    }

    pub fn gen_params(&self) -> GenParams {
        GenParams {
            rate: self.rate,
            trade_share: self.trade_share,
            skew: self.skew,
            late_pct: self.late_pct,
            late_max_s: self.late_max_s,
            ooo_pct: self.ooo_pct,
            poison_pct: self.poison_pct,
        }
    }

    /// The producer settings, or `None` when only stdout is used.
    pub fn producer(&self, transactional_id: Option<String>) -> Result<ProducerSettings> {
        producer_settings(self.delivery, self.acks, self.linger_ms, transactional_id)
    }

    /// Knobs that need a new producer when they change.
    pub fn producer_key(&self) -> (Delivery, Option<Acks>, u32) {
        (self.delivery, self.acks, self.linger_ms)
    }
}

impl GenParams {
    pub fn hot_share(&self) -> f64 {
        match self.skew.mode {
            SkewMode::None => 0.0,
            _ => self.skew.hot_share.unwrap_or(0.3),
        }
    }
}

/// Delivery mode → producer settings (DESIGN §3.1); `acks` overrides only
/// modes without idempotence.
pub fn producer_settings(
    delivery: Delivery,
    acks: Option<Acks>,
    linger_ms: u32,
    transactional_id: Option<String>,
) -> Result<ProducerSettings> {
    let idempotence = delivery.idempotent();
    let acks = match acks {
        Some(a) if idempotence && a != Acks::All => {
            bail!(
                "acks={} needs a delivery mode without idempotence",
                a.as_str()
            )
        }
        Some(a) => a,
        None => delivery.acks(),
    };
    Ok(ProducerSettings {
        acks,
        idempotence,
        linger_ms,
        transactional_id: if delivery == Delivery::Transactional {
            transactional_id
        } else {
            None
        },
    })
}

//! The simulated market: one step = one simulated second for every instrument
//! (DESIGN §3.1). Prices come first from each instrument's stream, so they never
//! depend on the event knobs; arrivals, sizes and sides follow.

use std::sync::Arc;

use anyhow::{Result, ensure};
use chrono::NaiveDate;
use ex11_common::control::SkewMode;
use ex11_common::events::{Instrument, Meta, Quote, Side, Trade, px4};
use ex11_common::fmt_time;
use rand::RngExt;
use rand_chacha::ChaCha8Rng;
use rand_distr::{Distribution, Poisson, StandardNormal};

use crate::calendar::{self, day_index, fmt_date};
use crate::config::{Config, GenParams};
use crate::model::{FACTORS, FactorModel, Intraday, StepConstants};
use crate::rng::{self, Key};
use crate::universe::{self, InstrumentDef};

/// What one step emits, in emission order.
#[derive(Debug, Clone, PartialEq)]
pub enum Emission {
    Trade {
        index: usize,
        event: Trade,
    },
    Quote {
        index: usize,
        event: Quote,
    },
    /// A malformed or schema-invalid record (`poison_pct`), not counted in `seq`.
    Poison {
        index: usize,
        quote: bool,
        bytes: Vec<u8>,
    },
}

impl Emission {
    pub fn index(&self) -> usize {
        match self {
            Emission::Trade { index, .. }
            | Emission::Quote { index, .. }
            | Emission::Poison { index, .. } => *index,
        }
    }
}

/// Why instruments changed at a day boundary.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DayChange {
    /// security_ids to tombstone on the instruments topic.
    pub delisted: Vec<String>,
    /// The market restarted at `start_date` (a new seed).
    pub reset: bool,
}

pub struct Sim {
    cfg: Arc<Config>,
    fm: FactorModel,
    intraday: Intraday,
    consts: StepConstants,
    seed: u64,
    instruments: Vec<InstrumentDef>,
    instr_keys: Vec<Key>,
    market_key: Key,
    sector_keys: Vec<Key>,
    fx_key: Key,
    producer_id: String,
    date: NaiveDate,
    day: u32,
    step: u32,
    px: Vec<f64>,
    open_px: Vec<f64>,
    seq_trade: Vec<u64>,
    seq_quote: Vec<u64>,
    weights: Option<(SkewMode, u64, Vec<f64>)>,
}

impl Sim {
    /// A fresh market at `start_date`, step 0, with every instrument at its p0.
    pub fn new(cfg: Arc<Config>, seed: u64, universe: u32, producer_id: &str) -> Result<Self> {
        let start = calendar::business_day(cfg.sim.start_date);
        let mut sim = Self::empty(cfg, seed, producer_id, start)?;
        sim.set_universe(universe);
        sim.px = sim.instruments.iter().map(|i| i.p0).collect();
        sim.open_px = sim.px.clone();
        Ok(sim)
    }

    /// The market at step 0 of `date`, with the given opening prices (a restart).
    pub fn restore(
        cfg: Arc<Config>,
        seed: u64,
        date: NaiveDate,
        open_px: &[f64],
        producer_id: &str,
    ) -> Result<Self> {
        let mut sim = Self::empty(cfg, seed, producer_id, date)?;
        sim.set_universe(u32::try_from(open_px.len())?);
        ensure!(
            open_px.iter().all(|p| *p > 0.0),
            "opening prices must be positive"
        );
        sim.px = open_px.to_vec();
        sim.open_px = sim.px.clone();
        Ok(sim)
    }

    fn empty(cfg: Arc<Config>, seed: u64, producer_id: &str, date: NaiveDate) -> Result<Self> {
        let fm = FactorModel::new(&cfg.model)?;
        Ok(Self {
            intraday: Intraday::new(cfg.model.intraday_a, cfg.model.intraday_b),
            consts: StepConstants::new(&cfg.model, cfg.sim.session_seconds),
            fm,
            seed,
            instruments: Vec::new(),
            instr_keys: Vec::new(),
            market_key: rng::key(seed, "market"),
            sector_keys: (0..11)
                .map(|k| rng::key(seed, &format!("sector/{k}")))
                .collect(),
            fx_key: rng::key(seed, "fx"),
            producer_id: producer_id.to_owned(),
            day: day_index(date),
            date,
            step: 0,
            px: Vec::new(),
            open_px: Vec::new(),
            seq_trade: Vec::new(),
            seq_quote: Vec::new(),
            weights: None,
            cfg,
        })
    }

    fn set_universe(&mut self, n: u32) {
        let have = u32::try_from(self.instruments.len()).unwrap();
        if n > have {
            for k in have..n {
                let def = universe::instrument(self.seed, k, &self.cfg.model, &self.fm);
                self.instr_keys
                    .push(rng::key(self.seed, &format!("instr/{k}")));
                self.px.push(def.p0);
                self.instruments.push(def);
            }
        } else {
            self.instruments.truncate(n as usize);
            self.instr_keys.truncate(n as usize);
            self.px.truncate(n as usize);
        }
        self.seq_trade = vec![0; n as usize];
        self.seq_quote = vec![0; n as usize];
        self.weights = None;
    }

    pub fn seed(&self) -> u64 {
        self.seed
    }
    pub fn date(&self) -> NaiveDate {
        self.date
    }
    pub fn sim_date(&self) -> String {
        fmt_date(self.date)
    }
    /// The next step to simulate.
    pub fn step(&self) -> u32 {
        self.step
    }
    pub fn universe(&self) -> u32 {
        u32::try_from(self.instruments.len()).unwrap()
    }
    pub fn instruments(&self) -> &[InstrumentDef] {
        &self.instruments
    }
    pub fn prices(&self) -> &[f64] {
        &self.px
    }
    pub fn open_prices(&self) -> &[f64] {
        &self.open_px
    }
    pub fn day_done(&self) -> bool {
        self.step >= self.cfg.sim.session_seconds
    }
    pub fn producer_id(&self) -> &str {
        &self.producer_id
    }

    /// Move to the next business day. A new `seed` restarts the market at
    /// `start_date`; a new `universe` grows (new names at p0) or shrinks (tail delisted).
    pub fn next_day(&mut self, seed: u64, universe: u32) -> Result<DayChange> {
        let mut change = DayChange::default();
        if seed != self.seed {
            change.delisted = self
                .instruments
                .iter()
                .map(|i| i.security_id.clone())
                .collect();
            change.reset = true;
            *self = Sim::new(self.cfg.clone(), seed, universe, &self.producer_id.clone())?;
            let kept: std::collections::HashSet<_> =
                self.instruments.iter().map(|i| &i.security_id).collect();
            change.delisted.retain(|id| !kept.contains(id));
            return Ok(change);
        }
        if universe < self.universe() {
            change.delisted = self.instruments[universe as usize..]
                .iter()
                .map(|i| i.security_id.clone())
                .collect();
        }
        self.set_universe(universe);
        self.date = calendar::next_business_day(self.date);
        self.day = day_index(self.date);
        self.step = 0;
        self.open_px = self.px.clone();
        Ok(change)
    }

    /// The instruments records of the current day (seq 1, event time = the open).
    pub fn instrument_events(&self) -> Vec<Instrument> {
        let sim_date = self.sim_date();
        let event_time = fmt_time(calendar::sim_time(&self.cfg.sim, self.date, 0, 0));
        self.instruments
            .iter()
            .map(|d| Instrument {
                meta: Meta {
                    producer_id: self.producer_id.clone(),
                    seq: 1,
                    sim_date: sim_date.clone(),
                    event_time: event_time.clone(),
                    ingest_time: String::new(),
                    event_id: Meta::event_id(
                        &self.producer_id,
                        "instrument",
                        &d.security_id,
                        &sim_date,
                        1,
                    ),
                },
                security_id: d.security_id.clone(),
                ticker: d.ticker.clone(),
                name: d.name.clone(),
                sector: d.sector_code().to_owned(),
                tier: d.tier,
                tick_size: d.tick,
                lot_size: self.cfg.model.lot_size,
                currency: self.cfg.model.currency.clone(),
                active: true,
            })
            .collect()
    }

    /// Trade weight per instrument: tier weights, then the skew (DESIGN §3.1).
    fn weights(&mut self, p: &GenParams) -> Vec<f64> {
        let hot = p.hot_share();
        let key = (p.skew.mode, hot.to_bits());
        if let Some((m, h, w)) = &self.weights
            && (*m, *h) == key
        {
            return w.clone();
        }
        let m = &self.cfg.model;
        let mut per_tier = [0usize; 3];
        self.instruments
            .iter()
            .for_each(|i| per_tier[usize::from(i.tier - 1)] += 1);
        let active: f64 = (0..3)
            .filter(|t| per_tier[*t] > 0)
            .map(|t| m.tier_trade_weight[t])
            .sum();
        let mut w: Vec<f64> = self
            .instruments
            .iter()
            .map(|i| {
                let t = usize::from(i.tier - 1);
                m.tier_trade_weight[t] / active / per_tier[t] as f64
            })
            .collect();
        let hot_index = self
            .instruments
            .iter()
            .position(|i| i.tier == 1)
            .unwrap_or(0);
        match p.skew.mode {
            SkewMode::None => {}
            SkewMode::HotKey => {
                w.iter_mut().for_each(|x| *x *= 1.0 - hot);
                w[hot_index] += hot;
            }
            SkewMode::Sector => {
                let sector = self.instruments[hot_index].sector;
                let in_sector: f64 = self
                    .instruments
                    .iter()
                    .zip(&w)
                    .filter(|(i, _)| i.sector == sector)
                    .map(|(_, x)| x)
                    .sum();
                let base = w.clone();
                for (k, x) in w.iter_mut().enumerate() {
                    *x *= 1.0 - hot;
                    if self.instruments[k].sector == sector {
                        *x += hot * base[k] / in_sector;
                    }
                }
            }
        }
        self.weights = Some((key.0, key.1, w.clone()));
        w
    }

    /// Simulate the next step; append its emissions to `out`.
    pub fn step_into(&mut self, p: &GenParams, out: &mut Vec<Emission>) {
        assert!(!self.day_done(), "the session is over; call next_day");
        let cfg = self.cfg.clone();
        let (sim, m) = (&cfg.sim, &cfg.model);
        let (day, step) = (self.day, self.step);
        let tau = calendar::tau(sim, step);
        let g = self.intraday.g(tau);
        let h = g * g;

        let mut u = [0.0; FACTORS];
        u[0] = StandardNormal.sample(&mut rng::at(&self.market_key, day, step));
        for (s, key) in self.sector_keys.iter().enumerate() {
            u[1 + s] = StandardNormal.sample(&mut rng::at(key, day, step));
        }
        let f = self.fm.factors(&u);

        let total = p.rate / sim.reference_speed;
        let lam_trade = total * p.trade_share * h;
        let lam_quote = total * (1.0 - 2.0 * p.trade_share).max(0.0) * h;
        let w = self.weights(p);
        let sim_date = self.sim_date();

        // (micros, instrument, order, emission) sorted into emission order below.
        let mut drafts: Vec<(u32, usize, u32, Draft)> = Vec::new();
        for (i, (def, wi)) in self.instruments.iter().zip(&w).enumerate() {
            let mut r = rng::at(&self.instr_keys[i], day, step);
            let eps: f64 = StandardNormal.sample(&mut r);
            let z = def.loading.iter().zip(&f).map(|(b, x)| b * x).sum::<f64>() + def.idio * eps;
            let jumps = poisson(self.consts.jump_lambda_step, &mut r);
            let jump: f64 = (0..jumps)
                .map(|_| {
                    let n: f64 = StandardNormal.sample(&mut r);
                    self.consts.jump_mean + self.consts.jump_sd * n
                })
                .sum();
            let lr = self.consts.log_return(def.mu, def.sigma * g, z, jump);
            self.px[i] = (self.px[i] * lr.exp()).max(def.tick);

            let n_trades = poisson(lam_trade * wi, &mut r);
            let n_quotes = poisson(lam_quote * wi, &mut r);
            let tier = usize::from(def.tier - 1);
            let mid = self.px[i];
            let half = (def.tick / 2.0)
                .max(mid * m.spread_by_tier[tier] * (1.0 + m.spread_vol_k * z.abs()));
            let bid = ((mid - half) / def.tick).floor().max(1.0);
            let ask = ((mid + half) / def.tick).ceil().max(bid + 1.0);
            let (bid, ask) = (px4(bid * def.tick), px4(ask * def.tick));
            let p_buy = (0.5 + m.momentum * z.tanh()).clamp(0.05, 0.95);
            for t in 0..n_trades {
                let micros = r.random_range(0..999_999u32);
                let buy = r.random::<f64>() < p_buy;
                let size = lots(m.size_median_lots_by_tier[tier], m.size_sigma, &mut r)
                    * u64::from(m.lot_size);
                let venue = pick(&m.venue_weights, &mut r);
                drafts.push((
                    micros,
                    i,
                    2 * t,
                    Draft::Trade {
                        price: if buy { ask } else { bid },
                        size,
                        buy,
                        venue,
                    },
                ));
                let (bs, az) = quote_sizes(
                    m.size_median_lots_by_tier[tier],
                    m.size_sigma,
                    m.lot_size,
                    &mut r,
                );
                drafts.push((
                    micros + 1,
                    i,
                    2 * t + 1,
                    Draft::Quote {
                        bid,
                        bid_sz: bs,
                        ask,
                        ask_sz: az,
                    },
                ));
            }
            for q in 0..n_quotes {
                let micros = r.random_range(0..1_000_000u32);
                let (bs, az) = quote_sizes(
                    m.size_median_lots_by_tier[tier],
                    m.size_sigma,
                    m.lot_size,
                    &mut r,
                );
                drafts.push((
                    micros,
                    i,
                    2 * n_trades + q,
                    Draft::Quote {
                        bid,
                        bid_sz: bs,
                        ask,
                        ask_sz: az,
                    },
                ));
            }
        }
        drafts.sort_by_key(|d| (d.0, d.1, d.2));

        // seq in event order; then the experiment knobs from the step's fx stream.
        let mut fx = rng::at(&self.fx_key, day, step);
        let start = out.len();
        for (micros, i, _, draft) in drafts {
            let def = &self.instruments[i];
            let mut t = calendar::sim_time(sim, self.date, step, micros);
            if p.late_pct > 0.0 && fx.random::<f64>() * 100.0 < p.late_pct {
                let late_s = fx.random_range(1..=p.late_max_s);
                t -= chrono::Duration::seconds(i64::from(late_s));
            }
            let event_time = fmt_time(t);
            let emission = match draft {
                Draft::Trade {
                    price,
                    size,
                    buy,
                    venue,
                } => {
                    self.seq_trade[i] += 1;
                    let seq = self.seq_trade[i];
                    Emission::Trade {
                        index: i,
                        event: Trade {
                            meta: self.meta("trade", def, &sim_date, seq, event_time),
                            security_id: def.security_id.clone(),
                            ticker: def.ticker.clone(),
                            price,
                            size,
                            side: if buy { Side::Buy } else { Side::Sell },
                            venue: m.venues[venue].clone(),
                        },
                    }
                }
                Draft::Quote {
                    bid,
                    bid_sz,
                    ask,
                    ask_sz,
                } => {
                    self.seq_quote[i] += 1;
                    let seq = self.seq_quote[i];
                    Emission::Quote {
                        index: i,
                        event: Quote {
                            meta: self.meta("quote", def, &sim_date, seq, event_time),
                            security_id: def.security_id.clone(),
                            ticker: def.ticker.clone(),
                            bid_px: bid,
                            bid_sz,
                            ask_px: ask,
                            ask_sz,
                        },
                    }
                }
            };
            let poison = p.poison_pct > 0.0 && fx.random::<f64>() * 100.0 < p.poison_pct;
            let poison_mode = fx.random::<bool>();
            let extra = poison.then(|| poison_record(&emission, poison_mode));
            out.push(emission);
            out.extend(extra);
        }
        if p.ooo_pct > 0.0 {
            let mut k = start;
            while k + 1 < out.len() {
                if fx.random::<f64>() * 100.0 < p.ooo_pct {
                    out.swap(k, k + 1);
                    k += 2;
                } else {
                    k += 1;
                }
            }
        }
        self.step += 1;
    }

    fn meta(
        &self,
        entity: &str,
        def: &InstrumentDef,
        sim_date: &str,
        seq: u64,
        event_time: String,
    ) -> Meta {
        Meta {
            producer_id: self.producer_id.clone(),
            seq,
            sim_date: sim_date.to_owned(),
            event_time,
            ingest_time: String::new(),
            event_id: Meta::event_id(&self.producer_id, entity, &def.security_id, sim_date, seq),
        }
    }

    /// Re-simulate steps up to (excluding) `until` without keeping the events, with
    /// the parameters in force from each segment's `from_step` (a restart).
    pub fn replay(&mut self, until: u32, segments: &[(u32, GenParams)]) {
        let mut scratch = Vec::new();
        while self.step < until && !self.day_done() {
            let params = segments
                .iter()
                .rev()
                .find(|(from, _)| *from <= self.step)
                .or(segments.first())
                .map(|(_, p)| p.clone())
                .expect("at least one segment");
            scratch.clear();
            self.step_into(&params, &mut scratch);
        }
    }
}

enum Draft {
    Trade {
        price: f64,
        size: u64,
        buy: bool,
        venue: usize,
    },
    Quote {
        bid: f64,
        bid_sz: u64,
        ask: f64,
        ask_sz: u64,
    },
}

/// Poisson draw: inverse transform for small means, rand_distr otherwise.
fn poisson(lambda: f64, r: &mut ChaCha8Rng) -> u32 {
    if lambda <= 0.0 {
        return 0;
    }
    if lambda >= 20.0 {
        return Poisson::new(lambda)
            .map(|d| d.sample(r) as u32)
            .unwrap_or(0);
    }
    let u: f64 = r.random();
    let mut p = (-lambda).exp();
    let mut cdf = p;
    let mut k = 0;
    while u > cdf && k < 200 {
        k += 1;
        p *= lambda / f64::from(k);
        cdf += p;
    }
    k
}

fn lots(median: f64, sigma: f64, r: &mut ChaCha8Rng) -> u64 {
    let n: f64 = StandardNormal.sample(r);
    (median * (sigma * n).exp()).round().max(1.0) as u64
}

fn quote_sizes(median: f64, sigma: f64, lot: u32, r: &mut ChaCha8Rng) -> (u64, u64) {
    (
        lots(median, sigma, r) * u64::from(lot),
        lots(median, sigma, r) * u64::from(lot),
    )
}

fn pick(weights: &[f64], r: &mut ChaCha8Rng) -> usize {
    let total: f64 = weights.iter().sum();
    let mut u = r.random::<f64>() * total;
    for (k, w) in weights.iter().enumerate() {
        if u < *w {
            return k;
        }
        u -= w;
    }
    weights.len() - 1
}

/// A truncated JSON value, or a well-formed one that breaks the schema.
fn poison_record(e: &Emission, truncated: bool) -> Emission {
    let (index, quote, mut value) = match e {
        Emission::Trade { index, event } => (*index, false, serde_json::to_value(event).unwrap()),
        Emission::Quote { index, event } => (*index, true, serde_json::to_value(event).unwrap()),
        Emission::Poison { .. } => unreachable!("poison is never poisoned again"),
    };
    let bytes = if truncated {
        let full = serde_json::to_vec(&value).unwrap();
        full[..full.len() / 2].to_vec()
    } else {
        let obj = value.as_object_mut().unwrap();
        obj.remove("seq");
        obj.insert(
            if quote { "bid_px" } else { "price" }.into(),
            serde_json::json!(-1.0),
        );
        serde_json::to_vec(&value).unwrap()
    };
    Emission::Poison {
        index,
        quote,
        bytes,
    }
}

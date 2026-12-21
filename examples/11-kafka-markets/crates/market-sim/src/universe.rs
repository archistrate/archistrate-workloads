//! The instrument universe (DESIGN §3.1 "Prefix-stable universe"): instrument k
//! is a function of (seed, k) only, so growing 100 → 200 keeps the first 100.

use ex11_common::events::SECTORS;
use rand::RngExt;
use rand_distr::{Distribution, StandardNormal};

use crate::config::ModelConfig;
use crate::model::{FACTORS, FactorModel};
use crate::rng;

/// FIGI-like id alphabet: consonants and digits.
const ID_ALPHABET: &[u8] = b"BCDFGHJKLMNPQRSTVWXYZ0123456789";
const ID_SPACE: u64 = 852_891_037_441; // 31^8
const TICKER_SPACE: u64 = 456_976; // 26^4
const NAME_SUFFIXES: [&str; 5] = ["Corp", "Inc", "Holdings", "Group", "Ltd"];
const SECTOR_NAMES: [&str; 11] = [
    "Energy",
    "Materials",
    "Industrials",
    "Consumer Discretionary",
    "Consumer Staples",
    "Health Care",
    "Financials",
    "Information Technology",
    "Communication Services",
    "Utilities",
    "Real Estate",
];

#[derive(Debug, Clone, PartialEq)]
pub struct InstrumentDef {
    pub index: u32,
    pub security_id: String,
    pub ticker: String,
    pub name: String,
    /// 0..11 (factor 1 + sector).
    pub sector: usize,
    /// 1..=3.
    pub tier: u8,
    pub mu: f64,
    pub sigma: f64,
    /// Standardised factor loadings bᵢ.
    pub loading: [f64; FACTORS],
    /// Idiosyncratic weight sᵢ.
    pub idio: f64,
    pub p0: f64,
    pub tick: f64,
}

impl InstrumentDef {
    pub fn sector_code(&self) -> &'static str {
        SECTORS[self.sector]
    }
}

/// Bijective scramble of k into [0, space) for a seed: (offset + k·mult) mod space.
fn scramble(seed: u64, salt: &str, k: u64, space: u64, mult: u64) -> u64 {
    let digest = rng::key(seed, salt);
    let offset = u64::from_le_bytes(digest[..8].try_into().unwrap()) % space;
    (offset + (k % space) * mult % space) % space
}

fn security_id(seed: u64, k: u64) -> String {
    // 2_654_435_761 is coprime with 31^8, so the map k -> id is a bijection.
    let mut n = scramble(seed, "security-id", k, ID_SPACE, 2_654_435_761);
    let mut body = [0u8; 8];
    for c in body.iter_mut().rev() {
        *c = ID_ALPHABET[(n % 31) as usize];
        n /= 31;
    }
    let check = body.iter().map(|&b| u32::from(b)).sum::<u32>() % 10;
    format!("EXG{}{check}", std::str::from_utf8(&body).unwrap())
}

fn ticker(seed: u64, k: u64) -> String {
    // 1_103_515_245 is coprime with 26^4.
    let mut n = scramble(seed, "ticker", k, TICKER_SPACE, 1_103_515_245);
    let mut t = [0u8; 4];
    for c in t.iter_mut().rev() {
        *c = b'A' + (n % 26) as u8;
        n /= 26;
    }
    String::from_utf8(t.to_vec()).unwrap()
}

/// Instrument `k` of the universe of `seed`.
pub fn instrument(seed: u64, k: u32, m: &ModelConfig, fm: &FactorModel) -> InstrumentDef {
    let mut r = rng::nth(&rng::key(seed, "universe"), u64::from(k));
    // The first 22 names cover every sector twice; the rest are drawn.
    let sector = if k < 22 {
        (k % 11) as usize
    } else {
        r.random_range(0..11)
    };
    let u: f64 = r.random();
    let tier = if u < m.tier_name_share[0] {
        1
    } else if u < m.tier_name_share[0] + m.tier_name_share[1] {
        2
    } else {
        3
    };
    let z: f64 = StandardNormal.sample(&mut r);
    let mu = m.mu_mean + m.mu_sd * z;
    let disp: f64 = r.random_range(-1.0..=1.0);
    let sigma = m.sigma_by_tier[usize::from(tier - 1)] * (1.0 + m.sigma_dispersion * disp);
    let beta_m = r.random_range(m.beta_market[0]..=m.beta_market[1]);
    let beta_s = r.random_range(m.beta_sector[0]..=m.beta_sector[1]);
    let mut loading = [0.0; FACTORS];
    loading[0] = beta_m * m.market_vol / sigma;
    loading[1 + sector] = beta_s * m.sector_vol / sigma;
    let systematic = fm.quad(&loading, &loading);
    if systematic > m.max_systematic_share {
        let scale = (m.max_systematic_share / systematic).sqrt();
        loading.iter_mut().for_each(|b| *b *= scale);
    }
    let idio = (1.0 - fm.quad(&loading, &loading)).max(0.0).sqrt();
    let log_p: f64 = r.random_range(m.price_min.ln()..=m.price_max.ln());
    let tick = if log_p.exp() < 1.0 { 0.0001 } else { 0.01 };
    let p0 = ex11_common::events::px4((log_p.exp() / tick).round().max(1.0) * tick);
    let suffix = NAME_SUFFIXES[r.random_range(0..NAME_SUFFIXES.len())];
    let ticker = ticker(seed, u64::from(k));
    let display = format!("{}{}", &ticker[..1], ticker[1..].to_lowercase());
    InstrumentDef {
        index: k,
        security_id: security_id(seed, u64::from(k)),
        name: format!("{display} {} {suffix}", SECTOR_NAMES[sector]),
        ticker,
        sector,
        tier,
        mu,
        sigma,
        loading,
        idio,
        p0,
        tick,
    }
}

pub fn universe(seed: u64, n: u32, m: &ModelConfig, fm: &FactorModel) -> Vec<InstrumentDef> {
    (0..n).map(|k| instrument(seed, k, m, fm)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use std::collections::HashSet;

    fn fixture(n: u32) -> Vec<InstrumentDef> {
        let cfg = Config::defaults();
        let fm = FactorModel::new(&cfg.model).unwrap();
        universe(42, n, &cfg.model, &fm)
    }

    #[test]
    fn prefix_stable() {
        let small = fixture(100);
        let big = fixture(200);
        assert_eq!(small[..], big[..100]);
    }

    #[test]
    fn ids_and_tickers_unique_and_well_formed() {
        let u = fixture(1000);
        let ids: HashSet<_> = u.iter().map(|i| &i.security_id).collect();
        let tickers: HashSet<_> = u.iter().map(|i| &i.ticker).collect();
        assert_eq!(ids.len(), 1000);
        assert_eq!(tickers.len(), 1000);
        for i in &u {
            assert_eq!(i.security_id.len(), 12);
            assert!(
                i.security_id
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
            );
            assert!(
                (i.idio * i.idio + {
                    let fm = FactorModel::new(&Config::defaults().model).unwrap();
                    fm.quad(&i.loading, &i.loading)
                } - 1.0)
                    .abs()
                    < 1e-9
            );
        }
    }

    #[test]
    fn every_sector_has_two_names_at_22() {
        let u = fixture(22);
        for s in 0..11 {
            assert_eq!(u.iter().filter(|i| i.sector == s).count(), 2);
        }
    }
}

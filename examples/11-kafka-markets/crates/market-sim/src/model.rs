//! The price process (DESIGN §3.1 "Price process"): GBM with a market + 11-sector
//! factor model, Merton jumps and a U-shaped intraday volatility.
//!
//! Per instrument i and one-second step Δ (in years):
//!   r = (μᵢ − λκ − σᵢ(τ)²/2)Δ + σᵢ(τ)√Δ·Zᵢ + Jᵢ,   S ← S·exp(r)
//!   Zᵢ = bᵢ·F + sᵢ·εᵢ,  F = L·u,  L = chol(C_F),  sᵢ = √(1 − bᵢᵀC_F bᵢ)
//! so Var(Zᵢ) = 1 and corr(Zᵢ, Zⱼ) = bᵢᵀC_F bⱼ (closed form, used by the tests).

use anyhow::{Result, bail};

use crate::config::ModelConfig;

pub const FACTORS: usize = 12;
pub type Matrix = [[f64; FACTORS]; FACTORS];

/// The factor correlation matrix C_F and its Cholesky factor.
#[derive(Debug, Clone)]
pub struct FactorModel {
    pub corr: Matrix,
    pub chol: Matrix,
}

impl FactorModel {
    pub fn new(m: &ModelConfig) -> Result<Self> {
        let mut corr = [[0.0; FACTORS]; FACTORS];
        for (i, row) in corr.iter_mut().enumerate() {
            for (j, c) in row.iter_mut().enumerate() {
                *c = if i == j {
                    1.0
                } else if i > 0 && j > 0 {
                    m.sector_correlation
                } else {
                    0.0
                };
            }
        }
        let chol = cholesky(&corr)?;
        Ok(Self { corr, chol })
    }

    /// F = L·u.
    pub fn factors(&self, u: &[f64; FACTORS]) -> [f64; FACTORS] {
        let mut f = [0.0; FACTORS];
        for (i, fi) in f.iter_mut().enumerate() {
            *fi = (0..=i).map(|j| self.chol[i][j] * u[j]).sum();
        }
        f
    }

    /// bᵀ C_F c.
    pub fn quad(&self, b: &[f64; FACTORS], c: &[f64; FACTORS]) -> f64 {
        (0..FACTORS)
            .map(|i| {
                (0..FACTORS)
                    .map(|j| b[i] * self.corr[i][j] * c[j])
                    .sum::<f64>()
            })
            .sum()
    }
}

/// Lower-triangular L with L·Lᵀ = a.
pub fn cholesky(a: &Matrix) -> Result<Matrix> {
    let mut l = [[0.0; FACTORS]; FACTORS];
    for i in 0..FACTORS {
        for j in 0..=i {
            let s: f64 = (0..j).map(|k| l[i][k] * l[j][k]).sum();
            if i == j {
                let d = a[i][i] - s;
                if d <= 0.0 {
                    bail!("the factor correlation matrix is not positive definite");
                }
                l[i][j] = d.sqrt();
            } else {
                l[i][j] = (a[i][j] - s) / l[j][j];
            }
        }
    }
    Ok(l)
}

/// g(τ) = c·(1 + a·e^(−τ/b) + a·e^(−(1−τ)/b)), with ∫₀¹ g² dτ = 1.
#[derive(Debug, Clone, Copy)]
pub struct Intraday {
    a: f64,
    b: f64,
    c: f64,
}

impl Intraday {
    pub fn new(a: f64, b: f64) -> Self {
        let raw = |t: f64| 1.0 + a * (-t / b).exp() + a * (-(1.0 - t) / b).exp();
        // Simpson's rule on ∫ raw² over [0, 1].
        let n = 20_000;
        let h = 1.0 / f64::from(n);
        let mut s = raw(0.0).powi(2) + raw(1.0).powi(2);
        for k in 1..n {
            let w = if k % 2 == 1 { 4.0 } else { 2.0 };
            s += w * raw(f64::from(k) * h).powi(2);
        }
        let integral = s * h / 3.0;
        Self {
            a,
            b,
            c: 1.0 / integral.sqrt(),
        }
    }

    /// Volatility multiplier.
    pub fn g(&self, tau: f64) -> f64 {
        self.c * (1.0 + self.a * (-tau / self.b).exp() + self.a * (-(1.0 - tau) / self.b).exp())
    }

    /// Activity profile h = g² (mean 1 over the session).
    pub fn h(&self, tau: f64) -> f64 {
        self.g(tau).powi(2)
    }
}

/// Constants of the per-step return, shared by every instrument.
#[derive(Debug, Clone)]
pub struct StepConstants {
    /// Δ in years.
    pub dt: f64,
    pub sqrt_dt: f64,
    /// Jump intensity per step (Poisson mean).
    pub jump_lambda_step: f64,
    /// λκ in per-year units (the jump drift compensation).
    pub jump_compensation: f64,
    pub jump_mean: f64,
    pub jump_sd: f64,
}

impl StepConstants {
    pub fn new(m: &ModelConfig, session_seconds: u32) -> Self {
        let steps_per_year = m.trading_days_per_year * f64::from(session_seconds);
        let dt = 1.0 / steps_per_year;
        let kappa = (m.jump_mean + m.jump_sd * m.jump_sd / 2.0).exp() - 1.0;
        let lambda_year = m.jump_lambda_per_day * m.trading_days_per_year;
        Self {
            dt,
            sqrt_dt: dt.sqrt(),
            jump_lambda_step: m.jump_lambda_per_day / f64::from(session_seconds),
            jump_compensation: lambda_year * kappa,
            jump_mean: m.jump_mean,
            jump_sd: m.jump_sd,
        }
    }

    /// The log return for drift `mu`, volatility `sigma_tau` (already scaled by
    /// g(τ)), standardised shock `z` and jump sum `jump`.
    pub fn log_return(&self, mu: f64, sigma_tau: f64, z: f64, jump: f64) -> f64 {
        (mu - self.jump_compensation - sigma_tau * sigma_tau / 2.0) * self.dt
            + sigma_tau * self.sqrt_dt * z
            + jump
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    #[test]
    fn cholesky_reproduces_the_matrix() {
        let fm = FactorModel::new(&Config::defaults().model).unwrap();
        for i in 0..FACTORS {
            for j in 0..FACTORS {
                let v: f64 = (0..FACTORS).map(|k| fm.chol[i][k] * fm.chol[j][k]).sum();
                assert!((v - fm.corr[i][j]).abs() < 1e-12);
            }
        }
    }

    #[test]
    fn intraday_profile_keeps_daily_variance() {
        let g = Intraday::new(1.5, 0.08);
        let n = 23_400;
        let mean_h: f64 = (0..n)
            .map(|k| g.h((f64::from(k) + 0.5) / f64::from(n)))
            .sum::<f64>()
            / f64::from(n);
        assert!((mean_h - 1.0).abs() < 1e-3, "mean of g² = {mean_h}");
        assert!(
            g.g(0.001) > 2.0 * g.g(0.5),
            "U-shape: open busier than midday"
        );
        assert!(
            g.g(0.999) > 2.0 * g.g(0.5),
            "U-shape: close busier than midday"
        );
    }
}

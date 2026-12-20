//! Simulated business days and the session clock (DESIGN §3.1 "Clock and calendar").

use chrono::{DateTime, Datelike, Duration, NaiveDate, Utc, Weekday};

use crate::config::SimConfig;

/// Skip to a weekday (a start date on a weekend moves forward).
pub fn business_day(d: NaiveDate) -> NaiveDate {
    let mut d = d;
    while matches!(d.weekday(), Weekday::Sat | Weekday::Sun) {
        d = d.succ_opt().expect("date in range");
    }
    d
}

pub fn next_business_day(d: NaiveDate) -> NaiveDate {
    business_day(d.succ_opt().expect("date in range"))
}

/// Days since 1970-01-01 (the RNG's day index).
pub fn day_index(d: NaiveDate) -> u32 {
    u32::try_from((d - NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()).num_days())
        .expect("date after 1970")
}

/// The UTC instant of `step` seconds (plus `micros`) into the session of `d`.
pub fn sim_time(sim: &SimConfig, d: NaiveDate, step: u32, micros: u32) -> DateTime<Utc> {
    d.and_time(sim.session_open).and_utc()
        + Duration::seconds(i64::from(step))
        + Duration::microseconds(i64::from(micros))
}

/// Fraction of the session elapsed at the middle of `step`, in (0, 1).
pub fn tau(sim: &SimConfig, step: u32) -> f64 {
    (f64::from(step) + 0.5) / f64::from(sim.session_seconds)
}

pub fn fmt_date(d: NaiveDate) -> String {
    d.format("%Y-%m-%d").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weekends_are_skipped() {
        let fri = NaiveDate::from_ymd_opt(2026, 1, 9).unwrap();
        assert_eq!(
            next_business_day(fri),
            NaiveDate::from_ymd_opt(2026, 1, 12).unwrap()
        );
        let sat = NaiveDate::from_ymd_opt(2026, 1, 10).unwrap();
        assert_eq!(
            business_day(sat),
            NaiveDate::from_ymd_opt(2026, 1, 12).unwrap()
        );
    }
}

//! `market-sim`: a deterministic market-data generator (DESIGN §3.1).
//!
//! The library holds the model ([`market::Sim`]) so the statistical tests can
//! drive it directly; the binary adds pacing, the control plane and the sinks.

pub mod calendar;
pub mod config;
pub mod market;
pub mod model;
pub mod rng;
pub mod universe;

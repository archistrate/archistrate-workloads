//! 11-kafka-markets shared code: Kafka client settings (workloads ADR 0003),
//! CloudEvents headers, event and control-plane types, the JSON Schemas and
//! Java-compatible key partitioning.
//!
//! `ex11-common` is harvested into `libs/rust/ae-events` in platform Phase 4.

pub mod cloudevents;
pub mod control;
pub mod events;
pub mod evidence;
pub mod groups;
pub mod kafka;
pub mod lake;
pub mod murmur2;
pub mod plane;
#[cfg(feature = "s3")]
pub mod s3;
pub mod schemas;
#[cfg(feature = "sink")]
pub mod sink;
pub mod topics;

use chrono::{DateTime, SecondsFormat, Utc};

/// RFC 3339, UTC, microseconds: the one timestamp format of every payload.
pub fn fmt_time(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Micros, true)
}

/// The wall clock, formatted with [`fmt_time`].
pub fn now() -> String {
    fmt_time(Utc::now())
}

/// Logs to stderr: JSON when `EX11_LOG_FORMAT=json` (in-cluster), text otherwise.
/// The level comes from `RUST_LOG` (default `info`).
pub fn init_logging() {
    use tracing_subscriber::{EnvFilter, fmt};
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let json = std::env::var("EX11_LOG_FORMAT").is_ok_and(|v| v == "json");
    let builder = fmt().with_env_filter(filter).with_writer(std::io::stderr);
    if json {
        builder.json().flatten_event(true).init();
    } else {
        builder.init();
    }
}

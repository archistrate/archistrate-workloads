//! The example's topics (DESIGN §3.2). One prefix (`ex11.`) gives one prefixed
//! ACL and a clean teardown.

pub const PREFIX: &str = "ex11.";
pub const SCRATCH_PREFIX: &str = "ex11.scratch.";

pub const TRADES: &str = "ex11.markets.trades.v1";
pub const QUOTES: &str = "ex11.markets.quotes.v1";
pub const INSTRUMENTS: &str = "ex11.markets.instruments.v1";
pub const BARS_1M: &str = "ex11.markets.bars.1m.v1";
pub const CONTROL: &str = "ex11.lab.control.v1";
pub const STATE: &str = "ex11.lab.state.v1";
pub const AUDIT: &str = "ex11.lab.audit.v1";
pub const EVENTS: &str = "ex11.lab.events.v1";

/// The DLQ of a source topic (workloads ADR 0003, decision 10).
pub fn dlq(topic: &str) -> String {
    format!("{topic}.dlq")
}

/// Topics a bounded run may target: the market topics and scratch topics.
pub fn is_run_target(topic: &str) -> bool {
    topic.starts_with("ex11.markets.") || topic.starts_with(SCRATCH_PREFIX)
}

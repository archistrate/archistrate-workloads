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

/// The consumer group of ClickHouse's Kafka engine (DESIGN §7.6). The platform's
/// grant fixes the name, so it is the example's one group outside [`PREFIX`].
pub const CLICKHOUSE_GROUP: &str = "clickhouse.ex11_markets";

/// Whether a consumer group belongs to the example.
pub fn is_own_group(id: &str) -> bool {
    id.starts_with(PREFIX) || id == CLICKHOUSE_GROUP
}

/// The DLQ of a source topic (workloads ADR 0003, decision 10).
pub fn dlq(topic: &str) -> String {
    format!("{topic}.dlq")
}

/// The schema (`schemas/<name>.json`) of a topic's records. DLQs keep the failed
/// record as it was and scratch topics take anything, so they have none: a
/// record's own `ce_dataschema` header names its schema there.
pub fn schema_of(topic: &str) -> Option<&'static str> {
    match topic {
        TRADES => Some("trade.v1"),
        QUOTES => Some("quote.v1"),
        INSTRUMENTS => Some("instrument.v1"),
        BARS_1M => Some("bar-1m.v1"),
        CONTROL => Some("control.v1"),
        STATE => Some("state.v1"),
        AUDIT => Some("audit.v1"),
        EVENTS => Some("lab-event.v1"),
        _ => None,
    }
}

/// Topics a bounded run may target: the market topics and scratch topics.
pub fn is_run_target(topic: &str) -> bool {
    topic.starts_with("ex11.markets.") || topic.starts_with(SCRATCH_PREFIX)
}

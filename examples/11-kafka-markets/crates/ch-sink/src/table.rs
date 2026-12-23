//! ClickHouse as a sink's destination (DESIGN §7.6): a batch is one INSERT with
//! `insert_deduplication_token = <topic>/<partition>/<first>-<last>`. A replay
//! cuts the same batches, so ClickHouse recognises the token and drops the rows:
//! at-least-once delivery, effectively exactly-once rows.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, NaiveDate};
use clickhouse::{Client, Row};
use ex11_common::control::ChSinkKnobs;
use ex11_common::events::{Side, Trade};
use ex11_common::sink::{self, BatchId, Destination, Event, Names, Origin, Poison, Written};
use serde::{Deserialize, Serialize};
use serde_json::json;

pub const TABLE: &str = "trades_consumer";

/// A row of `trades_consumer` in RowBinary (sql/schema.sql has the types).
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
pub struct TradeRow {
    event_id: String,
    producer_id: String,
    seq: u64,
    /// `Date`: days since 1970.
    sim_date: u16,
    /// `DateTime64(6)`: microseconds.
    event_time: i64,
    ingest_time: i64,
    security_id: String,
    ticker: String,
    /// `Decimal(18, 4)`: ten-thousandths.
    price: i64,
    size: u64,
    side: String,
    venue: String,
    kafka_partition: i32,
    kafka_offset: i64,
    /// `DateTime64(3)`: milliseconds.
    kafka_timestamp: i64,
    written_by: String,
}

impl TradeRow {
    /// Its size in RowBinary, uncompressed: the numbers, and each string behind a length byte.
    fn bytes(&self) -> usize {
        let strings = [
            &self.event_id,
            &self.producer_id,
            &self.security_id,
            &self.ticker,
            &self.side,
            &self.venue,
            &self.written_by,
        ];
        2 + 4 + 7 * 8 + strings.iter().map(|s| s.len() + 1).sum::<usize>()
    }
}

fn micros(t: &str) -> Result<i64> {
    Ok(DateTime::parse_from_rfc3339(t)
        .with_context(|| format!("bad time {t}"))?
        .timestamp_micros())
}

fn days(d: &str) -> Result<u16> {
    let date = NaiveDate::parse_from_str(d, "%Y-%m-%d").with_context(|| format!("bad date {d}"))?;
    u16::try_from((date - NaiveDate::default()).num_days())
        .with_context(|| format!("{d} is outside ClickHouse's Date"))
}

fn row(t: Trade, at: Origin) -> Result<TradeRow> {
    Ok(TradeRow {
        seq: t.meta.seq,
        sim_date: days(&t.meta.sim_date)?,
        event_time: micros(&t.meta.event_time)?,
        ingest_time: micros(&t.meta.ingest_time)?,
        event_id: t.meta.event_id,
        producer_id: t.meta.producer_id,
        security_id: t.security_id,
        ticker: t.ticker,
        price: (t.price * 10_000.0).round() as i64,
        size: t.size,
        side: match t.side {
            Side::Buy => "B",
            Side::Sell => "S",
        }
        .into(),
        venue: t.venue,
        kafka_partition: at.partition,
        kafka_offset: at.offset,
        kafka_timestamp: at.timestamp_ms,
        written_by: String::new(),
    })
}

#[derive(Default)]
pub struct Trades(Vec<TradeRow>);

impl sink::Rows for Trades {
    fn add(&mut self, event: Event, at: Origin) -> Result<()> {
        match event {
            Event::Trade(t) => self.0.push(row(t, at)?),
            Event::Quote(_) => bail!("ch-sink has no table for quotes"),
        }
        Ok(())
    }

    fn len(&self) -> usize {
        self.0.len()
    }
}

/// The batch's name: the same after every replay.
pub fn token(id: &BatchId) -> String {
    format!("{}/{}/{}-{}", id.topic, id.partition, id.first, id.last)
}

pub struct ClickHouse {
    client: Client,
    instance: String,
}

impl ClickHouse {
    pub fn new(client: Client, instance: String) -> Self {
        Self {
            // Its user may only INSERT: no SELECT to fetch the table's columns with.
            client: client.with_validation(false),
            instance,
        }
    }
}

impl Destination for ClickHouse {
    const COMPONENT: &'static str = "ch-sink";
    const NAMES: Names = Names {
        written: "inserted",
        failed: "insert-failed",
        errors: "insert_errors",
        queue: "insert_queue",
    };
    type Knobs = ChSinkKnobs;
    type Rows = Trades;
    type Encoded = Vec<TradeRow>;

    fn encode(&self, _: &BatchId, trades: Trades) -> Result<Vec<TradeRow>> {
        let mut rows = trades.0;
        for r in &mut rows {
            r.written_by.clone_from(&self.instance);
        }
        Ok(rows)
    }

    async fn write(
        &self,
        id: &BatchId,
        rows: &Vec<TradeRow>,
        poison: &[Poison],
    ) -> Result<Written> {
        // lake-sink writes the poison records to the topic's DLQ; here they are only counted.
        let mut details = json!({"poison": poison.len()});
        if !rows.is_empty() {
            let token = token(id);
            // async_insert is on in the user's profile. The server would then merge batches,
            // and the token would no longer name what is written.
            let mut insert = self
                .client
                .insert::<TradeRow>(TABLE)
                .await?
                .with_setting("async_insert", "0")
                .with_setting("insert_deduplicate", "1")
                .with_setting("insert_deduplication_token", token.clone())
                .with_timeouts(Some(Duration::from_secs(10)), Some(Duration::from_secs(60)));
            for r in rows {
                insert.write(r).await?;
            }
            insert.end().await?;
            details["token"] = token.into();
        }
        Ok(Written {
            bytes: rows.iter().map(|r| r.bytes() as u64).sum(),
            details: details.as_object().cloned().unwrap_or_default(),
            ..Written::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clickhouse::test::{Mock, handlers, status};
    use ex11_common::events::Meta;
    use ex11_common::sink::Rows;

    fn trade(seq: u64, price: f64) -> Trade {
        Trade {
            meta: Meta {
                producer_id: "market-sim-0".into(),
                seq,
                sim_date: "2026-01-05".into(),
                event_time: "2026-01-05T15:00:00.123456Z".into(),
                ingest_time: "2026-12-22T18:00:00.000001Z".into(),
                event_id: format!("market-sim-0:trade:BBG00SIM0001:2026-01-05:{seq}"),
            },
            security_id: "BBG00SIM0001".into(),
            ticker: "AAA".into(),
            price,
            size: 100,
            side: Side::Sell,
            venue: "XNYS".into(),
        }
    }

    fn at(offset: i64) -> Origin {
        Origin {
            partition: 3,
            offset,
            timestamp_ms: 1_798_000_000_123,
        }
    }

    fn id(rows: usize) -> BatchId {
        BatchId {
            topic: "ex11.markets.trades.v1".into(),
            partition: 3,
            first: 100,
            last: 199,
            records: 100,
            rows,
        }
    }

    #[test]
    fn a_row_keeps_exact_prices_and_times() {
        // 1.005 and 0.29 aren't exact in binary: truncating would lose a tick.
        for (px, want) in [(1.005, 10_050), (0.29, 2_900), (101.2345, 1_012_345)] {
            assert_eq!(row(trade(1, px), at(7)).unwrap().price, want);
        }
        let r = row(trade(1, 1.0), at(7)).unwrap();
        assert_eq!(r.sim_date, 20_458);
        assert_eq!(r.event_time, 1_767_625_200_123_456);
        assert_eq!(r.side, "S");
        assert_eq!((r.kafka_partition, r.kafka_offset), (3, 7));
        let mut bad = trade(1, 1.0);
        bad.meta.event_time = "yesterday".into();
        assert!(row(bad, at(7)).is_err());
    }

    #[test]
    fn a_batchs_token_names_its_offsets() {
        assert_eq!(token(&id(1)), "ex11.markets.trades.v1/3/100-199");
    }

    #[tokio::test]
    async fn a_failed_insert_is_an_error_and_a_retry_sends_the_same_rows() {
        let mock = Mock::new();
        let ch = ClickHouse::new(Client::default().with_mock(&mock), "ch-sink-0".into());
        let mut trades = Trades::default();
        for o in [100, 101] {
            trades
                .add(Event::Trade(trade(o as u64, 10.0)), at(o))
                .unwrap();
        }
        let id = id(trades.len());
        let rows = ch.encode(&id, trades).unwrap();

        mock.add(handlers::failure(status::SERVICE_UNAVAILABLE));
        assert!(ch.write(&id, &rows, &[]).await.is_err());

        let sent = mock.add(handlers::record::<TradeRow>());
        let w = ch.write(&id, &rows, &[]).await.unwrap();
        assert_eq!(w.details["token"], json!(token(&id)));
        let sent: Vec<TradeRow> = sent.collect().await;
        assert_eq!(sent, rows);
        assert!(sent.iter().all(|r| r.written_by == "ch-sink-0"));
    }

    #[tokio::test]
    async fn a_batch_without_rows_sends_nothing() {
        // The mock has no handler: a request would fail.
        let mock = Mock::new();
        let ch = ClickHouse::new(Client::default().with_mock(&mock), "ch-sink-0".into());
        let w = ch.write(&id(0), &vec![], &[]).await.unwrap();
        assert!(!w.details.contains_key("token"));
    }
}

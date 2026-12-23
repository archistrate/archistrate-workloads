//! Rows of one batch, grouped by simulated date and hour, as Arrow columns, and
//! their Parquet encoding (zstd). Prices are `DECIMAL(18,4)`: the payload's
//! 4-decimal grid (DESIGN §3.3), so OHLC from the lake equals OHLC from Kafka
//! exactly (K.5's reconciliation).

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow_array::builder::{
    Date32Builder, Decimal128Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder, TimestampMillisecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use chrono::{DateTime, NaiveDate, Timelike};
use ex11_common::events::{Meta, Quote, Side, Trade};
use ex11_common::sink::{self, Event, Origin};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entity {
    Trade,
    Quote,
}

const PRICE: DataType = DataType::Decimal128(18, 4);

fn utc(unit: TimeUnit) -> DataType {
    DataType::Timestamp(unit, Some("UTC".into()))
}

pub fn schema(entity: Entity) -> SchemaRef {
    let mut f = vec![
        Field::new("event_id", DataType::Utf8, false),
        Field::new("producer_id", DataType::Utf8, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("sim_date", DataType::Date32, false),
        Field::new("event_time", utc(TimeUnit::Microsecond), false),
        Field::new("ingest_time", utc(TimeUnit::Microsecond), false),
        Field::new("security_id", DataType::Utf8, false),
        Field::new("ticker", DataType::Utf8, false),
    ];
    match entity {
        Entity::Trade => f.extend([
            Field::new("price", PRICE, false),
            Field::new("size", DataType::Int64, false),
            Field::new("side", DataType::Utf8, false),
            Field::new("venue", DataType::Utf8, false),
        ]),
        Entity::Quote => f.extend([
            Field::new("bid_px", PRICE, false),
            Field::new("bid_sz", DataType::Int64, false),
            Field::new("ask_px", PRICE, false),
            Field::new("ask_sz", DataType::Int64, false),
        ]),
    }
    f.extend([
        Field::new("kafka_partition", DataType::Int32, false),
        Field::new("kafka_offset", DataType::Int64, false),
        Field::new("kafka_timestamp", utc(TimeUnit::Millisecond), false),
    ]);
    Arc::new(Schema::new(f))
}

fn micros(t: &str) -> Result<i64> {
    Ok(DateTime::parse_from_rfc3339(t)
        .with_context(|| format!("bad time {t}"))?
        .timestamp_micros())
}

fn days(d: &str) -> Result<i32> {
    let date = NaiveDate::parse_from_str(d, "%Y-%m-%d").with_context(|| format!("bad date {d}"))?;
    Ok((date - NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch")).num_days() as i32)
}

fn decimal4(px: f64) -> i128 {
    (px * 10_000.0).round() as i128
}

/// The simulated date and hour a row lands under.
pub fn place(meta: &Meta) -> Result<(String, u8)> {
    let t = DateTime::parse_from_rfc3339(&meta.event_time)
        .with_context(|| format!("bad event_time {}", meta.event_time))?;
    Ok((meta.sim_date.clone(), t.hour() as u8))
}

/// A batch's rows per (sim_date, hour): one object each.
#[derive(Default)]
pub struct Hours(pub BTreeMap<(String, u8), Rows>);

impl sink::Rows for Hours {
    fn add(&mut self, event: Event, at: Origin) -> Result<()> {
        let (meta, entity) = match &event {
            Event::Trade(t) => (&t.meta, Entity::Trade),
            Event::Quote(q) => (&q.meta, Entity::Quote),
        };
        let rows = self
            .0
            .entry(place(meta)?)
            .or_insert_with(|| Rows::new(entity));
        match &event {
            Event::Trade(t) => rows.push_trade(t, at),
            Event::Quote(q) => rows.push_quote(q, at),
        }
    }

    fn len(&self) -> usize {
        self.0.values().map(Rows::len).sum()
    }
}

/// The columns of one (date, hour) group of a batch.
pub struct Rows {
    entity: Entity,
    event_id: StringBuilder,
    producer_id: StringBuilder,
    seq: Int64Builder,
    sim_date: Date32Builder,
    event_time: TimestampMicrosecondBuilder,
    ingest_time: TimestampMicrosecondBuilder,
    security_id: StringBuilder,
    ticker: StringBuilder,
    /// price | bid_px
    px1: Decimal128Builder,
    /// size | bid_sz
    sz1: Int64Builder,
    /// side (trades)
    side: StringBuilder,
    /// venue (trades)
    venue: StringBuilder,
    /// ask_px (quotes)
    px2: Decimal128Builder,
    /// ask_sz (quotes)
    sz2: Int64Builder,
    kafka_partition: Int32Builder,
    kafka_offset: Int64Builder,
    kafka_timestamp: TimestampMillisecondBuilder,
    len: usize,
}

impl Rows {
    pub fn new(entity: Entity) -> Self {
        Self {
            entity,
            event_id: StringBuilder::new(),
            producer_id: StringBuilder::new(),
            seq: Int64Builder::new(),
            sim_date: Date32Builder::new(),
            event_time: TimestampMicrosecondBuilder::new().with_timezone("UTC"),
            ingest_time: TimestampMicrosecondBuilder::new().with_timezone("UTC"),
            security_id: StringBuilder::new(),
            ticker: StringBuilder::new(),
            px1: Decimal128Builder::new().with_data_type(PRICE),
            sz1: Int64Builder::new(),
            side: StringBuilder::new(),
            venue: StringBuilder::new(),
            px2: Decimal128Builder::new().with_data_type(PRICE),
            sz2: Int64Builder::new(),
            kafka_partition: Int32Builder::new(),
            kafka_offset: Int64Builder::new(),
            kafka_timestamp: TimestampMillisecondBuilder::new().with_timezone("UTC"),
            len: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    fn meta(&mut self, m: &Meta, security_id: &str, ticker: &str) -> Result<()> {
        // Parse first, so a bad row leaves no partial columns behind.
        let (date, et, it) = (
            days(&m.sim_date)?,
            micros(&m.event_time)?,
            micros(&m.ingest_time)?,
        );
        self.event_id.append_value(&m.event_id);
        self.producer_id.append_value(&m.producer_id);
        self.seq.append_value(m.seq as i64);
        self.sim_date.append_value(date);
        self.event_time.append_value(et);
        self.ingest_time.append_value(it);
        self.security_id.append_value(security_id);
        self.ticker.append_value(ticker);
        Ok(())
    }

    fn origin(&mut self, o: Origin) {
        self.kafka_partition.append_value(o.partition);
        self.kafka_offset.append_value(o.offset);
        self.kafka_timestamp.append_value(o.timestamp_ms);
        self.len += 1;
    }

    pub fn push_trade(&mut self, t: &Trade, o: Origin) -> Result<()> {
        debug_assert_eq!(self.entity, Entity::Trade);
        self.meta(&t.meta, &t.security_id, &t.ticker)?;
        self.px1.append_value(decimal4(t.price));
        self.sz1.append_value(t.size as i64);
        self.side.append_value(match t.side {
            Side::Buy => "B",
            Side::Sell => "S",
        });
        self.venue.append_value(&t.venue);
        self.origin(o);
        Ok(())
    }

    pub fn push_quote(&mut self, q: &Quote, o: Origin) -> Result<()> {
        debug_assert_eq!(self.entity, Entity::Quote);
        self.meta(&q.meta, &q.security_id, &q.ticker)?;
        self.px1.append_value(decimal4(q.bid_px));
        self.sz1.append_value(q.bid_sz as i64);
        self.px2.append_value(decimal4(q.ask_px));
        self.sz2.append_value(q.ask_sz as i64);
        self.origin(o);
        Ok(())
    }

    /// The Arrow batch of these rows.
    pub fn finish(mut self) -> Result<RecordBatch> {
        let mut cols: Vec<ArrayRef> = vec![
            Arc::new(self.event_id.finish()),
            Arc::new(self.producer_id.finish()),
            Arc::new(self.seq.finish()),
            Arc::new(self.sim_date.finish()),
            Arc::new(self.event_time.finish()),
            Arc::new(self.ingest_time.finish()),
            Arc::new(self.security_id.finish()),
            Arc::new(self.ticker.finish()),
        ];
        match self.entity {
            Entity::Trade => cols.extend::<[ArrayRef; 4]>([
                Arc::new(self.px1.finish()),
                Arc::new(self.sz1.finish()),
                Arc::new(self.side.finish()),
                Arc::new(self.venue.finish()),
            ]),
            Entity::Quote => cols.extend::<[ArrayRef; 4]>([
                Arc::new(self.px1.finish()),
                Arc::new(self.sz1.finish()),
                Arc::new(self.px2.finish()),
                Arc::new(self.sz2.finish()),
            ]),
        }
        cols.extend::<[ArrayRef; 3]>([
            Arc::new(self.kafka_partition.finish()),
            Arc::new(self.kafka_offset.finish()),
            Arc::new(self.kafka_timestamp.finish()),
        ]);
        RecordBatch::try_new(schema(self.entity), cols).context("assembling the record batch")
    }
}

/// One Parquet file (zstd). The key-value metadata names the Kafka source; it
/// holds nothing wall-clock, so a replay writes the same bytes.
pub fn encode(batch: &RecordBatch, source: &[(&str, String)]) -> Result<Vec<u8>> {
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_key_value_metadata(Some(
            source
                .iter()
                .map(|(k, v)| KeyValue::new((*k).to_owned(), v.clone()))
                .collect(),
        ))
        .build();
    let mut out = Vec::new();
    let mut w = ArrowWriter::try_new(&mut out, batch.schema(), Some(props))?;
    w.write(batch)?;
    w.close()?;
    Ok(out)
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Decimal128Type, Int64Type};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    pub fn trade(seq: u64, price: f64, time: &str) -> Trade {
        serde_json::from_value(serde_json::json!({
            "producer_id": "market-sim-0", "seq": seq, "sim_date": "2026-01-05",
            "event_time": time, "ingest_time": "2026-12-21T18:00:00.123456Z",
            "event_id": format!("market-sim-0:trade:BBG000000001:2026-01-05:{seq}"),
            "security_id": "BBG000000001", "ticker": "AAA", "price": price, "size": 300,
            "side": "B", "venue": "XNAS"}))
        .unwrap()
    }

    fn at(offset: i64) -> Origin {
        Origin {
            partition: 2,
            offset,
            timestamp_ms: 1_766_340_000_123,
        }
    }

    #[test]
    fn trades_round_trip_through_parquet_with_exact_prices() {
        let t = trade(7, 123.4567, "2026-01-05T15:59:59.250000Z");
        assert_eq!(place(&t.meta).unwrap(), ("2026-01-05".into(), 15));
        let mut rows = Rows::new(Entity::Trade);
        rows.push_trade(&t, at(41)).unwrap();
        // A row whose time doesn't parse is refused before it touches the columns.
        let mut bad = trade(8, 1.0, "2026-01-05T15:59:59.000000Z");
        bad.meta.ingest_time = "yesterday".into();
        assert!(rows.push_trade(&bad, at(42)).is_err());
        assert_eq!(rows.len(), 1);
        let batch = rows.finish().unwrap();
        let source = [("ex11.topic", "ex11.markets.trades.v1".to_owned())];
        let bytes = encode(&batch, &source).unwrap();
        // Deterministic: the same rows give the same bytes.
        assert_eq!(bytes, encode(&batch, &source).unwrap());
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let kv = reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .clone();
        assert!(kv.iter().any(|k| k.key == "ex11.topic"));
        let got: Vec<RecordBatch> = reader.build().unwrap().map(Result::unwrap).collect();
        assert_eq!(got.len(), 1);
        let b = &got[0];
        assert_eq!(b.num_rows(), 1);
        let price = b.column_by_name("price").unwrap();
        assert_eq!(price.data_type(), &DataType::Decimal128(18, 4));
        assert_eq!(price.as_primitive::<Decimal128Type>().value(0), 1_234_567);
        let offset = b.column_by_name("kafka_offset").unwrap();
        assert_eq!(offset.as_primitive::<Int64Type>().value(0), 41);
    }
}

//! The example's tables and views (`sql/schema.sql`), created and dropped as the
//! owner of the database: `ch-sink schema apply|drop|list`.

use anyhow::{Context, Result, bail};
use clap::ValueEnum;
use clickhouse::Client;

use crate::client;

const SCHEMA: &str = include_str!("../sql/schema.sql");
const COLLECTION: &str = "${KAFKA_COLLECTION}";

/// The views that read the queue go first, which ends the consumption.
const DROP_ORDER: [&str; 9] = [
    "trades_queue_mv",
    "trades_queue_errors_mv",
    "trades_queue",
    "bars_1m_mv",
    "bars_1m",
    "bars_1m_state",
    "trades_kafka_errors",
    "trades_kafka_engine",
    "trades_consumer",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Action {
    /// Create what is missing. `EX11_CH_KAFKA_COLLECTION` names the Kafka collection.
    Apply,
    /// Drop everything, then fail if the database isn't empty.
    Drop,
    /// Print the database's tables and views (`table <name>`).
    List,
}

/// The statements without comment lines.
fn statements(sql: &str) -> Vec<String> {
    let code: String = sql
        .lines()
        .filter(|l| !l.trim_start().starts_with("--"))
        .flat_map(|l| [l, "\n"])
        .collect();
    code.split(";\n")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

/// `CREATE MATERIALIZED VIEW IF NOT EXISTS x …` → `x`.
fn created(statement: &str) -> &str {
    statement
        .split_once("IF NOT EXISTS ")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .unwrap_or("?")
}

/// A name that can stand in the SQL as it is.
fn identifier(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

async fn tables(ch: &Client) -> Result<Vec<String>> {
    Ok(ch
        .query_raw(
            "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name",
        )
        .fetch_all::<String>()
        .await?)
}

pub async fn run(action: Action) -> Result<()> {
    let ch = client::from_env()?;
    match action {
        Action::Apply => {
            let collection = client::required("EX11_CH_KAFKA_COLLECTION")?;
            // Its name is the only thing that keeps other applications from using it.
            if !identifier(&collection) {
                bail!("EX11_CH_KAFKA_COLLECTION is not an identifier");
            }
            for s in statements(SCHEMA) {
                let name = created(&s);
                ch.query_raw(&s.replace(COLLECTION, &collection))
                    .execute()
                    .await
                    .map_err(|e| {
                        anyhow::anyhow!(e.to_string().replace(&collection, "<collection>"))
                    })
                    .with_context(|| format!("creating {name}"))?;
                println!("table {name}: ok");
            }
        }
        Action::Drop => {
            for name in DROP_ORDER {
                ch.query_raw(&format!("DROP TABLE IF EXISTS {name} SYNC"))
                    .execute()
                    .await
                    .with_context(|| format!("dropping {name}"))?;
            }
            let left = tables(&ch).await?;
            if !left.is_empty() {
                bail!("still in the database: {}", left.join(", "));
            }
            println!("dropped: the database is empty");
        }
        Action::List => tables(&ch)
            .await?
            .iter()
            .for_each(|t| println!("table {t}")),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn every_created_object_is_dropped_and_consumption_starts_last() {
        let all = statements(SCHEMA);
        let names: Vec<&str> = all.iter().map(|s| created(s)).collect();
        assert_eq!(
            names.iter().copied().collect::<BTreeSet<_>>(),
            DROP_ORDER.into_iter().collect::<BTreeSet<_>>()
        );
        for s in &all {
            assert!(s.starts_with("CREATE "), "{s}");
        }
        assert_eq!(
            names[names.len() - 3..],
            ["trades_queue", "trades_queue_errors_mv", "trades_queue_mv"]
        );
        // Only the queue names the collection.
        let with: Vec<&str> = all
            .iter()
            .filter(|s| s.contains(COLLECTION))
            .map(|s| created(s))
            .collect();
        assert_eq!(with, ["trades_queue"]);
    }

    #[test]
    fn only_plain_names_get_into_the_sql() {
        assert!(identifier("kafka_ex11_markets_0f3a"));
        for bad in ["", "a b", "a, kafka_topic_list = 'x'", "a)"] {
            assert!(!identifier(bad), "{bad}");
        }
    }
}

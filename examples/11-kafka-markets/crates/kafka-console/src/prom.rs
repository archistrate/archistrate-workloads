//! Instant PromQL queries against the platform's Prometheus (platform P8: Strimzi
//! metrics reporter + Kafka Exporter, scraped by PodMonitors). The console
//! degrades to "metrics unavailable" when the monitoring tier is absent.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};
use serde::Deserialize;

#[derive(Clone)]
pub struct Prometheus {
    base: Option<String>,
    http: reqwest::Client,
}

/// One sample of an instant vector: its labels and value.
#[derive(Debug, Clone)]
pub struct Sample {
    pub labels: BTreeMap<String, String>,
    pub value: f64,
}

impl Sample {
    pub fn label(&self, name: &str) -> &str {
        self.labels.get(name).map(String::as_str).unwrap_or("")
    }
}

#[derive(Deserialize)]
struct Response {
    status: String,
    data: Option<Data>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct Data {
    result: Vec<VectorSample>,
}

#[derive(Deserialize)]
struct VectorSample {
    metric: BTreeMap<String, String>,
    value: (f64, String),
}

#[derive(Deserialize)]
struct RangeResponse {
    status: String,
    data: Option<RangeData>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct RangeData {
    result: Vec<MatrixSample>,
}

#[derive(Deserialize)]
struct MatrixSample {
    metric: BTreeMap<String, String>,
    values: Vec<(f64, String)>,
}

/// One series of a range query: its labels and (unix seconds, value) points.
#[derive(Debug, Clone)]
pub struct Series {
    pub labels: BTreeMap<String, String>,
    pub points: Vec<(f64, f64)>,
}

impl Series {
    pub fn label(&self, name: &str) -> &str {
        self.labels.get(name).map(String::as_str).unwrap_or("")
    }
}

impl Prometheus {
    pub fn new(base: Option<String>, http: reqwest::Client) -> Self {
        Self { base, http }
    }

    pub fn enabled(&self) -> bool {
        self.base.is_some()
    }

    pub async fn query(&self, promql: &str) -> Result<Vec<Sample>> {
        let Some(base) = &self.base else {
            return Ok(vec![]);
        };
        let r: Response = self
            .http
            .get(format!("{base}/api/v1/query"))
            .query(&[("query", promql)])
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .with_context(|| format!("Prometheus query {promql}"))?
            .json()
            .await
            .context("parsing the Prometheus response")?;
        if r.status != "success" {
            bail!("Prometheus: {}", r.error.unwrap_or_default());
        }
        Ok(r.data
            .map(|d| d.result)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|s| {
                let value = s.value.1.parse::<f64>().ok()?;
                value.is_finite().then_some(Sample {
                    labels: s.metric,
                    value,
                })
            })
            .collect())
    }

    /// A range query over the last `window`, one point per `step`.
    pub async fn query_range(
        &self,
        promql: &str,
        window: std::time::Duration,
        step: std::time::Duration,
    ) -> Result<Vec<Series>> {
        let Some(base) = &self.base else {
            return Ok(vec![]);
        };
        let end = chrono::Utc::now().timestamp() as f64;
        let start = end - window.as_secs_f64();
        let r: RangeResponse = self
            .http
            .get(format!("{base}/api/v1/query_range"))
            .query(&[
                ("query", promql.to_owned()),
                ("start", start.to_string()),
                ("end", end.to_string()),
                ("step", step.as_secs().to_string()),
            ])
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .with_context(|| format!("Prometheus range query {promql}"))?
            .json()
            .await
            .context("parsing the Prometheus response")?;
        if r.status != "success" {
            bail!("Prometheus: {}", r.error.unwrap_or_default());
        }
        Ok(r.data
            .map(|d| d.result)
            .unwrap_or_default()
            .into_iter()
            .map(|s| Series {
                labels: s.metric,
                points: s
                    .values
                    .into_iter()
                    .filter_map(|(t, v)| {
                        Some((t, v.parse::<f64>().ok().filter(|v| v.is_finite())?))
                    })
                    .collect(),
            })
            .collect())
    }

    /// Like [`Prometheus::query`], but an error becomes "no data" (logged), so
    /// one missing metric never breaks a page.
    pub async fn query_or_empty(&self, promql: String) -> Vec<Sample> {
        match self.query(&promql).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(error = format!("{e:#}"), "Prometheus query failed");
                vec![]
            }
        }
    }
}

/// A PromQL string literal for a label matcher (`"..."`, escaped).
pub fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

/// The `topic` label value of a topic in the Strimzi Metrics Reporter's series:
/// it sanitizes label values like metric names, so `.` becomes `_` (the reason
/// Kafka warns that topic names differing only in `.`/`_` collide in metrics).
pub fn topic_label(topic: &str) -> String {
    topic
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// The broker id of a Strimzi pod name (`kafka-kafka-2` → 2).
pub fn broker_of_pod(pod: &str) -> Option<i32> {
    pod.rsplit('-').next()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literals_are_escaped() {
        assert_eq!(quote(r#"a"b\c"#), r#""a\"b\\c""#);
        assert_eq!(broker_of_pod("kafka-kafka-2"), Some(2));
        assert_eq!(
            topic_label("ex11.markets.trades.v1"),
            "ex11_markets_trades_v1"
        );
        assert_eq!(topic_label("ex11.scratch.g6-run"), "ex11_scratch_g6_run");
        assert_eq!(broker_of_pod("kafka-entity-operator"), None);
    }
}

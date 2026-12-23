//! `ex11-lab probe`: a topic's availability as a producer sees it (experiments D2, O1, O4).
//!
//! One record to every partition every few hundred milliseconds, **without
//! retries**, so each write reports what the broker (or the missing broker)
//! answered. A producer with retries hides exactly this. Times are seconds since
//! `started_at`, which is the kind node's clock, like the brokers' logs.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use ex11_common::kafka::{Acks, KafkaEnv, ProducerSettings};
use rdkafka::error::KafkaError;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use serde::Serialize;
use serde_json::{Value, json};

use crate::instruments;

/// One write: when it was sent, and how it ended (`ok`, or librdkafka's error name).
#[derive(Debug, Clone)]
struct Write {
    at_ms: u64,
    outcome: String,
    took_ms: u64,
}

/// From the first failed write until one was acknowledged again. Not until the next one
/// that would succeed was *sent*: behind an unanswered request a write can wait for
/// longer than its timeout and still make it, and nothing was acknowledged meanwhile.
#[derive(Debug, Clone, PartialEq, Serialize)]
struct Outage {
    from_s: f64,
    /// `None`: writes still failed when the probe ended.
    to_s: Option<f64>,
    seconds: Option<f64>,
    failed: u64,
    errors: BTreeMap<String, u64>,
}

fn secs(ms: u64) -> f64 {
    ms as f64 / 1000.0
}

/// Outages of one partition; writes in the order they were sent.
fn outages(writes: &[Write]) -> Vec<Outage> {
    let mut out: Vec<Outage> = Vec::new();
    let mut open = false;
    for w in writes {
        if w.outcome == "ok" {
            if open {
                let o = out.last_mut().expect("an open outage");
                let acknowledged = secs(w.at_ms + w.took_ms);
                o.to_s = Some(acknowledged);
                o.seconds = Some(((acknowledged - o.from_s) * 1000.0).round() / 1000.0);
                open = false;
            }
            continue;
        }
        if !open {
            out.push(Outage {
                from_s: secs(w.at_ms),
                to_s: None,
                seconds: None,
                failed: 0,
                errors: BTreeMap::new(),
            });
            open = true;
        }
        let o = out.last_mut().expect("an open outage");
        o.failed += 1;
        *o.errors.entry(w.outcome.clone()).or_default() += 1;
    }
    out
}

fn report(acks: Acks, partition: i32, writes: &[Write]) -> Value {
    let ok = writes.iter().filter(|w| w.outcome == "ok");
    json!({
        "acks": acks.as_str(),
        "partition": partition,
        "sent": writes.len(),
        "ok": ok.clone().count(),
        "slowest_ok_ms": ok.map(|w| w.took_ms).max(),
        "outages": outages(writes),
    })
}

pub struct Probe {
    pub topic: String,
    pub acks: Vec<Acks>,
    pub seconds: u64,
    pub every_ms: u64,
    pub timeout_ms: u64,
}

fn producer(env: &KafkaEnv, acks: Acks, timeout_ms: u64) -> Result<FutureProducer> {
    let mut cfg = env.producer(&ProducerSettings {
        acks,
        idempotence: false,
        linger_ms: 0,
        transactional_id: None,
    })?;
    let timeout = timeout_ms.to_string();
    cfg.set("message.send.max.retries", "0")
        .set("message.timeout.ms", &timeout)
        .set("request.timeout.ms", &timeout)
        // Notice a new leader and a returned broker at once: the outage is the brokers', not the client's backoff.
        .set("topic.metadata.refresh.interval.ms", "1000")
        .set("reconnect.backoff.max.ms", "500");
    Ok(cfg.create()?)
}

fn name(e: &KafkaError) -> String {
    e.rdkafka_error_code()
        .map_or_else(|| e.to_string(), |c| format!("{c:?}"))
}

pub async fn probe(env: &KafkaEnv, p: &Probe) -> Result<bool> {
    instruments::scratch(&p.topic)?;
    if p.acks.is_empty() || p.every_ms == 0 {
        bail!("--acks and --every-ms must not be empty or zero");
    }
    let producers = p
        .acks
        .iter()
        .map(|&a| Ok((a, producer(env, a, p.timeout_ms)?)))
        .collect::<Result<Vec<_>>>()?;
    let mut partitions = 0;
    for (_, producer) in &producers {
        let md = tokio::task::block_in_place(|| {
            producer
                .client()
                .fetch_metadata(Some(&p.topic), crate::TIMEOUT)
        })?;
        partitions = md.topics().first().map_or(0, |t| t.partitions().len()) as i32;
        if partitions == 0 {
            bail!("{} has no partitions", p.topic);
        }
        // The first write to a leader opens its connection: that isn't an outage.
        for partition in 0..partitions {
            let warm = FutureRecord::<str, str>::to(&p.topic)
                .partition(partition)
                .payload("{\"probe\":\"warm-up\"}");
            let _ = producer.send(warm, crate::TIMEOUT).await;
        }
    }

    type Key = (usize, i32);
    let writes: Arc<Mutex<BTreeMap<Key, Vec<Write>>>> = Arc::default();
    let started_at = ex11_common::now();
    println!("PROBING {} from {started_at} for {} s", p.topic, p.seconds);
    let t0 = tokio::time::Instant::now();
    let mut tick = tokio::time::interval(Duration::from_millis(p.every_ms));
    let mut pending = tokio::task::JoinSet::new();
    for n in 0..(p.seconds * 1000).div_ceil(p.every_ms) {
        tick.tick().await;
        for (i, (_, producer)) in producers.iter().enumerate() {
            for partition in 0..partitions {
                let at = t0.elapsed();
                let value = format!("{{\"probe\":{n}}}");
                let record = FutureRecord::<str, str>::to(&p.topic)
                    .partition(partition)
                    .payload(&value);
                let sent = producer.send_result(record).map_err(|(e, _)| e);
                let writes = writes.clone();
                pending.spawn(async move {
                    let outcome = match sent {
                        Err(e) => name(&e),
                        Ok(delivery) => match delivery.await {
                            Ok(Ok(_)) => "ok".to_owned(),
                            Ok(Err((e, _))) => name(&e),
                            Err(_) => "Cancelled".to_owned(),
                        },
                    };
                    let write = Write {
                        at_ms: at.as_millis() as u64,
                        outcome,
                        took_ms: (t0.elapsed() - at).as_millis() as u64,
                    };
                    writes
                        .lock()
                        .expect("writes lock")
                        .entry((i, partition))
                        .or_default()
                        .push(write);
                });
            }
        }
    }
    while pending.join_next().await.is_some() {}

    let mut writes = std::mem::take(&mut *writes.lock().expect("writes lock"));
    let partitions: Vec<Value> = writes
        .iter_mut()
        .map(|(&(i, partition), w)| {
            // Outcomes arrive out of order: a timeout ends long after a later refusal.
            w.sort_by_key(|w| w.at_ms);
            report(producers[i].0, partition, w)
        })
        .collect();
    instruments::result(&json!({
        "topic": p.topic, "started_at": started_at, "seconds": p.seconds, "every_ms": p.every_ms,
        "timeout_ms": p.timeout_ms, "partitions": partitions,
    }))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn w(at_ms: u64, outcome: &str) -> Write {
        Write {
            at_ms,
            outcome: outcome.into(),
            took_ms: 3,
        }
    }

    #[test]
    fn an_outage_runs_from_the_first_failure_to_the_next_acknowledgement() {
        let writes = [
            w(0, "ok"),
            w(200, "BrokerTransportFailure"),
            w(400, "MessageTimedOut"),
            w(600, "MessageTimedOut"),
            // Sent while nothing was acknowledged, and answered once the ISR had shrunk.
            Write {
                took_ms: 4_900,
                ..w(3_000, "ok")
            },
            w(9_600, "NotEnoughReplicas"),
        ];
        let o = outages(&writes);
        assert_eq!(o.len(), 2);
        assert_eq!((o[0].from_s, o[0].to_s), (0.2, Some(7.9)));
        assert_eq!((o[0].seconds, o[0].failed), (Some(7.7), 3));
        assert_eq!(o[0].errors["MessageTimedOut"], 2);
        assert_eq!((o[1].to_s, o[1].seconds), (None, None));
        assert!(outages(&writes[..1]).is_empty());
    }
}

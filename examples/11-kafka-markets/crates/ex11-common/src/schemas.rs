//! The example's JSON Schemas (2020-12, `schemas/*.v1.json`), compiled in, plus
//! their fixtures. CI and `ex11-lab schemas` check that every valid fixture
//! passes and every invalid one fails; `ex11-lab validate` checks live records.

use anyhow::{Context, Result, anyhow};
use serde_json::Value;

pub use jsonschema::Validator;

pub struct Schema {
    /// File stem, e.g. `trade.v1`.
    pub name: &'static str,
    pub source: &'static str,
}

macro_rules! schema {
    ($name:literal) => {
        Schema {
            name: $name,
            source: include_str!(concat!("../../../schemas/", $name, ".json")),
        }
    };
}

pub static SCHEMAS: &[Schema] = &[
    schema!("trade.v1"),
    schema!("quote.v1"),
    schema!("instrument.v1"),
    schema!("bar-1m.v1"),
    schema!("control.v1"),
    schema!("state.v1"),
    schema!("audit.v1"),
    schema!("lab-event.v1"),
];

pub struct Fixture {
    pub schema: &'static str,
    pub case: &'static str,
    pub valid: bool,
    pub json: &'static str,
}

include!(concat!(env!("OUT_DIR"), "/fixtures.rs"));

/// A compiled validator. Formats are asserted too (2020-12 treats them as annotations by default).
pub fn validator(name: &str) -> Result<jsonschema::Validator> {
    let schema = SCHEMAS
        .iter()
        .find(|s| s.name == name)
        .with_context(|| format!("unknown schema {name}"))?;
    let value: Value =
        serde_json::from_str(schema.source).with_context(|| format!("{name}.json is not JSON"))?;
    jsonschema::options()
        .with_draft(jsonschema::Draft::Draft202012)
        .should_validate_formats(true)
        .build(&value)
        .map_err(|e| anyhow!("{name}.json does not compile: {e}"))
}

/// Validate `instance`; `Err` lists every violation.
pub fn check(
    validator: &jsonschema::Validator,
    instance: &Value,
) -> std::result::Result<(), String> {
    let errors: Vec<String> = validator
        .iter_errors(instance)
        .map(|e| format!("{} at {}", e, e.instance_path()))
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

/// One fixture's outcome.
pub struct FixtureResult {
    pub fixture: &'static Fixture,
    /// `None` when the fixture behaved as labelled.
    pub failure: Option<String>,
}

/// Run every fixture against its schema.
pub fn selftest() -> Result<Vec<FixtureResult>> {
    let mut results = Vec::with_capacity(FIXTURES.len());
    for fixture in FIXTURES {
        let validator = validator(fixture.schema)?;
        let failure = match serde_json::from_str::<Value>(fixture.json) {
            Err(e) if fixture.valid => Some(format!("not JSON: {e}")),
            Err(_) => None,
            Ok(instance) => match (check(&validator, &instance), fixture.valid) {
                (Ok(()), true) | (Err(_), false) => None,
                (Err(e), true) => Some(format!("should pass but fails: {e}")),
                (Ok(()), false) => Some("should fail but passes".into()),
            },
        };
        results.push(FixtureResult { fixture, failure });
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::{ControlRecord, StateRecord};
    use crate::events::{AuditRecord, Bar1m, Instrument, LabEvent, Quote, Trade};

    #[test]
    fn every_schema_compiles_and_has_fixtures() {
        for s in SCHEMAS {
            validator(s.name).unwrap();
            assert!(
                FIXTURES.iter().any(|f| f.schema == s.name && f.valid),
                "{}: no valid fixture",
                s.name
            );
            assert!(
                FIXTURES.iter().any(|f| f.schema == s.name && !f.valid),
                "{}: no invalid fixture",
                s.name
            );
        }
        for f in FIXTURES {
            assert!(
                SCHEMAS.iter().any(|s| s.name == f.schema),
                "fixture for unknown schema {}",
                f.schema
            );
        }
    }

    #[test]
    fn fixtures_pass_and_fail_as_labelled() {
        let failed: Vec<String> = selftest()
            .unwrap()
            .into_iter()
            .filter_map(|r| {
                r.failure
                    .map(|f| format!("{}.{}: {f}", r.fixture.schema, r.fixture.case))
            })
            .collect();
        assert!(failed.is_empty(), "{failed:#?}");
    }

    fn round_trip<T: serde::de::DeserializeOwned + serde::Serialize>(json: &str) -> (Value, Value) {
        let original: Value = serde_json::from_str(json).unwrap();
        let typed: T = serde_json::from_value(original.clone()).unwrap();
        (original, serde_json::to_value(typed).unwrap())
    }

    /// The Rust types read and write exactly the valid fixtures.
    #[test]
    fn rust_types_round_trip_valid_fixtures() {
        for f in FIXTURES.iter().filter(|f| f.valid) {
            let (a, b) = match f.schema {
                "trade.v1" => round_trip::<Trade>(f.json),
                "quote.v1" => round_trip::<Quote>(f.json),
                "instrument.v1" => round_trip::<Instrument>(f.json),
                "bar-1m.v1" => round_trip::<Bar1m>(f.json),
                "control.v1" => round_trip::<ControlRecord>(f.json),
                "state.v1" => round_trip::<StateRecord>(f.json),
                "audit.v1" => round_trip::<AuditRecord>(f.json),
                "lab-event.v1" => round_trip::<LabEvent>(f.json),
                other => panic!("no Rust type for {other}"),
            };
            assert_eq!(a, b, "{}.{} does not round-trip", f.schema, f.case);
        }
    }
}

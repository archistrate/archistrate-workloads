//! librdkafka client settings for ex11 components (workloads ADR 0003, decision 2).
//!
//! Everything comes from the environment, so the code holds no cluster-specific
//! value (AGENTS.md rule 3); the manifests set it:
//!
//! | Variable | Meaning |
//! |---|---|
//! | `EX11_KAFKA_BOOTSTRAP` | bootstrap servers (required) |
//! | `EX11_KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` (default), `SSL`, `SASL_PLAINTEXT`, `PLAINTEXT` |
//! | `EX11_KAFKA_CA` | PEM file of the broker CA (the Strimzi cluster CA); default: the system store file |
//! | `EX11_OIDC_TOKEN_ENDPOINT` | OIDC token endpoint for OAUTHBEARER client credentials |
//! | `EX11_OIDC_CLIENT_ID` / `EX11_OIDC_CLIENT_SECRET` | the component's Keycloak client (= Kafka principal) |
//! | `EX11_OIDC_SCOPE` | optional scope |
//! | `EX11_HTTPS_EXTRA_CA` | `:`-separated PEM files trusted for the token endpoint **in addition to** the system store (kind: the gateway CA) |
//! | `EX11_KAFKA_UNSECURED_JWT` | `1`: send an unsigned JWT instead (negative checks only) |
//! | `EX11_KAFKA_READER_GROUP` | `group.id` of `assign`-only readers (default `ex11.<component>.reader`) |

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use rdkafka::ClientConfig;

#[derive(Debug, Clone)]
pub enum Auth {
    /// OAUTHBEARER with OIDC client credentials (librdkafka fetches and refreshes the token).
    Oidc {
        client_id: String,
        client_secret: String,
        token_endpoint: String,
        scope: Option<String>,
    },
    /// An unsigned JWT: brokers that validate tokens must refuse it.
    UnsecuredJwt { principal: String },
    /// No SASL (PLAINTEXT/SSL listeners, local development only).
    None,
}

#[derive(Debug, Clone)]
pub struct KafkaEnv {
    pub bootstrap: String,
    pub security_protocol: String,
    pub ca_location: Option<String>,
    pub https_extra_ca: Vec<PathBuf>,
    pub auth: Auth,
    /// `client.id` (shows in broker logs and quotas).
    pub client_name: String,
    /// `group.id` of `assign`-only readers. librdkafka's `assign()` needs a group
    /// handle, which looks up the group coordinator, so the identity needs
    /// `Describe` on this group (it never joins or commits).
    pub reader_group: String,
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn required(name: &str) -> Result<String> {
    var(name).with_context(|| format!("environment variable {name} is required"))
}

impl KafkaEnv {
    pub fn from_env(component: &str) -> Result<Self> {
        let security_protocol =
            var("EX11_KAFKA_SECURITY_PROTOCOL").unwrap_or_else(|| "SASL_SSL".into());
        let sasl = security_protocol.starts_with("SASL");
        let auth = if !sasl {
            Auth::None
        } else if var("EX11_KAFKA_UNSECURED_JWT").is_some_and(|v| v == "1") {
            Auth::UnsecuredJwt {
                principal: var("EX11_OIDC_CLIENT_ID").unwrap_or_else(|| "nobody".into()),
            }
        } else {
            Auth::Oidc {
                client_id: required("EX11_OIDC_CLIENT_ID")?,
                client_secret: required("EX11_OIDC_CLIENT_SECRET")?,
                token_endpoint: required("EX11_OIDC_TOKEN_ENDPOINT")?,
                scope: var("EX11_OIDC_SCOPE"),
            }
        };
        let https_extra_ca = var("EX11_HTTPS_EXTRA_CA")
            .map(|v| {
                v.split(':')
                    .filter(|p| !p.is_empty())
                    .map(PathBuf::from)
                    .collect()
            })
            .unwrap_or_default();
        Ok(Self {
            bootstrap: required("EX11_KAFKA_BOOTSTRAP")?,
            security_protocol,
            ca_location: var("EX11_KAFKA_CA"),
            https_extra_ca,
            auth,
            client_name: component.to_owned(),
            reader_group: var("EX11_KAFKA_READER_GROUP")
                .unwrap_or_else(|| format!("ex11.{component}.reader")),
        })
    }

    /// The Kafka principal these settings authenticate as (the token's `azp`).
    pub fn principal(&self) -> &str {
        match &self.auth {
            Auth::Oidc { client_id, .. } => client_id,
            Auth::UnsecuredJwt { principal } => principal,
            Auth::None => "ANONYMOUS",
        }
    }

    /// Settings shared by producers, consumers and admin clients.
    pub fn base(&self) -> Result<ClientConfig> {
        let mut c = ClientConfig::new();
        c.set("bootstrap.servers", &self.bootstrap)
            .set("security.protocol", &self.security_protocol)
            .set("client.id", &self.client_name);
        // librdkafka's OpenSSL is linked statically, so its compiled-in CA paths don't
        // exist: always name a CA file (the given broker CA, else the system store).
        if let Some(ca) = self
            .ca_location
            .clone()
            .or_else(|| system_bundle().map(|p| p.to_string_lossy().into_owned()))
        {
            c.set("ssl.ca.location", ca);
        }
        match &self.auth {
            Auth::Oidc {
                client_id,
                client_secret,
                token_endpoint,
                scope,
            } => {
                c.set("sasl.mechanism", "OAUTHBEARER")
                    .set("sasl.oauthbearer.method", "oidc")
                    .set("sasl.oauthbearer.client.id", client_id)
                    .set("sasl.oauthbearer.client.secret", client_secret)
                    .set("sasl.oauthbearer.token.endpoint.url", token_endpoint);
                if let Some(scope) = scope {
                    c.set("sasl.oauthbearer.scope", scope);
                }
                if let Some(bundle) = https_ca_bundle(&self.https_extra_ca)? {
                    c.set("https.ca.location", bundle.to_string_lossy());
                }
            }
            Auth::UnsecuredJwt { principal } => {
                c.set("sasl.mechanism", "OAUTHBEARER")
                    .set("enable.sasl.oauthbearer.unsecure.jwt", "true")
                    .set("sasl.oauthbearer.config", format!("principal={principal}"));
            }
            Auth::None => {}
        }
        Ok(c)
    }

    /// A producer (workloads ADR 0003, decision 6: zstd, explicit idempotence, no topic auto-creation,
    /// Java-compatible `murmur2_random` partitioning, a linger sized for batches).
    pub fn producer(&self, p: &ProducerSettings) -> Result<ClientConfig> {
        if p.idempotence && p.acks != Acks::All {
            bail!("idempotence needs acks=all (got acks={})", p.acks.as_str());
        }
        let mut c = self.base()?;
        c.set("acks", p.acks.as_str())
            .set(
                "enable.idempotence",
                if p.idempotence { "true" } else { "false" },
            )
            .set("compression.type", "zstd")
            .set("linger.ms", p.linger_ms.to_string())
            .set("partitioner", "murmur2_random")
            // librdkafka producers default to true (consumers to false): a producer that
            // once wrote to a topic refreshes its metadata and, where the identity has
            // Create, the broker recreates the topic after a delete, without its configs.
            .set("allow.auto.create.topics", "false");
        if let Some(id) = &p.transactional_id {
            c.set("transactional.id", id);
        }
        Ok(c)
    }

    /// A consumer that never auto-commits. `group` is `None` for `assign`-only
    /// readers, which get [`KafkaEnv::reader_group`].
    pub fn consumer(&self, group: Option<&str>, read_committed: bool) -> Result<ClientConfig> {
        let mut c = self.base()?;
        c.set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("enable.partition.eof", "false")
            .set("auto.offset.reset", "earliest")
            .set(
                "isolation.level",
                if read_committed {
                    "read_committed"
                } else {
                    "read_uncommitted"
                },
            );
        c.set("group.id", group.unwrap_or(&self.reader_group));
        Ok(c)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Acks {
    #[serde(rename = "0")]
    Zero,
    #[serde(rename = "1")]
    One,
    #[serde(rename = "all")]
    All,
}

impl Acks {
    pub fn as_str(self) -> &'static str {
        match self {
            Acks::Zero => "0",
            Acks::One => "1",
            Acks::All => "all",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerSettings {
    pub acks: Acks,
    pub idempotence: bool,
    pub linger_ms: u32,
    pub transactional_id: Option<String>,
}

/// Candidate system CA bundles (Debian/distroless, RHEL, Alpine/macOS).
const SYSTEM_BUNDLES: [&str; 3] = [
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/cert.pem",
];

fn system_bundle() -> Option<PathBuf> {
    SYSTEM_BUNDLES
        .iter()
        .map(Path::new)
        .find(|p| p.exists())
        .map(Path::to_path_buf)
}

/// The CA file for the token endpoint (`https.ca.location` takes ONE file). On
/// kind the endpoint is signed either by Let's Encrypt (system store) or by the
/// per-machine local CA, so with extras this writes a bundle of both into the
/// temp dir. `None` when there is nothing to trust explicitly.
///
/// Every client of a process calls this, while librdkafka threads of the clients
/// made before may be reading the file: it is written beside and renamed into
/// place, so a reader never sees it half-written (K.4a: lake-sink's five clients
/// hit "error adding trust anchors" and one failed token fetch).
fn https_ca_bundle(extra: &[PathBuf]) -> Result<Option<PathBuf>> {
    static WRITES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let system = system_bundle();
    if extra.is_empty() {
        return Ok(system);
    }
    let pid = std::process::id();
    let path = std::env::temp_dir().join(format!("ex11-https-ca-{pid}.pem"));
    let n = WRITES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = std::env::temp_dir().join(format!("ex11-https-ca-{pid}.pem.{n}"));
    let mut out =
        std::fs::File::create(&tmp).with_context(|| format!("creating {}", tmp.display()))?;
    if let Some(system) = system {
        out.write_all(&std::fs::read(system)?)?;
        out.write_all(b"\n")?;
    }
    for p in extra {
        let pem = std::fs::read(p).with_context(|| format!("reading CA file {}", p.display()))?;
        out.write_all(&pem)?;
        out.write_all(b"\n")?;
    }
    out.sync_all()?;
    drop(out);
    std::fs::rename(&tmp, &path).with_context(|| format!("renaming to {}", path.display()))?;
    Ok(Some(path))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ca_bundle_is_never_read_half_written() {
        let dir = std::env::temp_dir().join(format!("ex11-ca-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let extra = dir.join("extra.pem");
        let pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n".repeat(200);
        std::fs::write(&extra, &pem).unwrap();
        let path = https_ca_bundle(std::slice::from_ref(&extra))
            .unwrap()
            .unwrap();
        let expected = std::fs::read(&path).unwrap();
        let writers: Vec<_> = (0..4)
            .map(|_| {
                let extra = extra.clone();
                std::thread::spawn(move || {
                    for _ in 0..50 {
                        https_ca_bundle(std::slice::from_ref(&extra)).unwrap();
                    }
                })
            })
            .collect();
        for _ in 0..500 {
            assert_eq!(std::fs::read(&path).unwrap(), expected);
        }
        for w in writers {
            w.join().unwrap();
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

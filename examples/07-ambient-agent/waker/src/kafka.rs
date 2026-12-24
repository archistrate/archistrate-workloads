//! librdkafka settings (workloads ADR 0003, decisions 2 and 6): the `internal` listener,
//! SASL_SSL, OAUTHBEARER with client credentials.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use rdkafka::ClientConfig;

#[derive(Debug, Clone, clap::Args)]
pub struct KafkaArgs {
    #[arg(long, env = "WAKER_KAFKA_BOOTSTRAP")]
    pub bootstrap: String,
    /// PEM file of the brokers' CA (the Strimzi cluster CA).
    #[arg(long, env = "WAKER_KAFKA_CA")]
    pub kafka_ca: PathBuf,
}

/// This process's Keycloak client: one per component.
#[derive(Debug, Clone, clap::Args)]
pub struct IdentityArgs {
    #[arg(long, env = "WAKER_TOKEN_ENDPOINT")]
    pub token_endpoint: String,
    #[arg(long, env = "WAKER_CLIENT_ID")]
    pub client_id: String,
    #[arg(long, env = "WAKER_CLIENT_SECRET", hide_env_values = true)]
    pub client_secret: String,
    /// PEM file trusted for the token endpoint in addition to the system store, if it
    /// exists (kind: the gateway's local CA).
    #[arg(long, env = "WAKER_EXTRA_CA")]
    pub extra_ca: Option<PathBuf>,
}

impl IdentityArgs {
    fn extra_ca_pem(&self) -> Result<Option<Vec<u8>>> {
        let Some(path) = self.extra_ca.as_deref().filter(|p| p.exists()) else {
            return Ok(None);
        };
        let pem = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
        Ok(Some(pem))
    }

    /// The HTTP client for the token endpoint.
    pub fn http(&self) -> Result<reqwest::Client> {
        let mut builder = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .no_proxy();
        // The static OpenSSL has no CA paths of its own.
        let system = system_bundle().map(std::fs::read).transpose()?;
        for pem in [system, self.extra_ca_pem()?].into_iter().flatten() {
            for certificate in reqwest::Certificate::from_pem_bundle(&pem)? {
                builder = builder.add_root_certificate(certificate);
            }
        }
        Ok(builder.build()?)
    }

    /// `https.ca.location` takes one file, so the system store and the extra CA go into one.
    fn ca_bundle(&self) -> Result<Option<PathBuf>> {
        let Some(extra) = self.extra_ca_pem()? else {
            return Ok(system_bundle().map(Path::to_owned));
        };
        let mut bundle = match system_bundle() {
            Some(path) => std::fs::read(path)?,
            None => Vec::new(),
        };
        bundle.push(b'\n');
        bundle.extend(extra);
        let path = std::env::temp_dir().join("waker-https-ca.pem");
        std::fs::write(&path, bundle).with_context(|| format!("write {}", path.display()))?;
        Ok(Some(path))
    }
}

fn system_bundle() -> Option<&'static Path> {
    Some(Path::new("/etc/ssl/certs/ca-certificates.crt")).filter(|p| p.exists())
}

fn base(kafka: &KafkaArgs, identity: &IdentityArgs) -> Result<ClientConfig> {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", &kafka.bootstrap)
        .set("client.id", &identity.client_id)
        .set("security.protocol", "SASL_SSL")
        .set("ssl.ca.location", kafka.kafka_ca.to_string_lossy())
        .set("sasl.mechanism", "OAUTHBEARER")
        .set("sasl.oauthbearer.method", "oidc")
        .set("sasl.oauthbearer.client.id", &identity.client_id)
        .set("sasl.oauthbearer.client.secret", &identity.client_secret)
        .set(
            "sasl.oauthbearer.token.endpoint.url",
            &identity.token_endpoint,
        );
    if let Some(bundle) = identity.ca_bundle()? {
        config.set("https.ca.location", bundle.to_string_lossy());
    }
    Ok(config)
}

pub fn producer(kafka: &KafkaArgs, identity: &IdentityArgs) -> Result<ClientConfig> {
    let mut config = base(kafka, identity)?;
    config
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("compression.type", "zstd")
        .set("partitioner", "murmur2_random")
        .set("allow.auto.create.topics", "false")
        .set("message.timeout.ms", "15000");
    Ok(config)
}

/// A reader that assigns partitions itself: it never joins the group or commits.
pub fn reader(kafka: &KafkaArgs, identity: &IdentityArgs, group: &str) -> Result<ClientConfig> {
    let mut config = base(kafka, identity)?;
    config
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest");
    Ok(config)
}

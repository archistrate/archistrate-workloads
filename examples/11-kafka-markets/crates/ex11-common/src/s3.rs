//! The S3 client of lake-sink and the console's lake browser (feature `s3`).
//!
//! Credentials come from the AWS SDK's default chain, i.e. STS web identity on
//! kind: the platform's admission policy injects `AWS_WEB_IDENTITY_TOKEN_FILE`,
//! `AWS_ROLE_ARN`, `AWS_ENDPOINT_URL_STS`, `AWS_REGION` and `AWS_CA_BUNDLE` for
//! opted-in ServiceAccounts (archistrate-platform `platforms/rustfs`), the kind
//! analog of IRSA. The SDK reads all of them except `AWS_CA_BUNDLE`, so this
//! builds the HTTPS client with that file trusted next to the system roots.
//!
//! | Variable | Meaning |
//! |---|---|
//! | `AWS_ENDPOINT_URL_S3` | the S3 endpoint (the manifest sets RustFS's) |
//! | `AWS_CA_BUNDLE` | PEM file trusted in addition to the system roots |
//! | `EX11_S3_BUCKET` | the bucket (default `ex-11-kafka-markets`) |
//! | `EX11_S3_PATH_STYLE` | `false` for virtual-hosted addressing (default `true`: RustFS) |

use anyhow::{Context, Result};
use aws_config::BehaviorVersion;
use aws_smithy_http_client::tls::{self, TlsContext, TrustStore};

pub const DEFAULT_BUCKET: &str = "ex-11-kafka-markets";

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

/// The bucket from `EX11_S3_BUCKET`.
pub fn bucket() -> String {
    var("EX11_S3_BUCKET").unwrap_or_else(|| DEFAULT_BUCKET.into())
}

/// An S3 client for the environment's endpoint and credentials.
pub async fn client() -> Result<aws_sdk_s3::Client> {
    let mut trust = TrustStore::default();
    if let Some(path) = var("AWS_CA_BUNDLE") {
        let pem = std::fs::read(&path).with_context(|| format!("reading AWS_CA_BUNDLE {path}"))?;
        trust = trust.with_pem_certificate(pem);
    }
    let http = aws_smithy_http_client::Builder::new()
        .tls_provider(tls::Provider::Rustls(
            tls::rustls_provider::CryptoMode::AwsLc,
        ))
        .tls_context(
            TlsContext::builder()
                .with_trust_store(trust)
                .build()
                .context("building the TLS context")?,
        )
        .build_https();
    let shared = aws_config::defaults(BehaviorVersion::latest())
        .http_client(http)
        .load()
        .await;
    let path_style = var("EX11_S3_PATH_STYLE").is_none_or(|v| v != "false");
    let conf = aws_sdk_s3::config::Builder::from(&shared)
        .force_path_style(path_style)
        .build();
    Ok(aws_sdk_s3::Client::from_conf(conf))
}

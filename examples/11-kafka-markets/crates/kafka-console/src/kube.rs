//! Read-only Kubernetes access with the pod's ServiceAccount token: the Strimzi
//! custom resources in `kafka` that mark a topic as GitOps-managed and describe
//! the cluster (Role `kafka-console-strimzi-read`, prereq/console-rbac.yaml).

use std::path::Path;

use anyhow::{Context, Result};
use serde_json::Value;

const SA_DIR: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

#[derive(Clone)]
pub struct Kube {
    inner: Option<(String, reqwest::Client, String)>,
}

impl Kube {
    /// In-cluster config, or a disabled client outside a pod (local development).
    pub fn in_cluster() -> Result<Self> {
        let token_path = Path::new(SA_DIR).join("token");
        if !token_path.exists() {
            tracing::warn!("no ServiceAccount token: Strimzi resources are not shown");
            return Ok(Self { inner: None });
        }
        let ca =
            std::fs::read(Path::new(SA_DIR).join("ca.crt")).context("reading the API server CA")?;
        let http = reqwest::Client::builder()
            .add_root_certificate(reqwest::Certificate::from_pem(&ca)?)
            .timeout(std::time::Duration::from_secs(10))
            .build()?;
        let host = std::env::var("KUBERNETES_SERVICE_HOST")
            .unwrap_or_else(|_| "kubernetes.default.svc".into());
        let port = std::env::var("KUBERNETES_SERVICE_PORT").unwrap_or_else(|_| "443".into());
        let host = if host.contains(':') {
            format!("[{host}]")
        } else {
            host
        };
        Ok(Self {
            inner: Some((
                format!("https://{host}:{port}"),
                http,
                token_path.to_string_lossy().into(),
            )),
        })
    }

    /// `GET <path>` as JSON; `None` without in-cluster credentials.
    pub async fn get(&self, path: &str) -> Result<Option<Value>> {
        let Some((base, http, token_path)) = &self.inner else {
            return Ok(None);
        };
        // The kubelet rotates the projected token: read it per request.
        let token =
            std::fs::read_to_string(token_path).context("reading the ServiceAccount token")?;
        let v = http
            .get(format!("{base}{path}"))
            .bearer_auth(token.trim())
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .with_context(|| format!("GET {path}"))?
            .json()
            .await?;
        Ok(Some(v))
    }

    /// Items of a list, with `managedFields` and kubectl's last-applied copy dropped (noise in the UI).
    pub async fn list(&self, path: &str) -> Result<Vec<Value>> {
        let mut items = match self.get(path).await? {
            Some(Value::Object(mut o)) => match o.remove("items") {
                Some(Value::Array(a)) => a,
                _ => vec![],
            },
            _ => vec![],
        };
        for i in &mut items {
            if let Some(m) = i.get_mut("metadata").and_then(Value::as_object_mut) {
                m.remove("managedFields");
                if let Some(a) = m.get_mut("annotations").and_then(Value::as_object_mut) {
                    a.remove("kubectl.kubernetes.io/last-applied-configuration");
                }
            }
        }
        Ok(items)
    }
}

/// The Kafka topic a `KafkaTopic` CR manages (`spec.topicName`, else its name).
pub fn kafka_topic_name(cr: &Value) -> Option<&str> {
    cr.pointer("/spec/topicName")
        .and_then(Value::as_str)
        .or_else(|| cr.pointer("/metadata/name").and_then(Value::as_str))
}

//! Kubernetes access with the pod's ServiceAccount token (prereq/console-rbac.yaml):
//! reads of the Strimzi custom resources in `kafka` that mark a topic as
//! GitOps-managed and describe the cluster, and (K.5a) creating and deleting the
//! Spark bars stream's `SparkApplication` in the example namespace and finding
//! its driver pod.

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

/// What a write answered.
#[derive(Debug)]
pub enum Write {
    Done,
    /// 409 (already exists), with the API server's message.
    Conflict(String),
    /// 404 (already gone).
    NotFound,
}

impl Kube {
    /// The namespace this pod runs in (the ServiceAccount's), if in a cluster.
    pub fn namespace() -> Option<String> {
        std::fs::read_to_string(Path::new(SA_DIR).join("namespace"))
            .ok()
            .map(|n| n.trim().to_owned())
    }

    async fn write(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Write> {
        let Some((base, http, token_path)) = &self.inner else {
            anyhow::bail!("no in-cluster credentials");
        };
        let token =
            std::fs::read_to_string(token_path).context("reading the ServiceAccount token")?;
        let mut req = http
            .request(method.clone(), format!("{base}{path}"))
            .bearer_auth(token.trim());
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = req
            .send()
            .await
            .with_context(|| format!("{method} {path}"))?;
        let status = resp.status();
        let v: Value = resp.json().await.unwrap_or(Value::Null);
        let message = v
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        match status.as_u16() {
            200..=299 => Ok(Write::Done),
            404 => Ok(Write::NotFound),
            409 => Ok(Write::Conflict(message)),
            _ => anyhow::bail!("{method} {path}: {status} {message}"),
        }
    }

    /// `POST <path>` (create).
    pub async fn create(&self, path: &str, body: &Value) -> Result<Write> {
        self.write(reqwest::Method::POST, path, Some(body)).await
    }

    /// `DELETE <path>` (background propagation: the owner's dependents follow).
    pub async fn delete(&self, path: &str) -> Result<Write> {
        let opts = serde_json::json!({"kind": "DeleteOptions", "apiVersion": "v1",
                                      "propagationPolicy": "Background"});
        self.write(reqwest::Method::DELETE, path, Some(&opts)).await
    }
}

/// The Kafka topic a `KafkaTopic` CR manages (`spec.topicName`, else its name).
pub fn kafka_topic_name(cr: &Value) -> Option<&str> {
    cr.pointer("/spec/topicName")
        .and_then(Value::as_str)
        .or_else(|| cr.pointer("/metadata/name").and_then(Value::as_str))
}

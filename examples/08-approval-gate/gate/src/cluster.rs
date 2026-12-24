//! The few Kubernetes calls this example makes: get and create. The ServiceAccounts may not
//! do more (prereq/rbac.yaml). Two calls don't need a full Kubernetes client.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use reqwest::{Certificate, Client, Method, StatusCode};
use serde_json::Value;

const SERVICE_ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

#[derive(Clone)]
pub struct Cluster {
    http: Client,
    server: String,
    namespace: String,
    /// Read for every call: the kubelet replaces the token about once an hour.
    token: Option<PathBuf>,
}

/// What a create did.
pub enum Created {
    New,
    /// The name is taken: the object that has it.
    Exists(Value),
}

impl Cluster {
    /// The API server and ServiceAccount of the pod this runs in.
    pub fn of_this_pod(namespace: &str) -> Result<Self> {
        let var = |name| std::env::var(name).with_context(|| format!("{name} is not set"));
        let host = var("KUBERNETES_SERVICE_HOST")?;
        let port = var("KUBERNETES_SERVICE_PORT_HTTPS")?;
        let host = if host.contains(':') {
            format!("[{host}]")
        } else {
            host
        };
        let ca = std::fs::read(format!("{SERVICE_ACCOUNT}/ca.crt")).context("the cluster's CA")?;
        let http = client()
            .https_only(true)
            .tls_certs_only(Certificate::from_pem_bundle(&ca)?)
            .build()?;
        Ok(Self {
            http,
            server: format!("https://{host}:{port}"),
            namespace: namespace.to_owned(),
            token: Some(format!("{SERVICE_ACCOUNT}/token").into()),
        })
    }

    /// Any server, without a login (tests).
    pub fn at(server: &str, namespace: &str) -> Result<Self> {
        Ok(Self {
            http: client().build()?,
            server: server.to_owned(),
            namespace: namespace.to_owned(),
            token: None,
        })
    }

    pub async fn workflow(&self, name: &str) -> Result<Value> {
        self.get(&self.workflows(), name).await
    }

    pub async fn create_workflow(&self, workflow: &Value) -> Result<Created> {
        self.create(&self.workflows(), workflow).await
    }

    pub async fn create_config_map(&self, config_map: &Value) -> Result<Created> {
        let path = format!("api/v1/namespaces/{}/configmaps", self.namespace);
        self.create(&path, config_map).await
    }

    fn workflows(&self) -> String {
        format!(
            "apis/argoproj.io/v1alpha1/namespaces/{}/workflows",
            self.namespace
        )
    }

    async fn get(&self, path: &str, name: &str) -> Result<Value> {
        let (status, answer) = self
            .call(Method::GET, &format!("{path}/{name}"), None)
            .await?;
        if !status.is_success() {
            bail!("get {name}: {status} {}", answer["message"]);
        }
        Ok(answer)
    }

    /// The API server decides: of two creates with one name, exactly one succeeds.
    async fn create(&self, path: &str, object: &Value) -> Result<Created> {
        let name = object["metadata"]["name"].as_str().unwrap_or_default();
        let (status, answer) = self.call(Method::POST, path, Some(object)).await?;
        if status == StatusCode::CONFLICT {
            return Ok(Created::Exists(self.get(path, name).await?));
        }
        if !status.is_success() {
            bail!("create {name}: {status} {}", answer["message"]);
        }
        Ok(Created::New)
    }

    async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(StatusCode, Value)> {
        let mut request = self
            .http
            .request(method, format!("{}/{path}", self.server))
            .header("accept", "application/json");
        if let Some(file) = &self.token {
            let token = std::fs::read_to_string(file).context("the ServiceAccount's token")?;
            request = request.bearer_auth(token.trim());
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await.context("reach the API server")?;
        let status = response.status();
        let answer = response.json().await.context("the API server's answer")?;
        Ok((status, answer))
    }
}

/// Plain settings for every HTTP call of this example: a deadline and no redirects.
pub(crate) fn client() -> reqwest::ClientBuilder {
    Client::builder()
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none())
}

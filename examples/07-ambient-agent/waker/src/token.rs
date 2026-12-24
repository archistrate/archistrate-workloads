//! The waker's own identity: a client-credentials token from Keycloak, reused until
//! shortly before it expires.

use std::time::{Duration, Instant};

use serde::Deserialize;
use tokio::sync::Mutex;

/// Renew this long before the token expires, so it can't expire on its way.
const MARGIN: Duration = Duration::from_secs(30);

pub struct TokenSource {
    http: reqwest::Client,
    endpoint: String,
    client_id: String,
    client_secret: String,
    cached: Mutex<Option<(String, Instant)>>,
}

#[derive(Deserialize)]
struct Answer {
    access_token: String,
    expires_in: u64,
}

impl TokenSource {
    pub fn new(
        http: reqwest::Client,
        endpoint: String,
        client_id: String,
        client_secret: String,
    ) -> Self {
        Self {
            http,
            endpoint,
            client_id,
            client_secret,
            cached: Mutex::new(None),
        }
    }

    pub async fn get(&self) -> Result<String, String> {
        let mut cached = self.cached.lock().await;
        if let Some((token, renew_at)) = &*cached
            && Instant::now() < *renew_at
        {
            return Ok(token.clone());
        }
        let form = [
            ("grant_type", "client_credentials"),
            ("client_id", &self.client_id),
            ("client_secret", &self.client_secret),
        ];
        let response = self
            .http
            .post(&self.endpoint)
            .form(&form)
            .send()
            .await
            .map_err(|e| format!("token endpoint: {}", chain(&e)))?;
        let status = response.status();
        if !status.is_success() {
            return Err(format!("token endpoint answered {status}"));
        }
        let answer: Answer = response
            .json()
            .await
            .map_err(|e| format!("token endpoint: {}", chain(&e)))?;
        let lifetime = Duration::from_secs(answer.expires_in).saturating_sub(MARGIN);
        *cached = Some((answer.access_token.clone(), Instant::now() + lifetime));
        Ok(answer.access_token)
    }

    /// Forget the token (it was refused).
    pub async fn forget(&self) {
        *self.cached.lock().await = None;
    }
}

/// An error with its causes: reqwest's own message leaves out what went wrong.
pub fn chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text = format!("{text}: {cause}");
        source = cause.source();
    }
    text
}

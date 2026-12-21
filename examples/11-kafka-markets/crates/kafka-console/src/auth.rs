//! The BFF's own check of the user's access token (DESIGN §4.2, D54).
//!
//! oauth2-proxy signs the user in and forwards the Keycloak access token in
//! `X-Forwarded-Access-Token`. The BFF trusts nothing about the request beyond
//! that token: it verifies the RS256 signature against the realm's JWKS, `iss`,
//! `exp` and `azp` (the console's login client), then maps the realm roles in
//! the `groups` claim (scope `microprofile-jwt`) to viewer and admin.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use openssl::bn::BigNum;
use openssl::hash::MessageDigest;
use openssl::pkey::{PKey, Public};
use openssl::rsa::Rsa;
use openssl::sign::Verifier as RsaVerifier;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

pub const VIEWER_ROLE: &str = "kafka-viewer";
pub const ADMIN_ROLE: &str = "kafka-admin";
/// Clock skew tolerated on `exp`.
const LEEWAY_SECS: i64 = 30;
/// An unknown `kid` refreshes the JWKS at most this often (key rotation).
const JWKS_MIN_REFRESH: Duration = Duration::from_secs(30);

#[derive(Debug, Deserialize)]
struct Header {
    alg: String,
    kid: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Claims {
    iss: String,
    exp: i64,
    azp: Option<String>,
    sub: Option<String>,
    preferred_username: Option<String>,
    #[serde(default)]
    groups: Vec<String>,
    realm_access: Option<RealmAccess>,
}

#[derive(Debug, Deserialize)]
struct RealmAccess {
    #[serde(default)]
    roles: Vec<String>,
}

/// The signed-in user, as the API reports it (`GET /api/me`).
#[derive(Debug, Clone, Serialize)]
pub struct User {
    pub sub: String,
    pub username: String,
    pub roles: Vec<String>,
    pub viewer: bool,
    pub admin: bool,
}

#[derive(Debug)]
pub enum AuthError {
    /// No token, a bad signature, wrong issuer/audience, expired: 401.
    Unauthenticated(String),
    /// A valid token without `kafka-viewer` or `kafka-admin`: 403.
    Forbidden(String),
}

impl std::fmt::Display for AuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuthError::Unauthenticated(m) => write!(f, "unauthenticated: {m}"),
            AuthError::Forbidden(m) => write!(f, "forbidden: {m}"),
        }
    }
}

#[derive(Deserialize)]
struct Jwks {
    keys: Vec<Jwk>,
}

#[derive(Deserialize)]
struct Jwk {
    kid: Option<String>,
    kty: String,
    #[serde(rename = "use")]
    use_: Option<String>,
    n: Option<String>,
    e: Option<String>,
}

struct KeyCache {
    keys: HashMap<String, PKey<Public>>,
    fetched: Option<Instant>,
}

pub struct TokenVerifier {
    issuer: String,
    jwks_url: String,
    client_id: String,
    http: reqwest::Client,
    cache: RwLock<KeyCache>,
}

impl TokenVerifier {
    pub fn new(issuer: String, jwks_url: String, client_id: String, http: reqwest::Client) -> Self {
        Self {
            issuer,
            jwks_url,
            client_id,
            http,
            cache: RwLock::new(KeyCache {
                keys: HashMap::new(),
                fetched: None,
            }),
        }
    }

    /// Loads the JWKS once at start-up, so a misconfiguration fails readiness early.
    pub async fn warm_up(&self) -> Result<usize> {
        self.refresh(true).await
    }

    async fn refresh(&self, force: bool) -> Result<usize> {
        let mut cache = self.cache.write().await;
        if !force
            && cache
                .fetched
                .is_some_and(|t| t.elapsed() < JWKS_MIN_REFRESH)
        {
            return Ok(cache.keys.len());
        }
        let jwks: Jwks = self
            .http
            .get(&self.jwks_url)
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .with_context(|| format!("fetching JWKS {}", self.jwks_url))?
            .json()
            .await
            .context("parsing the JWKS")?;
        let mut keys = HashMap::new();
        for k in jwks.keys {
            if k.kty != "RSA" || k.use_.as_deref().is_some_and(|u| u != "sig") {
                continue;
            }
            let (Some(kid), Some(n), Some(e)) = (k.kid, k.n, k.e) else {
                continue;
            };
            keys.insert(kid, rsa_key(&n, &e)?);
        }
        cache.keys = keys;
        cache.fetched = Some(Instant::now());
        Ok(cache.keys.len())
    }

    async fn key(&self, kid: &str) -> Result<PKey<Public>, AuthError> {
        if let Some(k) = self.cache.read().await.keys.get(kid) {
            return Ok(k.clone());
        }
        self.refresh(false)
            .await
            .map_err(|e| AuthError::Unauthenticated(format!("JWKS unavailable: {e:#}")))?;
        self.cache
            .read()
            .await
            .keys
            .get(kid)
            .cloned()
            .ok_or_else(|| AuthError::Unauthenticated(format!("unknown signing key {kid}")))
    }

    /// Verifies the token and returns the user, or why it was refused.
    pub async fn verify(&self, token: &str) -> Result<User, AuthError> {
        let unauth = |m: &str| AuthError::Unauthenticated(m.to_owned());
        let mut parts = token.split('.');
        let (Some(h), Some(p), Some(s), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(unauth("not a JWS compact token"));
        };
        let header: Header = decode_json(h).map_err(|_| unauth("bad token header"))?;
        if header.alg != "RS256" {
            return Err(unauth("only RS256 tokens are accepted"));
        }
        let kid = header.kid.ok_or_else(|| unauth("token without kid"))?;
        let key = self.key(&kid).await?;
        let sig = URL_SAFE_NO_PAD
            .decode(s)
            .map_err(|_| unauth("bad token signature encoding"))?;
        let ok = (|| -> Result<bool, openssl::error::ErrorStack> {
            let mut v = RsaVerifier::new(MessageDigest::sha256(), &key)?;
            v.update(h.as_bytes())?;
            v.update(b".")?;
            v.update(p.as_bytes())?;
            v.verify(&sig)
        })()
        .unwrap_or(false);
        if !ok {
            return Err(unauth("bad token signature"));
        }
        let claims: Claims = decode_json(p).map_err(|_| unauth("bad token claims"))?;
        check_claims(
            &claims,
            &self.issuer,
            &self.client_id,
            chrono::Utc::now().timestamp(),
        )?;
        Ok(user_of(claims))
    }
}

fn check_claims(c: &Claims, issuer: &str, client_id: &str, now: i64) -> Result<(), AuthError> {
    if c.iss != issuer {
        return Err(AuthError::Unauthenticated(format!(
            "issuer {} is not {issuer}",
            c.iss
        )));
    }
    if c.exp + LEEWAY_SECS < now {
        return Err(AuthError::Unauthenticated("token expired".into()));
    }
    if c.azp.as_deref() != Some(client_id) {
        return Err(AuthError::Unauthenticated(format!(
            "token issued to {:?}, not {client_id}",
            c.azp
        )));
    }
    Ok(())
}

fn user_of(c: Claims) -> User {
    let mut roles = c.groups;
    roles.extend(c.realm_access.map(|r| r.roles).unwrap_or_default());
    roles.retain(|r| r.starts_with("kafka-"));
    roles.sort();
    roles.dedup();
    let admin = roles.iter().any(|r| r == ADMIN_ROLE);
    let viewer = admin || roles.iter().any(|r| r == VIEWER_ROLE);
    User {
        sub: c.sub.unwrap_or_default(),
        username: c.preferred_username.unwrap_or_default(),
        roles,
        viewer,
        admin,
    }
}

fn decode_json<T: for<'de> Deserialize<'de>>(segment: &str) -> Result<T> {
    let bytes = URL_SAFE_NO_PAD.decode(segment)?;
    Ok(serde_json::from_slice(&bytes)?)
}

fn rsa_key(n: &str, e: &str) -> Result<PKey<Public>> {
    let n = BigNum::from_slice(&URL_SAFE_NO_PAD.decode(n)?)?;
    let e = BigNum::from_slice(&URL_SAFE_NO_PAD.decode(e)?)?;
    let rsa = Rsa::from_public_components(n, e)?;
    PKey::from_rsa(rsa).map_err(|e| anyhow!(e))
}

/// The token oauth2-proxy forwards, else a bearer token (scripts, tests).
pub fn token_from(headers: &axum::http::HeaderMap) -> Option<&str> {
    if let Some(t) = headers
        .get("x-forwarded-access-token")
        .and_then(|v| v.to_str().ok())
    {
        return Some(t.trim());
    }
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
}

/// Refuses a verified user without a Kafka UI role.
pub fn require_viewer(user: User) -> Result<User, AuthError> {
    if user.viewer {
        Ok(user)
    } else {
        Err(AuthError::Forbidden(format!(
            "{} has neither {VIEWER_ROLE} nor {ADMIN_ROLE}",
            user.username
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openssl::pkey::Private;
    use openssl::sign::Signer;

    const ISS: &str = "https://iam.example/realms/platform";
    const CLIENT: &str = "ex-11-kafka-markets-console";

    fn sign(key: &PKey<Private>, kid: &str, claims: serde_json::Value) -> String {
        let h = URL_SAFE_NO_PAD.encode(serde_json::json!({"alg": "RS256", "kid": kid}).to_string());
        let p = URL_SAFE_NO_PAD.encode(claims.to_string());
        let mut s = Signer::new(MessageDigest::sha256(), key).unwrap();
        s.update(format!("{h}.{p}").as_bytes()).unwrap();
        format!(
            "{h}.{p}.{}",
            URL_SAFE_NO_PAD.encode(s.sign_to_vec().unwrap())
        )
    }

    fn verifier_with(key: &PKey<Private>) -> TokenVerifier {
        let v = TokenVerifier::new(
            ISS.into(),
            "http://unused".into(),
            CLIENT.into(),
            reqwest::Client::new(),
        );
        let public = PKey::public_key_from_pem(&key.public_key_to_pem().unwrap()).unwrap();
        v.cache
            .try_write()
            .unwrap()
            .keys
            .insert("k1".into(), public);
        v.cache.try_write().unwrap().fetched = Some(Instant::now());
        v
    }

    fn claims(azp: &str, exp_in: i64, groups: &[&str]) -> serde_json::Value {
        serde_json::json!({
            "iss": ISS, "azp": azp, "sub": "u-1", "preferred_username": "alice",
            "exp": chrono::Utc::now().timestamp() + exp_in, "groups": groups,
        })
    }

    #[tokio::test]
    async fn accepts_a_viewer_and_maps_roles() {
        let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let v = verifier_with(&key);
        let u = v
            .verify(&sign(
                &key,
                "k1",
                claims(CLIENT, 300, &["kafka-viewer", "spark-user"]),
            ))
            .await
            .unwrap();
        assert!(u.viewer && !u.admin);
        assert_eq!(u.roles, vec!["kafka-viewer"]);
        let u = v
            .verify(&sign(&key, "k1", claims(CLIENT, 300, &["kafka-admin"])))
            .await
            .unwrap();
        assert!(u.viewer && u.admin);
    }

    #[tokio::test]
    async fn refuses_wrong_azp_expired_and_foreign_signatures() {
        let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let other = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let v = verifier_with(&key);
        for token in [
            sign(&key, "k1", claims("kagent", 300, &["kafka-admin"])),
            sign(&key, "k1", claims(CLIENT, -120, &["kafka-admin"])),
            sign(&other, "k1", claims(CLIENT, 300, &["kafka-admin"])),
        ] {
            assert!(matches!(
                v.verify(&token).await,
                Err(AuthError::Unauthenticated(_))
            ));
        }
    }

    #[tokio::test]
    async fn a_user_without_a_kafka_role_is_forbidden() {
        let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let v = verifier_with(&key);
        let u = v
            .verify(&sign(&key, "k1", claims(CLIENT, 300, &["spark-user"])))
            .await
            .unwrap();
        assert!(matches!(require_viewer(u), Err(AuthError::Forbidden(_))));
    }
}

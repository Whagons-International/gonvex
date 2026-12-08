//! Project-scoped external identity verification.

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use jsonwebtoken::jwk::{
    AlgorithmParameters, EllipticCurve, Jwk, JwkSet, KeyAlgorithm, PublicKeyUse,
};
use jsonwebtoken::{
    decode, decode_header, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use url::Url;

struct CachedKeys {
    expires_at: Instant,
    keys: Arc<JwkSet>,
}

fn key_cache() -> &'static tokio::sync::RwLock<BTreeMap<String, CachedKeys>> {
    static CACHE: OnceLock<tokio::sync::RwLock<BTreeMap<String, CachedKeys>>> = OnceLock::new();
    CACHE.get_or_init(|| tokio::sync::RwLock::new(BTreeMap::new()))
}

#[derive(Clone, Debug)]
pub struct ExternalAuthConfiguration {
    pub provider: String,
    pub issuer: String,
    pub audience: String,
    pub jwks_url: String,
    pub firebase_tenant_id: String,
    pub signup_mode: String,
    pub firebase_project_id: String,
    pub firebase_admin_credentials: Option<String>,
}

#[derive(Clone, Debug)]
#[cfg_attr(test, derive(Default))]
pub struct VerifiedExternalIdentity {
    pub provider: String,
    pub issuer: String,
    pub subject: String,
    pub legacy_issuer: Option<String>,
    pub legacy_subject: Option<String>,
    pub email: String,
    pub email_verified: bool,
    pub name: String,
    pub picture: String,
    pub sign_in_provider: String,
    pub auth_time: i64,
}

#[derive(Debug, Error)]
pub enum ExternalAuthError {
    #[error("external identity token is invalid")]
    InvalidToken,
    #[error("external identity token issuer is invalid")]
    WrongIssuer,
    #[error("external identity token audience is invalid")]
    WrongAudience,
    #[error("external identity token is expired")]
    Expired,
    #[error("external identity token subject is missing")]
    MissingSubject,
    #[error("Firebase tenant does not match this auth realm")]
    FirebaseTenantMismatch,
    #[error("external identity JWKS endpoint is unsafe")]
    UnsafeJwks,
    #[error("external identity keys are unavailable")]
    KeysUnavailable,
    #[error("Firebase account is disabled or its sessions were revoked")]
    FirebaseAccountRevoked,
    #[error("Firebase account status is unavailable")]
    FirebaseAccountUnavailable,
}

pub async fn verify_external_token(
    configuration: &ExternalAuthConfiguration,
    token: &str,
) -> Result<VerifiedExternalIdentity, ExternalAuthError> {
    if token.trim().is_empty() {
        return Err(ExternalAuthError::InvalidToken);
    }
    let claims = external_token_claims(configuration, token).await?;
    identity_from_claims(configuration, claims).await
}

fn allowed_algorithm(provider: &str, alg: Algorithm) -> bool {
    if provider == "firebase" {
        return alg == Algorithm::RS256;
    }
    matches!(
        alg,
        Algorithm::ES256
            | Algorithm::ES384
            | Algorithm::EdDSA
            | Algorithm::RS256
            | Algorithm::RS384
            | Algorithm::RS512
            | Algorithm::PS256
            | Algorithm::PS384
            | Algorithm::PS512
    )
}

fn key_algorithm_for(alg: Algorithm) -> Option<KeyAlgorithm> {
    match alg {
        Algorithm::ES256 => Some(KeyAlgorithm::ES256),
        Algorithm::ES384 => Some(KeyAlgorithm::ES384),
        Algorithm::EdDSA => Some(KeyAlgorithm::EdDSA),
        Algorithm::RS256 => Some(KeyAlgorithm::RS256),
        Algorithm::RS384 => Some(KeyAlgorithm::RS384),
        Algorithm::RS512 => Some(KeyAlgorithm::RS512),
        Algorithm::PS256 => Some(KeyAlgorithm::PS256),
        Algorithm::PS384 => Some(KeyAlgorithm::PS384),
        Algorithm::PS512 => Some(KeyAlgorithm::PS512),
        _ => None,
    }
}

fn jwk_matches_algorithm(jwk: &Jwk, alg: Algorithm) -> bool {
    if let Some(use_) = &jwk.common.public_key_use {
        if *use_ != PublicKeyUse::Signature {
            return false;
        }
    }
    if let Some(declared) = jwk.common.key_algorithm {
        if key_algorithm_for(alg) != Some(declared) {
            return false;
        }
    }
    match (alg, &jwk.algorithm) {
        (Algorithm::ES256, AlgorithmParameters::EllipticCurve(ec)) => {
            ec.curve == EllipticCurve::P256
        }
        (Algorithm::ES384, AlgorithmParameters::EllipticCurve(ec)) => {
            ec.curve == EllipticCurve::P384
        }
        (Algorithm::EdDSA, AlgorithmParameters::OctetKeyPair(okp)) => {
            okp.curve == EllipticCurve::Ed25519
        }
        (
            Algorithm::RS256
            | Algorithm::RS384
            | Algorithm::RS512
            | Algorithm::PS256
            | Algorithm::PS384
            | Algorithm::PS512,
            AlgorithmParameters::RSA(_),
        ) => true,
        _ => false,
    }
}

fn decode_token_with_jwk(
    configuration: &ExternalAuthConfiguration,
    token: &str,
    alg: Algorithm,
    jwk: &Jwk,
) -> Result<Value, ExternalAuthError> {
    if !allowed_algorithm(&configuration.provider, alg) || !jwk_matches_algorithm(jwk, alg) {
        return Err(ExternalAuthError::InvalidToken);
    }
    let key = DecodingKey::from_jwk(jwk).map_err(|_| ExternalAuthError::InvalidToken)?;
    let mut validation = Validation::new(alg);
    validation.set_issuer(&[configuration.issuer.as_str()]);
    validation.set_audience(&[configuration.audience.as_str()]);
    validation.set_required_spec_claims(&["exp", "iat", "sub", "iss", "aud"]);
    validation.leeway = 30;
    let claims = decode::<Value>(token, &key, &validation).map_err(|error| {
        use jsonwebtoken::errors::ErrorKind;
        match error.kind() {
            ErrorKind::ExpiredSignature => ExternalAuthError::Expired,
            ErrorKind::InvalidIssuer => ExternalAuthError::WrongIssuer,
            ErrorKind::InvalidAudience => ExternalAuthError::WrongAudience,
            _ => ExternalAuthError::InvalidToken,
        }
    })?;
    Ok(claims.claims)
}

async fn external_token_claims(
    configuration: &ExternalAuthConfiguration,
    token: &str,
) -> Result<Value, ExternalAuthError> {
    #[cfg(all(feature = "test-firebase-auth-emulator", debug_assertions))]
    if std::env::var("GONVEX_TEST_AUTH_EMULATOR").as_deref() == Ok("true") {
        if !emulator_allowed(
            configuration,
            std::env::var("GONVEX_ENV").as_deref().unwrap_or(""),
            std::env::var("GONVEX_ADDR").as_deref().unwrap_or(""),
            std::env::var("FIREBASE_AUTH_EMULATOR_HOST")
                .as_deref()
                .unwrap_or(""),
        ) {
            return Err(ExternalAuthError::InvalidToken);
        }
        return emulator_claims(configuration, token);
    }
    let header = decode_header(token).map_err(|_| ExternalAuthError::InvalidToken)?;
    if !allowed_algorithm(&configuration.provider, header.alg) {
        return Err(ExternalAuthError::InvalidToken);
    }
    let key_id = header.kid.ok_or(ExternalAuthError::InvalidToken)?;
    let mut set = jwks(&configuration.jwks_url, false).await?;
    if set.find(&key_id).is_none() {
        set = jwks(&configuration.jwks_url, true).await?;
    }
    let jwk = set.find(&key_id).ok_or(ExternalAuthError::InvalidToken)?;
    decode_token_with_jwk(configuration, token, header.alg, jwk)
}

async fn identity_from_claims(
    configuration: &ExternalAuthConfiguration,
    claims: Value,
) -> Result<VerifiedExternalIdentity, ExternalAuthError> {
    let token_subject = claims
        .get("sub")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or(ExternalAuthError::MissingSubject)?;
    let now = chrono::Utc::now().timestamp();
    let issued_at = claims
        .get("iat")
        .and_then(Value::as_i64)
        .ok_or(ExternalAuthError::InvalidToken)?;
    if issued_at > now + 60 {
        return Err(ExternalAuthError::InvalidToken);
    }
    let firebase = claims.get("firebase").and_then(Value::as_object);
    let auth_time = if configuration.provider == "firebase" {
        let auth_time = claims
            .get("auth_time")
            .and_then(Value::as_i64)
            .ok_or(ExternalAuthError::InvalidToken)?;
        if auth_time > now + 60 {
            return Err(ExternalAuthError::InvalidToken);
        }
        let actual_tenant = firebase
            .and_then(|value| value.get("tenant"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if actual_tenant != configuration.firebase_tenant_id {
            return Err(ExternalAuthError::FirebaseTenantMismatch);
        }
        auth_time
    } else {
        claims
            .get("auth_time")
            .and_then(Value::as_i64)
            .unwrap_or(issued_at)
    };
    let email = claims
        .get("email")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_lowercase();
    let mut issuer = configuration.issuer.clone();
    let mut subject = token_subject.to_owned();
    let mut legacy_issuer = None;
    let mut legacy_subject = None;
    let mut email_verified = claims.get("email_verified").is_some_and(|value| {
        value.as_bool().unwrap_or_else(|| {
            value
                .as_str()
                .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        })
    });
    if configuration.provider == "google" {
        let domain = email.rsplit_once('@').map_or("", |(_, domain)| domain);
        let hosted_domain = claims
            .get("hd")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        email_verified = claims.get("email_verified").and_then(Value::as_bool) == Some(true)
            && (domain == "gmail.com"
                || domain == "googlemail.com"
                || (!hosted_domain.is_empty() && hosted_domain.eq_ignore_ascii_case(domain)));
    }
    if configuration.provider == "microsoft" {
        let identifier = |name: &str| {
            claims
                .get(name)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| uuid::Uuid::parse_str(value).is_ok())
                .map(str::to_lowercase)
                .ok_or(ExternalAuthError::InvalidToken)
        };
        issuer = identifier("tid")?;
        subject = identifier("oid")?;
        legacy_issuer = Some(configuration.issuer.clone());
        legacy_subject = Some(token_subject.to_owned());
        email_verified =
            !email.is_empty() && claims.get("xms_edov").and_then(Value::as_bool) == Some(true);
    }
    let identity = VerifiedExternalIdentity {
        provider: configuration.provider.clone(),
        issuer,
        subject,
        legacy_issuer,
        legacy_subject,
        email,
        email_verified,
        name: claims
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned(),
        picture: claims
            .get("picture")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned(),
        sign_in_provider: firebase
            .and_then(|value| value.get("sign_in_provider"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or(&configuration.provider)
            .to_owned(),
        auth_time,
    };
    if let Some(credentials) = configuration.firebase_admin_credentials.as_deref() {
        verify_firebase_account(configuration, credentials, &identity).await?;
    }
    Ok(identity)
}

// Three independent gates: opt-in debug-only Cargo feature, explicit test
// environment, and a loopback-only process accepting only demo projects.
// Production/release builds do not contain the unsigned-token decoder.
#[cfg(all(feature = "test-firebase-auth-emulator", debug_assertions))]
fn emulator_allowed(
    c: &ExternalAuthConfiguration,
    environment: &str,
    address: &str,
    host: &str,
) -> bool {
    environment == "test"
        && address
            .parse::<SocketAddr>()
            .is_ok_and(|a| a.ip().is_loopback())
        && host
            .parse::<SocketAddr>()
            .is_ok_and(|a| a.ip().is_loopback())
        && c.provider == "firebase"
        && c.firebase_project_id.starts_with("demo-")
        && c.audience == c.firebase_project_id
        && c.issuer == format!("https://securetoken.google.com/{}", c.firebase_project_id)
        && c.firebase_admin_credentials.is_none()
}

#[cfg(all(feature = "test-firebase-auth-emulator", debug_assertions))]
fn emulator_claims(c: &ExternalAuthConfiguration, token: &str) -> Result<Value, ExternalAuthError> {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    let parts: Vec<_> = token.split('.').collect();
    if parts.len() != 3 || !parts[2].is_empty() {
        return Err(ExternalAuthError::InvalidToken);
    }
    let parse = |part: &str| -> Result<Value, ExternalAuthError> {
        let bytes = URL_SAFE_NO_PAD
            .decode(part)
            .map_err(|_| ExternalAuthError::InvalidToken)?;
        serde_json::from_slice(&bytes).map_err(|_| ExternalAuthError::InvalidToken)
    };
    if parse(parts[0])?.get("alg").and_then(Value::as_str) != Some("none") {
        return Err(ExternalAuthError::InvalidToken);
    }
    let claims = parse(parts[1])?;
    if claims.get("iss").and_then(Value::as_str) != Some(c.issuer.as_str()) {
        return Err(ExternalAuthError::WrongIssuer);
    }
    if claims.get("aud").and_then(Value::as_str) != Some(c.audience.as_str()) {
        return Err(ExternalAuthError::WrongAudience);
    }
    let exp = claims
        .get("exp")
        .and_then(Value::as_i64)
        .ok_or(ExternalAuthError::InvalidToken)?;
    if exp <= chrono::Utc::now().timestamp() {
        return Err(ExternalAuthError::Expired);
    }
    Ok(claims)
}

async fn jwks(url: &str, force: bool) -> Result<Arc<JwkSet>, ExternalAuthError> {
    if !force {
        if let Some(keys) = key_cache()
            .read()
            .await
            .get(url)
            .filter(|entry| entry.expires_at > Instant::now())
            .map(|entry| entry.keys.clone())
        {
            return Ok(keys);
        }
    }
    let (client, parsed) = safe_client(url).await?;
    let response = client
        .get(parsed)
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .map_err(|_| ExternalAuthError::KeysUnavailable)?
        .error_for_status()
        .map_err(|_| ExternalAuthError::KeysUnavailable)?;
    let cache_control = response
        .headers()
        .get(reqwest::header::CACHE_CONTROL)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    let max_age = if cache_control.split(',').any(|part| {
        matches!(
            part.trim().to_ascii_lowercase().as_str(),
            "no-store" | "no-cache"
        )
    }) {
        Duration::ZERO
    } else {
        cache_max_age(cache_control)
            .unwrap_or(Duration::from_secs(5 * 60))
            .clamp(Duration::from_secs(30), Duration::from_secs(60 * 60))
    };
    let keys = Arc::new(
        response
            .json::<JwkSet>()
            .await
            .map_err(|_| ExternalAuthError::KeysUnavailable)?,
    );
    if !max_age.is_zero() {
        key_cache().write().await.insert(
            url.to_owned(),
            CachedKeys {
                expires_at: Instant::now() + max_age,
                keys: keys.clone(),
            },
        );
    }
    Ok(keys)
}

#[derive(Deserialize)]
struct FirebaseAdminCredentials {
    project_id: String,
    client_email: String,
    private_key: String,
}

#[derive(Serialize)]
struct ServiceAccountClaims<'a> {
    iss: &'a str,
    scope: &'static str,
    aud: &'static str,
    iat: i64,
    exp: i64,
}

async fn verify_firebase_account(
    configuration: &ExternalAuthConfiguration,
    credentials_json: &str,
    identity: &VerifiedExternalIdentity,
) -> Result<(), ExternalAuthError> {
    let credentials: FirebaseAdminCredentials = serde_json::from_str(credentials_json)
        .map_err(|_| ExternalAuthError::FirebaseAccountUnavailable)?;
    if credentials.project_id != configuration.firebase_project_id
        || credentials.client_email.trim().is_empty()
        || credentials.private_key.trim().is_empty()
    {
        return Err(ExternalAuthError::FirebaseAccountUnavailable);
    }
    let now = chrono::Utc::now().timestamp();
    let assertion = encode(
        &Header::new(Algorithm::RS256),
        &ServiceAccountClaims {
            iss: &credentials.client_email,
            scope: "https://www.googleapis.com/auth/identitytoolkit",
            aud: "https://oauth2.googleapis.com/token",
            iat: now,
            exp: now + 300,
        },
        &EncodingKey::from_rsa_pem(credentials.private_key.as_bytes())
            .map_err(|_| ExternalAuthError::FirebaseAccountUnavailable)?,
    )
    .map_err(|_| ExternalAuthError::FirebaseAccountUnavailable)?;
    let form = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer")
        .append_pair("assertion", &assertion)
        .finish();
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(8))
        .build()
        .map_err(|_| ExternalAuthError::FirebaseAccountUnavailable)?;
    let token_response = client
        .post("https://oauth2.googleapis.com/token")
        .header(
            reqwest::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .body(form)
        .send()
        .await
        .map_err(|_| ExternalAuthError::FirebaseAccountUnavailable)?;
    if !token_response.status().is_success() {
        return Err(ExternalAuthError::FirebaseAccountUnavailable);
    }
    let access_token = token_response
        .json::<Value>()
        .await
        .map_err(|_| ExternalAuthError::FirebaseAccountUnavailable)?
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or(ExternalAuthError::FirebaseAccountUnavailable)?
        .to_owned();
    let lookup_url = format!(
        "https://identitytoolkit.googleapis.com/v1/projects/{}/accounts:lookup",
        url::form_urlencoded::byte_serialize(configuration.firebase_project_id.as_bytes())
            .collect::<String>()
    );
    let response = client
        .post(lookup_url)
        .bearer_auth(access_token)
        .json(&serde_json::json!({"localId":[identity.subject]}))
        .send()
        .await
        .map_err(|_| ExternalAuthError::FirebaseAccountUnavailable)?;
    if !response.status().is_success() {
        return Err(ExternalAuthError::FirebaseAccountUnavailable);
    }
    let body = response
        .json::<Value>()
        .await
        .map_err(|_| ExternalAuthError::FirebaseAccountUnavailable)?;
    let user = body
        .get("users")
        .and_then(Value::as_array)
        .and_then(|users| {
            users.iter().find(|user| {
                user.get("localId").and_then(Value::as_str) == Some(identity.subject.as_str())
            })
        })
        .ok_or(ExternalAuthError::FirebaseAccountRevoked)?;
    if user
        .get("disabled")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Err(ExternalAuthError::FirebaseAccountRevoked);
    }
    let valid_since = user
        .get("validSince")
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0);
    if identity.auth_time < valid_since {
        return Err(ExternalAuthError::FirebaseAccountRevoked);
    }
    Ok(())
}

fn cache_max_age(value: &str) -> Option<Duration> {
    value.split(',').find_map(|part| {
        part.trim()
            .strip_prefix("max-age=")
            .and_then(|seconds| seconds.parse::<u64>().ok())
            .map(Duration::from_secs)
    })
}

async fn safe_client(url: &str) -> Result<(reqwest::Client, Url), ExternalAuthError> {
    let url = Url::parse(url).map_err(|_| ExternalAuthError::UnsafeJwks)?;
    if url.scheme() != "https" || url.username() != "" || url.password().is_some() {
        return Err(ExternalAuthError::UnsafeJwks);
    }
    let host = url.host_str().ok_or(ExternalAuthError::UnsafeJwks)?;
    if host.eq_ignore_ascii_case("localhost") || host.ends_with(".localhost") {
        return Err(ExternalAuthError::UnsafeJwks);
    }
    let port = url.port_or_known_default().unwrap_or(443);
    let addresses = tokio::net::lookup_host((host, port))
        .await
        .map_err(|_| ExternalAuthError::KeysUnavailable)?
        .collect::<Vec<_>>();
    let address = addresses
        .into_iter()
        .find(|address| public_ip(address.ip()))
        .ok_or(ExternalAuthError::UnsafeJwks)?;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .resolve(host, SocketAddr::new(address.ip(), port))
        .build()
        .map_err(|_| ExternalAuthError::KeysUnavailable)?;
    Ok((client, url))
}

fn public_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => {
            !address.is_private()
                && !address.is_loopback()
                && !address.is_link_local()
                && !address.is_broadcast()
                && !address.is_documentation()
                && !address.is_unspecified()
        }
        IpAddr::V6(address) => {
            !address.is_loopback()
                && !address.is_unspecified()
                && !address.is_unique_local()
                && !address.is_unicast_link_local()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn emulator_configuration() -> ExternalAuthConfiguration {
        ExternalAuthConfiguration {
            provider: "firebase".into(),
            issuer: "https://securetoken.google.com/demo-test".into(),
            audience: "demo-test".into(),
            jwks_url: "https://unused.example.test/keys".into(),
            firebase_project_id: "demo-test".into(),
            firebase_tenant_id: String::new(),
            signup_mode: "personal".into(),
            firebase_admin_credentials: None,
        }
    }

    fn unsigned_token(claims: Value) -> String {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
        format!(
            "{}.{}.",
            URL_SAFE_NO_PAD.encode(r#"{"alg":"none","typ":"JWT"}"#),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        )
    }

    #[tokio::test]
    async fn unsigned_firebase_tokens_rejected_by_default() {
        let token = unsigned_token(serde_json::json!({"sub": "test"}));
        assert!(matches!(
            verify_external_token(&emulator_configuration(), &token).await,
            Err(ExternalAuthError::InvalidToken)
        ));
    }

    #[tokio::test]
    async fn microsoft_identity_uses_tid_oid_and_strict_xms_edov() {
        let tenant = "11111111-1111-4111-8111-111111111111";
        let object = "22222222-2222-4222-8222-222222222222";
        let issuer = format!("https://login.microsoftonline.com/{tenant}/v2.0");
        let configuration = ExternalAuthConfiguration {
            provider: "microsoft".into(),
            issuer: issuer.clone(),
            audience: "app".into(),
            jwks_url: "https://unused.example.test/keys".into(),
            firebase_tenant_id: String::new(),
            signup_mode: "personal".into(),
            firebase_project_id: String::new(),
            firebase_admin_credentials: None,
        };
        let now = chrono::Utc::now().timestamp();
        let claims = serde_json::json!({
            "iss": issuer,
            "aud": "app",
            "sub": "application-specific-subject",
            "tid": tenant,
            "oid": object,
            "iat": now,
            "exp": now + 600,
            "email": "Victim@Example.TEST",
            "email_verified": true
        });

        let unverified = identity_from_claims(&configuration, claims.clone())
            .await
            .unwrap();
        assert_eq!(unverified.issuer, tenant);
        assert_eq!(unverified.subject, object);
        assert_eq!(unverified.email, "victim@example.test");
        assert!(!unverified.email_verified);

        let mut string_flag_claims = claims.clone();
        string_flag_claims["xms_edov"] = "true".into();
        let string_flag = identity_from_claims(&configuration, string_flag_claims)
            .await
            .unwrap();
        assert!(!string_flag.email_verified);

        let mut preferred_username_only_claims = claims.clone();
        preferred_username_only_claims
            .as_object_mut()
            .unwrap()
            .remove("email");
        preferred_username_only_claims["preferred_username"] = "victim@example.test".into();
        preferred_username_only_claims["xms_edov"] = true.into();
        let preferred_username_only =
            identity_from_claims(&configuration, preferred_username_only_claims)
                .await
                .unwrap();
        assert_eq!(preferred_username_only.email, "");
        assert!(!preferred_username_only.email_verified);

        let mut verified_claims = claims;
        verified_claims["xms_edov"] = true.into();
        let verified = identity_from_claims(&configuration, verified_claims)
            .await
            .unwrap();
        assert!(verified.email_verified);
    }

    #[tokio::test]
    async fn google_email_linking_requires_gmail_or_matching_hosted_domain() {
        let configuration = ExternalAuthConfiguration {
            provider: "google".into(),
            issuer: "https://accounts.google.com".into(),
            audience: "app".into(),
            jwks_url: "https://unused.example.test/keys".into(),
            firebase_tenant_id: String::new(),
            signup_mode: "personal".into(),
            firebase_project_id: String::new(),
            firebase_admin_credentials: None,
        };
        let now = chrono::Utc::now().timestamp();
        let claims = serde_json::json!({
            "iss": configuration.issuer,
            "aud": "app",
            "sub": "google-subject",
            "iat": now,
            "exp": now + 600,
            "email": "Victim@Example.TEST",
            "email_verified": true
        });

        let third_party = identity_from_claims(&configuration, claims.clone())
            .await
            .unwrap();
        assert_eq!(third_party.email, "victim@example.test");
        assert!(!third_party.email_verified);

        let mut workspace_claims = claims.clone();
        workspace_claims["hd"] = "EXAMPLE.test".into();
        let workspace = identity_from_claims(&configuration, workspace_claims)
            .await
            .unwrap();
        assert!(workspace.email_verified);

        let mut gmail_claims = claims.clone();
        gmail_claims["email"] = "victim@gmail.com".into();
        let gmail = identity_from_claims(&configuration, gmail_claims)
            .await
            .unwrap();
        assert!(gmail.email_verified);

        let mut string_flag_claims = claims;
        string_flag_claims["email"] = "victim@gmail.com".into();
        string_flag_claims["email_verified"] = "true".into();
        let string_flag = identity_from_claims(&configuration, string_flag_claims)
            .await
            .unwrap();
        assert!(!string_flag.email_verified);
    }

    #[cfg(all(feature = "test-firebase-auth-emulator", debug_assertions))]
    #[test]
    fn emulator_requires_test_loopback_and_demo_project() {
        let c = emulator_configuration();
        assert!(emulator_allowed(
            &c,
            "test",
            "127.0.0.1:8080",
            "127.0.0.1:9099"
        ));
        for env in ["", "production", "staging"] {
            assert!(!emulator_allowed(
                &c,
                env,
                "127.0.0.1:8080",
                "127.0.0.1:9099"
            ));
        }
        assert!(!emulator_allowed(
            &c,
            "test",
            "0.0.0.0:8080",
            "127.0.0.1:9099"
        ));
        assert!(!emulator_allowed(
            &c,
            "test",
            "127.0.0.1:8080",
            "10.0.0.1:9099"
        ));
        let mut real = c.clone();
        real.firebase_project_id = "real-project".into();
        assert!(!emulator_allowed(
            &real,
            "test",
            "127.0.0.1:8080",
            "127.0.0.1:9099"
        ));
    }

    #[cfg(all(feature = "test-firebase-auth-emulator", debug_assertions))]
    #[tokio::test]
    async fn emulator_validates_claims_and_uses_normal_identity_admission() {
        let c = emulator_configuration();
        let now = chrono::Utc::now().timestamp();
        let claims = serde_json::json!({"iss": c.issuer, "aud": c.audience, "sub": "actor", "iat": now, "auth_time": now, "exp": now + 3600, "firebase": {"sign_in_provider": "password"}});
        let parsed = emulator_claims(&c, &unsigned_token(claims.clone())).unwrap();
        assert_eq!(
            identity_from_claims(&c, parsed).await.unwrap().subject,
            "actor"
        );
        for field in ["iss", "aud", "exp", "iat", "sub", "auth_time"] {
            let mut bad = claims.clone();
            bad.as_object_mut().unwrap().remove(field);
            let result = match emulator_claims(&c, &unsigned_token(bad)) {
                Ok(parsed) => identity_from_claims(&c, parsed).await,
                Err(error) => Err(error),
            };
            assert!(result.is_err(), "missing {field} must fail");
        }
        let mut bad = claims.clone();
        bad["exp"] = (now - 1).into();
        assert!(matches!(
            emulator_claims(&c, &unsigned_token(bad)),
            Err(ExternalAuthError::Expired)
        ));
        let mut bad = claims.clone();
        bad["firebase"]["tenant"] = "different".into();
        assert!(matches!(
            identity_from_claims(&c, emulator_claims(&c, &unsigned_token(bad)).unwrap()).await,
            Err(ExternalAuthError::FirebaseTenantMismatch)
        ));
    }

    #[test]
    fn private_addresses_are_rejected() {
        assert!(!public_ip("127.0.0.1".parse().unwrap()));
        assert!(!public_ip("10.2.3.4".parse().unwrap()));
        assert!(!public_ip("::1".parse().unwrap()));
        assert!(public_ip("8.8.8.8".parse().unwrap()));
    }

    #[test]
    fn jwks_cache_control_is_bounded_by_the_caller() {
        assert_eq!(
            cache_max_age("public, max-age=3600"),
            Some(Duration::from_secs(3600))
        );
        assert_eq!(cache_max_age("no-store"), None);
    }

    fn external_oidc_configuration() -> ExternalAuthConfiguration {
        ExternalAuthConfiguration {
            provider: "external-oidc".into(),
            issuer: "https://auth-staging.whagons.com".into(),
            audience: "gonvex:whagons-staging".into(),
            jwks_url: "https://auth-staging.whagons.com/.well-known/jwks.json".into(),
            firebase_project_id: String::new(),
            firebase_tenant_id: String::new(),
            signup_mode: "personal".into(),
            firebase_admin_credentials: None,
        }
    }

    fn test_oidc_jwks() -> JwkSet {
        serde_json::from_value(serde_json::json!({
            "keys": [
                {
                    "key_ops": ["verify"],
                    "ext": true,
                    "kty": "EC",
                    "x": "O1M1cRKmQ9KmRmQjkhLoHrjx4EJYkQlQa11sM0ZoU5o",
                    "y": "UgudwLw0Sp3c4xKY0FHaK1cVgIi_Hv-Mx8ujnIMN3qk",
                    "crv": "P-256",
                    "kid": "es256-test-1",
                    "alg": "ES256",
                    "use": "sig"
                },
                {
                    "key_ops": ["verify"],
                    "ext": true,
                    "alg": "EdDSA",
                    "crv": "Ed25519",
                    "x": "XTAuzwl_7YVY8JGvJ9uG4GOggMGPTs-jehkXubBlGMs",
                    "kty": "OKP",
                    "kid": "ed25519-test-1",
                    "use": "sig"
                }
            ]
        }))
        .expect("valid test JWKS")
    }

    #[tokio::test]
    async fn external_oidc_verifies_es256_and_eddsa_jwks_tokens() {
        use base64::{engine::general_purpose::STANDARD, Engine};

        let config = external_oidc_configuration();
        let set = test_oidc_jwks();
        let now = chrono::Utc::now().timestamp();
        let claims = serde_json::json!({
            "iss": config.issuer,
            "aud": config.audience,
            "sub": "usr_test_123",
            "email": "Alice@Example.com",
            "email_verified": true,
            "name": "Alice",
            "iat": now,
            "exp": now + 300
        });

        // Ephemeral test-only PKCS#8 DER for es256-test-1 (P-256)
        let ec_der = STANDARD
            .decode(concat!(
                "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgt4EhGA6NzKE7BHbH",
                "u6t4FVf2Bmd+HyoP4+asI9ur8tGhRANCAAQ7UzVxEqZD0qZGZCOSEugeuPHgQliR",
                "CVBrXWwzRmhTmlILncC8NEqd3OMSmNBR2itXFYCIvx7/jMfLo5yDDd6p",
            ))
            .unwrap();
        let mut es_header = Header::new(Algorithm::ES256);
        es_header.kid = Some("es256-test-1".into());
        let es_token = encode(&es_header, &claims, &EncodingKey::from_ec_der(&ec_der)).unwrap();
        let es_jwk = set.find("es256-test-1").expect("es256 jwk");
        let es_claims =
            decode_token_with_jwk(&config, &es_token, Algorithm::ES256, es_jwk).unwrap();
        let es_identity = identity_from_claims(&config, es_claims).await.unwrap();
        assert_eq!(es_identity.subject, "usr_test_123");
        assert_eq!(es_identity.email, "alice@example.com");
        assert!(es_identity.email_verified);
        assert_eq!(es_identity.provider, "external-oidc");

        // Ephemeral test-only PKCS#8 DER for ed25519-test-1 (Ed25519)
        let ed_der = STANDARD
            .decode("MC4CAQAwBQYDK2VwBCIEIK0xBcOQENCnT02H7+laAPcc0NhVAbe2eK07ZOxmlXcH")
            .unwrap();
        let mut ed_header = Header::new(Algorithm::EdDSA);
        ed_header.kid = Some("ed25519-test-1".into());
        let ed_token = encode(&ed_header, &claims, &EncodingKey::from_ed_der(&ed_der)).unwrap();
        let ed_jwk = set.find("ed25519-test-1").expect("ed25519 jwk");
        let ed_claims =
            decode_token_with_jwk(&config, &ed_token, Algorithm::EdDSA, ed_jwk).unwrap();
        let ed_identity = identity_from_claims(&config, ed_claims).await.unwrap();
        assert_eq!(ed_identity.subject, "usr_test_123");
        assert_eq!(ed_identity.email, "alice@example.com");
        assert!(ed_identity.email_verified);

        // Firebase still strictly requires RS256 and rejects ES256/EdDSA.
        let firebase = emulator_configuration();
        assert!(matches!(
            decode_token_with_jwk(&firebase, &es_token, Algorithm::ES256, es_jwk),
            Err(ExternalAuthError::InvalidToken)
        ));
        assert!(matches!(
            decode_token_with_jwk(&firebase, &ed_token, Algorithm::EdDSA, ed_jwk),
            Err(ExternalAuthError::InvalidToken)
        ));

        // Symmetric HMAC and mismatched JWK algorithms/uses are rejected.
        assert!(!allowed_algorithm("external-oidc", Algorithm::HS256));
        assert!(!allowed_algorithm("external-oidc", Algorithm::HS384));
        assert!(!allowed_algorithm("external-oidc", Algorithm::HS512));
        assert!(matches!(
            decode_token_with_jwk(&config, &es_token, Algorithm::EdDSA, es_jwk),
            Err(ExternalAuthError::InvalidToken)
        ));
        let mut enc_jwk = es_jwk.clone();
        enc_jwk.common.public_key_use = Some(PublicKeyUse::Encryption);
        assert!(matches!(
            decode_token_with_jwk(&config, &es_token, Algorithm::ES256, &enc_jwk),
            Err(ExternalAuthError::InvalidToken)
        ));

        // Wrong audience is still surfaced distinctly.
        let mut wrong_aud = config.clone();
        wrong_aud.audience = "gonvex:other".into();
        assert!(matches!(
            decode_token_with_jwk(&wrong_aud, &es_token, Algorithm::ES256, es_jwk),
            Err(ExternalAuthError::WrongAudience)
        ));
    }

    #[tokio::test]
    async fn firebase_sign_in_provider_is_trimmed_and_defaults_to_provider_when_blank() {
        let config = emulator_configuration();
        let now = chrono::Utc::now().timestamp();
        let claims = serde_json::json!({
            "iss": config.issuer,
            "aud": config.audience,
            "sub": "firebase-user",
            "email": "user@example.test",
            "email_verified": true,
            "iat": now,
            "auth_time": now,
            "exp": now + 300,
            "firebase": { "sign_in_provider": "  microsoft.com  " }
        });
        let identity = identity_from_claims(&config, claims).await.unwrap();
        assert_eq!(identity.provider, "firebase");
        assert_eq!(identity.sign_in_provider, "microsoft.com");

        let blank_claims = serde_json::json!({
            "iss": config.issuer,
            "aud": config.audience,
            "sub": "firebase-user",
            "email": "user@example.test",
            "email_verified": true,
            "iat": now,
            "auth_time": now,
            "exp": now + 300,
            "firebase": { "sign_in_provider": "   " }
        });
        let blank_identity = identity_from_claims(&config, blank_claims).await.unwrap();
        assert_eq!(blank_identity.sign_in_provider, "firebase");
    }
}

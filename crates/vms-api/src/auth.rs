//! Local JWT issuance and verification, the built-in `AuthProvider`.
//!
//! [`LocalJwtAuthProvider`] both issues tokens (`POST /auth/setup`,
//! `POST /auth/login`, `POST /auth/refresh`) and verifies them
//! (`AuthProvider::verify_token`, consumed by the auth middleware). Both
//! directions share the same signing secret, so one struct owns both rather
//! than splitting into an issuer and a separate verifier.

use chrono::Utc;
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use vms_core::{AuthClaims, AuthProvider, VmsError};
use vms_db::entities::user::{self, UserRole};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum TokenType {
    Access,
    Refresh,
}

/// JWT payload issued by this provider. Private: callers only ever get the
/// opaque signed string.
#[derive(Debug, Serialize, Deserialize)]
struct Claims {
    sub: Uuid,
    username: String,
    role: UserRole,
    token_type: TokenType,
    /// [`AUDIENCE`], so a token meant for another service is never accepted.
    aud: String,
    iat: i64,
    /// `iat` in milliseconds, to tell a token issued just after a revocation
    /// from one issued just before it.
    iat_ms: i64,
    exp: i64,
    /// The sign-in the token belongs to, shared by its access and refresh
    /// tokens. Tokens issued before 0.4.1 have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sid: Option<Uuid>,
}

/// The audience of tokens this backend issues for itself.
pub const AUDIENCE: &str = "reeframe-backend";

/// HS256 JWTs signed with a locally configured secret. This lets
/// `[auth] mode = "local"` work without any external service.
#[derive(Clone)]
pub struct LocalJwtAuthProvider {
    secret: String,
    access_ttl_secs: i64,
    refresh_ttl_secs: i64,
}

impl LocalJwtAuthProvider {
    pub fn new(secret: impl Into<String>, access_ttl_secs: i64, refresh_ttl_secs: i64) -> Self {
        Self {
            secret: secret.into(),
            access_ttl_secs,
            refresh_ttl_secs,
        }
    }

    /// How long an access token lasts.
    pub fn access_ttl_secs(&self) -> i64 {
        self.access_ttl_secs
    }

    /// How long a refresh token lasts.
    pub fn refresh_ttl_secs(&self) -> i64 {
        self.refresh_ttl_secs
    }

    pub fn issue_access_token(
        &self,
        user: &user::Model,
        sign_in: Option<Uuid>,
    ) -> Result<String, VmsError> {
        self.encode_for(user, TokenType::Access, self.access_ttl_secs, sign_in)
    }

    pub fn issue_refresh_token(
        &self,
        user: &user::Model,
        sign_in: Option<Uuid>,
    ) -> Result<String, VmsError> {
        self.encode_for(user, TokenType::Refresh, self.refresh_ttl_secs, sign_in)
    }

    /// Verify a refresh token specifically, rejecting an access token
    /// presented in its place, and return its claims with when it was issued
    /// in milliseconds. Kept off the generic [`AuthProvider`] trait because
    /// refresh grants are specific to local JWT issuance and other backends
    /// (SAML, OIDC) handle them differently.
    pub fn verify_refresh_token(&self, token: &str) -> Result<(AuthClaims, i64), VmsError> {
        let claims = self.decode_token(token)?;
        if claims.token_type != TokenType::Refresh {
            return Err(VmsError::Unauthorized("not a refresh token".into()));
        }
        let issued_ms = claims.iat_ms;
        Ok((claims_to_auth_claims(claims), issued_ms))
    }

    fn encode_for(
        &self,
        user: &user::Model,
        token_type: TokenType,
        ttl_secs: i64,
        sid: Option<Uuid>,
    ) -> Result<String, VmsError> {
        let now = Utc::now();
        let claims = Claims {
            sub: user.id,
            username: user.username.clone(),
            role: user.role.clone(),
            token_type,
            aud: AUDIENCE.into(),
            iat: now.timestamp(),
            iat_ms: now.timestamp_millis(),
            exp: now.timestamp() + ttl_secs,
            sid,
        };
        encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(self.secret.as_bytes()),
        )
        .map_err(|e| VmsError::Encryption(format!("jwt encode: {e}")))
    }

    fn decode_token(&self, token: &str) -> Result<Claims, VmsError> {
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_audience(&[AUDIENCE]);
        decode::<Claims>(
            token,
            &DecodingKey::from_secret(self.secret.as_bytes()),
            &validation,
        )
        .map(|data| data.claims)
        .map_err(|e| VmsError::Unauthorized(format!("invalid token: {e}")))
    }
}

fn claims_to_auth_claims(claims: Claims) -> AuthClaims {
    AuthClaims {
        user_id: claims.sub,
        username: claims.username,
        roles: vec![claims.role.as_str().to_string()],
        expires_at: claims.exp,
        sign_in: claims.sid,
        issued_at: Some(claims.iat),
    }
}

#[async_trait::async_trait]
impl AuthProvider for LocalJwtAuthProvider {
    async fn verify_token(&self, token: &str) -> Result<AuthClaims, VmsError> {
        let claims = self.decode_token(token)?;
        if claims.token_type != TokenType::Access {
            return Err(VmsError::Unauthorized("not an access token".into()));
        }
        Ok(claims_to_auth_claims(claims))
    }

    fn provider_name(&self) -> &'static str {
        "local-jwt"
    }
}

// -- Tests --

#[cfg(test)]
mod tests {
    use chrono::FixedOffset;

    use super::*;

    fn test_user() -> user::Model {
        user::Model {
            id: Uuid::new_v4(),
            username: "alice".into(),
            password_hash: "unused".into(),
            role: UserRole::Admin,
            enabled: true,
            tokens_revoked_at: None,
            created_at: Utc::now().with_timezone(&FixedOffset::east_opt(0).unwrap()),
            updated_at: Utc::now().with_timezone(&FixedOffset::east_opt(0).unwrap()),
        }
    }

    #[tokio::test]
    async fn access_token_round_trips_through_verify_token() {
        let provider = LocalJwtAuthProvider::new("test-secret", 900, 2_592_000);
        let user = test_user();

        let token = provider.issue_access_token(&user, None).unwrap();
        let claims = provider.verify_token(&token).await.unwrap();

        assert_eq!(claims.user_id, user.id);
        assert_eq!(claims.username, "alice");
        assert_eq!(claims.roles, vec!["admin".to_string()]);
    }

    #[tokio::test]
    async fn refresh_token_is_rejected_by_verify_token() {
        let provider = LocalJwtAuthProvider::new("test-secret", 900, 2_592_000);
        let user = test_user();

        let refresh = provider.issue_refresh_token(&user, None).unwrap();
        let result = provider.verify_token(&refresh).await;

        assert!(result.is_err());
    }

    #[test]
    fn access_token_is_rejected_by_verify_refresh_token() {
        let provider = LocalJwtAuthProvider::new("test-secret", 900, 2_592_000);
        let user = test_user();

        let access = provider.issue_access_token(&user, None).unwrap();
        let result = provider.verify_refresh_token(&access);

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn token_signed_with_a_different_secret_is_rejected() {
        let issuer = LocalJwtAuthProvider::new("secret-a", 900, 2_592_000);
        let verifier = LocalJwtAuthProvider::new("secret-b", 900, 2_592_000);
        let token = issuer.issue_access_token(&test_user(), None).unwrap();

        assert!(verifier.verify_token(&token).await.is_err());
    }

    #[tokio::test]
    async fn a_token_without_this_audience_is_rejected() {
        #[derive(Serialize)]
        struct Other {
            sub: Uuid,
            username: String,
            role: UserRole,
            token_type: TokenType,
            aud: String,
            iat: i64,
            iat_ms: i64,
            exp: i64,
        }
        let now = Utc::now();
        let token = encode(
            &Header::new(Algorithm::HS256),
            &Other {
                sub: Uuid::new_v4(),
                username: "alice".into(),
                role: UserRole::Admin,
                token_type: TokenType::Access,
                aud: "another-service".into(),
                iat: now.timestamp(),
                iat_ms: now.timestamp_millis(),
                exp: now.timestamp() + 900,
            },
            &EncodingKey::from_secret(b"test-secret"),
        )
        .unwrap();
        let provider = LocalJwtAuthProvider::new("test-secret", 900, 2_592_000);
        assert!(provider.verify_token(&token).await.is_err());
    }

    #[tokio::test]
    async fn both_tokens_of_a_sign_in_carry_its_id() {
        let provider = LocalJwtAuthProvider::new("test-secret", 900, 2_592_000);
        let user = test_user();
        let sign_in = Some(Uuid::new_v4());
        let access = provider.issue_access_token(&user, sign_in).unwrap();
        let refresh = provider.issue_refresh_token(&user, sign_in).unwrap();
        assert_eq!(
            provider.verify_token(&access).await.unwrap().sign_in,
            sign_in
        );
        assert_eq!(
            provider.verify_refresh_token(&refresh).unwrap().0.sign_in,
            sign_in
        );
        let older = provider.issue_access_token(&user, None).unwrap();
        assert_eq!(provider.verify_token(&older).await.unwrap().sign_in, None);
    }

    #[tokio::test]
    async fn expired_access_token_is_rejected() {
        // `jsonwebtoken`'s default `Validation` allows a 60s leeway on `exp`,
        // so the TTL must be well past that to test expiry rather than the
        // leeway window.
        let provider = LocalJwtAuthProvider::new("test-secret", -120, 2_592_000);
        let token = provider.issue_access_token(&test_user(), None).unwrap();

        assert!(provider.verify_token(&token).await.is_err());
    }
}

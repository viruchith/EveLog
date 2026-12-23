use crate::api::AppState;
use crate::models::ErrorResponse;
use axum::extract::{Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use std::fmt;
use subtle::ConstantTimeEq;

const BEARER_PREFIX: &str = "Bearer ";

/// A named Bearer token entry. Tokens are not bound to the JSON payload's `device` field.
#[derive(Clone, PartialEq, Eq)]
pub struct ClientToken {
    pub label: String,
    pub token: String,
}

impl ClientToken {
    pub fn new(label: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            token: token.into(),
        }
    }
}

/// Custom `Debug` implementation that redacts `token` so secrets are never logged.
impl fmt::Debug for ClientToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientToken")
            .field("label", &self.label)
            .field("token", &"<redacted>")
            .finish()
    }
}

/// Request extension inserted by [`require_bearer_auth`] containing the matched token label.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedClient(pub String);

/// Extract the token from an `Authorization` header requiring the exact `"Bearer "` prefix.
pub fn extract_bearer_token(header_value: &str) -> Option<&str> {
    let token = header_value.strip_prefix(BEARER_PREFIX)?;
    if token.is_empty() {
        return None;
    }
    Some(token)
}

/// Constant-time comparison between expected and provided bearer tokens.
pub fn verify_token(expected: &str, provided: &str) -> bool {
    if expected.is_empty() {
        return false;
    }
    expected.as_bytes().ct_eq(provided.as_bytes()).into()
}

/// Match a provided bearer token against all configured client tokens without early exit.
///
/// Any valid configured token authenticates the request regardless of the JSON `device` field.
pub fn match_token<'a>(tokens: &'a [ClientToken], provided: &str) -> Option<&'a str> {
    let mut matched: Option<&'a str> = None;
    for entry in tokens {
        let is_match = verify_token(&entry.token, provided);
        if is_match && matched.is_none() {
            matched = Some(entry.label.as_str());
        }
    }
    matched
}

/// Axum middleware enforcing `Authorization: Bearer <token>` against all configured tokens.
///
/// On success, attaches [`AuthenticatedClient`] to request extensions for optional debug logging.
/// Never logs the provided or configured token value.
pub async fn require_bearer_auth(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    let matched_label = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(extract_bearer_token)
        .and_then(|provided| match_token(&state.auth_tokens, provided))
        .map(str::to_owned);

    let Some(label) = matched_label else {
        tracing::warn!("rejected unauthorized request to {}", req.uri().path());
        return (
            StatusCode::UNAUTHORIZED,
            Json(ErrorResponse::new("unauthorized")),
        )
            .into_response();
    };

    req.extensions_mut().insert(AuthenticatedClient(label));
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_match_succeeds() {
        let token = extract_bearer_token("Bearer my-secret-token").unwrap();
        assert!(verify_token("my-secret-token", token));
    }

    #[test]
    fn wrong_token_fails() {
        let token = extract_bearer_token("Bearer wrong-token").unwrap();
        assert!(!verify_token("my-secret-token", token));
        assert!(!verify_token("my-secret-token", "my-secret-tokeN"));
        assert!(!verify_token("my-secret-token", "my-secret-token-extra"));
    }

    #[test]
    fn missing_or_wrong_prefix_fails() {
        assert!(extract_bearer_token("my-secret-token").is_none());
        assert!(extract_bearer_token("bearer my-secret-token").is_none());
        assert!(extract_bearer_token("Basic dXNlcjpwYXNz").is_none());
        assert!(extract_bearer_token("Bearer ").is_none());
    }

    #[test]
    fn empty_expected_token_always_fails() {
        assert!(!verify_token("", ""));
        assert!(!verify_token("", "anything"));
    }

    #[test]
    fn match_token_returns_matching_label_without_binding() {
        let tokens = vec![
            ClientToken::new("esp32-door-01", "token-door"),
            ClientToken::new("esp32-dht-01", "token-dht"),
        ];
        assert_eq!(match_token(&tokens, "token-door"), Some("esp32-door-01"));
        assert_eq!(match_token(&tokens, "token-dht"), Some("esp32-dht-01"));
    }

    #[test]
    fn match_token_rejects_unknown_token() {
        let tokens = vec![
            ClientToken::new("esp32-door-01", "token-door"),
            ClientToken::new("esp32-dht-01", "token-dht"),
        ];
        assert_eq!(match_token(&tokens, "token-other"), None);
        assert_eq!(match_token(&tokens, ""), None);
    }

    #[test]
    fn match_token_rejects_empty_list() {
        assert_eq!(match_token(&[], "anything"), None);
    }

    #[test]
    fn client_token_debug_is_redacted() {
        let entry = ClientToken::new("esp32-door-01", "super-secret-door-token");
        let rendered = format!("{entry:?}");
        assert!(rendered.contains("esp32-door-01"));
        assert!(rendered.contains("<redacted>"));
        assert!(!rendered.contains("super-secret-door-token"));
    }
}

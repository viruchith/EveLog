use crate::api::AppState;
use crate::models::ErrorResponse;
use axum::extract::{Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use subtle::ConstantTimeEq;

const BEARER_PREFIX: &str = "Bearer ";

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

/// Axum middleware enforcing `Authorization: Bearer <token>`.
///
/// Never logs the provided or configured token value.
pub async fn require_bearer_auth(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let authorized = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(extract_bearer_token)
        .is_some_and(|provided| verify_token(&state.auth_token, provided));

    if !authorized {
        tracing::warn!("rejected unauthorized request to {}", req.uri().path());
        return (
            StatusCode::UNAUTHORIZED,
            Json(ErrorResponse::new("unauthorized")),
        )
            .into_response();
    }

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
}

//! Claims from JSON web tokens.

use base64::{Engine, alphabet, engine::GeneralPurpose, engine::general_purpose::NO_PAD};
use chrono::Utc;
use regex::Regex;
use serde_json::{Map, Value};

use super::{AuthInfo, ClaimMapper, Claims, KeySet, Role};
use crate::{
    error::ServiceError,
    go::{json, regexp, strconv::f64_to_i64},
};

/// Like Go this ignores unused bits at the end.
const BASE64: GeneralPurpose = GeneralPurpose::new(
    &alphabet::URL_SAFE,
    NO_PAD.with_decode_allow_trailing_bits(true),
);

/// Reads permissions like `my-namespace:write` or `temporal-system:admin` from a claim of the
/// token, which must have a valid signature.
pub struct JwtClaimMapper {
    keys: KeySet,
    permissions_claim: String,
    permissions_regex: Option<Regex>,
}

impl JwtClaimMapper {
    /// `permissions_claim` defaults to `permissions`. `permissions_regex` may be empty, and
    /// otherwise must have groups named `namespace` and `role`; if not, it is ignored with a
    /// warning.
    pub fn new(keys: KeySet, permissions_claim: &str, permissions_regex: &str) -> Self {
        let regex = match regexp::compile(permissions_regex) {
            _ if permissions_regex.is_empty() => None,
            Ok(regex) => {
                let has = |group| regex.capture_names().flatten().any(|name| name == group);
                if has("namespace") && has("role") {
                    Some(regex)
                } else {
                    tracing::warn!("permissions regex does not have namespace or role named group");
                    None
                }
            }
            Err(e) => {
                tracing::warn!("failed to compile permissions regex '{permissions_regex}': {e}");
                None
            }
        };
        let claim = if permissions_claim.is_empty() {
            "permissions"
        } else {
            permissions_claim
        };
        Self {
            keys,
            permissions_claim: claim.into(),
            permissions_regex: regex,
        }
    }

    fn add_permission(&self, permission: &Value, claims: &mut Claims) {
        let Some(permission) = permission.as_str() else {
            tracing::warn!("ignoring permission that is not a string: {permission}");
            return;
        };
        let (namespace, role) = if let Some(regex) = &self.permissions_regex {
            let Some(found) = regex.captures(permission) else {
                tracing::warn!("ignoring permission not matching pattern: {permission}");
                return;
            };
            let group = |name| found.name(name).map_or("", |group| group.as_str());
            (group("namespace"), group("role"))
        } else {
            let Some(parts) = permission.split_once(':') else {
                tracing::warn!("ignoring permission in unexpected format: {permission}");
                return;
            };
            parts
        };
        let role = match &*role.to_lowercase() {
            "read" => Role::READER,
            "write" => Role::WRITER,
            "admin" => Role::ADMIN,
            "worker" => Role::WORKER,
            _ => Role::UNDEFINED,
        };
        let target = if namespace == crate::primitives::SYSTEM_LOCAL_NAMESPACE {
            &mut claims.system
        } else {
            claims.namespaces.entry(namespace.into()).or_default()
        };
        *target = *target | role;
    }
}

impl ClaimMapper for JwtClaimMapper {
    fn claims(&self, auth: &AuthInfo) -> Result<Claims, ServiceError> {
        let mut claims = Claims {
            auth_type: "jwt".into(),
            ..Default::default()
        };
        if auth.token.is_empty() {
            return Ok(claims);
        }
        let denied = |message: &str| ServiceError::permission_denied(message, "");
        let (scheme, token) = auth
            .token
            .split_once(' ')
            .ok_or_else(|| denied("unexpected authorization token format"))?;
        if !scheme.eq_ignore_ascii_case("bearer") {
            return Err(denied("unexpected name in authorization token"));
        }
        let token = parse(token, &self.keys, &auth.audience, Utc::now().timestamp())
            .map_err(|e| denied(&e))?;
        let subject = token.get("sub").and_then(Value::as_str);
        claims.subject = subject
            .ok_or_else(|| denied("unexpected value type of \"sub\" claim"))?
            .into();
        if let Some(Value::Array(permissions)) = token.get(&self.permissions_claim) {
            for permission in permissions {
                self.add_permission(permission, &mut claims);
            }
        }
        Ok(claims)
    }
}

/// Returns the claims of a token if its signature is valid and it can be used now.
fn parse(
    token: &str,
    keys: &KeySet,
    audience: &str,
    now: i64,
) -> Result<Map<String, Value>, String> {
    let mut parts = token.split('.');
    let (Some(header), Some(claims), Some(signature), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err("token contains an invalid number of segments".into());
    };
    let decode = |part: &str| BASE64.decode(part).map_err(|e| e.to_string());
    let header_fields: Map<String, Value> =
        json::from_slice(&decode(header)?).map_err(|e| e.to_string())?;
    let claims_fields: Map<String, Value> =
        json::from_start(&decode(claims)?).map_err(|e| e.to_string())?;
    let algorithm = header_fields
        .get("alg")
        .and_then(Value::as_str)
        .ok_or("signing method (alg) is unspecified.")?;
    let key_id = header_fields
        .get("kid")
        .and_then(Value::as_str)
        .ok_or("malformed token - no \"kid\" header")?;
    let message = &token[..header.len() + 1 + claims.len()];
    keys.verify(algorithm, key_id, message.as_bytes(), &decode(signature)?)?;

    check_time(&claims_fields, now)?;
    if !audience.trim().is_empty() && !has_audience(claims_fields.get("aud"), audience) {
        return Err("audience mismatch".into());
    }
    Ok(claims_fields)
}

/// Fields that are missing or zero are not checked.
fn check_time(claims: &Map<String, Value>, now: i64) -> Result<(), &'static str> {
    // Whole seconds since the year 1, like the original. This makes times that are far too large
    // very early ones, so an expiry of 1e300 has passed.
    let internal = |seconds: i64| seconds.wrapping_add(62_135_596_800);
    let time = |name| match claims.get(name) {
        None => Some(None),
        Some(value) => value
            .as_f64()
            .map(|t| (t != 0.0).then_some(internal(f64_to_i64(t)))),
    };
    let now = internal(now);
    if !time("exp").is_some_and(|t| t.is_none_or(|t| now < t)) {
        return Err("Token is expired");
    }
    if !time("iat").is_some_and(|t| t.is_none_or(|t| now >= t)) {
        return Err("Token used before issued");
    }
    if !time("nbf").is_some_and(|t| t.is_none_or(|t| now >= t)) {
        return Err("Token is not valid yet");
    }
    Ok(())
}

fn has_audience(claim: Option<&Value>, audience: &str) -> bool {
    match claim {
        Some(Value::String(claim)) => claim == audience,
        Some(Value::Array(claims)) => {
            claims.iter().all(Value::is_string) && claims.iter().any(|claim| claim == audience)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn object(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    #[test]
    fn times() {
        let check = |claims| check_time(&object(claims), 100).is_ok();
        assert!(check(json!({})) && check(json!({"exp": 0, "nbf": 0})));
        assert!(check(json!({"exp": 101, "iat": 100, "nbf": 100.9})));
        assert!(!check(json!({"exp": 100})));
        assert!(!check(json!({"iat": 101})));
        assert!(!check(json!({"nbf": 101})));
        assert!(!check(json!({"exp": 1e300})) && !check(json!({"exp": 9.2233720368e18})));
        assert!(check(json!({"iat": 1e300, "nbf": 1e300})));
        assert!(!check(json!({"exp": "101"})) && !check(json!({"exp": null})));
    }

    #[test]
    fn audiences() {
        let has = |claim: Value| has_audience(Some(&claim), "a");
        assert!(has(json!("a")) && has(json!(["b", "a"])));
        assert!(!has(json!("b")) && !has(json!(["a", 1])) && !has_audience(None, "a"));
    }

    #[test]
    fn permissions() {
        let map = |regex: &str, permissions: &[&str]| {
            let keys = KeySet::from_json(br#"{"keys": []}"#);
            let mapper = JwtClaimMapper::new(keys, "", regex);
            let mut claims = Claims::default();
            for permission in permissions {
                mapper.add_permission(&json!(permission), &mut claims);
            }
            claims
        };
        let claims = map(
            "",
            &["temporal-system:Read", "a:write", "a:worker", "b:x", "c"],
        );
        assert_eq!(claims.system, Role::READER);
        assert_eq!(claims.namespaces["a"], Role::WRITER | Role::WORKER);
        assert_eq!(claims.namespaces["b"], Role::UNDEFINED);
        assert_eq!(claims.namespaces.len(), 2);

        let claims = map(r"^(?P<role>\w+):(?P<namespace>\w+)$", &["admin:a", "a-b:c"]);
        assert_eq!(claims.namespaces["a"], Role::ADMIN);
        assert_eq!(claims.namespaces.len(), 1);
        // Ignored, because a group is missing.
        assert_eq!(
            map(r"(?P<role>\w+)", &["a:admin"]).namespaces["a"],
            Role::ADMIN
        );
    }
}

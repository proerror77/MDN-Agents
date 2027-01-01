//! Only the session can supply the subject. Trace fields never confer authority.
use crate::mcp_gateway::StreamableHttpMcpServerConfig;
use crate::{AppError, AppState, ResolvedMcpRuntimeSecrets, new_audit_log};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rustls::crypto::ring::sign::any_eddsa_type;
use rustls_pki_types::{PrivatePkcs8KeyDer, pem::PemObject};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub(crate) const HEADER: &str = "x-foundry-on-behalf-of";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
enum WithoutPerson {
    #[default]
    Refuse,
    Service,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OnBehalfOf {
    signing_key_ref: String,
    key_id: String,
    #[serde(default)]
    without_person: WithoutPerson,
}

impl OnBehalfOf {
    pub(crate) fn parse(value: &Value, bearer: Option<&str>) -> Result<Self, AppError> {
        let bearer =
            bearer.ok_or_else(|| AppError::bad_request("on_behalf_of requires auth_secret_ref"))?;
        if !value.is_object() {
            return Err(AppError::bad_request("on_behalf_of must be an object"));
        }
        let mut cfg: Self = serde_json::from_value(value.clone()).map_err(|_| {
            AppError::bad_request(
                "on_behalf_of needs signing_key_ref, key_id and optional without_person (refuse or service)",
            )
        })?;
        cfg.signing_key_ref = crate::normalize_mcp_secret_ref(&cfg.signing_key_ref)?;
        if cfg.signing_key_ref == bearer {
            return Err(AppError::bad_request(
                "on_behalf_of.signing_key_ref and auth_secret_ref must refer to different secrets",
            ));
        }
        cfg.key_id = cfg.key_id.trim().to_owned();
        if !(1..=200).contains(&cfg.key_id.chars().count()) {
            return Err(AppError::bad_request(
                "on_behalf_of.key_id must have 1 to 200 characters",
            ));
        }
        Ok(cfg)
    }
}

// Neither identity nor signer can be logged or put in the session pool.
pub(crate) enum McpIdentity<'a> {
    Service(Option<&'a str>),
    Person {
        token: &'a str,
        subject: String,
        kid: String,
        signer: Box<dyn rustls::sign::Signer>,
    },
}

fn refused(message: &str) -> AppError {
    AppError::forbidden(message)
        .with_error_code("on_behalf_of_unavailable")
        .with_known_execution_outcome()
}

fn key_error() -> AppError {
    refused("on_behalf_of requires an Ed25519 PKCS#8 signing key")
}

impl<'a> McpIdentity<'a> {
    pub(crate) fn bearer(&self) -> Option<&str> {
        match self {
            Self::Service(token) => *token,
            Self::Person { token, .. } => Some(token),
        }
    }
    pub(crate) fn subject(&self) -> Option<&str> {
        match self {
            Self::Service(_) => None,
            Self::Person { subject, .. } => Some(subject),
        }
    }
    fn person(token: &'a str, subject: String, kid: &str, key: &str) -> Result<Self, AppError> {
        if subject.trim().is_empty() || subject.chars().count() > 200 {
            return Err(refused(
                "on_behalf_of subject must have 1 to 200 characters",
            ));
        }
        let der = PrivatePkcs8KeyDer::from_pem_slice(key.as_bytes()).map_err(|_| key_error())?;
        let signer = any_eddsa_type(&der)
            .map_err(|_| key_error())?
            .choose_scheme(&[rustls::SignatureScheme::ED25519])
            .ok_or_else(key_error)?;
        Ok(Self::Person {
            token,
            subject,
            kid: kid.to_owned(),
            signer,
        })
    }

    pub(crate) async fn for_session(
        state: &AppState,
        session_id: Uuid,
        tool_call_id: Option<Uuid>,
        cfg: &StreamableHttpMcpServerConfig,
        secrets: &'a ResolvedMcpRuntimeSecrets,
    ) -> Result<Self, AppError> {
        let token = secrets
            .bearer_token
            .as_ref()
            .map(|v| v.expose_for_provider_use());
        let Some(policy) = &cfg.on_behalf_of else {
            return Ok(Self::Service(token));
        };
        let (root, person) = crate::session_person::resolve(state, session_id).await?;
        let resolved = match person.as_deref() {
            None if policy.without_person == WithoutPerson::Service => Ok(Self::Service(token)),
            None => {
                let reason = if crate::session_person::was_cleared(state, root).await? {
                    "This session lost its person through another instruction. Start a new session."
                } else {
                    "This session never had a person. Start a new session."
                };
                Err(refused(reason).with_error_code("on_behalf_of_person_required"))
            }
            Some(_)
                if !crate::insecure_dev_auth_enabled()
                    && crate::trusted_ingress_token()?.is_none() =>
            {
                Err(refused(
                    "on_behalf_of requires authenticated ingress (MDN_AGENTS_TRUSTED_INGRESS_TOKEN)",
                ))
            }
            Some(subject) => Self::person(
                token.ok_or_else(|| refused("on_behalf_of requires auth_secret_ref"))?,
                subject.to_owned(),
                &policy.key_id,
                secrets
                    .signing_key
                    .as_ref()
                    .ok_or_else(key_error)?
                    .expose_for_provider_use(),
            ),
        };
        let action = if resolved.is_ok() {
            "mcp.identity.selected"
        } else {
            "mcp.identity.refused"
        };
        let details = json!({"acts_for":person,"tool_call_id":tool_call_id,
            "code": resolved.as_ref().err().and_then(|e|e.error_code.as_deref()),
            "reason":resolved.as_ref().err().map(|e|&e.message)});
        state
            .append_event("system", tool_call_id, session_id, action, details.clone())
            .await?;
        state
            .append_audit_log(new_audit_log(
                Some(session_id),
                "system",
                tool_call_id,
                action,
                if tool_call_id.is_some() {
                    "tool_call"
                } else {
                    "session"
                },
                tool_call_id.or(Some(session_id)),
                details,
            ))
            .await?;
        resolved
    }

    pub(crate) fn assertion(&self, now: i64) -> Result<Option<String>, AppError> {
        let Self::Person {
            token,
            subject,
            kid,
            signer,
        } = self
        else {
            return Ok(None);
        };
        // Field order is part of the shared exact-string test vector.
        #[derive(Serialize)]
        struct Header<'a> {
            alg: &'a str,
            typ: &'a str,
            kid: &'a str,
        }
        #[derive(Serialize)]
        struct Claims<'a> {
            sub: &'a str,
            ath: String,
            iat: i64,
            exp: i64,
        }
        let header = Header {
            alg: "EdDSA",
            typ: "mdn-on-behalf-of+jwt",
            kid,
        };
        let claims = Claims {
            sub: subject,
            ath: URL_SAFE_NO_PAD.encode(Sha256::digest(token.trim().as_bytes())),
            iat: now,
            exp: now + 60,
        };
        let input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header)?),
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims)?)
        );
        let signature = signer.sign(input.as_bytes()).map_err(|_| key_error())?;
        Ok(Some(format!(
            "{input}.{}",
            URL_SAFE_NO_PAD.encode(signature)
        )))
    }
}

pub(crate) fn is_delegation_refusal(error: &AppError) -> bool {
    matches!(
        error.error_code.as_deref(),
        Some(
            "invalid_on_behalf_of"
                | "on_behalf_of_not_allowed"
                | "on_behalf_of_person_required"
                | "on_behalf_of_unavailable"
        )
    )
}

pub(crate) fn foundry_refusal(status: reqwest::StatusCode, body: &str) -> Option<AppError> {
    if !matches!(status.as_u16(), 401 | 403) {
        return None;
    }
    let value: Value = serde_json::from_str(body).ok()?;
    let code = value["code"]
        .as_str()
        .or_else(|| value["error"]["code"].as_str())?;
    let err = match (status.as_u16(), code) {
        (401, "invalid_on_behalf_of") => {
            AppError::unauthorized("Foundry rejected the on_behalf_of assertion")
        }
        (403, "on_behalf_of_not_allowed") => {
            AppError::forbidden("Foundry refused the on_behalf_of request")
        }
        _ => return None,
    };
    Some(err.with_error_code(code).with_known_execution_outcome())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_shared_vector_matches_byte_for_byte() {
        let v: Value = serde_json::from_str(include_str!(
            "../../../contracts/on-behalf-of/mdn-on-behalf-of-v1.json"
        ))
        .unwrap();
        let person = McpIdentity::person(
            v["token"].as_str().unwrap(),
            v["subject"].as_str().unwrap().into(),
            v["keyId"].as_str().unwrap(),
            v["privateKeyPem"].as_str().unwrap(),
        )
        .unwrap();
        let now = v["now"].as_i64().unwrap();
        let actual = person.assertion(now).unwrap().unwrap();
        assert!(actual == v["valid"].as_str().unwrap());
        assert!(person.assertion(now + 1).unwrap().unwrap() != actual);
        assert!(
            McpIdentity::Service(Some("example"))
                .assertion(now)
                .unwrap()
                .is_none()
        );
    }
}

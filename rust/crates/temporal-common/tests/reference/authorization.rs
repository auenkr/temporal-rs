//! Decisions of the default authorizer, and claims from tokens.

use std::collections::{BTreeMap, HashMap};
use std::sync::OnceLock;

use serde_json::{Value as Json, json};
use temporal_common::authorization::{
    AuthInfo, Authorizer, CallTarget, ClaimMapper, Claims, Decision, DefaultAuthorizer,
    JwtClaimMapper, KeyOptions, KeySet, Role,
};
use tokio::runtime::{Builder, Runtime};

use super::parse;

fn runtime() -> Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}

fn role(bits: u8) -> Role {
    [Role::WORKER, Role::READER, Role::WRITER, Role::ADMIN]
        .into_iter()
        .enumerate()
        .filter(|(i, _)| bits & (1 << i) != 0)
        .fold(Role::UNDEFINED, |all, (_, role)| all | role)
}

pub fn authorize(input: &Json) -> Json {
    let (api, namespace, known, system, a, b): (String, String, bool, u8, u8, u8) = parse(input);
    let claims = Claims {
        subject: "me".into(),
        auth_type: "jwt".into(),
        system: role(system),
        namespaces: HashMap::from([("a".into(), role(a)), ("b".into(), role(b))]),
        ..Default::default()
    };
    let target = CallTarget {
        api: &api,
        namespace: &namespace,
        nexus_endpoint: "",
        request: None,
    };
    let decision = DefaultAuthorizer.authorize(known.then_some(&claims), &target);
    match runtime().block_on(decision).unwrap() {
        Decision::Allow(principal) => json!([true, principal.map(|p| [p.r#type, p.name])]),
        Decision::Deny(reason) => {
            assert_eq!(reason, "");
            json!([false, null])
        }
    }
}

/// Every case has the same keys. They are written to a file, because servers read them from one.
fn keys_uri(keys: &str) -> &'static str {
    static URI: OnceLock<String> = OnceLock::new();
    URI.get_or_init(|| {
        let path = std::env::temp_dir().join(format!("reference-keys-{}.json", std::process::id()));
        std::fs::write(&path, keys).unwrap();
        format!("file://{}", path.display())
    })
}

pub fn claims(input: &Json) -> Json {
    // The last one is the text of the claims, for people.
    let [keys, token, audience, claim, regex, _]: [String; 6] = parse(input);
    let options = KeyOptions {
        uris: vec![keys_uri(&keys).into()],
        ..Default::default()
    };
    let keys = runtime().block_on(KeySet::load(options));
    let auth = AuthInfo {
        token,
        audience,
        ..Default::default()
    };
    match JwtClaimMapper::new(keys, &claim, &regex).claims(&auth) {
        Ok(claims) => {
            let namespaces: BTreeMap<_, _> = claims
                .namespaces
                .iter()
                .map(|(namespace, role)| (namespace, format!("{role:?}")))
                .collect();
            let system = format!("{:?}", claims.system);
            json!([claims.auth_type, claims.subject, system, namespaces])
        }
        // Callers do not see why.
        Err(_) => Json::Null,
    }
}

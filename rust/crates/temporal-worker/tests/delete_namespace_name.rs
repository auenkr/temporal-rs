use std::sync::Mutex;

use async_trait::async_trait;
use temporal_common::error::ServiceError;
use temporal_common::headers::scope;
use temporal_worker::delete_namespace::{NameLookup, generate_deleted_namespace_name};

struct Fixture<'a> {
    replies: Vec<&'a str>,
    calls: Mutex<Vec<[String; 2]>>,
}

#[async_trait]
impl NameLookup for Fixture<'_> {
    async fn lookup(&self, name: &str) -> Result<(), ServiceError> {
        let mut calls = self.calls.lock().unwrap();
        let reply = self.replies[calls.len()];
        calls.push([scope::current_caller().name, name.to_owned()]);
        match reply {
            "taken" => Ok(()),
            "missing" => Err(ServiceError::namespace_not_found(name)),
            "generic" => Err(ServiceError::not_found("missing")),
            "unavailable" => Err(ServiceError::unavailable("offline")),
            _ => panic!("unexpected reply {reply}"),
        }
    }
}

#[tokio::test]
async fn deleted_name_parity() {
    let cases: Vec<[String; 3]> = serde_json::from_str(include_str!(
        "../../../../evals/scripts/delete-namespace-name.json"
    ))
    .unwrap();
    let mut trace = String::new();
    for [id, name, replies] in cases {
        let fixture = Fixture {
            replies: replies.split_terminator(',').collect(),
            calls: Mutex::default(),
        };
        let (result, message) = match generate_deleted_namespace_name(&fixture, &id, &name).await {
            Ok(result) => (result, String::new()),
            Err(err) => (String::new(), err.to_string()),
        };
        let calls = fixture.calls.into_inner().unwrap();
        assert_eq!(calls.len(), fixture.replies.len());
        assert!(calls.iter().all(|call| call[0] == name));
        trace.push_str(&serde_json::to_string(&(calls, result, message)).unwrap());
        trace.push('\n');
    }
    if let Ok(path) = std::env::var("DELETED_NAME_GO_TRACE") {
        assert_eq!(trace, std::fs::read_to_string(path).unwrap());
    }
}

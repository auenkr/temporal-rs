use std::sync::Mutex;

use async_trait::async_trait;
use temporal_common::error::ServiceError;
use temporal_common::headers::scope;
use temporal_worker::delete_namespace::{
    NamespaceRenamed, NamespaceRenamer, RenameEvents, rename_namespace,
};

#[derive(Default)]
struct Fixture {
    reply: String,
    enabled: bool,
    steps: Mutex<Vec<Vec<String>>>,
}

impl Fixture {
    fn record(&self, step: &[&str]) {
        let row = step.iter().map(|s| s.to_string()).collect();
        self.steps.lock().unwrap().push(row);
    }
}

#[async_trait]
impl NamespaceRenamer for Fixture {
    async fn rename(&self, previous: &str, new: &str) -> Result<(), ServiceError> {
        self.record(&["rename", &scope::current_caller().name, previous, new]);
        match self.reply.as_str() {
            "ok" => Ok(()),
            "missing" => Err(ServiceError::namespace_not_found(previous)),
            "unavailable" => Err(ServiceError::unavailable("offline")),
            _ => panic!("unexpected rename"),
        }
    }
}

impl RenameEvents for Fixture {
    fn enabled(&self) -> bool {
        self.record(&["gate"]);
        self.enabled
    }

    fn emit(&self, event: NamespaceRenamed<'_>) {
        self.record(&[
            event.phase,
            event.namespace,
            event.namespace_id,
            event.renamed_to,
        ]);
    }
}

#[tokio::test]
async fn rename_parity() {
    let cases: Vec<[String; 4]> = serde_json::from_str(include_str!(
        "../../../../evals/scripts/delete-namespace-rename.json"
    ))
    .unwrap();
    let mut fixture = Fixture::default();
    let mut trace = String::new();
    for [previous, new, gate, reply] in cases {
        fixture.enabled = gate == "on";
        fixture.reply = reply;
        let sink = (gate != "unset").then_some(&fixture as &dyn RenameEvents);
        let result = rename_namespace(&fixture, sink, "abcde123", &previous, &new).await;
        let success = matches!(fixture.reply.as_str(), "ok" | "noop");
        assert_eq!(result.is_ok(), success);
        if let Err(err) = result {
            fixture.record(&["error", &err.type_name(), &err.to_string()]);
        }
        let steps = std::mem::take(fixture.steps.get_mut().unwrap());
        assert_eq!(steps.is_empty(), previous == new);
        trace.push_str(&serde_json::to_string(&steps).unwrap());
        trace.push('\n');
    }
    if let Ok(path) = std::env::var("DELETED_RENAME_GO_TRACE") {
        assert_eq!(trace, std::fs::read_to_string(path).unwrap());
    }
}

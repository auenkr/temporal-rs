//! Workflow rules are stored in the namespace config, including expired rules.
use super::{NamespaceHandler, ServiceError, by_name};
use std::collections::BTreeMap;
use temporal_common::timestamp;
use temporal_proto::temporal::api::rules::v1::WorkflowRule;

pub(crate) fn missing_rule() -> ServiceError {
    ServiceError::invalid_argument("Workflow Rule with this ID not Found.")
}

fn insert(
    rules: &mut BTreeMap<String, WorkflowRule>,
    id: String,
    rule: WorkflowRule,
    limit: i64,
) -> Result<(), ServiceError> {
    let limit = usize::try_from(limit).unwrap_or_default();
    if !rules.is_empty() && rules.len() >= limit {
        let now = rule.create_time.unwrap_or_default();
        let oldest = rules
            .iter()
            .filter_map(|(key, rule)| {
                let expiration = rule.spec.as_ref()?.expiration_time?;
                let time = (expiration.seconds, expiration.nanos);
                (time < (now.seconds, now.nanos)).then_some((time, key))
            })
            .min()
            .map(|(_, key)| key.clone());
        if let Some(key) = oldest {
            rules.remove(&key);
        }
        if rules.len() >= limit {
            return Err(ServiceError::invalid_argument(format!(
                "Workflow Rule limit exceeded. Max: {limit}"
            )));
        }
    }
    if rules.contains_key(&id) {
        return Err(ServiceError::invalid_argument(
            "Workflow Rule with this ID already exists.",
        ));
    }
    rules.insert(id, rule);
    Ok(())
}

impl NamespaceHandler {
    pub(crate) async fn rules(
        &self,
        name: &str,
    ) -> Result<BTreeMap<String, WorkflowRule>, ServiceError> {
        let record = self.parts.metadata.get_namespace(&by_name(name)).await?;
        Ok(record
            .detail
            .config
            .as_ref()
            .map(|c| c.workflow_rules.clone())
            .unwrap_or_default())
    }

    pub(crate) async fn create_rule(
        &self,
        name: &str,
        id: String,
        mut rule: WorkflowRule,
        max: i64,
    ) -> Result<WorkflowRule, ServiceError> {
        let mut ns = self.read_for_write(&by_name(name)).await?;
        rule.create_time = Some(timestamp::to_proto_timestamp(chrono::Utc::now()));
        insert(
            &mut ns.detail.config.get_or_insert_default().workflow_rules,
            id,
            rule.clone(),
            max,
        )?;
        self.write_new_config(ns).await?;
        Ok(rule)
    }

    pub(crate) async fn delete_rule(&self, name: &str, id: &str) -> Result<(), ServiceError> {
        let mut ns = self.read_for_write(&by_name(name)).await?;
        ns.detail
            .config
            .get_or_insert_default()
            .workflow_rules
            .remove(id)
            .ok_or_else(missing_rule)?;
        self.write_new_config(ns).await
    }
}

#[test]
fn capacity_evicts_only_the_oldest_expired_rule() {
    use temporal_proto::temporal::api::rules::v1::WorkflowRuleSpec;
    let rule = |expires| WorkflowRule {
        create_time: Some(prost_types::Timestamp {
            seconds: 10,
            nanos: 0,
        }),
        spec: Some(WorkflowRuleSpec {
            expiration_time: Some(prost_types::Timestamp {
                seconds: expires,
                nanos: 0,
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut rules = BTreeMap::from([
        ("a".into(), rule(8)),
        ("b".into(), rule(2)),
        ("c".into(), rule(10)),
    ]);
    insert(&mut rules, "d".into(), rule(12), 3).unwrap();
    assert!(!rules.contains_key("b"));
    assert_eq!(rules.len(), 3);
    insert(&mut rules, "e".into(), rule(12), 3).unwrap();
    assert!(insert(&mut rules, "f".into(), rule(12), 3).is_err());
    assert!(rules.contains_key("c"));
}

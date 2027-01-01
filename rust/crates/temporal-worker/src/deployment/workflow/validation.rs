//! Validation-only controller protocol. No provider invocation or compute creation.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use temporal_workflow::Duration;

const TYPE: &str = "temporal-sys-worker-controller-instance-validate-workflow";
const ACTIVITY: &str = "ValidateSpec";

fn invalid(message: impl ToString) -> Error {
    Error::application(message.to_string(), "InvalidArgument", false)
}

pub(crate) fn register(
    registry: &mut Registry,
    namespace: String,
    revision: impl Fn() -> i64 + Send + Sync + 'static,
    enabled: impl Fn() -> bool + Send + Sync + 'static,
    providers: impl Fn() -> Vec<String> + Send + Sync + 'static,
    require_role: impl Fn() -> bool + Send + Sync + 'static,
) {
    let scope = namespace.clone();
    let getters = Arc::new((revision, enabled));
    registry.workflow(TYPE, move |ctx, input| {
        let scope = scope.clone();
        let getters = getters.clone();
        async move {
            let info = ctx.info();
            if info.namespace != scope || info.task_queue != cleanup::QUEUE
                || !info.execution.workflow_id.starts_with("eval-validate-")
            {
                return Err(invalid("unexpected validation scope").into());
            }
            let version = if ctx.get_version("validateWorkflowVersionAdded", -1, 0) >= 0 {
                recorded(&ctx, "validateWorkflowVersion", &getters.0)
            } else { 0 };
            if version >= 1 {
                let flag = ctx.mutable_side_effect("workerControllerEnabled", &getters.1,
                    |v| value::single(value::json(v)),
                    |old, v| value::from_json::<bool>(value::first(Some(old))).ok().as_ref() == Some(v));
                if !value::from_json::<bool>(value::first(Some(&flag))).unwrap_or(true) {
                    return Err(Error::application("worker controller is disabled in namespace", "FailedPrecondition", true).into());
                }
            }
            let args: Value = value::from_json(value::first(input.as_ref())).map_err(invalid)?;
            let groups = spec(&args)?;
            let request = json!({"namespace_name":scope, "deployment_name":"", "deployment_build_id":"",
                "spec":{"scaling_group_specs":groups}});
            let mut options = creation::activity_options(1);
            options.start_to_close = Duration::from_secs(15);
            if let Err(err) = ctx.execute_activity(options, ACTIVITY, [value::json(&request)]).get().await {
                if err.application_info().is_some_and(|i| i.r#type == "InvalidArgument")
                    && let Some(cause) = err.failure().cause.as_deref() {
                    return Err(Error::from(cause.clone()).into());
                }
                return Err(err.into());
            }
            Ok(None)
        }
    });
    registry.activity(ACTIVITY, move |ctx, input| {
        let allowed = ctx.info.namespace == namespace
            && ctx.info.task_queue == cleanup::QUEUE
            && ctx.info.workflow_type == TYPE
            && ctx
                .info
                .workflow_execution
                .workflow_id
                .starts_with("eval-validate-");
        let providers = providers();
        let require_role = require_role();
        async move {
            let request: Value = value::from_json(value::first(input.as_ref())).map_err(invalid)?;
            if !allowed || request["namespace_name"] != ctx.info.namespace {
                return Err(invalid("unexpected validation activity scope"));
            }
            let groups = request["spec"]["scaling_group_specs"]
                .as_object()
                .ok_or_else(|| invalid("Invalid activity request"))?;
            for (key, group) in groups {
                validate_provider(key, group, &providers, require_role)?;
            }
            Ok(None)
        }
    });
}

fn spec(args: &Value) -> Result<Value, Error> {
    let updates = args["upsert_scaling_groups"]
        .as_object()
        .ok_or_else(|| invalid("upsert scaling groups must be provided"))?;
    if updates.is_empty() {
        return Err(invalid("spec must have at least one entry"));
    }
    let mut groups = serde_json::Map::new();
    for key in updates.keys().collect::<BTreeSet<_>>() {
        let change = &updates[key];
        if change["update_mask"]
            .as_array()
            .is_some_and(|m| !m.is_empty())
        {
            return Err(invalid(format!(
                "Scaling group '{key}' has an update mask but nothing to compare with"
            )));
        }
        groups.insert(key.clone(), change["spec"].clone());
    }
    let mut seen = BTreeSet::new();
    let mut catch_all = None;
    for (key, group) in &groups {
        if key.is_empty() {
            return Err(invalid("scaling groups without an ID are not supported"));
        }
        let mut regions = BTreeSet::new();
        for region in group["region_ids"].as_array().into_iter().flatten() {
            if !regions.insert(region.as_str().unwrap_or_default()) {
                return Err(invalid(format!(
                    "entry {key}: region id {region} is listed more than once"
                )));
            }
        }
        // This isolated worker has no region. Region routing is rejected by the activity.
        if regions.is_empty() {
            let types = group["task_types"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            if types.is_empty()
                && let Some(other) = catch_all.replace(key)
            {
                return Err(invalid(format!(
                    "entry {key}: conflicts with scaling group {other}, which already serves all task queue types"
                )));
            }
            for task in types {
                let name = match task.as_i64() {
                    Some(1) => "Workflow",
                    Some(2) => "Activity",
                    Some(3) => "Nexus",
                    _ => {
                        return Err(invalid(format!(
                            "entry {key}: task type undefined not allowed in compute spec"
                        )));
                    }
                };
                if !seen.insert(name) {
                    return Err(invalid(format!(
                        "entry {key}: task type {name} appears in more than one entry"
                    )));
                }
            }
        }
        let provider = group["compute"]["provider_type"]
            .as_str()
            .unwrap_or_default();
        if !matches!(
            provider,
            "aws-lambda"
                | "aws-agentcore"
                | "aws-ecs"
                | "subprocess"
                | "k8s"
                | "gcp-cloud-run"
                | "test-invoke"
                | "test-worker-set"
        ) {
            return Err(invalid(format!(
                "entry {key}: invalid compute provider type '{provider}'"
            )));
        }
        if !group["scaling"].is_null() {
            let algo = group["scaling"]["scaling_algorithm"]
                .as_str()
                .unwrap_or_default();
            if !matches!(algo, "no-sync" | "rate-based") {
                return Err(invalid(format!(
                    "entry {key}: invalid scaling algorithm type '{algo}'"
                )));
            }
        }
    }
    if let Some(key) = catch_all
        && seen.len() == 3
    {
        return Err(invalid(format!(
            "entry {key}: catch-all serves no task types; other groups list workflow, activity and nexus wherever it applies"
        )));
    }
    Ok(Value::Object(groups))
}

fn validate_provider(
    key: &str,
    group: &Value,
    providers: &[String],
    require_role: bool,
) -> Result<(), Error> {
    if group["region_ids"]
        .as_array()
        .is_some_and(|r| !r.is_empty())
    {
        return Err(invalid(format!(
            "{key}: region_ids is not supported because this server has no region configured"
        )));
    }
    let provider = group["compute"]["provider_type"]
        .as_str()
        .unwrap_or_default();
    if !matches!(provider, "test-invoke" | "aws-ecs" | "aws-lambda")
        || !providers.iter().any(|p| p == provider)
    {
        return Err(invalid(format!(
            "{key}: Could not instantiate compute provider with type '{provider}'"
        )));
    }
    let config = &group["compute"]["config"];
    let cfg = if config.is_null() {
        serde_json::Map::new()
    } else {
        let bad = || invalid(format!("{key}: expected a JSON provider configuration"));
        if config["metadata"]["encoding"] != STANDARD.encode("json/plain") {
            return Err(bad());
        }
        let bytes = STANDARD
            .decode(config["data"].as_str().ok_or_else(bad)?)
            .map_err(|_| bad())?;
        serde_json::from_slice(&bytes).map_err(|_| bad())?
    };
    if provider != "test-invoke" {
        return aws_preflight(key, provider, &cfg, require_role);
    }
    if cfg.get("illegal_field").is_some_and(Value::is_string) {
        return Err(invalid(format!("{key}: illegal_field found in config")));
    }
    if !group["scaling"].is_null() {
        let algorithm = group["scaling"]["scaling_algorithm"]
            .as_str()
            .unwrap_or_default();
        return Err(invalid(format!(
            "{key}: Could not instantiate scaling algorithm with type '{algorithm}'"
        )));
    }
    Ok(())
}

// The SDK ARN parser splits only the first five colons. Resources may contain more.
fn arn_parts(arn: &str) -> Result<[&str; 6], &'static str> {
    if !arn.starts_with("arn:") {
        return Err("arn: invalid prefix");
    }
    arn.splitn(6, ':')
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| "arn: not enough sections")
}

fn aws_preflight(
    key: &str,
    provider: &str,
    cfg: &serde_json::Map<String, Value>,
    require_role: bool,
) -> Result<(), Error> {
    let field = |name: &str| cfg.get(name).and_then(Value::as_str).unwrap_or_default();
    let lambda = provider == "aws-lambda";
    let label = if lambda { "AWS Lambda" } else { "ECS" };
    if require_role {
        for name in ["role", "role_external_id"] {
            if field(name).is_empty() {
                return Err(invalid(format!(
                    "{key}: {label} compute provider requires {name:?} to be configured"
                )));
            }
        }
    }
    let prefix = if lambda {
        "cannot connect to the compute provider: "
    } else {
        ""
    };
    let bad = |message: &str| invalid(format!("{key}: {prefix}{message}"));
    let resource = if lambda {
        let arn = field("arn");
        if arn.is_empty() {
            return Err(bad("AWS Lambda Function ARN not found or invalid"));
        }
        Some(arn)
    } else {
        let cluster = field("cluster");
        if cluster.is_empty() {
            return Err(bad("ECS cluster ARN or name not found or invalid"));
        }
        if field("service").is_empty() {
            return Err(bad("ECS service name or ARN not found or invalid"));
        }
        if cluster.starts_with("arn:") {
            Some(cluster)
        } else if field("region").is_empty() {
            return Err(bad("region must be specified when cluster is not an ARN"));
        } else {
            None
        }
    };
    if let Some(arn) = resource {
        let region_error = |msg: &str| {
            if lambda {
                bad(msg)
            } else {
                bad(&format!("failed to extract region from cluster ARN: {msg}"))
            }
        };
        if arn_parts(arn).map_err(region_error)?[3].is_empty() {
            return Err(region_error(&format!("region not found in ARN: {arn}")));
        }
    }
    let role = field("role");
    if !role.is_empty() {
        let parts = arn_parts(role).map_err(bad)?;
        if parts[2] != "iam" {
            return Err(bad(&format!("role ARN must be an IAM resource: {role}")));
        }
        if !parts[5].starts_with("role/") {
            return Err(bad(&format!("role ARN must reference a role: {role}")));
        }
    }
    // Pinned Go next builds a client and checks resource access. This isolated
    // Worker must never report that step as successful or make a cloud call.
    Err(Error::application(
        format!("{key}: live {label} resource validation is unavailable"),
        "FailedPrecondition",
        true,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_checks_do_not_authorize_cloud_resources() {
        for (provider, mut cfg) in [
            (
                "aws-ecs",
                json!({"cluster":"fixture","service":"example","region":"us-east-1"}),
            ),
            (
                "aws-lambda",
                json!({"arn":"arn:aws:lambda:us-east-1:000000000000:function:fixture"}),
            ),
        ] {
            let check = |cfg: &Value, required| {
                aws_preflight("primary", provider, cfg.as_object().unwrap(), required).unwrap_err()
            };
            assert_eq!(
                check(&cfg, true).application_info().unwrap().r#type,
                "InvalidArgument"
            );
            assert_eq!(
                check(&cfg, false).application_info().unwrap().r#type,
                "FailedPrecondition"
            );
            cfg["role"] = json!("arn:aws:iam::000000000000:role/fixture");
            cfg["role_external_id"] = json!("fixture");
            let err = check(&cfg, true);
            assert_eq!(err.application_info().unwrap().r#type, "FailedPrecondition");
            assert!(err.application_info().unwrap().non_retryable);
        }
    }
}

//! Offline registration only. The private registry stays inside this module.
#[cfg(test)]
mod service;

use std::sync::{Arc, Mutex};

use serde::de::DeserializeOwned;
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_workflow::{Context, Error, Registry, Run, WorkerOptions, value};

use super::{
    GENERATE_DELETED_NAMESPACE_NAME, MARK_NAMESPACE_DELETED, RENAME_NAMESPACE,
    contract::{RECLAIM_WORKFLOW, ReclaimResourcesParams},
    executions, parent, reclaim,
    validation::{CHECK_NEXUS, CHECK_PROTECTED, GET_INFO, NamespaceInfo},
};

pub const EVAL_NAMESPACE: &str = "temporal-delete-family-eval";
pub const PARENT: &str = "temporal-sys-delete-namespace-workflow";
pub const WORKFLOWS: [&str; 3] = [PARENT, RECLAIM_WORKFLOW, reclaim::DELETE_EXECUTIONS];
pub const LOCAL_ACTIVITIES: [&str; 11] = [
    GET_INFO,
    CHECK_PROTECTED,
    CHECK_NEXUS,
    MARK_NAMESPACE_DELETED,
    GENERATE_DELETED_NAMESPACE_NAME,
    RENAME_NAMESPACE,
    "GetNamespaceCacheRefreshInterval",
    "IsAdvancedVisibilityActivity",
    "CountExecutionsAdvVisibilityActivity",
    "DeleteNamespaceActivity",
    executions::NEXT_PAGE,
];

/// In-memory replies only. No persistence, visibility, History or RPC handles.
pub struct MockProviders {
    pub execution_count: i64,
    pub calls: Arc<Mutex<Vec<&'static str>>>,
}

pub struct OfflineFamily(Arc<Registry>);

fn denied() -> Error {
    Error::application(
        "outside deletion evaluation fixture",
        "InvalidArgument",
        true,
    )
}

fn decode<T: DeserializeOwned + Default>(
    ctx: &Context,
    input: Option<&Payloads>,
) -> Result<T, Error> {
    if ctx.info().namespace != EVAL_NAMESPACE {
        return Err(denied());
    }
    let payload = value::first(input).ok_or_else(denied)?;
    value::from_json(Some(payload)).map_err(|_| denied())
}

fn child(ctx: &Context, input: Option<&Payloads>) -> Result<ReclaimResourcesParams, Error> {
    let params: ReclaimResourcesParams = decode(ctx, input)?;
    if params.namespace_id != "abcde123" || params.namespace != "fixture-deleted-abcde" {
        return Err(denied());
    }
    Ok(params)
}

impl OfflineFamily {
    pub fn register(namespace: &str, mocks: Option<MockProviders>) -> Result<Self, Error> {
        let mocks = Arc::new(mocks.ok_or_else(denied)?);
        if namespace != EVAL_NAMESPACE || mocks.execution_count < 0 {
            return Err(denied());
        }
        let mut registry = Registry::new();
        registry.workflow(PARENT, |ctx, input| async move {
            let params: parent::DeleteNamespaceParams = decode(&ctx, input.as_ref())?;
            if !matches!(
                (params.namespace_id.as_str(), params.namespace.as_str()),
                ("", "fixture") | ("abcde123", "")
            ) {
                return Err(denied().into());
            }
            let result = parent::delete_namespace(&ctx, params).await?;
            Ok(Some(value::single(value::json(&result))))
        });
        registry.workflow(RECLAIM_WORKFLOW, |ctx, input| async move {
            let result = reclaim::run(&ctx, child(&ctx, input.as_ref())?).await?;
            Ok(Some(value::single(value::json(&result))))
        });
        registry.workflow(reclaim::DELETE_EXECUTIONS, |ctx, input| async move {
            executions::run(&ctx, child(&ctx, input.as_ref())?).await
        });
        for name in LOCAL_ACTIVITIES {
            let mocks = mocks.clone();
            registry.activity(name, move |ctx, _| {
                let mocks = mocks.clone();
                async move {
                    if !ctx.info.is_local || ctx.info.namespace != EVAL_NAMESPACE {
                        return Err(denied());
                    }
                    mocks.calls.lock().unwrap().push(name);
                    let response = match name {
                        GET_INFO => value::json(&NamespaceInfo {
                            namespace_id: "abcde123".into(),
                            namespace: "fixture".into(),
                            current_cluster: "west".into(),
                            active_cluster: "west".into(),
                            clusters: Some(vec!["west".into()]),
                            can_delete_from_current_cluster: true,
                        }),
                        GENERATE_DELETED_NAMESPACE_NAME => value::json("fixture-deleted-abcde"),
                        "GetNamespaceCacheRefreshInterval" => value::json(&3_000_000_000i64),
                        "IsAdvancedVisibilityActivity" => value::json(&true),
                        "CountExecutionsAdvVisibilityActivity" => {
                            value::json(&mocks.execution_count)
                        }
                        executions::NEXT_PAGE => temporal_common::payload::from_bytes([]),
                        CHECK_PROTECTED
                        | CHECK_NEXUS
                        | MARK_NAMESPACE_DELETED
                        | RENAME_NAMESPACE
                        | "DeleteNamespaceActivity" => return Ok(None),
                        _ => return Err(denied()),
                    };
                    Ok(Some(value::single(response)))
                }
            });
        }
        Ok(Self(Arc::new(registry)))
    }

    /// No polling, activity executor, transport or default start path.
    pub fn new_run(&self) -> Run {
        let mut options = WorkerOptions::default();
        options.namespace = EVAL_NAMESPACE.into();
        options.supports_sdk_metadata = true;
        Run::new(self.0.clone(), Arc::new(options))
    }
}

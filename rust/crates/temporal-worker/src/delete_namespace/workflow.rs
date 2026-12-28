//! Steps 2 and 3 of DeleteNamespaceWorkflow, after namespace validation.
use serde::{Deserialize, Serialize};
use temporal_common::timestamp::to_proto_duration;
use temporal_proto::temporal::api::common::v1::RetryPolicy;
use temporal_workflow::{Context, Duration, Error, LocalActivityOptions, value};

use super::{GENERATE_DELETED_NAMESPACE_NAME, MARK_NAMESPACE_DELETED, RENAME_NAMESPACE};

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct DeleteNamespaceResult {
    #[serde(rename = "DeletedNamespaceID")]
    pub deleted_namespace_id: String,
    #[serde(rename = "DeletedNamespace")]
    pub deleted_namespace: String,
}

pub(super) fn options() -> LocalActivityOptions {
    LocalActivityOptions {
        start_to_close: Duration::from_secs(30),
        schedule_to_close: Duration::from_secs(300),
        retry_policy: Some(RetryPolicy {
            initial_interval: Some(to_proto_duration(Duration::from_secs(1))),
            maximum_interval: Some(to_proto_duration(Duration::from_secs(10))),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Pass the resolved ID and current name after all eligibility checks. Only a
/// successful return permits the caller to start the reclamation child.
pub async fn mark_and_rename(
    ctx: &Context,
    id: &str,
    name: &str,
) -> Result<DeleteNamespaceResult, Error> {
    ctx.execute_local_activity(options(), MARK_NAMESPACE_DELETED, [value::json(name)])
        .get()
        .await?;
    let generated = ctx
        .execute_local_activity(
            options(),
            GENERATE_DELETED_NAMESPACE_NAME,
            [value::json(id), value::json(name)],
        )
        .get()
        .await?;
    let deleted_namespace: String = value::from_json(value::first(generated.as_ref()))
        .map_err(|err| Error::application(err.to_string(), "", false))?;
    ctx.execute_local_activity(
        options(),
        RENAME_NAMESPACE,
        [
            value::json(id),
            value::json(name),
            value::json(&deleted_namespace),
        ],
    )
    .get()
    .await?;
    Ok(DeleteNamespaceResult {
        deleted_namespace_id: id.to_owned(),
        deleted_namespace,
    })
}

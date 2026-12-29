//! One visibility page per migration activity. The caller owns pagination.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Serialize;
use temporal_persistence::time::{from_proto, to_rfc3339_nano, zero};
use temporal_proto::temporal::api::workflowservice::v1::{
    ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse,
    workflow_service_server::WorkflowService,
};
use temporal_searchattribute::sadefs::TEMPORAL_NAMESPACE_DIVISION;
use temporal_workflow::value;
use tonic::Request;

// The pinned Go migration workflow defaults to 1000. Never ask Frontend
// to select a different limit implicitly for a zero-sized request.
const MAX_PAGE: i32 = 1000;

#[derive(Serialize)]
struct Execution {
    #[serde(skip_serializing_if = "String::is_empty")]
    business_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    run_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    archetype_id: Option<u32>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Page {
    executions: Vec<Execution>,
    next_page_token: Option<String>,
    error: (),
    last_close_time: String,
    last_start_time: String,
}

fn convert(response: ListWorkflowExecutionsResponse) -> Result<Page, Error> {
    let mut start = zero();
    let mut close = zero();
    let mut executions = Vec::with_capacity(response.executions.len());
    for info in response.executions {
        let division = info
            .search_attributes
            .as_ref()
            .and_then(|attrs| attrs.indexed_fields.get(TEMPORAL_NAMESPACE_DIVISION));
        let id = crate::batcher::archetype_id(division).map_err(|e| crate::service_error(&e))?;
        let execution = info.execution.unwrap_or_default();
        executions.push(Execution {
            business_id: execution.workflow_id,
            run_id: execution.run_id,
            archetype_id: (id != 0 && id != crate::batcher::workflow_archetype_id()).then_some(id),
        });
        if let Some(t) = info.start_time.as_ref().and_then(from_proto) {
            start = t;
        }
        if let Some(t) = info.close_time.as_ref().and_then(from_proto) {
            close = t;
        }
    }
    let token = response.next_page_token;
    Ok(Page {
        executions,
        next_page_token: (!token.is_empty()).then(|| STANDARD.encode(token)),
        error: (),
        last_close_time: to_rfc3339_nano(close),
        last_start_time: to_rfc3339_nano(start),
    })
}

pub(super) async fn page(
    frontend: &dyn WorkflowService,
    ctx: ActivityContext,
    input: Option<Payloads>,
) -> Result<Option<Payloads>, Error> {
    let invalid = || Error::application("invalid migration list request", "InvalidArgument", true);
    let [arg] = input.as_ref().map_or(&[][..], |p| p.payloads.as_slice()) else {
        return Err(invalid());
    };
    let body: ListWorkflowExecutionsRequest =
        value::to_message(Some(arg)).map_err(|_| invalid())?;
    let limit = body.page_size;
    if ctx.info.is_local || body.namespace != ctx.info.namespace || !(1..=MAX_PAGE).contains(&limit)
    {
        return Err(invalid());
    }
    let caller = CallerInfo::background(&body.namespace, caller_type::PREEMPTABLE);
    let mut request = Request::new(body);
    caller.apply(request.metadata_mut());
    request
        .metadata_mut()
        .insert("xdc-redirection", "false".parse().unwrap());
    let response = frontend
        .list_workflow_executions(request)
        .await
        .map_err(|status| crate::service_error(&status.into()))?
        .into_inner();
    if response.executions.len() > limit as usize {
        return Err(Error::application(
            "oversized migration page",
            "DataLoss",
            true,
        ));
    }
    Ok(Some(value::single(value::json(&convert(response)?))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::api::{
        common::v1::SearchAttributes, workflow::v1::WorkflowExecutionInfo,
    };

    fn entry(division: &str) -> WorkflowExecutionInfo {
        WorkflowExecutionInfo {
            search_attributes: Some(SearchAttributes {
                indexed_fields: [(TEMPORAL_NAMESPACE_DIVISION.into(), value::json(division))]
                    .into_iter()
                    .collect(),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn page_preserves_divisions_and_last_present_timestamps() {
        let mut first = entry("403648407");
        first.close_time = Some(temporal_persistence::time::to_proto(
            temporal_persistence::time::epoch(),
        ));
        let mut second = entry(&crate::batcher::workflow_archetype_id().to_string());
        second.start_time = first.close_time;
        let page = convert(ListWorkflowExecutionsResponse {
            executions: vec![first, second, entry("legacy")],
            next_page_token: vec![0, 255].into(),
        })
        .unwrap();
        assert_eq!(
            serde_json::to_value(page).unwrap(),
            serde_json::json!({
                "Executions":[{"archetype_id":403648407},{},{}],
                "NextPageToken":"AP8=", "Error":null,
                "LastStartTime":"1970-01-01T00:00:00Z",
                "LastCloseTime":"1970-01-01T00:00:00Z"
            })
        );
        assert!(
            convert(ListWorkflowExecutionsResponse {
                executions: vec![entry("123bad")],
                ..Default::default()
            })
            .is_err()
        );
    }
}

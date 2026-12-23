//! Namespace states in which an API may be called
//! (`common/rpc/interceptor/namespace_validator.go`).

use temporal_common::api;
use temporal_proto::temporal::api::enums::v1::NamespaceState::{
    self, Deleted, Deprecated, Registered, SoftDeleted,
};

const ALL: &[NamespaceState] = &[Registered, Deprecated, Deleted, SoftDeleted];

/// The states, in the order in which error messages list them. Applies to requests that have a
/// namespace or a task token.
pub fn allowed_states(full_method: &str) -> &'static [NamespaceState] {
    let name = api::method_name(full_method);
    match api::service_prefix(full_method) {
        api::WORKFLOW_SERVICE => match name {
            "StartWorkflowExecution"
            | "SignalWithStartWorkflowExecution"
            | "ExecuteMultiOperation"
            | "StartActivityExecution"
            | "StartNexusOperationExecution" => &[Registered],
            // Failover and migration of a soft-deleted namespace; the handler rejects state changes.
            "UpdateNamespace" => &[Registered, Deprecated, SoftDeleted],
            _ => &[Registered, Deprecated],
        },
        api::OPERATOR_SERVICE => match name {
            "DeleteNamespace" | "DescribeNamespaceRestore" => ALL,
            // The second state makes retries idempotent.
            "SoftDeleteNamespace" | "RestoreNamespace" => &[Registered, SoftDeleted],
            _ => &[Registered, Deprecated],
        },
        api::ADMIN_SERVICE => ALL,
        api::NEXUS_SERVICE if name == "DispatchNexusTask" => &[Registered],
        _ => &[Registered, Deprecated],
    }
}

/// Whether an API works while its namespace is being handed over to another cluster. APIs that read
/// workflow data must not, or a read could miss an earlier write.
pub fn allowed_during_handover(full_method: &str) -> bool {
    let name = api::method_name(full_method);
    match api::service_prefix(full_method) {
        api::WORKFLOW_SERVICE => matches!(
            name,
            "GetSystemInfo"
                | "GetSearchAttributes"
                | "GetClusterInfo"
                | "DeprecateNamespace"
                | "DescribeNamespace"
                | "UpdateNamespace"
                | "ListNamespaces"
                | "RegisterNamespace"
                | "ListTaskQueuePartitions"
                | "ListOpenWorkflowExecutions"
                | "ListClosedWorkflowExecutions"
                | "ListWorkflowExecutions"
                | "ListArchivedWorkflowExecutions"
                | "ScanWorkflowExecutions"
                | "CountWorkflowExecutions"
                | "ListSchedules"
                | "ListBatchOperations"
                | "ShutdownWorker"
        ),
        api::OPERATOR_SERVICE => matches!(
            name,
            "ListSearchAttributes" | "AddSearchAttributes" | "RemoveSearchAttributes"
        ),
        api::ADMIN_SERVICE => matches!(
            name,
            "GetSearchAttributes"
                | "GetReplicationMessages"
                | "GetWorkflowExecutionRawHistory"
                | "GetWorkflowExecutionRawHistoryV2"
                | "ListExecutions"
                | "CountExecutions"
        ),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;
    use crate::request::METHODS;

    const GO: &str = include_str!("../../../../go/common/rpc/interceptor/namespace_validator.go");

    /// The entries `api.<Service>Prefix + "<Method>": <value>` of a Go map.
    fn entries(from: &str) -> Vec<(String, &'static str)> {
        let start = GO.find(from).expect(from) + from.len();
        let body = &GO[start..start + GO[start..].find("\n\t}").expect("end of map")];
        body.lines()
            .filter_map(|line| {
                let (service, rest) = line
                    .trim()
                    .strip_prefix("api.")?
                    .split_once("Prefix + \"")?;
                let (name, value) = rest.split_once("\":")?;
                let prefix = match service {
                    "WorkflowService" => api::WORKFLOW_SERVICE,
                    "OperatorService" => api::OPERATOR_SERVICE,
                    "AdminService" => api::ADMIN_SERVICE,
                    "NexusService" => api::NEXUS_SERVICE,
                    // Not served by the frontend.
                    "HistoryService" => return None,
                    other => panic!("unknown service {other}"),
                };
                Some((format!("{prefix}{name}"), value.trim()))
            })
            .collect()
    }

    #[test]
    fn states_match_go_reference() {
        let go: BTreeMap<String, Vec<NamespaceState>> = entries("allowedNamespaceStatesPerAPI = ")
            .into_iter()
            .map(|(method, value)| {
                let states = value
                    .trim_matches(['{', '}', ','])
                    .split(", ")
                    .map(|state| {
                        let name = state.trim_start_matches("enumspb.");
                        NamespaceState::from_str_name(name).expect(name)
                    })
                    .collect();
                (method, states)
            })
            .collect();
        assert_eq!(go.len(), 11);
        for (method, states) in &go {
            assert_eq!(allowed_states(method), states, "{method}");
        }
        for method in METHODS.iter().filter(|m| !go.contains_key(**m)) {
            let want: &[NamespaceState] = if method.starts_with(api::ADMIN_SERVICE) {
                ALL
            } else {
                &[Registered, Deprecated]
            };
            assert_eq!(allowed_states(method), want, "{method}");
        }
    }

    #[test]
    fn handover_matches_go_reference() {
        let go: BTreeSet<String> = entries("allowedMethodsDuringHandover = ")
            .into_iter()
            .map(|(method, _)| method)
            .collect();
        let rust: BTreeSet<String> = METHODS
            .iter()
            .filter(|method| allowed_during_handover(method))
            .map(|method| (*method).to_owned())
            .collect();
        assert_eq!(rust, go);
    }
}

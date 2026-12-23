//! Which APIs may be forwarded to the cluster in which a namespace is active
//! (`common/rpc/interceptor/{redirection,dc_redirection_policy}.go`).

use temporal_common::api;

/// `false` in this header turns redirection off for a request.
pub const CONTEXT_HEADER: &str = "xdc-redirection";
/// Set on forwarded requests.
pub const API_HEADER: &str = "xdc-redirection-api";
pub const SOURCE_CELL_HEADER: &str = "xdc-redirection-source-cell";

/// WorkflowService APIs that every cluster answers itself. All others can be redirected.
const LOCAL: &[&str] = &[
    "DeprecateNamespace",
    "DescribeNamespace",
    "GetClusterInfo",
    "GetSearchAttributes",
    "GetSystemInfo",
    "ListNamespaces",
    "RegisterNamespace",
    "UpdateNamespace",
];

/// WorkflowService APIs that the policy `selected-apis-forwarding` forwards.
const SELECTED: &[&str] = &[
    "StartWorkflowExecution",
    "SignalWithStartWorkflowExecution",
    "SignalWorkflowExecution",
    "UpdateWorkflowExecution",
    "RequestCancelWorkflowExecution",
    "TerminateWorkflowExecution",
    "PauseWorkflowExecution",
    "UnpauseWorkflowExecution",
    "ResetWorkflowExecution",
    "DeleteWorkflowExecution",
    "QueryWorkflow",
    "ExecuteMultiOperation",
    "StartActivityExecution",
    "RequestCancelActivityExecution",
    "TerminateActivityExecution",
    "DeleteActivityExecution",
    "PauseActivityExecution",
    "UnpauseActivityExecution",
    "ResetActivityExecution",
    "UpdateActivityExecutionOptions",
    "StartNexusOperationExecution",
    "RequestCancelNexusOperationExecution",
    "TerminateNexusOperationExecution",
    "DeleteNexusOperationExecution",
];

/// Whether redirection looks at a method at all.
pub fn is_global(full_method: &str) -> bool {
    full_method
        .strip_prefix(api::WORKFLOW_SERVICE)
        .is_some_and(|name| !LOCAL.contains(&name))
}

pub fn is_selected(full_method: &str) -> bool {
    full_method
        .strip_prefix(api::WORKFLOW_SERVICE)
        .is_some_and(|name| SELECTED.contains(&name))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::request::METHODS;

    /// Keys of the map literals between two markers of a Go file.
    fn keys(source: &str, from: &str, to: &str, before: &str) -> BTreeSet<String> {
        let start = source.find(from).expect(from) + from.len();
        let body = &source[start..start + source[start..].find(to).expect(to)];
        body.lines()
            .filter_map(|line| line.trim().strip_prefix(before)?.split_once('"'))
            .map(|(key, _)| key.to_owned())
            .collect()
    }

    fn set(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    #[test]
    fn matches_go_reference() {
        let go = include_str!("../../../../go/common/rpc/interceptor/redirection.go");
        assert_eq!(keys(go, "localAPIResponses = ", "\n\t}", "\""), set(LOCAL));
        let global: BTreeSet<String> = METHODS
            .iter()
            .filter(|method| is_global(method))
            .map(|method| api::method_name(method).to_owned())
            .collect();
        assert_eq!(keys(go, "globalAPIResponses = ", "\n\t}", "\""), global);

        let go = include_str!("../../../../go/common/rpc/interceptor/dc_redirection_policy.go");
        assert_eq!(
            keys(
                go,
                "var selectedAPIsForwardingRedirectionPolicyAllowedAPIs = ",
                "\n}",
                "wfMethod(\""
            ),
            set(SELECTED)
        );
    }

    #[test]
    fn covers_workflow_service_only() {
        assert!(is_global(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeTaskQueue"
        ));
        let admin = "/temporal.server.api.adminservice.v1.AdminService/DeleteWorkflowExecution";
        assert!(!is_global(admin) && !is_selected(admin));
    }
}

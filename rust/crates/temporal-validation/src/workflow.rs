//! Checks of requests that start workflows (`chasm/lib/workflow/validator.go`).

use std::sync::Arc;

use prost_types::Duration;
use temporal_common::{
    error::ServiceError,
    metrics,
    retry_policy::{self, DefaultRetrySettings},
    timestamp::validate_and_cap,
    tqid,
};
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, keys};
use temporal_proto::temporal::api::{
    common::v1::{RetryPolicy, SearchAttributes},
    enums::v1::{WorkflowIdConflictPolicy, WorkflowIdReusePolicy},
    workflowservice::v1::SignalWithStartWorkflowExecutionRequest,
};
use temporal_searchattribute::{MapperProvider, ValidatorConfig, unalias_fields};
use uuid::Uuid;

use crate::{defaults, len, links, priorities, search_attributes::Translator, time_skipping};

pub struct RequestValidator {
    max_id_length: Property<i64, Global>,
    default_retry_policy: Property<keys::DefaultRetrySettings, Namespace>,
    time_skipping: time_skipping::Limits,
    mappers: Arc<dyn MapperProvider>,
    search_attributes: temporal_searchattribute::Validator,
    links: links::Validator,
}

impl RequestValidator {
    pub fn new(
        config: &Arc<Collection>,
        search_attributes: Translator,
        links: links::Validator,
        metrics: metrics::Handler,
    ) -> Self {
        let limits = ValidatorConfig {
            number_of_keys_limit: keys::SEARCH_ATTRIBUTES_NUMBER_OF_KEYS_LIMIT.get(config),
            size_of_value_limit: keys::SEARCH_ATTRIBUTES_SIZE_OF_VALUE_LIMIT.get(config),
            total_size_limit: keys::SEARCH_ATTRIBUTES_TOTAL_SIZE_LIMIT.get(config),
            allow_list: keys::VISIBILITY_ALLOW_LIST.get(config),
            suppress_error_set_system: keys::SUPPRESS_ERROR_SET_SYSTEM_SEARCH_ATTRIBUTE.get(config),
        };
        Self {
            max_id_length: keys::MAX_ID_LENGTH_LIMIT.get(config),
            default_retry_policy: keys::DEFAULT_WORKFLOW_RETRY_POLICY.get(config),
            time_skipping: time_skipping::Limits::new(config),
            mappers: search_attributes.mappers.clone(),
            search_attributes: temporal_searchattribute::Validator::new(
                search_attributes.provider,
                search_attributes.mappers,
                search_attributes.visibility,
                limits,
                metrics,
            ),
            links,
        }
    }

    /// `what` begins the error message.
    fn check_length(&self, what: &str, value: &str) -> Result<(), ServiceError> {
        let (length, max) = (len(value.len()), self.max_id_length.get());
        if length > max {
            return Err(ServiceError::invalid_argument(format!(
                "{what} exceeds maximum allowed length ({length}/{max})"
            )));
        }
        Ok(())
    }

    pub fn validate_workflow_id(&self, id: &str) -> Result<(), ServiceError> {
        if id.is_empty() {
            return Err(ServiceError::invalid_argument(
                "WorkflowId is not set on request.",
            ));
        }
        self.check_length("WorkflowId", id)
    }

    /// Fills in defaults. Without a policy, workflows are not retried.
    pub fn validate_retry_policy(
        &self,
        namespace: &str,
        policy: Option<&mut RetryPolicy>,
    ) -> Result<(), ServiceError> {
        let Some(policy) = policy else {
            return Ok(());
        };
        let defaults = retry_settings(&self.default_retry_policy.value(namespace));
        retry_policy::ensure_defaults(policy, &defaults);
        retry_policy::validate(Some(policy))
    }

    /// Imports accept histories that already use storage field names.
    pub async fn import_attributes(
        &self,
        attributes: SearchAttributes,
        namespace: &str,
    ) -> Result<Option<SearchAttributes>, ServiceError> {
        let fields = match unalias_fields(&*self.mappers, Some(attributes.clone()), namespace).await
        {
            Err(e) if matches!(e.kind(), temporal_common::error::ErrorKind::InvalidArgument) => {
                Some(attributes)
            }
            other => other?,
        };
        self.search_attributes
            .validate(fields.as_ref(), namespace)
            .await?;
        Ok(fields)
    }

    /// Replaces aliases with the names of fields, and checks the result. Must be done only once.
    pub async fn unaliased_search_attributes(
        &self,
        attributes: Option<SearchAttributes>,
        namespace: &str,
    ) -> Result<Option<SearchAttributes>, ServiceError> {
        let attributes = unalias_fields(&*self.mappers, attributes, namespace).await?;
        let validator = &self.search_attributes;
        validator.validate(attributes.as_ref(), namespace).await?;
        validator
            .validate_size(attributes.as_ref(), namespace)
            .await?;
        Ok(attributes)
    }

    /// Checks search attributes that keep their aliases. Their size is not limited.
    pub async fn validate_aliased_search_attributes(
        &self,
        attributes: Option<SearchAttributes>,
        namespace: &str,
    ) -> Result<(), ServiceError> {
        let attributes = unalias_fields(&*self.mappers, attributes, namespace).await?;
        self.search_attributes
            .validate(attributes.as_ref(), namespace)
            .await
    }

    /// Checks the request and fills in defaults.
    pub async fn validate_signal_with_start(
        &self,
        request: &mut SignalWithStartWorkflowExecutionRequest,
    ) -> Result<(), ServiceError> {
        let invalid = |message: &str| Err(ServiceError::invalid_argument(message));
        self.time_skipping
            .validate_workflow(request.time_skipping_config.as_mut(), &request.namespace)?;
        self.validate_workflow_id(&request.workflow_id)?;
        if request.signal_name.is_empty() {
            return invalid("signal not set");
        }
        self.check_length("signal name", &request.signal_name)?;
        let workflow_type = request.workflow_type.as_ref();
        let workflow_type = workflow_type.map_or("", |t| &t.name);
        if workflow_type.is_empty() {
            return invalid("workflow type not set");
        }
        self.check_length("workflow type name", workflow_type)?;
        tqid::normalize_and_validate_user_defined(
            request.task_queue.as_mut(),
            "",
            "",
            self.max_id_length.get(),
        )?;
        if request.request_id.is_empty() {
            // For direct use of the API. Clients that retry must set it.
            request.request_id = Uuid::new_v4().to_string();
        }
        self.check_length("Request ID", &request.request_id)?;
        validate_timeouts(
            request.workflow_execution_timeout.as_mut(),
            request.workflow_run_timeout.as_mut(),
            request.workflow_task_timeout.as_mut(),
        )?;
        self.validate_retry_policy(&request.namespace, request.retry_policy.as_mut())?;
        validate_start_delay(
            &request.cron_schedule,
            request.workflow_start_delay.as_mut(),
        )?;
        validate_id_policies(
            request.workflow_id_reuse_policy,
            request.workflow_id_conflict_policy,
        )?;
        if request.workflow_id_conflict_policy == WorkflowIdConflictPolicy::Fail as i32 {
            return invalid(
                "Invalid WorkflowIDConflictPolicy: WORKFLOW_ID_CONFLICT_POLICY_FAIL is not supported for this operation.",
            );
        }
        defaults::workflow_id_policies(
            &mut request.workflow_id_reuse_policy,
            &mut request.workflow_id_conflict_policy,
            WorkflowIdConflictPolicy::UseExisting,
        );
        request.search_attributes = self
            .unaliased_search_attributes(request.search_attributes.take(), &request.namespace)
            .await?;
        priorities::validate(request.priority.as_ref())?;
        self.links.validate(&request.namespace, &request.links, &[])
    }
}

/// The configured values for the fields that a policy leaves out.
pub fn retry_settings(configured: &keys::DefaultRetrySettings) -> DefaultRetrySettings {
    DefaultRetrySettings {
        initial_interval: configured.initial_interval,
        maximum_interval_coefficient: configured.maximum_interval_coefficient,
        backoff_coefficient: configured.backoff_coefficient,
        maximum_attempts: configured.maximum_attempts,
    }
}

fn check_duration(name: &str, duration: Option<&mut Duration>) -> Result<(), ServiceError> {
    validate_and_cap(duration).map_err(|cause| {
        ServiceError::invalid_argument(format!(
            "An invalid {name} is set on request. cause: {cause}"
        ))
    })
}

/// Also lowers timeouts that are too long to be stored.
pub fn validate_timeouts(
    execution: Option<&mut Duration>,
    run: Option<&mut Duration>,
    task: Option<&mut Duration>,
) -> Result<(), ServiceError> {
    check_duration("WorkflowExecutionTimeoutSeconds", execution)?;
    check_duration("WorkflowRunTimeoutSeconds", run)?;
    check_duration("WorkflowTaskTimeoutSeconds", task)
}

pub fn validate_start_delay(
    cron_schedule: &str,
    delay: Option<&mut Duration>,
) -> Result<(), ServiceError> {
    if !cron_schedule.is_empty() && delay.is_some() {
        return Err(ServiceError::invalid_argument(
            "CronSchedule and WorkflowStartDelay may not be used together.",
        ));
    }
    check_duration("WorkflowStartDelaySeconds", delay)
}

/// Rejects policies that contradict each other.
pub fn validate_id_policies(reuse: i32, conflict: i32) -> Result<(), ServiceError> {
    if conflict != 0 && reuse == defaults::TERMINATE_IF_RUNNING {
        return Err(ServiceError::invalid_argument(
            "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy",
        ));
    }
    if conflict == WorkflowIdConflictPolicy::TerminateExisting as i32
        && reuse == WorkflowIdReusePolicy::RejectDuplicate as i32
    {
        return Err(ServiceError::invalid_argument(
            "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE cannot be used together with WorkflowIdConflictPolicy WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use temporal_common::{error::ErrorKind, payload};
    use temporal_dynamicconfig::{Constraints, Value};
    use temporal_proto::temporal::api::{
        common::v1::{TimeSkippingConfig, WorkflowType},
        taskqueue::v1::TaskQueue,
    };

    use temporal_searchattribute::testing::TestMapper;

    use super::*;
    use crate::{search_attributes::testing::translator, testing::config};

    /// Workflows may skip time in the namespace `ns1`.
    fn validator() -> RequestValidator {
        let namespace = Constraints {
            namespace: "ns1".into(),
            ..Default::default()
        };
        let config = config([(
            "system.workflowtimeskippingenabled",
            vec![(namespace, Value::from(true))],
        )]);
        let links = links::Validator::new(&config);
        let translator = translator(TestMapper::default());
        RequestValidator::new(&config, translator, links, metrics::Handler::noop())
    }

    fn request() -> SignalWithStartWorkflowExecutionRequest {
        SignalWithStartWorkflowExecutionRequest {
            workflow_id: "test-workflow-id".into(),
            signal_name: "test-signal".into(),
            workflow_type: Some(WorkflowType {
                name: "test-workflow-type".into(),
            }),
            task_queue: Some(TaskQueue {
                name: "test-task-queue".into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn fills_in_defaults() {
        let mut request = request();
        request.retry_policy = Some(RetryPolicy::default());
        validator()
            .validate_signal_with_start(&mut request)
            .await
            .unwrap();
        assert!(Uuid::parse_str(&request.request_id).is_ok());
        assert_eq!(request.workflow_id_reuse_policy, 1);
        assert_eq!(request.workflow_id_conflict_policy, 2);
        assert_eq!(request.retry_policy.unwrap().backoff_coefficient, 2.0);
    }

    #[tokio::test]
    async fn rejects_invalid_requests() {
        type Change = fn(&mut SignalWithStartWorkflowExecutionRequest);
        let cases: [(Change, &str); 16] = [
            (
                |r| r.workflow_id.clear(),
                "WorkflowId is not set on request.",
            ),
            (
                |r| r.workflow_id = "a".repeat(1001),
                "WorkflowId exceeds maximum allowed length (1001/1000)",
            ),
            (|r| r.signal_name.clear(), "signal not set"),
            (
                |r| r.signal_name = "s".repeat(1001),
                "signal name exceeds maximum allowed length (1001/1000)",
            ),
            (|r| r.workflow_type = None, "workflow type not set"),
            (
                |r| r.workflow_type.as_mut().unwrap().name = "t".repeat(1001),
                "workflow type name exceeds maximum allowed length (1001/1000)",
            ),
            (|r| r.task_queue = None, "taskQueue is not set"),
            (
                |r| r.request_id = "r".repeat(1001),
                "Request ID exceeds maximum allowed length (1001/1000)",
            ),
            (
                |r| {
                    r.workflow_run_timeout = Some(Duration {
                        seconds: -1,
                        nanos: 0,
                    });
                },
                "An invalid WorkflowRunTimeoutSeconds is set on request. cause: negative duration",
            ),
            (
                |r| {
                    r.workflow_start_delay = Some(Duration {
                        seconds: -1,
                        nanos: 0,
                    });
                },
                "An invalid WorkflowStartDelaySeconds is set on request. cause: negative duration",
            ),
            (
                |r| {
                    r.cron_schedule = "0 * * * *".into();
                    r.workflow_start_delay = Some(Duration {
                        seconds: 5,
                        nanos: 0,
                    });
                },
                "CronSchedule and WorkflowStartDelay may not be used together.",
            ),
            (
                |r| r.set_workflow_id_conflict_policy(WorkflowIdConflictPolicy::Fail),
                "Invalid WorkflowIDConflictPolicy: WORKFLOW_ID_CONFLICT_POLICY_FAIL is not supported for this operation.",
            ),
            (
                |r| {
                    r.workflow_id_reuse_policy = defaults::TERMINATE_IF_RUNNING;
                    r.set_workflow_id_conflict_policy(WorkflowIdConflictPolicy::UseExisting);
                },
                "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy",
            ),
            (
                |r| {
                    r.set_workflow_id_reuse_policy(WorkflowIdReusePolicy::RejectDuplicate);
                    r.set_workflow_id_conflict_policy(WorkflowIdConflictPolicy::TerminateExisting);
                },
                "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE cannot be used together with WorkflowIdConflictPolicy WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING",
            ),
            (
                |r| {
                    r.priority = Some(Default::default());
                    r.priority.as_mut().unwrap().priority_key = -1;
                },
                "priority key can't be negative",
            ),
            (
                |r| r.links = vec![Default::default()],
                "unsupported link variant",
            ),
        ];
        for (change, expected) in cases {
            let mut request = request();
            change(&mut request);
            let validator = validator();
            let result = validator.validate_signal_with_start(&mut request).await;
            let error = result.unwrap_err();
            assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
            assert_eq!(error.message(), expected);
        }
    }

    #[tokio::test]
    async fn checks_time_skipping() {
        for (namespace, enabled, valid) in [
            ("ns2", None, true),
            ("ns2", Some(false), false),
            ("ns2", Some(true), false),
            ("ns1", Some(true), true),
        ] {
            let mut request = request();
            request.namespace = namespace.into();
            request.time_skipping_config = enabled.map(|enabled| TimeSkippingConfig {
                enabled,
                ..Default::default()
            });
            let validator = validator();
            let result = validator.validate_signal_with_start(&mut request).await;
            assert_eq!(result.is_ok(), valid);
            if let (true, Some(config)) = (valid, request.time_skipping_config) {
                assert_eq!(config.max_session_skip_count, 200);
            }
        }
    }

    #[tokio::test]
    async fn unaliases_and_checks_search_attributes() {
        let validator = validator();
        let attributes = |name: &str, value: String| {
            Some(SearchAttributes {
                indexed_fields: [(name.to_owned(), payload::from_string(&value))].into(),
            })
        };
        let mut valid = request();
        valid.namespace = "test-namespace".into();
        valid.search_attributes = attributes("AliasForKeyword01", "value".into());
        let result = validator.validate_signal_with_start(&mut valid).await;
        result.unwrap();
        assert_eq!(
            valid.search_attributes,
            attributes("Keyword01", "value".into())
        );

        for (name, length, message) in [
            ("Keyword01", 1, "mapper error"),
            (
                "AliasForUnknown",
                1,
                "search attribute AliasForUnknown is not defined",
            ),
            (
                "AliasForKeyword01",
                3000,
                "search attribute AliasForKeyword01 value size 3002 exceeds size limit 2048",
            ),
        ] {
            let mut request = valid.clone();
            request.search_attributes = attributes(name, "v".repeat(length));
            let result = validator.validate_signal_with_start(&mut request).await;
            let error = result.unwrap_err();
            assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
            assert_eq!(error.message(), message);
        }
    }
}

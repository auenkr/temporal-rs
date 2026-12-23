// Generated from the Go source by .github/workflows/common-compat.yml. Do not edit.
//! Every setting of the Go server. Names are those of the Go variables; settings outside
//! `common/dynamicconfig` are in one module per Go package.

#![allow(unused_imports, reason = "modules share the imports")]

use regex::Regex;
use temporal_common::go::Duration;
use temporal_common::go::template::Template;

use crate::convert::Map;
use crate::converters::{self, CallbackKind};
use crate::gradual::gradual_change;
use crate::structure::Opaque;
use crate::{
    ChasmTaskType, Constraints, Destination, GenericSetting, Global, GradualChange,
    HistoryTaskType, Namespace, NamespaceId, Setting, ShardId, TaskQueue, convert,
};

crate::structures! {
    pub struct AwsiamRoleRequest {
        pub role_arn: String = "RoleARN",
        pub role_session_name: String = "RoleSessionName",
        pub external_id: Option<String> = "ExternalID",
    }

    pub struct BatcherOptions {
        pub max_items: i64 = "MaxItems",
        pub min_delay: Duration = "MinDelay",
        pub max_delay: Duration = "MaxDelay",
        pub idle_time: Duration = "IdleTime",
        pub clear_interval: Duration = "ClearInterval",
    }

    pub struct CacheBackgroundEvictSettings {
        pub enabled: bool = "Enabled",
        pub loop_interval: Duration = "LoopInterval",
        pub max_entry_per_call: i64 = "MaxEntryPerCall",
    }

    pub struct CircuitBreakerSettings {
        pub max_requests: i64 = "MaxRequests",
        pub interval: Duration = "Interval",
        pub timeout: Duration = "Timeout",
    }

    pub struct CleanupOptions {
        pub batch_size: i64 = "BatchSize",
        pub scans_per_creation: i64 = "ScansPerCreation",
        pub busy_interval: Duration = "BusyInterval",
        pub idle_interval: Duration = "IdleInterval",
        pub sweep_interval: Duration = "SweepInterval",
    }

    pub struct CmSketchParams {
        pub w: i64 = "W",
        pub d: i64 = "D",
        pub grow: CmsGrowParams = "Grow",
        pub reseed: CmsReseedParams = "Reseed",
    }

    pub struct CmsGrowParams {
        pub skip_rate_decay: i64 = "SkipRateDecay",
        pub threshold: f64 = "Threshold",
        pub ratio: f64 = "Ratio",
        pub max_w: i64 = "MaxW",
    }

    pub struct CmsReseedParams {
        pub interval: i64 = "Interval",
    }

    pub struct CounterParams {
        pub map_limit: i64 = "MapLimit",
        pub cms: CmSketchParams = "CMS",
    }

    pub struct DefaultRetrySettings {
        pub initial_interval: Duration = "InitialIntervalInSeconds",
        pub maximum_interval_coefficient: f64 = "MaximumIntervalCoefficient",
        pub backoff_coefficient: f64 = "BackoffCoefficient",
        pub maximum_attempts: i32 = "MaximumAttempts",
    }

    pub struct DynamicRateLimitingParams {
        pub enabled: bool = "Enabled",
        pub refresh_interval: Duration = "RefreshInterval",
        pub latency_threshold: f64 = "LatencyThreshold",
        pub error_threshold: f64 = "ErrorThreshold",
        pub rate_backoff_step_size: f64 = "RateBackoffStepSize",
        pub rate_increase_step_size: f64 = "RateIncreaseStepSize",
        pub rate_multi_min: f64 = "RateMultiMin",
        pub rate_multi_max: f64 = "RateMultiMax",
    }

    pub struct ErrorRatioThreshold {
        pub window_size: Duration = "WindowSize",
        pub buffer_size: i64 = "BufferSize",
        pub threshold: f64 = "Threshold",
    }

    pub struct GcpiamServiceAccountRequest {
        pub service_account_email: String = "ServiceAccountEmail",
    }

    pub struct HealthGroup {
        pub name: String = "Name",
        pub keys: Vec<String> = "Keys",
        pub thresholds: HealthThresholds = "Thresholds",
    }

    pub struct HealthSettings {
        pub overall: HealthThresholds = "Overall",
        pub groups: Vec<HealthGroup> = "Groups",
    }

    pub struct HealthThresholds {
        pub window_config: Option<WindowConfig> = "WindowConfig",
        pub quantile_thresholds: Vec<QuantileThreshold> = "QuantileThresholds",
        pub error_ratio_threshold: Option<ErrorRatioThreshold> = "ErrorRatioThreshold",
        pub enforced: bool = "Enforced",
    }

    pub struct HttpClientTraceConfig {
        pub enabled: bool = "Enabled",
        pub forwarding_enabled: bool = "ForwardingEnabled",
        pub min_attempt: i32 = "MinAttempt",
        pub max_attempt: i32 = "MaxAttempt",
        pub hooks: Vec<String> = "Hooks",
    }

    pub struct LatencyHealthCheckSettings {
        pub percentile: f64 = "Percentile",
        pub threshold: Duration = "Threshold",
        pub enforced: bool = "Enforced",
    }

    pub struct LatencyHealthChecksPerPercentile {
        pub percentile_settings: Vec<LatencyHealthCheckSettings> = "PercentileSettings",
    }

    pub struct NexusHeaderTagMapping {
        pub source_header: String = "SourceHeader",
        pub target_tag: String = "TargetTag",
    }

    pub struct NexusMetricTagConfig {
        pub include_service_tag: bool = "IncludeServiceTag",
        pub include_operation_tag: bool = "IncludeOperationTag",
        pub include_backend_tag: bool = "IncludeBackendTag",
        pub header_tag_mappings: Vec<NexusHeaderTagMapping> = "HeaderTagMappings",
    }

    pub struct PartitionScaleAllowedDrift {
        pub delta: i32 = "Delta",
        pub ratio: f32 = "Ratio",
    }

    pub struct PartitionScaleManagerSettings {
        pub enabled: bool = "Enabled",
        pub max_rate: f32 = "MaxRate",
        pub shrink_ratio: f32 = "ShrinkRatio",
        pub shrink_delta: i32 = "ShrinkDelta",
        pub batch_size: i32 = "BatchSize",
        pub background_interval: Duration = "BackgroundInterval",
        pub drain_buffer_time: Duration = "DrainBufferTime",
        pub shadow_mode_log_interval: Duration = "ShadowModeLogInterval",
    }

    pub struct PeerHealthCheckSettings {
        pub interval: Duration = "Interval",
        pub probe_timeout: Duration = "ProbeTimeout",
        pub sample_percentage: f64 = "SamplePercentage",
        pub failure_threshold: f64 = "FailureThreshold",
        pub min_failed_hosts: i64 = "MinFailedHosts",
    }

    pub struct QuantileThreshold {
        pub quantile: f64 = "Quantile",
        pub threshold: Duration = "Threshold",
    }

    pub struct RetryPolicyConfig {
        pub initial_interval: Duration = "InitialInterval",
        pub max_interval: Duration = "MaxInterval",
    }

    pub struct ScheduleInvariantsScannerParams {
        pub overdue_next_action_time_enabled: bool = "OverdueNextActionTimeEnabled",
        pub stuck_open_enabled: bool = "StuckOpenEnabled",
        pub unknown_state_enabled: bool = "UnknownStateEnabled",
        pub overdue_next_action_time_tolerance: Duration = "OverdueNextActionTimeTolerance",
        pub overdue_next_action_time_max_checks_per_namespace: i64 = "OverdueNextActionTimeMaxChecksPerNamespace",
        pub visibility_rps: f64 = "VisibilityRPS",
        pub scan_interval: Duration = "ScanInterval",
        pub stuck_open_idle_time_buffer_multiplier: i64 = "StuckOpenIdleTimeBufferMultiplier",
    }

    pub struct SdkWorkerOptions {
        pub max_concurrent_activity_execution_size: i64 = "MaxConcurrentActivityExecutionSize",
        pub worker_activities_per_second: f64 = "WorkerActivitiesPerSecond",
        pub max_concurrent_local_activity_execution_size: i64 = "MaxConcurrentLocalActivityExecutionSize",
        pub worker_local_activities_per_second: f64 = "WorkerLocalActivitiesPerSecond",
        pub task_queue_activities_per_second: f64 = "TaskQueueActivitiesPerSecond",
        pub max_concurrent_activity_task_pollers: i64 = "MaxConcurrentActivityTaskPollers",
        pub max_concurrent_workflow_task_execution_size: i64 = "MaxConcurrentWorkflowTaskExecutionSize",
        pub max_concurrent_workflow_task_pollers: i64 = "MaxConcurrentWorkflowTaskPollers",
        pub max_concurrent_nexus_task_execution_size: i64 = "MaxConcurrentNexusTaskExecutionSize",
        pub max_concurrent_nexus_task_pollers: i64 = "MaxConcurrentNexusTaskPollers",
        pub enable_logging_in_replay: bool = "EnableLoggingInReplay",
        pub sticky_schedule_to_start_timeout: Duration = "StickyScheduleToStartTimeout",
        pub background_activity_context: Opaque = "BackgroundActivityContext",
        pub workflow_panic_policy: i64 = "WorkflowPanicPolicy",
        pub worker_stop_timeout: Duration = "WorkerStopTimeout",
        pub enable_session_worker: bool = "EnableSessionWorker",
        pub max_concurrent_session_execution_size: i64 = "MaxConcurrentSessionExecutionSize",
        pub disable_workflow_worker: bool = "DisableWorkflowWorker",
        pub local_activity_worker_only: bool = "LocalActivityWorkerOnly",
        pub identity: String = "Identity",
        pub deadlock_detection_timeout: Duration = "DeadlockDetectionTimeout",
        pub max_heartbeat_throttle_interval: Duration = "MaxHeartbeatThrottleInterval",
        pub default_heartbeat_throttle_interval: Duration = "DefaultHeartbeatThrottleInterval",
        pub interceptors: Vec<Opaque> = "Interceptors",
        pub on_fatal_error: Opaque = "OnFatalError",
        pub disable_eager_activities: bool = "DisableEagerActivities",
        pub max_eager_activity_reservations_per_workflow_task: Option<i64> = "MaxEagerActivityReservationsPerWorkflowTask",
        pub max_concurrent_eager_activity_execution_size: i64 = "MaxConcurrentEagerActivityExecutionSize",
        pub disable_registration_aliasing: bool = "DisableRegistrationAliasing",
        pub build_id: String = "BuildID",
        pub use_build_id_for_versioning: bool = "UseBuildIDForVersioning",
        pub deployment_options: WorkerDeploymentOptions = "DeploymentOptions",
        pub preferred_version_provider: Opaque = "PreferredVersionProvider",
        pub tuner: Opaque = "Tuner",
        pub sys_info_provider: Opaque = "SysInfoProvider",
        pub workflow_task_poller_behavior: Opaque = "WorkflowTaskPollerBehavior",
        pub activity_task_poller_behavior: Opaque = "ActivityTaskPollerBehavior",
        pub nexus_task_poller_behavior: Opaque = "NexusTaskPollerBehavior",
        pub plugins: Vec<Opaque> = "Plugins",
        pub disable_payload_error_limit: bool = "DisablePayloadErrorLimit",
    }

    pub struct SimplePartitionScalerSettings {
        pub enabled: bool = "Enabled",
        pub fixed: i32 = "Fixed",
        pub downs: Vec<SimplePartitionScalerThreshold> = "Downs",
        pub ups: Vec<SimplePartitionScalerThreshold> = "Ups",
        pub backlog_reset: i32 = "BacklogReset",
        pub backlog_base: i32 = "BacklogBase",
        pub backlog_cap: i32 = "BacklogCap",
        pub min: i32 = "Min",
        pub max: i32 = "Max",
        pub fixed_as_multiple_of_legacy: f32 = "FixedAsMultipleOfLegacy",
        pub min_as_multiple_of_legacy: f32 = "MinAsMultipleOfLegacy",
        pub max_as_multiple_of_legacy: f32 = "MaxAsMultipleOfLegacy",
    }

    pub struct SimplePartitionScalerThreshold {
        pub window: Duration = "Window",
        pub target_rate: i64 = "TargetRate",
    }

    pub struct StagedWakeOptions {
        pub interval: Duration = "Interval",
        pub max_stage: i32 = "MaxStage",
    }

    pub struct TaskThrottleControllerSettings {
        pub enabled: bool = "Enabled",
        pub min_rate: f64 = "MinRate",
        pub max_rate: f64 = "MaxRate",
        pub initial_rate: f64 = "InitialRate",
        pub key_ttl: Duration = "KeyTTL",
        pub beta: f64 = "Beta",
        pub increase_ratio: f64 = "IncreaseRatio",
        pub loss_threshold: f64 = "LossThreshold",
        pub window: Duration = "Window",
        pub max_keys: i64 = "MaxKeys",
    }

    pub struct Tweakables {
        pub default_catchup_window: Duration = "DefaultCatchupWindow",
        pub min_catchup_window: Duration = "MinCatchupWindow",
        pub max_buffer_size: i64 = "MaxBufferSize",
        pub generator_buffer_reserve_size: i64 = "GeneratorBufferReserveSize",
        pub canceled_terminated_count_as_failures: bool = "CanceledTerminatedCountAsFailures",
        pub max_actions_per_execution: i64 = "MaxActionsPerExecution",
        pub enable_generator_jitter_fix: bool = "EnableGeneratorJitterFix",
        pub enable_pending_start_idle_fix: bool = "EnablePendingStartIdleFix",
        pub enable_versioning_override: bool = "EnableVersioningOverride",
        pub idle_time: Duration = "IdleTime",
        pub event_log_max_entries: i64 = "EventLogMaxEntries",
        pub event_log_max_message_len: i64 = "EventLogMaxMessageLen",
    }

    pub struct WaitLongPollOptions {
        pub timeout: Duration = "Timeout",
        pub buffer: Duration = "Buffer",
    }

    pub struct WindowConfig {
        pub window_size: Duration = "WindowSize",
        pub window_count: i64 = "WindowCount",
        pub fill_blank_intervals: bool = "FillBlankIntervals",
    }

    pub struct WorkerDeploymentOptions {
        pub use_versioning: bool = "UseVersioning",
        pub version: WorkerDeploymentVersion = "Version",
        pub default_versioning_behavior: i64 = "DefaultVersioningBehavior",
    }

    pub struct WorkerDeploymentVersion {
        pub deployment_name: String = "DeploymentName",
        pub build_id: String = "BuildID",
    }
}

pub static ADMIN_ENABLE_LIST_HISTORY_TASKS: Setting<bool, Global> = Setting::new(
    "admin.enablelisthistorytasks",
    || true,
    "AdminEnableListHistoryTasks is the key for enabling listing history tasks",
);
pub static ADMIN_ENABLE_POD_LEVEL_RATE_LIMIT: Setting<bool, Global> = Setting::new(
    "admin.enablepodlevelratelimit",
    || true,
    "AdminEnablePodLevelRateLimit gates whether AdminService.DescribeMutableState, GetWorkflowExecutionRawHistory\nand GetWorkflowExecutionRawHistoryV2 are subject to pod-level rate limiting. Read once at process startup:\nchanging this value requires a restart to take effect.",
);
pub static ADMIN_MATCHING_NAMESPACE_TASKQUEUE_TO_PARTITION_DISPATCH_RATE: Setting<f64, TaskQueue> =
    Setting::new(
        "admin.matchingnamespacetaskqueuetopartitiondispatchrate",
        || 1000.0,
        "AdminMatchingNamespaceTaskqueueToPartitionDispatchRate is the max qps of a task queue partition for a given namespace & task queue",
    );
pub static ADMIN_MATCHING_NAMESPACE_TO_PARTITION_DISPATCH_RATE: Setting<f64, Namespace> =
    Setting::new(
        "admin.matchingnamespacetopartitiondispatchrate",
        || 10000.0,
        "AdminMatchingNamespaceToPartitionDispatchRate is the max qps of any task queue partition for a given namespace",
    );
pub static MAX_LINKS_PER_COMPONENT: Setting<i64, Namespace> = Setting::new(
    "chasm.maxlinkspercomponent",
    || 2000,
    "MaxLinksPerComponent is the maximum number of links that can be attached to a single CHASM component (e.g. a standalone activity or standalone Nexus operation) across all start/attach calls.",
);
pub static TOTAL_LINKS_MAX_SIZE_PER_COMPONENT: Setting<i64, Namespace> = Setting::new(
    "chasm.totallinksmaxsizepercomponent",
    || 2097152,
    "TotalLinksMaxSizePerComponent is the maximum total size, in bytes, of all links that can be attached to a single CHASM component (e.g. a standalone activity or standalone Nexus operation) across all start/attach calls.\nLinks embedded in completion callbacks are not included; they count toward callback.totalMaxSizePerExecution instead.",
);
pub static DYNAMIC_CONFIG_SUBSCRIPTION_POLL_INTERVAL: Setting<Duration, Global> = Setting::new(
    "dynamicconfig.subscriptionpollinterval",
    || Duration::from_mins(1),
    "Poll interval for emulating subscriptions on non-subscribable Client.",
);
pub static ALLOW_DELETE_NAMESPACE_IF_NEXUS_ENDPOINT_TARGET: Setting<bool, Global> = Setting::new(
    "frontend.allowdeletenamespaceifnexusendpointtarget",
    || false,
    "If set to true (default is false), namespaces that are Nexus endpoint targets will be prevented from being deleted.",
);
pub static FRONTEND_ALLOWED_EXPERIMENTS: Setting<Vec<String>, Namespace> = Setting::structure(
    "frontend.allowedexperiments",
    Vec::new,
    "FrontendAllowedExperiments is a list of experiment names that can be enabled via the temporal-experiment header for a specific namespace.",
);
pub static FRONTEND_BLOCK_OLD_VERSIONING_POLLERS: Setting<bool, Namespace> = Setting::new(
    "frontend.blockoldversioningpollers",
    || false,
    "FrontendBlockOldVersioningPollers prevents workers using deprecated worker versioning options from polling.",
);
pub static FRONTEND_CALLBACK_HEADER_MAX_SIZE: Setting<i64, Namespace> = Setting::new(
    "frontend.callbackheadermaxlength",
    || 8192,
    "FrontendCallbackHeaderMaxSize is the maximum accumulated size of callback header keys and values",
);
pub static FRONTEND_CALLBACK_URL_MAX_LENGTH: Setting<i64, Namespace> = Setting::new(
    "frontend.callbackurlmaxlength",
    || 1000,
    "FrontendCallbackURLMaxLength is the maximum length of callback URL",
);
pub static FRONTEND_CONTEXT_METADATA_SET_TRAILER: Setting<bool, Global> = Setting::new(
    "frontend.contextmetadatasettrailer",
    || false,
    "FrontendContextMetadataSetTrailer controls whether frontend gRPC handlers emit context metadata in response trailers. This is read when constructing the frontend ContextMetadataInterceptor.",
);
pub static DELETE_NAMESPACE_CONCURRENT_DELETE_EXECUTIONS_ACTIVITIES: Setting<i64, Global> =
    Setting::new(
        "frontend.deletenamespaceconcurrentdeleteexecutionsactivities",
        || 4,
        "DeleteNamespaceConcurrentDeleteExecutionsActivities is a number of concurrent delete executions activities.\nMust be not greater than 256 and number of worker cores in the cluster.\nDefault is 4. Read once before delete of specified namespace is started.",
    );
pub static DELETE_NAMESPACE_DELETE_ACTIVITY_RPS: Setting<i64, Global> = Setting::new(
    "frontend.deletenamespacedeleteactivityrps",
    || 100,
    "DeleteNamespaceDeleteActivityRPS is an RPS per every parallel delete executions activity.\nTotal RPS is equal to DeleteNamespaceDeleteActivityRPS * DeleteNamespaceConcurrentDeleteExecutionsActivities.\nDefault value is 100. Despite starting with 'frontend.' this setting is used by a worker and can be changed while namespace is deleted.",
);
pub static DELETE_NAMESPACE_PAGE_SIZE: Setting<i64, Global> = Setting::new(
    "frontend.deletenamespacedeletepagesize",
    || 1000,
    "DeleteNamespacePageSize is a page size to read executions from visibility for delete executions activity.\nDefault value is 1000. Read once before delete of specified namespace is started.",
);
pub static DELETE_NAMESPACE_NAMESPACE_DELETE_DELAY: Setting<Duration, Global> = Setting::new(
    "frontend.deletenamespacenamespacedeletedelay",
    || Duration::ZERO,
    "DeleteNamespaceNamespaceDeleteDelay is a duration for how long namespace stays in database\nafter all namespace resources (i.e. workflow executions) are deleted.\nDefault is 0, means, namespace will be deleted immediately.",
);
pub static DELETE_NAMESPACE_PAGES_PER_EXECUTION: Setting<i64, Global> = Setting::new(
    "frontend.deletenamespacepagesperexecution",
    || 256,
    "DeleteNamespacePagesPerExecution is a number of pages before returning ContinueAsNew from delete executions activity.\nDefault value is 256. Read once before delete of specified namespace is started.",
);
pub static DELETE_NAMESPACE_USE_CHASM_DELETE_EXECUTION: Setting<bool, Global> = Setting::new(
    "frontend.deletenamespaceusechasmdeleteexecution",
    || false,
    "DeleteNamespaceUseChasmDeleteExecution controls whether the delete namespace workflow uses the\nDeleteExecution history service API (CHASM engine path) for non-workflow CHASM executions, instead\nof ForceDeleteWorkflowExecution. Only enable after all history and worker services have been upgraded\nto a version that supports the DeleteExecution API.",
);
pub static FRONTEND_DISABLED_SCHEDULE_VALIDATIONS: Setting<Vec<String>, Namespace> =
    Setting::structure(
        "frontend.disabledschedulevalidations",
        Vec::new,
        "FrontendDisabledScheduleValidations is a list of schedule validation names that should log and continue instead of rejecting the request for a specific namespace. Valid values: versioning-override, scheduler-duration, scheduler-overlap-policy, scheduler-timestamp, scheduler-remaining-actions, scheduler-exclude-calendar. Disabling scheduler-exclude-calendar re-exposes frontend compile of unbounded exclude ranges.",
    );
pub static DISABLE_LIST_VISIBILITY_BY_FILTER: Setting<bool, Namespace> = Setting::new(
    "frontend.disablelistvisibilitybyfilter",
    || false,
    "DisableListVisibilityByFilter is config to disable list open/close workflow using filter",
);
pub static FRONTEND_ENABLE_BATCHER: Setting<bool, Namespace> = Setting::new(
    "frontend.enablebatcher",
    || true,
    "FrontendEnableBatcher enables batcher-related RPCs in the frontend",
);
pub static FRONTEND_ENABLE_BATCH_OPERATIONS_FOR_STANDALONE_ACTIVITIES: Setting<bool, Namespace> =
    Setting::new(
        "frontend.enablebatchoperationsforstandaloneactivities",
        || false,
        "FrontendEnableBatchOperationsForStandaloneActivities controls whether the frontend accepts the batch cancel, terminate, and delete standalone activity operation fields",
    );
pub static FRONTEND_ENABLE_BATCH_OPERATIONS_FOR_STANDALONE_NEXUS_OPERATIONS: Setting<
    bool,
    Namespace,
> = Setting::new(
    "frontend.enablebatchoperationsforstandalonenexusoperations",
    || false,
    "FrontendEnableBatchOperationsForStandaloneNexusOperations controls whether the frontend accepts the batch cancel, terminate, and delete standalone Nexus operation fields",
);
pub static ENABLE_CANCEL_WORKER_POLLS_ON_SHUTDOWN: Setting<bool, Namespace> = Setting::new(
    "frontend.enablecancelworkerpollsonshutdown",
    || true,
    "EnableCancelWorkerPollsOnShutdown enables eager cancellation of outstanding polls when a worker shuts down.\n\t\tWhen enabled, ShutdownWorker will cancel all outstanding polls for the worker before processing,\n\t\tpreventing task orphaning that can occur if tasks are dispatched to a shutting-down worker.",
);
pub static ENABLE_ELASTICSEARCH_NAMESPACE_SEARCH_ATTRIBUTE_ALIASES: Setting<bool, Global> =
    Setting::new(
        "frontend.enableelasticsearchnamespacesearchattributealiases",
        || false,
        "EnableElasticsearchNamespaceSearchAttributeAliases makes AddSearchAttributes register custom search\nattributes of an Elasticsearch visibility store as namespace aliases of pre-allocated fields (eg: Keyword01),\nlike SQL visibility stores, instead of adding them to the index mapping and cluster metadata. Namespace aliases\nare replicated, so only enable it once every cluster sharing global namespaces with this one runs a version that\nsupports namespace aliases, and its history service has added the pre-allocated fields to the Elasticsearch index\nmapping at startup.",
    );
pub static ENABLE_MATCHING_FAN_OUT_FOR_POLL_CANCELLATION: Setting<bool, Namespace> = Setting::new(
    "frontend.enablematchingfanoutforpollcancellation",
    || true,
    "EnableMatchingFanOutForPollCancellation controls where poll cancellation fan-out happens.\n\t\tWhen enabled, frontend sends root partition only; matching fans out to all partitions.\n\t\tWhen disabled, frontend iterates partitions; matching handles each partition locally.",
);
pub static ENABLE_MULTI_SESSION_WORKERS: Setting<bool, Namespace> = Setting::new(
    "frontend.enablemultisessionworkers",
    || false,
    "EnableMultiSessionWorkers allows workflow and activity polls with multi-session worker options.",
);
pub static ENABLE_NAMESPACE_SOFT_DELETE: Setting<bool, Global> = Setting::new(
    "frontend.enablenamespacesoftdelete",
    || false,
    "EnableNamespaceSoftDelete enables the SoftDeleteNamespace API. History discards the tasks of a\nsoft-deleted namespace, and only RestoreNamespace regenerates them, so keep this off until restore\nis available.",
);
pub static ENABLE_PRINCIPAL_HEADER: Setting<bool, Namespace> = Setting::new(
    "frontend.enableprincipalheader",
    || true,
    "EnablePrincipalHeader controls whether the authorization interceptor sets the authenticated principal\nidentity as gRPC headers, which are propagated to internal services. Disabling it also disables\nEnablePrincipalPropagation and EnableStandaloneActivityPrincipalPropagation.",
);
pub static ENABLE_PRINCIPAL_PROPAGATION: Setting<bool, Namespace> = Setting::new(
    "frontend.enableprincipalpropagation",
    || false,
    "EnablePrincipalPropagation controls whether the authenticated principal identity is propagated to\nworkflow history, recorded on standalone Nexus operations, and propagated on outbound Nexus operation\ninvocations. Requires EnablePrincipalHeader.",
);
pub static FRONTEND_ENABLE_SCHEDULES: Setting<bool, Namespace> = Setting::new(
    "frontend.enableschedules",
    || true,
    "FrontendEnableSchedules enables schedule-related RPCs in the frontend",
);
pub static ENABLE_SERVER_VERSION_CHECK: Setting<bool, Global> = Setting::new(
    "frontend.enableserverversioncheck",
    || true,
    "EnableServerVersionCheck is a flag that controls whether or not periodic version checking is enabled",
);
pub static ENABLE_SINGLE_SESSION_WORKERS: Setting<bool, Namespace> = Setting::new(
    "frontend.enablesinglesessionworkers",
    || false,
    "EnableSingleSessionWorkers allows workflow and activity polls with single-session worker options.",
);
pub static ENABLE_STANDALONE_ACTIVITY_PRINCIPAL_PROPAGATION: Setting<bool, Namespace> =
    Setting::new(
        "frontend.enablestandaloneactivityprincipalpropagation",
        || true,
        "EnableStandaloneActivityPrincipalPropagation controls whether the authenticated principal identity is recorded\nin standalone activity execution state. Requires EnablePrincipalHeader.",
    );
pub static ENABLE_TOKEN_NAMESPACE_ENFORCEMENT: Setting<bool, Global> = Setting::new(
    "frontend.enabletokennamespaceenforcement",
    || true,
    "EnableTokenNamespaceEnforcement enables enforcement that namespace in completion token matches namespace of the request",
);
pub static FRONTEND_ENABLE_UPDATE_WORKFLOW_EXECUTION: Setting<bool, Namespace> = Setting::new(
    "frontend.enableupdateworkflowexecution",
    || true,
    "FrontendEnableUpdateWorkflowExecution enables UpdateWorkflowExecution API in the frontend.",
);
pub static FRONTEND_ENABLE_UPDATE_WORKFLOW_EXECUTION_ASYNC_ACCEPTED: Setting<bool, Namespace> =
    Setting::new(
        "frontend.enableupdateworkflowexecutionasyncaccepted",
        || true,
        "FrontendEnableUpdateWorkflowExecutionAsyncAccepted enables the UpdateWorkflowExecution API\nto allow waiting on the \"Accepted\" lifecycle stage.",
    );
pub static EXPOSE_AUTHORIZER_ERRORS: Setting<bool, Global> = Setting::new(
    "frontend.exposeauthorizererrors",
    || false,
    "ExposeAuthorizerErrors controls whether the frontend authorization interceptor will pass through errors returned by\nthe Authorizer component. If false, a generic PermissionDenied error without details will be returned. Default false.",
);
pub static FRONTEND_GLOBAL_INTERNAL_PER_NS_MAX_CONCURRENT_LONG_RUNNING_REQUESTS: Setting<
    i64,
    Namespace,
> = Setting::new(
    "frontend.globalinternalpernsnamespacecount",
    || 0,
    "FrontendGlobalInternalPerNSMaxConcurrentLongRunningRequests limits concurrent internal per-namespace task-queue\npolls across all frontend instances in the cluster, for a given namespace, per API method. If this is set to 0\n(the default), then it is ignored and frontend.internalPerNSNamespaceCount is used.",
);
pub static FRONTEND_GLOBAL_MAX_CONCURRENT_LONG_RUNNING_REQUESTS: Setting<i64, Namespace> =
    Setting::new(
        "frontend.globalnamespacecount",
        || 0,
        "FrontendGlobalMaxConcurrentLongRunningRequests limits concurrent long-running requests across all frontend\ninstances in the cluster, for a given namespace, per-API method. If this is set to 0 (the default), then it is\nignored. The name 'frontend.globalNamespaceCount' is kept for consistency with the per-instance limit name,\n'frontend.namespaceCount'.",
    );
pub static FRONTEND_GLOBAL_NAMESPACE_RPS: Setting<i64, Namespace> = Setting::new(
    "frontend.globalnamespacerps",
    || 0,
    "FrontendGlobalNamespaceRPS is namespace rate limit per second for the whole cluster.\nThe limit is evenly distributed among available frontend service instances.\nIf this is set, it overwrites per instance limit \"frontend.namespaceRPS\".",
);
pub static FRONTEND_GLOBAL_NAMESPACE_NAMESPACE_REPLICATION_INDUCING_AP_IS_RPS: Setting<
    i64,
    Namespace,
> = Setting::new(
    "frontend.globalnamespacerps.namespacereplicationinducingapis",
    || 10,
    "FrontendGlobalNamespaceNamespaceReplicationInducingAPIsRPS is a cluster global, per namespace RPS limit for\nnamespace replication inducing APIs (e.g. RegisterNamespace, UpdateNamespace, UpdateWorkerBuildIdCompatibility).\nThe limit is evenly distributed among available frontend service instances.\nIf this is set, it overwrites the per instance limit configured with\n\"frontend.namespaceRPS.namespaceReplicationInducingAPIs\".\nThis config is EXPERIMENTAL and may be changed or removed in a later release.",
);
pub static FRONTEND_GLOBAL_NAMESPACE_VISIBILITY_RPS: Setting<i64, Namespace> = Setting::new(
    "frontend.globalnamespacerps.visibility",
    || 0,
    "FrontendGlobalNamespaceVisibilityRPS is workflow namespace rate limit per second for the whole cluster for visibility API.\nThe limit is evenly distributed among available frontend service instances.\nIf this is set, it overwrites per instance limit \"frontend.namespaceRPS.visibility\".\nThis config is EXPERIMENTAL and may be changed or removed in a later release.",
);
pub static FRONTEND_GLOBAL_WORKER_DEPLOYMENT_READ_BURST_RATIO: Setting<f64, Namespace> =
    Setting::new(
        "frontend.globalnamespaceworkerdeploymentreadburstratio",
        || 10.0,
        "FrontendGlobalWorkerDeploymentReadBurstRatio is the burst limit for Worker Deployment Read APIs (DescribeWorkerDeployment, DescribeWorkerDeploymentVersion) as a ratio of FrontendGlobalWorkerDeploymentReadRPS. The RPS used here is the effective per-instance RPS after distributing the global limit among available frontend service instances. The value must be 1 or higher.",
    );
pub static FRONTEND_GLOBAL_WORKER_DEPLOYMENT_READ_RPS: Setting<i64, Namespace> = Setting::new(
    "frontend.globalnamespaceworkerdeploymentreadrps",
    || 50,
    "FrontendGlobalWorkerDeploymentReadRPS is the global, per-namespace rate limit for Worker Deployment Read APIs (DescribeWorkerDeployment, DescribeWorkerDeploymentVersion). The limit is evenly distributed among available frontend service instances.",
);
pub static FRONTEND_GLOBAL_RPS: Setting<i64, Global> = Setting::new(
    "frontend.globalrps",
    || 0,
    "FrontendGlobalRPS is workflow rate limit per second for the whole cluster",
);
pub static HISTORY_HOST_ERROR_PERCENTAGE: Setting<f64, Global> = Setting::new(
    "frontend.historyhosterrorpercentage",
    || 0.5,
    "HistoryHostErrorPercentage is the proportion of hosts that are unhealthy through observation external to the host and internal host health checks",
);
pub static FRONTEND_HISTORY_MAX_PAGE_SIZE: Setting<i64, Namespace> = Setting::new(
    "frontend.historymaxpagesize",
    || 256,
    "FrontendHistoryMaxPageSize is default max size for GetWorkflowExecutionHistory in one page",
);
pub static FRONTEND_HTTP_ALLOWED_HOSTS: Setting<Regex, Global> = Setting::with_converter(
    "frontend.httpallowedhosts",
    convert::wildcard_list,
    convert::match_anything,
    "HTTP API Requests with a \"Host\" header matching the allowed hosts will be processed, otherwise rejected.\nWildcards (*) are expanded to allow any substring. By default any Host header is allowed.\nConcrete type should be list of strings.",
);
pub static FRONTEND_INTERNAL_PER_NS_MAX_CONCURRENT_LONG_RUNNING_REQUESTS_PER_INSTANCE: Setting<
    i64,
    Namespace,
> = Setting::new(
    "frontend.internalpernsnamespacecount",
    || 1200,
    "FrontendInternalPerNSMaxConcurrentLongRunningRequestsPerInstance limits concurrent PollWorkflowTaskQueue,\nPollActivityTaskQueue, and PollNexusTaskQueue requests whose task queue is an internal per-namespace queue\n(temporal-sys-per-ns-* and temporal-sys-worker-controller-per-ns-tq). The limit is per frontend instance, per\nnamespace, per API method, and is independent of frontend.namespaceCount. Sticky workflow polls are classified by\nTaskQueue.NormalName. This value is ignored if FrontendGlobalInternalPerNSMaxConcurrentLongRunningRequests is\ngreater than zero. Warning: setting this to zero rejects all such polls. Requests are only throttled when the\nlimit is exceeded, not when it is only reached.",
);
pub static KEEP_ALIVE_MAX_CONNECTION_AGE: Setting<Duration, Global> = Setting::new(
    "frontend.keepalivemaxconnectionage",
    || Duration::from_mins(5),
    "KeepAliveMaxConnectionAge is a duration for the maximum amount of time a\nconnection may exist before it will be closed by sending a GoAway. A\nrandom jitter of +/-10% will be added to MaxConnectionAge to spread out\nconnection storms.",
);
pub static KEEP_ALIVE_MAX_CONNECTION_AGE_GRACE: Setting<Duration, Global> = Setting::new(
    "frontend.keepalivemaxconnectionagegrace",
    || Duration::from_secs(70),
    "KeepAliveMaxConnectionAgeGrace is an additive period after MaxConnectionAge after\nwhich the connection will be forcibly closed.",
);
pub static KEEP_ALIVE_MAX_CONNECTION_IDLE: Setting<Duration, Global> = Setting::new(
    "frontend.keepalivemaxconnectionidle",
    || Duration::from_mins(2),
    "KeepAliveMaxConnectionIdle is a duration for the amount of time after which an\nidle connection would be closed by sending a GoAway. Idleness duration is\ndefined since the most recent time the number of outstanding RPCs became\nzero or the connection establishment.",
);
pub static KEEP_ALIVE_MIN_TIME: Setting<Duration, Global> = Setting::new(
    "frontend.keepalivemintime",
    || Duration::from_secs(10),
    "KeepAliveMinTime is the minimum amount of time a client should wait before sending a keepalive ping.",
);
pub static KEEP_ALIVE_PERMIT_WITHOUT_STREAM: Setting<bool, Global> = Setting::new(
    "frontend.keepalivepermitwithoutstream",
    || true,
    "KeepAlivePermitWithoutStream If true, server allows keepalive pings even when there are no active\nstreams(RPCs). If false, and client sends ping when there are no active\nstreams, server will send GOAWAY and close the connection.",
);
pub static KEEP_ALIVE_TIME: Setting<Duration, Global> = Setting::new(
    "frontend.keepalivetime",
    || Duration::from_mins(1),
    "KeepAliveTime After a duration of this time if the server doesn't see any activity it\npings the client to see if the transport is still alive.\nIf set below 1s, a minimum value of 1s will be used instead.",
);
pub static KEEP_ALIVE_TIMEOUT: Setting<Duration, Global> = Setting::new(
    "frontend.keepalivetimeout",
    || Duration::from_secs(10),
    "KeepAliveTimeout After having pinged for keepalive check, the server waits for a duration\nof Timeout and if no activity is seen even after that the connection is closed.",
);
pub static FRONTEND_LINK_MAX_SIZE: Setting<i64, Namespace> = Setting::new(
    "frontend.linkmaxsize",
    || 4000,
    "Maximum size in bytes of temporal.api.common.v1.Link object in an API request.",
);
pub static LIST_WORKERS_ENABLED: Setting<bool, Namespace> = Setting::new(
    "frontend.listworkersenabled",
    || true,
    "Deprecated: no longer honored. ListWorkers and DescribeWorker are always enabled.",
);
pub static FRONTEND_MASK_INTERNAL_ERROR_DETAILS: Setting<bool, Namespace> = Setting::new(
    "frontend.maskinternalerrordetails",
    || true,
    "MaskInternalOrUnknownErrors is whether to replace internal/unknown errors with default error",
);
pub static FRONTEND_MAX_BAD_BINARIES: Setting<i64, Namespace> = Setting::new(
    "frontend.maxbadbinaries",
    || 10,
    "FrontendMaxBadBinaries is the max number of bad binaries in namespace config",
);
pub static FRONTEND_MAX_CONCURRENT_ADMIN_BATCH_OPERATION: Setting<i64, Global> = Setting::new(
    "frontend.maxconcurrentadminbatchoperation",
    || 10,
    "FrontendMaxConcurrentAdminBatchOperation is the max concurrent admin batch operation job count. Admin batch operations only run in the temporal-system namespace.",
);
pub static FRONTEND_MAX_CONCURRENT_ADMIN_BATCH_OPERATION_PER_NAMESPACE: Setting<i64, Namespace> =
    Setting::new(
        "frontend.maxconcurrentadminbatchoperationpernamespace",
        || 1,
        "Deprecated: no longer honored. Use frontend.MaxConcurrentAdminBatchOperation instead.",
    );
pub static FRONTEND_MAX_CONCURRENT_BATCH_OPERATION_PER_NAMESPACE: Setting<i64, Namespace> =
    Setting::new(
        "frontend.maxconcurrentbatchoperationpernamespace",
        || 1,
        "FrontendMaxConcurrentBatchOperationPerNamespace is the max concurrent batch operation job count per namespace",
    );
pub static FRONTEND_MAX_EXECUTION_COUNT_BATCH_OPERATION_PER_NAMESPACE: Setting<i64, Namespace> =
    Setting::new(
        "frontend.maxexecutioncountbatchoperationpernamespace",
        || 1000,
        "FrontendMaxExecutionCountBatchOperationPerNamespace is the max execution count batch operation supports per namespace",
    );
pub static FRONTEND_MAX_LINKS_PER_REQUEST: Setting<i64, Namespace> = Setting::new(
    "frontend.maxlinksperrequest",
    || 10,
    "Maximum number of links allowed to be attached via a single API request.",
);
pub static MAX_WORKFLOW_RULES_PER_NAMESPACE: Setting<i64, Namespace> = Setting::new(
    "frontend.maxworkflowrulespernamespace",
    || 10,
    "Maximum number of workflow rules in a given namespace",
);
pub static FRONTEND_MAX_NAMESPACE_BURST_RATIO_PER_INSTANCE: Setting<f64, Namespace> = Setting::new(
    "frontend.namespaceburstratio",
    || 2.0,
    "FrontendMaxNamespaceBurstRatioPerInstance is workflow namespace burst limit as a ratio of namespace RPS. The RPS\nused here will be the effective RPS from global and per-instance limits. The value must be 1 or higher.",
);
pub static FRONTEND_MAX_NAMESPACE_NAMESPACE_REPLICATION_INDUCING_AP_IS_BURST_RATIO_PER_INSTANCE:
    Setting<f64, Namespace> = Setting::new(
    "frontend.namespaceburstratio.namespacereplicationinducingapis",
    || 10.0,
    "FrontendMaxNamespaceNamespaceReplicationInducingAPIsBurstRatioPerInstance is a per host/per namespace burst limit for\nnamespace replication inducing APIs (e.g. RegisterNamespace, UpdateNamespace, UpdateWorkerBuildIdCompatibility)\nas a ratio of namespace ReplicationInducingAPIs RPS. The RPS used here will be the effective RPS from global and\nper-instance limits. This config is EXPERIMENTAL and may be changed or removed in a later release. The value must\nbe 1 or higher.",
);
pub static FRONTEND_MAX_NAMESPACE_VISIBILITY_BURST_RATIO_PER_INSTANCE: Setting<f64, Namespace> =
    Setting::new(
        "frontend.namespaceburstratio.visibility",
        || 1.0,
        "FrontendMaxNamespaceVisibilityBurstRatioPerInstance is namespace burst limit for visibility APIs as a ratio of\nnamespace visibility RPS. The RPS used here will be the effective RPS from global and per-instance limits. This\nconfig is EXPERIMENTAL and may be changed or removed in a later release. The value must be 1 or higher.",
    );
pub static FRONTEND_MAX_CONCURRENT_LONG_RUNNING_REQUESTS_PER_INSTANCE: Setting<i64, Namespace> =
    Setting::new(
        "frontend.namespacecount",
        || 1200,
        "FrontendMaxConcurrentLongRunningRequestsPerInstance limits concurrent long-running requests per-instance,\nper-API. Example requests include long-poll requests, and 'Query' requests (which need to wait for WFTs). The\nlimit is applied individually to each API method. This value is ignored if\nFrontendGlobalMaxConcurrentLongRunningRequests is greater than zero. Warning: setting this to zero will cause all\nlong-running requests to fail. The name 'frontend.namespaceCount' is kept for backwards compatibility with\nexisting deployments even though it is a bit of a misnomer. This does not limit the number of namespaces; it is a\nper-_namespace_ limit on the _count_ of long-running requests. Requests are only throttled when the limit is\nexceeded, not when it is only reached.",
    );
pub static NAMESPACE_RESTORE_CONVERGENCE_WAIT: Setting<Duration, Global> = Setting::new(
    "frontend.namespacerestoreconvergencewait",
    || Duration::from_secs(5),
    "NamespaceRestoreConvergenceWait is how long RestoreNamespace waits for every cluster in the\nnamespace's replication config to apply the restore before it returns UNAVAILABLE.",
);
pub static FRONTEND_MAX_NAMESPACE_RPS_PER_INSTANCE: Setting<i64, Namespace> = Setting::new(
    "frontend.namespacerps",
    || 2400,
    "FrontendMaxNamespaceRPSPerInstance is workflow namespace rate limit per second",
);
pub static FRONTEND_MAX_NAMESPACE_NAMESPACE_REPLICATION_INDUCING_AP_IS_RPS_PER_INSTANCE: Setting<
    i64,
    Namespace,
> = Setting::new(
    "frontend.namespacerps.namespacereplicationinducingapis",
    || 1,
    "FrontendMaxNamespaceNamespaceReplicationInducingAPIsRPSPerInstance is a per host/per namespace RPS limit for\nnamespace replication inducing APIs (e.g. RegisterNamespace, UpdateNamespace, UpdateWorkerBuildIdCompatibility).\nThis config is EXPERIMENTAL and may be changed or removed in a later release.",
);
pub static FRONTEND_MAX_NAMESPACE_VISIBILITY_RPS_PER_INSTANCE: Setting<i64, Namespace> =
    Setting::new(
        "frontend.namespacerps.visibility",
        || 10,
        "FrontendMaxNamespaceVisibilityRPSPerInstance is namespace rate limit per second for visibility APIs.\nThis config is EXPERIMENTAL and may be changed or removed in a later release.",
    );
pub static FRONTEND_NEXUS_ENFORCE_JWT_AUDIENCE: Setting<bool, Global> = Setting::new(
    "frontend.nexusenforcejwtaudience",
    || false,
    "Controls whether the frontend Nexus HTTP handlers verify the \"aud\" claim of an inbound JWT bearer token against\nthe server's expected audience. When true, requests whose token audience does not match fail claim extraction and are\nrejected the same way as any other invalid token: Nexus operation requests fail as unauthenticated (HTTP 401), and Nexus\ncompletion requests currently fail with an internal error (HTTP 500). Has no effect unless a JWT audience is configured (authorization.audience or a custom JWTAudienceMapper) and the claim mapper\nhonors AuthInfo.Audience, as the default JWT claim mapper does. Requests without an Authorization header are unaffected.\nWhen enabling, keep this setting consistent across connected clusters: forwarded Nexus requests carry the original caller's\ntoken and are checked again by the receiving cluster.",
);
pub static FRONTEND_NEXUS_FORWARD_REQUEST_USE_ENDPOINT_DISPATCH: Setting<bool, Global> =
    Setting::new(
        "frontend.nexusforwardrequestuseendpointdispatch",
        || false,
        "!EXPERIMENTAL! NB: This config will be removed in a future release. Controls whether to use Nexus\ntask dispatch by endpoint URLs for forwarded Nexus requests. If set to true, forwarded requests will use the same\ndispatch type (by endpoint or by namespace + task queue) as the original request. If false, dispatch by namespace + task\nqueue will always be used for forwarded requests. Defaults to false because Nexus endpoints do not support replication,\nso forwarding by endpoint ID will not work out of the box.",
    );
pub static FRONTEND_NEXUS_REQUEST_HEADERS_BLACKLIST: Setting<Regex, Global> =
    Setting::with_converter(
        "frontend.nexusrequestheadersblacklist",
        convert::wildcard_list,
        converters::default_nexus_request_headers_blacklist,
        "Nexus request headers to be removed before being sent to a user handler. Wildcards (*) are expanded to\nallow any substring. By default headers that are meant for internal use are disallowed. Concrete type should be list of\nstrings.",
    );
pub static FRONTEND_OMIT_BATCH_OPERATION_EXECUTIONS_IN_MEMO: Setting<bool, Global> = Setting::new(
    "frontend.omitbatchoperationexecutionsinmemo",
    || false,
    "FrontendOmitBatchOperationExecutionsInMemo stops copying a batch's explicit execution list into its memo.\nKeep it off while older frontends, which read the list from the memo, may serve DescribeBatchOperation.",
);
pub static FRONTEND_PEER_HEALTH_CHECK_ENABLED: Setting<bool, Global> = Setting::new(
    "frontend.peerhealthcheckenabled",
    || false,
    "FrontendPeerHealthCheckEnabled enables the frontend peer health checker, which probes History and Matching hosts",
);
pub static FRONTEND_PEER_HEALTH_CHECK_SETTINGS: Setting<PeerHealthCheckSettings, Global> =
    Setting::structure(
        "frontend.peerhealthchecksettings",
        || PeerHealthCheckSettings {
            interval: Duration::from_secs(30),
            probe_timeout: Duration::from_secs(5),
            sample_percentage: 0.5,
            failure_threshold: 0.5,
            min_failed_hosts: 2,
        },
        "FrontendPeerHealthCheckSettings tunes the frontend peer health checker. Unset fields keep their defaults.\nSee PeerHealthCheckSettings comments for details.",
    );
pub static FRONTEND_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS: Setting<
    DynamicRateLimitingParams,
    Global,
> = Setting::structure(
    "frontend.persistencedynamicratelimitingparams",
    || DynamicRateLimitingParams {
        refresh_interval: Duration::from_secs(10),
        rate_backoff_step_size: 0.3,
        rate_increase_step_size: 0.1,
        rate_multi_min: 0.8,
        rate_multi_max: 1.0,
        ..Default::default()
    },
    "FrontendPersistenceDynamicRateLimitingParams is a struct that contains all adjustable dynamic rate limiting params.\nFields: Enabled, RefreshInterval, LatencyThreshold, ErrorThreshold, RateBackoffStepSize, RateIncreaseStepSize, RateMultiMin, RateMultiMax.\nSee DynamicRateLimitingParams comments for more details.",
);
pub static FRONTEND_PERSISTENCE_GLOBAL_MAX_QPS: Setting<i64, Global> = Setting::new(
    "frontend.persistenceglobalmaxqps",
    || 0,
    "FrontendPersistenceGlobalMaxQPS is the max qps frontend cluster can query DB",
);
pub static FRONTEND_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS: Setting<i64, Namespace> = Setting::new(
    "frontend.persistenceglobalnamespacemaxqps",
    || 0,
    "FrontendPersistenceGlobalNamespaceMaxQPS is the max qps each namespace in frontend cluster can query DB",
);
pub static FRONTEND_PERSISTENCE_MAX_QPS: Setting<i64, Global> = Setting::new(
    "frontend.persistencemaxqps",
    || 2000,
    "FrontendPersistenceMaxQPS is the max qps frontend host can query DB",
);
pub static FRONTEND_PERSISTENCE_NAMESPACE_MAX_QPS: Setting<i64, Namespace> = Setting::new(
    "frontend.persistencenamespacemaxqps",
    || 0,
    "FrontendPersistenceNamespaceMaxQPS is the max qps each namespace on frontend host can query DB",
);
pub static POLLER_AUTOSCALING_AUTO_ENROLL: Setting<bool, Namespace> = Setting::new(
    "frontend.pollerautoscalingautoenroll",
    || false,
    "When true, workers should use poller autoscaling by default unless explicitly configured otherwise.",
);
pub static REACHABILITY_QUERY_SET_DURATION_SINCE_DEFAULT: Setting<Duration, Global> = Setting::new(
    "frontend.reachabilityquerysetdurationsincedefault",
    || Duration::from_mins(5),
    "ReachabilityQuerySetDurationSinceDefault is the minimum period since a version set was demoted from being the\nqueue default before it is considered unreachable by new workflows.\nThis setting allows some propagation delay of versioning data for the reachability queries, which may happen for\nthe following reasons:\n1. There are no workflows currently marked as open in the visibility store but a worker for the demoted version\nis currently processing a task.\n2. There are delays in the visibility task processor (which is asynchronous).\n3. There's propagation delay of the versioning data between matching nodes.",
);
pub static FRONTEND_REJECT_NEXUS_SYSTEM_CALLBACK_HEADERS: Setting<bool, Namespace> = Setting::new(
    "frontend.rejectnexussystemcallbackheaders",
    || false,
    "Reject new temporal://system Nexus completion callbacks with user headers. This setting does not reject external callback headers. Temporal-Callback-Token, nexus-operation-token, and nexus-operation-id are exempt.",
);
pub static FRONTEND_RESOURCE_EXHAUSTED_RETRY_DELAY_FLOOR: Setting<Duration, Namespace> =
    Setting::new(
        "frontend.resourceexhaustedretrydelayfloor",
        || Duration::ZERO,
        "Minimum retry delay duration on ResourceExhausted errors from the frontend namespace RPS and\nconcurrency limiters. 0 disables the feature.",
    );
pub static FRONTEND_RPS: Setting<i64, Global> = Setting::new(
    "frontend.rps",
    || 2400,
    "FrontendRPS is workflow rate limit per second per-instance",
);
pub static FRONTEND_NAMESPACE_REPLICATION_INDUCING_AP_IS_RPS: Setting<i64, Global> = Setting::new(
    "frontend.rps.namespacereplicationinducingapis",
    || 20,
    "FrontendNamespaceReplicationInducingAPIsRPS limits the per second request rate for namespace replication inducing\nAPIs (e.g. RegisterNamespace, UpdateNamespace, UpdateWorkerBuildIdCompatibility).\nThis config is EXPERIMENTAL and may be changed or removed in a later release.",
);
pub static SEARCH_ATTRIBUTES_NUMBER_OF_KEYS_LIMIT: Setting<i64, Namespace> = Setting::new(
    "frontend.searchattributesnumberofkeyslimit",
    || 100,
    "SearchAttributesNumberOfKeysLimit is the limit of number of keys",
);
pub static SEARCH_ATTRIBUTES_SIZE_OF_VALUE_LIMIT: Setting<i64, Namespace> = Setting::new(
    "frontend.searchattributessizeofvaluelimit",
    || 2048,
    "SearchAttributesSizeOfValueLimit is the size limit of each value",
);
pub static SEARCH_ATTRIBUTES_TOTAL_SIZE_LIMIT: Setting<i64, Namespace> = Setting::new(
    "frontend.searchattributestotalsizelimit",
    || 40960,
    "SearchAttributesTotalSizeLimit is the size limit of the whole map",
);
pub static SEND_RAW_WORKFLOW_HISTORY: Setting<bool, Namespace> = Setting::new(
    "frontend.sendrawworkflowhistory",
    || false,
    "SendRawWorkflowHistory is whether to enable raw history retrieving",
);
pub static FRONTEND_SHUTDOWN_DRAIN_DURATION: Setting<Duration, Global> = Setting::new(
    "frontend.shutdowndrainduration",
    || Duration::ZERO,
    "FrontendShutdownDrainDuration is the duration of traffic drain during shutdown",
);
pub static FRONTEND_SHUTDOWN_FAIL_HEALTH_CHECK_DURATION: Setting<Duration, Global> = Setting::new(
    "frontend.shutdownfailhealthcheckduration",
    || Duration::ZERO,
    "FrontendShutdownFailHealthCheckDuration is the duration of shutdown failure detection",
);
pub static FRONTEND_STRIP_V2_SCHEDULE_INFO_MEMO: Setting<bool, Namespace> = Setting::new(
    "frontend.stripv2scheduleinfomemo",
    || true,
    "FrontendStripV2ScheduleInfoMemo removes the V1-internal ScheduleInfo memo key from V2 (CHASM) schedule\nentries in ListSchedules. V2 schedules migrated from V1 before the migration-side fix persisted that key in\ntheir user memo. Kill switch only: disabling it re-exposes the key for those schedules, but also stops hiding a\nuser memo key literally named ScheduleInfo on V2 schedules from ListSchedules.",
);
pub static FRONTEND_THROTTLED_LOG_RPS: Setting<i64, Global> = Setting::new(
    "frontend.throttledlogrps",
    || 20,
    "FrontendThrottledLogRPS is the rate limit on number of log messages emitted per second for throttled logger",
);
pub static VISIBILITY_ARCHIVAL_QUERY_MAX_PAGE_SIZE: Setting<i64, Global> = Setting::new(
    "frontend.visibilityarchivalquerymaxpagesize",
    || 10000,
    "VisibilityArchivalQueryMaxPageSize is the maximum page size for a visibility archival query",
);
pub static FRONTEND_VISIBILITY_MAX_PAGE_SIZE: Setting<i64, Namespace> = Setting::new(
    "frontend.visibilitymaxpagesize",
    || 1000,
    "FrontendVisibilityMaxPageSize is default max size for ListWorkflowExecutions in one page",
);
pub static WORKER_COMMANDS_ENABLED: Setting<bool, Namespace> = Setting::new(
    "frontend.workercommandsenabled",
    || true,
    "WorkerCommandsEnabled is a \"feature enable\" flag. It allows clients to send commands to the workers.",
);
pub static WORKER_HEARTBEATS_ENABLED: Setting<bool, Namespace> = Setting::new(
    "frontend.workerheartbeatsenabled",
    || true,
    "WorkerHeartbeatsEnabled is a \"feature enable\" flag. It allows workers to send periodic heartbeats to the server.",
);
pub static FRONTEND_ENABLE_WORKER_VERSIONING_DATA_AP_IS: Setting<bool, Namespace> = Setting::new(
    "frontend.workerversioningdataapis",
    || false,
    "FrontendEnableWorkerVersioningDataAPIs enables worker versioning data read / write APIs.",
);
pub static FRONTEND_ENABLE_WORKER_VERSIONING_RULE_AP_IS: Setting<bool, Namespace> = Setting::new(
    "frontend.workerversioningruleapis",
    || false,
    "FrontendEnableWorkerVersioningRuleAPIs enables worker versioning in workflow progress APIs.",
);
pub static FRONTEND_ENABLE_WORKER_VERSIONING_WORKFLOW_AP_IS: Setting<bool, Namespace> =
    Setting::new(
        "frontend.workerversioningworkflowapis",
        || true,
        "FrontendEnableWorkerVersioningWorkflowAPIs enables worker versioning in workflow progress APIs.",
    );
pub static WORKFLOW_PAUSE_ENABLED: Setting<bool, Namespace> = Setting::new(
    "frontend.workflowpauseenabled",
    || false,
    "WorkflowPauseEnabled is a \"feature enable\" flag. When enabled it allows clients to pause workflows.",
);
pub static WORKFLOW_RULES_AP_IS_ENABLED: Setting<bool, Namespace> = Setting::new(
    "frontend.workflowrulesapisenabled",
    || false,
    "WorkflowRulesAPIsEnabled is a \"feature enable\" flag. ",
);
pub static ACQUIRE_SHARD_CONCURRENCY: Setting<i64, Global> = Setting::new(
    "history.acquireshardconcurrency",
    || 10,
    "AcquireShardConcurrency is number of goroutines that can be used to acquire shards in the shard controller.",
);
pub static ACQUIRE_SHARD_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.acquireshardinterval",
    || Duration::from_mins(1),
    "AcquireShardInterval is interval that timer used to acquire shard",
);
pub static HISTORY_ALIGN_MEMBERSHIP_CHANGE: Setting<Duration, Global> = Setting::new(
    "history.alignmembershipchange",
    || Duration::ZERO,
    "HistoryAlignMembershipChange is a duration to align history's membership changes to.\nThis can help reduce effects of shard movement.",
);
pub static ALLOW_RESET_WITH_PENDING_CHILDREN: Setting<bool, Namespace> = Setting::new(
    "history.allowresetwithpendingchildren",
    || true,
    "Allows resetting of workflows with pending children when set to true",
);
pub static ARCHIVAL_BACKEND_MAX_RPS: Setting<f64, Global> = Setting::new(
    "history.archivalbackendmaxrps",
    || 10000.0,
    "ArchivalBackendMaxRPS is the maximum rate of requests per second to the archival backend",
);
pub static ARCHIVAL_PROCESSOR_ARCHIVE_DELAY: Setting<Duration, Global> = Setting::new(
    "history.archivalprocessorarchivedelay",
    || Duration::from_mins(5),
    "ArchivalProcessorArchiveDelay is the delay before archivalQueueProcessor starts to process archival tasks",
);
pub static ARCHIVAL_PROCESSOR_MAX_POLL_HOST_RPS: Setting<i64, Global> = Setting::new(
    "history.archivalprocessormaxpollhostrps",
    || 0,
    "ArchivalProcessorMaxPollHostRPS is max poll rate per second for all archivalQueueProcessor on a host",
);
pub static ARCHIVAL_PROCESSOR_MAX_POLL_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.archivalprocessormaxpollinterval",
    || Duration::from_mins(5),
    "ArchivalProcessorMaxPollInterval max poll interval for archivalQueueProcessor",
);
pub static ARCHIVAL_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.archivalprocessormaxpollintervaljittercoefficient",
        || 0.15,
        "ArchivalProcessorMaxPollIntervalJitterCoefficient is the max poll interval jitter coefficient",
    );
pub static ARCHIVAL_PROCESSOR_MAX_POLL_RPS: Setting<i64, Global> = Setting::new(
    "history.archivalprocessormaxpollrps",
    || 20,
    "ArchivalProcessorMaxPollRPS is max poll rate per second for archivalQueueProcessor",
);
pub static ARCHIVAL_PROCESSOR_POLL_BACKOFF_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.archivalprocessorpollbackoffinterval",
    || Duration::from_secs(5),
    "ArchivalProcessorPollBackoffInterval is the poll backoff interval if task redispatcher's size exceeds limit for\narchivalQueueProcessor",
);
pub static ARCHIVAL_PROCESSOR_SCHEDULER_WORKER_COUNT: Setting<i64, Global> = Setting::new(
    "history.archivalprocessorschedulerworkercount",
    || 512,
    "ArchivalProcessorSchedulerWorkerCount is the number of workers in the host level task scheduler for\narchivalQueueProcessor",
);
pub static ARCHIVAL_PROCESSOR_UPDATE_ACK_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.archivalprocessorupdateackinterval",
    || Duration::from_secs(30),
    "ArchivalProcessorUpdateAckInterval is update interval for archivalQueueProcessor",
);
pub static ARCHIVAL_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.archivalprocessorupdateackintervaljittercoefficient",
        || 0.15,
        "ArchivalProcessorUpdateAckIntervalJitterCoefficient is the update interval jitter coefficient",
    );
pub static ARCHIVAL_QUEUE_MAX_READER_COUNT: Setting<i64, Global> = Setting::new(
    "history.archivalqueuemaxreadercount",
    || 2,
    "ArchivalQueueMaxReaderCount is the max number of readers in one multi-cursor archival queue",
);
pub static ARCHIVAL_TASK_BATCH_SIZE: Setting<i64, Global> = Setting::new(
    "history.archivaltaskbatchsize",
    || 100,
    "ArchivalTaskBatchSize is batch size for archivalQueueProcessor",
);
pub static BUSINESS_ID_REUSE_BURST_RATIO: Setting<f64, Namespace> = Setting::new(
    "history.businessidreuseburstratio",
    || 1.0,
    "BusinessIDReuseBurstRatio is the burst-to-rate ratio for the per-(namespace, businessID, archetype)\nstart rate limiter. Burst = max(1, int(rps * ratio)). Default 1.0 (no burst above rate).",
);
pub static BUSINESS_ID_REUSE_LIMITER_CACHE_SIZE: Setting<i64, Global> = Setting::new(
    "history.businessidreuselimitercachesize",
    || 10000,
    "BusinessIDReuseLimiterCacheSize is the max number of per-(namespace, businessID, archetype) rate limiters\ncached on a single history shard. Requires service restart to take effect.",
);
pub static BUSINESS_ID_REUSE_LIMITER_CACHE_TTL: Setting<Duration, Global> = Setting::new(
    "history.businessidreuselimitercachettl",
    || Duration::from_mins(1),
    "BusinessIDReuseLimiterCacheTTL is the TTL for per-(namespace, businessID, archetype) rate limiter cache entries.\nRequires service restart to take effect.",
);
pub static BUSINESS_ID_REUSE_RATE: Setting<i64, Namespace> = Setting::new(
    "history.businessidreuserate",
    || 0,
    "BusinessIDReuseRate limits the rate of new execution creation per\n(namespace, businessID, archetype) tuple on a single history host. 0 = disabled (default).",
);
pub static HISTORY_CACHE_BACKGROUND_EVICT: Setting<CacheBackgroundEvictSettings, Global> =
    Setting::structure(
        "history.cachebackgroundevict",
        || CacheBackgroundEvictSettings {
            loop_interval: Duration::from_mins(1),
            max_entry_per_call: 1024,
            ..Default::default()
        },
        "HistoryCacheBackgroundEvict configures background processing to purge expired entries from the history cache.\nRequires service restart to take effect.",
    );
pub static HISTORY_CACHE_NON_USER_CONTEXT_LOCK_TIMEOUT: Setting<Duration, Global> = Setting::new(
    "history.cachenonusercontextlocktimeout",
    || Duration::from_millis(500),
    "HistoryCacheNonUserContextLockTimeout controls how long non-user call (callerType != API or Operator)\nwill wait on workflow lock acquisition. Requires service restart to take effect.",
);
pub static HISTORY_CACHE_SIZE_BASED_LIMIT: Setting<bool, Global> = Setting::new(
    "history.cachesizebasedlimit",
    || false,
    "HistoryCacheSizeBasedLimit if true, size of the history cache will be limited by HistoryCacheMaxSizeBytes\nand HistoryCacheHostLevelMaxSizeBytes. Otherwise, entry count in the history cache will be limited by\nHistoryCacheMaxSize and HistoryCacheHostLevelMaxSize. Requires service restart to take effect.",
);
pub static HISTORY_CACHE_TTL: Setting<Duration, Global> = Setting::new(
    "history.cachettl",
    || Duration::from_hours(1),
    "HistoryCacheTTL is TTL of history cache. Requires service restart to take effect.",
);
pub static CHASM_DLQ_SCHEDULED_PURE_TASK_ON_VALIDATION: Setting<bool, Namespace> = Setting::new(
    "history.chasmdlqscheduledpuretaskonvalidation",
    || false,
    "ChasmDLQScheduledPureTaskOnValidation controls whether scheduled CHASM pure tasks that remain valid\nafter successful execution are sent to DLQ instead of retried indefinitely. A pure task that is still\nvalid after execution would otherwise loop forever; enabling this flag detects that condition and\nterminates the task via DLQ. Immediate pure tasks are never affected by this setting.",
);
pub static CHASM_LOGICAL_TASK_COUNT_ALERT_THRESHOLD: Setting<i64, ChasmTaskType> = Setting::new(
    "history.chasmlogicaltaskcountalertthreshold",
    || 0,
    "ChasmLogicalTaskCountAlertThreshold overrides the number of logical CHASM tasks of one task type a single\nexecution may accumulate before chasm_logical_task_count and chasm_logical_task_count_exceeded are emitted.\nOnly applies to task types registered with chasm.WithTaskCountMetric. A value of 0 means not set, so the\nthreshold registered via chasm.WithTaskCountMetric applies. A negative value disables the metrics. The chasmTaskType constraint takes a task's fully qualified name,\ne.g. \"callback.invoke\".",
);
pub static CHASM_MAX_IN_MEMORY_PURE_TASKS: Setting<i64, Global> = Setting::new(
    "history.chasmmaxinmemorypuretasks",
    || 32,
    "ChasmMaxInMemoryPureTasks is the maximum number of physical pure tasks that can be held in memory for best effort task deletion.",
);
pub static CHASM_SCHEDULER_CREATION_ROLLOUT_PERCENT: Setting<i64, Namespace> = Setting::new(
    "history.chasmschedulercreationrolloutpercent",
    || 100,
    "CHASMSchedulerCreationRolloutPercent is the per-namespace percentage of new schedules that will be\ncreated on the CHASM (V2) implementation. This setting is only consulted when EnableCHASMSchedulerCreation is true and\nis re-evaluated on every CreateSchedule RPC.",
);
pub static CHASM_SCHEDULER_MIGRATION_ROLLOUT_PERCENT: Setting<i64, Namespace> = Setting::new(
    "history.chasmschedulermigrationrolloutpercent",
    || 0,
    "CHASMSchedulerMigrationRolloutPercent is the per-namespace percentage of V1 schedules that will be\nmigrated to the CHASM (V2) implementation This setting is only consulted when\nEnableCHASMSchedulerMigration is true. The decision is re-evaluated when a\nscheduler workflow starts or continues-as-new.",
);
pub static CHASM_STANDBY_TASK_DISCARD_DELAY: Setting<Duration, ChasmTaskType> = Setting::new(
    "history.chasmstandbytaskdiscarddelay",
    || Duration::from_hours(24),
    "ChasmStandbyTaskDiscardDelay is the amount of time standby cluster will wait\nbefore discarding a CHASM task. Configurable per RegistrableTask type (e.g. \"activity.dispatch\").\nThe default is intentionally much higher than the non CHASM standby discard delay because\ndiscarding a CHASM task can leave the execution in a stuck state after failover. Task types\nthat can be safely offloaded should be configured with a shorter delay.",
);
pub static HISTORY_CLIENT_OWNERSHIP_CACHING_ENABLED: Setting<bool, Global> = Setting::new(
    "history.clientownershipcachingenabled",
    || false,
    "HistoryClientOwnershipCachingEnabled configures if history clients try to cache\nshard ownership information, instead of checking membership for each request.\nOnly inspected when an instance first creates a history client, so changes\nto this require a restart to take effect.",
);
pub static HISTORY_CLIENT_OWNERSHIP_CACHING_STALE_TTL: Setting<Duration, Global> = Setting::new(
    "history.clientownershipcachingunusedttl",
    || Duration::from_secs(30),
    "HistoryClientOwnershipCachingStaleTTL, if non-zero, configures the TTL\nfor cached shard ownership entries after a membership update.\nShould be less than history.connectionCloseDelay so that connections are not\nclosed while still cached.",
);
pub static HISTORY_CONNECTION_CLOSE_DELAY: Setting<Duration, Global> = Setting::new(
    "history.connectionclosedelay",
    || Duration::from_mins(1),
    "HistoryConnectionCloseDelay delays closing a cached history connection after its host leaves\nthe membership ring, giving in-flight RPCs time to drain before the connection is closed.\nShould be greater than history.clientOwnershipCachingUnusedTTL so that connections are not closed\nwhile still cached.",
);
pub static DEFAULT_ACTIVITY_RETRY_POLICY: Setting<DefaultRetrySettings, Namespace> =
    Setting::structure(
        "history.defaultactivityretrypolicy",
        || DefaultRetrySettings {
            initial_interval: Duration::from_secs(1),
            maximum_interval_coefficient: 100.0,
            backoff_coefficient: 2.0,
            ..Default::default()
        },
        "DefaultActivityRetryPolicy represents the out-of-box retry policy for activities. It\napplies both when the user has not specified any RetryPolicy and, field by field, to fill\nin fields that are unset (or set to their zero value) in an explicit RetryPolicy",
    );
pub static DEFAULT_WORKFLOW_RETRY_POLICY: Setting<DefaultRetrySettings, Namespace> =
    Setting::structure(
        "history.defaultworkflowretrypolicy",
        || DefaultRetrySettings {
            initial_interval: Duration::from_secs(1),
            maximum_interval_coefficient: 100.0,
            backoff_coefficient: 2.0,
            ..Default::default()
        },
        "DefaultWorkflowRetryPolicy represents the out-of-box retry policy for unset fields\nwhere the user has set an explicit RetryPolicy, but not specified all the fields",
    );
pub static DEFAULT_WORKFLOW_TASK_TIMEOUT: Setting<Duration, Namespace> = Setting::new(
    "history.defaultworkflowtasktimeout",
    || Duration::from_secs(10),
    "DefaultWorkflowTaskTimeout for a workflow task",
);
pub static DISABLE_FETCH_RELOCATABLE_ATTRIBUTES_FROM_VISIBILITY: Setting<bool, Namespace> =
    Setting::new(
        "history.disablefetchrelocatableattributesfromvisibility",
        || false,
        "DisableFetchRelocatableAttributesFromVisibility disables fetching memo and search attributes from\nvisibility if they were removed from the mutable state",
    );
pub static DISCARD_SPECULATIVE_WORKFLOW_TASK_MAXIMUM_EVENTS_COUNT: Setting<i64, Global> =
    Setting::new(
        "history.discardspeculativeworkflowtaskmaximumeventscount",
        || 10,
        "If speculative workflow task shipped more than DiscardSpeculativeWorkflowTaskMaximumEventsCount events, it can't be discarded",
    );
pub static EMIT_IMMEDIATE_QUEUE_BACKLOG_AGE: Setting<bool, Global> = Setting::new(
    "history.emitimmediatequeuebacklogage",
    || true,
    "EmitImmediateQueueBacklogAge whether to emit shardinfo_immediate_queue_backlog_age, which reads\nthe oldest task of each immediate queue category that has a backlog",
);
pub static EMIT_REPLICATION_LIFECYCLE_EVENTS: Setting<bool, Global> = Setting::new(
    "history.emitreplicationlifecycleevents",
    || false,
    "EmitReplicationLifecycleEvents controls whether the history service emits ReplicationLifecycle wide events, including parent-child diagnostics. Cluster-level; default off.",
);
pub static EMIT_SHARD_LAG_LOG: Setting<bool, Global> = Setting::new(
    "history.emitshardlaglog",
    || false,
    "EmitShardLagLog whether emit the shard lag log",
);
pub static ENABLE_ASYNC_PARENT_WORKFLOW_RESEND: Setting<bool, Global> = Setting::new(
    "history.enableasyncparentworkflowresend",
    || false,
    "EnableAsyncParentWorkflowResend controls whether the standby child-to-parent completion\nverification resends the parent workflow in the background rather than inline, so the verifying task\nis not held for the duration of the cross-cluster sync.",
);
pub static ENABLE_BEST_EFFORT_DELETE_TASKS_ON_WORKFLOW_UPDATE: Setting<bool, Global> = Setting::new(
    "history.enablebesteffortdeletetasksonworkflowupdate",
    || false,
    "Enable deletion of requested history tasks (e.g., WFT timeout tasks) right after a successful UpdateWorkflowExecution.\n\t\tWARNING: Turning on this config can create a large number of tombstones in cassandra and degrade performance, use with caution.",
);
pub static ENABLE_CHASM: Setting<bool, Namespace> = Setting::new(
    "history.enablechasm",
    || true,
    "Use real chasm tree implementation instead of the noop one",
);
pub static ENABLE_CHASM_CALLBACKS: Setting<bool, Namespace> = Setting::new(
    "history.enablechasmcallbacks",
    || true,
    "Controls whether new callbacks are created using the CHASM implementation\ninstead of the previous HSM backed implementation.",
);
pub static ENABLE_CHASM_REQUEST_ID_DATA_NODE: Setting<bool, Namespace> = Setting::new(
    "history.enablechasmrequestiddatanode",
    || true,
    "EnableChasmRequestIDDataNode enables recording request IDs in CHASM updates in the request IDs data node.",
);
pub static ENABLE_CHASM_SCHEDULER_CREATION: Setting<bool, Namespace> = Setting::new(
    "history.enablechasmschedulercreation",
    || true,
    "EnableCHASMSchedulerCreation controls whether new schedules are created using the CHASM (V2) implementation\ninstead of the existing (V1) implementation.",
);
pub static ENABLE_CHASM_SCHEDULER_MIGRATION: Setting<bool, Namespace> = Setting::new(
    "history.enablechasmschedulermigration",
    || false,
    "EnableCHASMSchedulerMigration controls whether existing V1 schedules are automatically migrated\nto the CHASM (V2) implementation on active scheduler workflows.",
);
pub static ENABLE_CHASM_SCHEDULER_MIGRATION_WITH_RUNNING_WORKFLOWS: Setting<bool, Namespace> =
    Setting::new(
        "history.enablechasmschedulermigrationwithrunningworkflows",
        || false,
        "EnableCHASMSchedulerMigrationWithRunningWorkflows, when set to false, prevents schedules with\nrunning workflows from being migrated. This works around a known bug in 3P SDKs involving updating\nexisting workflows to attach callbacks.",
    );
pub static ENABLE_CHASM_SCHEDULER_ROUTING: Setting<bool, Namespace> = Setting::new(
    "history.enablechasmschedulerrouting",
    || true,
    "EnableCHASMSchedulerRouting controls whether schedule RPCs are routed to the CHASM (V2) implementation\nfirst (with fallback to V1), excluding CreateSchedule.",
);
pub static ENABLE_CHASM_SCHEDULER_SENTINELS: Setting<bool, Namespace> = Setting::new(
    "history.enablechasmschedulersentinels",
    || true,
    "EnableCHASMSchedulerSentinels enables ID-space collision sentinels, and must be enabled and propagated in advance of EnableCHASMSchedulerCreation.",
);
pub static ENABLE_CHASM_SIGNAL_BACKLINKS: Setting<bool, Namespace> = Setting::new(
    "history.enablechasmsignalbacklinks",
    || false,
    "Controls whether incoming signal request IDs are tracked in the CHASM IncomingSignals\nmap to enable DescribeWorkflow to resolve RequestIDRef signal backlinks. Requires EnableChasm.\nOnly enable once all servers in the fleet have been upgraded to a version that understands\nthe IncomingSignals CHASM field.",
);
pub static ENABLE_CHASM_SKIP_CLEAN_UPDATES: Setting<bool, Namespace> = Setting::new(
    "history.enablechasmskipcleanupdates",
    || false,
    "EnableCHASMSkipCleanUpdates controls whether a CHASM UpdateComponent call skips persisting a non-workflow\nexecution when the update made no durable change, e.g. because it only changed ephemeral components or didn't change\nanything.",
);
pub static ENABLE_CHASM_SKIP_PERSISTENCE: Setting<bool, Namespace> = Setting::new(
    "history.enablechasmskippersistence",
    || false,
    "EnableCHASMSkipPersistence controls whether CHASM CloseTransaction omits nodes whose serialized data is unchanged.\nThis optimization should only be enabled after every cluster that may receive CHASM replication supports invalidating\nhydrated ancestor components when applying child-node mutations.",
);
pub static ENABLE_CHASM_WORKFLOW_ROOT_ON_START: Setting<bool, Namespace> = Setting::new(
    "history.enablechasmworkflowrootonstart",
    || true,
    "Controls whether the CHASM Workflow root component is persisted in the transaction that\napplies the WorkflowExecutionStarted event, instead of lazily on first use of a CHASM feature.\nRequires EnableChasm.",
);
pub static ENABLE_CHILD_WORKFLOW_COMPLETION_RECOVERY: Setting<bool, Namespace> = Setting::new(
    "history.enablechildworkflowcompletionrecovery",
    || true,
    "EnableChildWorkflowCompletionRecovery controls whether an active StartChildExecution task may\nrefresh a terminal child workflow to recover a completion notification lost while the parent was missing.",
);
pub static ENABLE_CHILD_WORKFLOW_RESEND: Setting<bool, Global> = Setting::new(
    "history.enablechildworkflowresend",
    || false,
    "EnableChildWorkflowResend controls whether standby parent-to-child first workflow task\nverification may resend a missing child workflow in the background from the active cluster. When\ndisabled, verification remains local-only. StandbyTaskMissingEventsResendDelay plus\nReplicationTaskApplyTimeout should remain below StandbyTaskMissingEventsDiscardDelay.",
);
pub static ENABLE_CLOSE_INBOUND_REPLICATION_STREAM_ON_SHUTDOWN: Setting<bool, Global> =
    Setting::new(
        "history.enablecloseinboundreplicationstreamonshutdown",
        || true,
        "EnableCloseInboundReplicationStreamOnShutdown closes inbound replication streams on shutdown, signaling the remote sender to stop. Disable if this causes unexpected issues during rolling restarts.",
    );
pub static ENABLE_CROSS_RUN_REQUEST_ID_DEDUP: Setting<bool, Namespace> = Setting::new(
    "history.enablecrossrunrequestiddedup",
    || false,
    "If true, a workflow start retry with the same request ID returns the run it created even when\nit is no longer current. Run IDs of started workflows are derived from the request ID instead of being\nrandom.",
);
pub static ENABLE_DROP_REPEATED_WORKFLOW_TASK_FAILURES: Setting<bool, Namespace> = Setting::new(
    "history.enabledroprepeatedworkflowtaskfailures",
    || false,
    "EnableDropRepeatedWorkflowTaskFailures whether to silently drop repeated workflow task failures",
);
pub static ENABLE_HISTORY_NODE_TRANSACTION_ID_VALIDATION: Setting<bool, Global> = Setting::new(
    "history.enablehistorynodetransactionidvalidation",
    || false,
    "EnableHistoryNodeTransactionIDValidation rejects appending a history node whose transaction ID is not greater than\n\t\tthe previous node transaction ID, after asserting shard ownership. Enable it only with a persistence store that\n\t\timplements AssertShardOwnership. This is a safety mechanism and will be removed in the future.",
);
pub static ENABLE_HISTORY_REPLICATION_DLQV2: Setting<bool, Global> = Setting::new(
    "history.enablehistoryreplicationdlqv2",
    || true,
    "EnableHistoryReplicationDLQV2 switches to the DLQ v2 implementation for history replication. See details in\n[go.temporal.io/server/common/persistence.QueueV2]",
);
pub static HISTORY_REPLICATION_RATE_LIMITER: Setting<
    converters::HistoryReplicationRateLimiterSettings,
    Namespace,
> = Setting::with_converter(
    "history.enablehistoryreplicationratelimiter",
    converters::history_replication_rate_limiter,
    || converters::HistoryReplicationRateLimiterSettings {
        enabled: false,
        scope: None,
    },
    "HistoryReplicationRateLimiter controls the rate limiter on history events appended by replication. Enabled turns it\non and Scope, which is required, selects the appends it applies to: \"all\" or \"openForceReplication\". A bool value is\nalso accepted and applies to all appends. An invalid value disables the rate limiter.",
);
pub static ENABLE_HOST_LEVEL_EVENTS_CACHE: Setting<bool, Global> = Setting::new(
    "history.enablehostleveleventscache",
    || true,
    "EnableHostLevelEventsCache controls if the events cache is host level. Requires service restart to take effect.",
);
pub static ENABLE_ORPHANED_CHILD_WORKFLOW_REPLACEMENT: Setting<bool, Namespace> = Setting::new(
    "history.enableorphanedchildworkflowreplacement",
    || false,
    "Allows a parent to replace an orphaned child only while the current cluster sees its first run with no history after WorkflowExecutionStarted.\nThe setting is evaluated against the parent namespace.\nEnable only after all history hosts that may process child starts in this cluster support orphaned child replacement info; an older host ignores the request field and may permanently record WORKFLOW_ALREADY_EXISTS in the parent history",
);
pub static ENABLE_OUTBOUND_TASK_THROTTLE_CONTROLLER: Setting<bool, Global> = Setting::new(
    "history.enableoutboundtaskthrottlecontroller",
    || false,
    "EnableOutboundTaskThrottleController retries namespace-scoped Nexus caller RPS rejections in memory\nthrough the shared TaskThrottleController. Both this flag and TaskThrottleController.Enabled must be true.",
);
pub static ENABLE_PAGINATION_TOKEN_BRANCH_REPLACEMENT: Setting<bool, Global> = Setting::new(
    "history.enablepaginationtokenbranchreplacement",
    || true,
    "EnablePaginationTokenBranchReplacement, when pagination-token branch validation is enforced,\nreplaces a page token's branch token when it identifies the current branch but has different metadata.",
);
pub static ENABLE_PAGINATION_TOKEN_BRANCH_VALIDATION: Setting<bool, Global> = Setting::new(
    "history.enablepaginationtokenbranchvalidation",
    || true,
    "EnablePaginationTokenBranchValidation enables checking that the branch token in a\nGetWorkflowExecutionHistory(Reverse) page token is the current branch token of the requested\nexecution.",
);
pub static ENABLE_PAGINATION_TOKEN_BRANCH_VALIDATION_SHADOW_MODE: Setting<bool, Global> =
    Setting::new(
        "history.enablepaginationtokenbranchvalidationshadowmode",
        || false,
        "EnablePaginationTokenBranchValidationShadowMode logs and emits metrics for a page token whose\nbranch token is not the execution's current one, but still serves the read.",
    );
pub static ENABLE_PARENT_CLOSE_POLICY: Setting<bool, Namespace> = Setting::new(
    "history.enableparentclosepolicy",
    || true,
    "EnableParentClosePolicy whether to  ParentClosePolicy",
);
pub static ENABLE_QUEUE_STATE_COMPACTION: Setting<bool, Global> = Setting::new(
    "history.enablequeuestatecompaction",
    || false,
    "EnableQueueStateCompaction makes the history service persist multi-cursor queue state in compact form:\nnamespace IDs as 16-byte entries in a shared table, and scopes that share a predicate grouped under one copy of it.\nApplies to the transfer, timer, visibility, archival and outbound queues, and to every shard in the cluster. Every\nhistory host must run a version that can read the compact form before this is enabled.",
);
pub static ENABLE_REPLICATION_CONTINUE_AS_NEW_HISTORY_BATCHING: Setting<bool, Global> =
    Setting::new(
        "history.enablereplicationcontinueasnewhistorybatching",
        || false,
        "EnableReplicationContinueAsNewHistoryBatching writes the current run's closing history batch together with the successor's opening batch during state-based replication.",
    );
pub static ENABLE_REPLICATION_GRADUAL_CONNECT: Setting<bool, Global> = Setting::new(
    "history.enablereplicationgradualconnect",
    || false,
    "Controls whether replication stream senders honor gradual-connect ramps.",
);
pub static ENABLE_REPLICATION_READER_GROUP: Setting<bool, Global> = Setting::new(
    "history.enablereplicationreadergroup",
    || false,
    "EnableReplicationReaderGroup routes replication stream reader-state handling through the\nreplicationReaderGroup abstraction, a refactor of the per-priority cursor arithmetic in the\nstream sender. Behavior is unchanged; this flag exists to allow a safe rollout of the\nrefactored path. Changing it restarts replication streams.",
);
pub static ENABLE_REPLICATION_RECEIVER_SLOW_SUBMISSION_FLOW_CONTROL: Setting<bool, Global> =
    Setting::new(
        "history.enablereplicationreceiverslowsubmissionflowcontrol",
        || false,
        "Enable slow submission flow control check in replication receiver",
    );
pub static ENABLE_REPLICATION_STREAM: Setting<bool, Global> = Setting::new(
    "history.enablereplicationstream",
    || true,
    "EnableReplicationStream turn on replication stream",
);
pub static ENABLE_REPLICATION_TASK_BATCHING: Setting<bool, Global> = Setting::new(
    "history.enablereplicationtaskbatching",
    || false,
    "EnableReplicationTaskBatching is a feature flag for batching replicate history event task",
);
pub static ENABLE_REPLICATION_TASK_TIERED_PROCESSING: Setting<bool, Global> = Setting::new(
    "history.enablereplicationtasktieredprocessing",
    || false,
    "EnableReplicationTaskTieredProcessing is a feature flag for enabling tiered replication task processing stack",
);
pub static ENABLE_RESET_WORKFLOW_REQUEST_ID_DEDUPLICATION: Setting<bool, Namespace> = Setting::new(
    "history.enableresetworkflowrequestiddeduplication",
    || true,
    "If true, the run created by ResetWorkflowExecution is tagged with the reset request's ID, so a retry\nwith the same request ID returns the existing reset run instead of creating another one. If false, the\nreset run inherits the request ID of the original run's start. This config exists to safely rollback to the old\nbehavior, and will be removed in the future.",
);
pub static ENABLE_SEPARATE_REPLICATION_ENABLE_FLAG: Setting<bool, Global> = Setting::new(
    "history.enableseparatereplicationenableflag",
    || false,
    "EnableSeparateReplicationEnableFlag controls whether to use the new ReplicationEnabled flag to control replication streams separately from cluster connectivity. When false, falls back to using only the Enabled flag for both connectivity and replication.",
);
pub static ENABLE_SIGNAL_WITH_START_FROM_WORKFLOW: Setting<bool, Namespace> = Setting::new(
    "history.enablesignalwithstartfromworkflow",
    || false,
    "Controls whether signal with start from workflow is enabled.",
);
pub static ENABLE_SIGNAL_WITH_START_REQUEST_ID_DEDUPLICATION: Setting<bool, Namespace> =
    Setting::new(
        "history.enablesignalwithstartrequestiddeduplication",
        || true,
        "If true, a SignalWithStartWorkflowExecution retry whose request ID was already handled by the\ncurrent run returns that run instead of starting a second one, and reports Started=true when that\nrequest ID created the run (matching StartWorkflowExecution).",
    );
pub static ENABLE_SIGNAL_WITH_START_WORKFLOW_TASK_BACKOFF: Setting<bool, Namespace> = Setting::new(
    "history.enablesignalwithstartworkflowtaskbackoff",
    || false,
    "EnableSignalWithStartWorkflowTaskBackoff enables SignalWithStart to honor first workflow task backoff.",
);
pub static ENABLE_TRANSITION_HISTORY: Setting<bool, Namespace> = Setting::new(
    "history.enabletransitionhistory",
    || true,
    "EnableTransitionHistory controls whether to enable the new logic for recording the history for each state transition.",
);
pub static ENABLE_WORKFLOW_UPDATE_CALLBACKS: Setting<bool, Namespace> = Setting::new(
    "history.enableupdatecallbacks",
    || false,
    "Controls whether completion callbacks are created for workflow updates using\nthe CHASM implementation. When disabled, new update callbacks will not be registered,\nbut existing callbacks will still be processed and fired.",
);
pub static ENABLE_UPDATE_WITH_START_RETRYABLE_ERROR_ON_CLOSED_WORKFLOW_ABORT: Setting<
    bool,
    Namespace,
> = Setting::new(
    "history.enableupdatewithstartretryableerroronclosedworkflowabort",
    || true,
    "EnableUpdateWithStartRetryableErrorOnClosedWorkflowAbort enables sending back a retryable status code when the Update-with-Start's update was aborted by a closing workflow.",
);
pub static ENABLE_UPDATE_WITH_START_RETRY_ON_CLOSED_WORKFLOW_ABORT: Setting<bool, Namespace> =
    Setting::new(
        "history.enableupdatewithstartretryonclosedworkflowabort",
        || true,
        "EnableUpdateWithStartRetryOnClosedWorkflowAbort enables retrying Update-with-Start's update if it was aborted by a closing workflow.",
    );
pub static ENABLE_UPDATE_WORKFLOW_MODE_IGNORE_CURRENT: Setting<bool, Global> = Setting::new(
    "history.enableupdateworkflowmodeignorecurrent",
    || true,
    "EnableUpdateWorkflowModeIgnoreCurrent controls whether to enable the new logic for updating closed workflow execution\nby mutation using UpdateWorkflowModeIgnoreCurrent",
);
pub static ENABLE_VERSION_REACTIVATION_SIGNALS: Setting<bool, Global> = Setting::new(
    "history.enableversionreactivationsignals",
    || true,
    "EnableVersionReactivationSignals controls whether reactivation signals are sent to version workflows\n\t\twhen workflows are pinned to a potentially DRAINED/INACTIVE version. Set to false to disable signals\n\t\tglobally if load becomes problematic.",
);
pub static ENABLE_VISIBILITY_ARCHIVAL_RECORD_DEDUPLICATION: Setting<bool, Namespace> = Setting::new(
    "history.enablevisibilityarchivalrecorddeduplication",
    || false,
    "EnableVisibilityArchivalRecordDeduplication enables best-effort content-aware visibility archival deduplication for S3 and GCS.\nWhen enabled, the archival store must allow reading object metadata in addition to writing objects.",
);
pub static ENABLE_WORKFLOW_EXECUTION_TIMEOUT_TIMER: Setting<bool, Global> = Setting::new(
    "history.enableworkflowexecutiontimeouttimer",
    || true,
    "EnableWorkflowExecutionTimeoutTimer controls whether to enable the new logic for generating a workflow execution\ntimeout timer when execution timeout is specified when starting a workflow.",
);
pub static ENABLE_WORKFLOW_ID_REUSE_START_TIME_VALIDATION: Setting<bool, Namespace> = Setting::new(
    "history.enableworkflowidreusestarttimevalidation",
    || false,
    "If true, validate the start time of the old workflow is older than WorkflowIdReuseMinimalInterval when reusing workflow ID.",
);
pub static ENABLE_WORKFLOW_TASK_COMPLETION_PAGINATION: Setting<bool, Namespace> = Setting::new(
    "history.enableworkflowtaskcompletionpagination",
    || false,
    "EnableWorkflowTaskCompletionPagination enables the pagination of RespondWorkflowTaskCompleted requests.\n\t\tWhen false, paginated requests (the ones with intermediate_page set to true) are rejected.",
);
pub static ENABLE_WORKFLOW_TASK_STAMP_INCREMENT_ON_FAILURE: Setting<bool, Global> = Setting::new(
    "history.enableworkflowtaskstampincrementonfailure",
    || false,
    "EnableWorkflowTaskStampIncrementOnFailure controls whether the workflow task stamp is incremented when a workflow task fails and is rescheduled",
);
pub static EVENTS_CACHE_MAX_SIZE_BYTES: Setting<i64, Global> = Setting::new(
    "history.eventscachemaxsizebytes",
    || 524288,
    "EventsCacheMaxSizeBytes is max size of the shard level events cache in bytes. Requires service restart to take effect.",
);
pub static EVENTS_CACHE_TTL: Setting<Duration, Global> = Setting::new(
    "history.eventscachettl",
    || Duration::from_hours(1),
    "EventsCacheTTL is TTL of events cache. Requires service restart to take effect.",
);
pub static EVENTS_HOST_LEVEL_CACHE_MAX_SIZE_BYTES: Setting<i64, Global> = Setting::new(
    "history.eventshostlevelcachemaxsizebytes",
    || 268435456,
    "EventsHostLevelCacheMaxSizeBytes is max size of the host level events cache in bytes. Requires service restart to take effect.",
);
pub static EXTERNAL_PAYLOADS_ENABLED: Setting<bool, Namespace> = Setting::new(
    "history.externalpayloadsenabled",
    || true,
    "ExternalPayloadsEnabled controls whether external payload features are enabled for a namespace.",
);
pub static HEALTH_HISTORY_INITIALIZATION_TIME: Setting<Duration, Global> = Setting::new(
    "history.healthhistoryinitializationtime",
    || Duration::from_mins(1),
    "gRPC health server NOT_SERVING will be suppressed from DeepHealthCheck for this long",
);
pub static HEALTH_PERSISTENCE_ERROR_RATIO: Setting<f64, Global> = Setting::new(
    "history.healthpersistenceerrorratio",
    || 0.9,
    "History service health check on persistence error ratio",
);
pub static HEALTH_PERSISTENCE_LATENCY_FAILURE: Setting<f64, Global> = Setting::new(
    "history.healthpersistencelatencyfailure",
    || 500.0,
    "History service health check on persistence average latency (millisecond) threshold",
);
pub static HEALTH_RPC_ERROR_RATIO: Setting<f64, Global> = Setting::new(
    "history.healthrpcerrorratio",
    || 0.9,
    "History service health check on RPC error ratio",
);
pub static HEALTH_RPC_LATENCY_FAILURE: Setting<f64, Global> = Setting::new(
    "history.healthrpclatencyfailure",
    || 500.0,
    "History service health check on RPC average latency (millisecond) threshold",
);
pub static HISTORY_MAX_AUTO_RESET_POINTS: Setting<i64, Namespace> = Setting::new(
    "history.historymaxautoresetpoints",
    || 20,
    "HistoryMaxAutoResetPoints is the key for max number of auto reset points stored in mutableState",
);
pub static HISTORY_CACHE_HOST_LEVEL_MAX_SIZE: Setting<i64, Global> = Setting::new(
    "history.hostlevelcachemaxsize",
    || 128000,
    "HistoryCacheHostLevelMaxSize is the maximum number of entries in the host level history cache.\nRequires service restart to take effect.",
);
pub static HISTORY_CACHE_HOST_LEVEL_MAX_SIZE_BYTES: Setting<i64, Global> = Setting::new(
    "history.hostlevelcachemaxsizebytes",
    || 1048576000,
    "HistoryCacheHostLevelMaxSizeBytes is the maximum size of the host level history cache. This is only used if\nHistoryCacheSizeBasedLimit is set to true. Requires service restart to take effect.",
);
pub static HISTORY_LONG_POLL_EXPIRATION_INTERVAL: Setting<Duration, Namespace> = Setting::new(
    "history.longpollexpirationinterval",
    || Duration::from_secs(20),
    "HistoryLongPollExpirationInterval is the long poll expiration interval in the history service",
);
pub static MAX_BUFFERED_QUERY_COUNT: Setting<i64, Global> = Setting::new(
    "history.maxbufferedquerycount",
    || 1,
    "MaxBufferedQueryCount indicates max buffer query count",
);
pub static MAXIMUM_BUFFERED_EVENTS_BATCH: Setting<i64, Global> = Setting::new(
    "history.maximumbufferedeventsbatch",
    || 100,
    "MaximumBufferedEventsBatch is the maximum permissible number of buffered events for any given mutable state.",
);
pub static MAXIMUM_BUFFERED_EVENTS_SIZE_IN_BYTES: Setting<i64, Global> = Setting::new(
    "history.maximumbufferedeventssizeinbytes",
    || 2097152,
    "MaximumBufferedEventsSizeInBytes is the maximum permissible size of all buffered events for any given mutable\nstate. The total size is determined by the sum of the size, in bytes, of each HistoryEvent proto.",
);
pub static MAXIMUM_EVENT_BATCH_SIZE_IN_BYTES: Setting<i64, Global> = Setting::new(
    "history.maximumeventbatchsizeinbytes",
    || 0,
    "This is EXPERIMENTAL feature that is under development. Things can break if you use it.\nMaximumEventBatchSizeInBytes is the size threshold (in bytes) at which the EventStore rolls the\ncurrent in-memory batch and starts a new one. A single oversized event may cause a batch to\nexceed this size. A value of 0 disables the check. This value should stay below\nsystem.transactionSizeLimit, since each batch is persisted within a single transaction.",
);
pub static MAXIMUM_REQUEST_I_DS_IN_CHASM_DATA_NODE: Setting<i64, Namespace> = Setting::new(
    "history.maximumrequestidsinchasmdatanode",
    || 50,
    "MaximumRequestIDsInChasmDataNode is the maximum number of update request IDs retained per execution in\nthe CHASM request IDs data node, for UpdateComponent idempotency. Once it is exceeded, the oldest are\ndropped until half this many remain, so at least half of it is always kept. It can be higher than\nhistory.maximumRequestIDsPerExecution because the node is only written when an ID is added. Set to 0 to disable\nthe count cap.",
);
pub static MAXIMUM_REQUEST_I_DS_PER_EXECUTION: Setting<i64, Namespace> = Setting::new(
    "history.maximumrequestidsperexecution",
    || 25,
    "MaximumRequestIDsPerExecution is the hard cap on CHASM start request IDs retained in the execution state\nper execution; the oldest are swept beyond this limit. Set to 0 to disable the count cap. Update request IDs are\nkept in the CHASM request IDs data node and capped by history.maximumRequestIDsInChasmDataNode instead.",
);
pub static MAXIMUM_SIGNALS_PER_EXECUTION: Setting<i64, Namespace> = Setting::new(
    "history.maximumsignalsperexecution",
    || 10000,
    "MaximumSignalsPerExecution is max number of signals supported by single execution",
);
pub static WORKFLOW_EXECUTION_MAX_IN_FLIGHT_UPDATE_PAYLOADS: Setting<i64, Namespace> = Setting::new(
    "history.maxinflightupdatepayloads",
    || 20971520,
    "WorkflowExecutionMaxInFlightUpdatePayloads is the max total payload size (in bytes) of in-flight updates (admitted but not yet completed) for any given workflow execution. Set to zero to disable.",
);
pub static WORKFLOW_EXECUTION_MAX_IN_FLIGHT_UPDATES: Setting<i64, Namespace> = Setting::new(
    "history.maxinflightupdates",
    || 10,
    "WorkflowExecutionMaxInFlightUpdates is the max number of updates that can be in-flight (admitted but not yet completed) for any given workflow execution. Set to zero to disable limit.",
);
pub static MAX_LOCAL_PARENT_WORKFLOW_VERIFICATION_DURATION: Setting<Duration, Global> =
    Setting::new(
        "history.maxlocalparentworkflowverificationduration",
        || Duration::from_mins(5),
        "MaxLocalParentWorkflowVerificationDuration controls the maximum duration to verify on the local cluster before requesting to resend parent workflow.",
    );
pub static WORKFLOW_EXECUTION_MAX_TOTAL_UPDATES: Setting<i64, Namespace> = Setting::new(
    "history.maxtotalupdates",
    || 2000,
    "WorkflowExecutionMaxTotalUpdates is the max number of updates that any given workflow execution can receive. Set to zero to disable.",
);
pub static WORKFLOW_EXECUTION_MAX_TOTAL_UPDATES_SUGGEST_CONTINUE_AS_NEW_THRESHOLD: Setting<
    f64,
    Namespace,
> = Setting::new(
    "history.maxtotalupdates.suggestcontinueasnewthreshold",
    || 0.9,
    "WorkflowExecutionMaxTotalUpdatesSuggestContinueAsNewThreshold is the percentage threshold of total updates that any given workflow execution can receive before suggesting to continue-as-new.",
);
pub static MEMORY_TIMER_PROCESSOR_CHASM_TIMER_SCHEDULER_WORKER_COUNT: Setting<i64, Global> =
    Setting::new(
        "history.memorytimerprocessorchasmtimerschedulerworkercount",
        || 64,
        "MemoryTimerProcessorChasmTimerSchedulerWorkerCount is the number of workers that run CHASM memory timer tasks in\nthe in memory timer processor.",
    );
pub static MEMORY_TIMER_PROCESSOR_SCHEDULER_WORKER_COUNT: Setting<i64, Global> = Setting::new(
    "history.memorytimerprocessorschedulerworkercount",
    || 64,
    "MemoryTimerProcessorSchedulerWorkerCount is the number of workers in the task scheduler for in memory timer processor.",
);
pub static MUTABLE_STATE_CHECKSUM_GEN_PROBABILITY: Setting<i64, Namespace> = Setting::new(
    "history.mutablestatechecksumgenprobability",
    || 0,
    "MutableStateChecksumGenProbability is the probability [0-100] that checksum will be generated for mutable state",
);
pub static MUTABLE_STATE_CHECKSUM_INVALIDATE_BEFORE: Setting<f64, Global> = Setting::new(
    "history.mutablestatechecksuminvalidatebefore",
    || 0.0,
    "MutableStateChecksumInvalidateBefore is the epoch timestamp before which all checksums are to be discarded",
);
pub static MUTABLE_STATE_CHECKSUM_VERIFY_PROBABILITY: Setting<i64, Namespace> = Setting::new(
    "history.mutablestatechecksumverifyprobability",
    || 0,
    "MutableStateChecksumVerifyProbability is the probability [0-100] that checksum will be verified for mutable state",
);
pub static HISTORY_NAMESPACE_RPS: Setting<i64, Namespace> = Setting::new(
    "history.namespacerps",
    || 0,
    "HistoryNamespaceRPS is namespace rate limit per second for each history host.\nIf value less or equal to 0, will fall back to HistoryRPS",
);
pub static NUM_PARENT_CLOSE_POLICY_SYSTEM_WORKFLOWS: Setting<i64, Global> = Setting::new(
    "history.numparentclosepolicysystemworkflows",
    || 1000,
    "NumParentClosePolicySystemWorkflows is key for number of parentClosePolicy system workflows running in total",
);
pub static OUTBOUND_PROCESSOR_MAX_POLL_HOST_RPS: Setting<i64, Global> = Setting::new(
    "history.outboundprocessormaxpollhostrps",
    || 0,
    "OutboundProcessorMaxPollHostRPS is max poll rate per second for all outboundQueueFactory on a host",
);
pub static OUTBOUND_PROCESSOR_MAX_POLL_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.outboundprocessormaxpollinterval",
    || Duration::from_mins(1),
    "OutboundProcessorMaxPollInterval max poll interval for outboundQueueFactory",
);
pub static OUTBOUND_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.outboundprocessormaxpollintervaljittercoefficient",
        || 0.15,
        "OutboundProcessorMaxPollIntervalJitterCoefficient is the max poll interval jitter coefficient",
    );
pub static OUTBOUND_PROCESSOR_MAX_POLL_RPS: Setting<i64, Global> = Setting::new(
    "history.outboundprocessormaxpollrps",
    || 20,
    "OutboundProcessorMaxPollRPS is max poll rate per second for outboundQueueFactory",
);
pub static OUTBOUND_PROCESSOR_POLL_BACKOFF_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.outboundprocessorpollbackoffinterval",
    || Duration::from_secs(5),
    "OutboundProcessorPollBackoffInterval is the poll backoff interval if task redispatcher's size exceeds limit for outboundQueueFactory",
);
pub static OUTBOUND_PROCESSOR_UPDATE_ACK_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.outboundprocessorupdateackinterval",
    || Duration::from_secs(30),
    "OutboundProcessorUpdateAckInterval is update interval for outboundQueueFactory",
);
pub static OUTBOUND_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.outboundprocessorupdateackintervaljittercoefficient",
        || 0.15,
        "OutboundProcessorUpdateAckIntervalJitterCoefficient is the update interval jitter coefficient",
    );
pub static OUTBOUND_QUEUE_CIRCUIT_BREAKER_SETTINGS: Setting<CircuitBreakerSettings, Destination> =
    Setting::structure(
        "history.outboundqueue.circuitbreakersettings",
        CircuitBreakerSettings::default,
        "OutboundQueueCircuitBreakerSettings are circuit breaker settings.\nFields (see gobreaker reference for more details):\n- MaxRequests: Maximum number of requests allowed to pass through when it is half-open (default 1).\n- Interval (duration): Cyclic period in closed state to clear the internal counts;\n  if interval is 0, then it never clears the internal counts (default 0).\n- Timeout (duration): Period of open state before changing to half-open state (default 60s).",
    );
pub static OUTBOUND_QUEUE_GROUP_LIMITER_BUFFER_SIZE: Setting<i64, Destination> = Setting::new(
    "history.outboundqueue.grouplimiter.buffersize",
    || 100,
    "OutboundQueueGroupLimiterBufferSize is the max buffer size of the group limiter",
);
pub static OUTBOUND_QUEUE_GROUP_LIMITER_CONCURRENCY: Setting<i64, Destination> = Setting::new(
    "history.outboundqueue.grouplimiter.concurrency",
    || 100,
    "OutboundQueueGroupLimiterConcurrency is the concurrency of the group limiter",
);
pub static OUTBOUND_QUEUE_HOST_SCHEDULER_MAX_TASK_RPS: Setting<f64, Destination> = Setting::new(
    "history.outboundqueue.hostscheduler.maxtaskrps",
    || 100.0,
    "OutboundQueueHostSchedulerMaxTaskRPS is the host scheduler max task RPS",
);
pub static OUTBOUND_STANDBY_TASK_MISSING_EVENTS_DESTINATION_DOWN_ERR: Setting<bool, Destination> =
    Setting::new(
        "history.outboundqueue.standbytaskmissingeventsdestinationdownerr",
        || true,
        "OutboundStandbyTaskMissingEventsDestinationDownErr enables returning DestinationDownError when\nthe outbound standby task failed to be processed due to missing events.",
    );
pub static OUTBOUND_STANDBY_TASK_MISSING_EVENTS_DISCARD_DELAY: Setting<Duration, Destination> =
    Setting::new(
        "history.outboundqueue.standbytaskmissingeventsdiscarddelay",
        || Duration::from_nanos(9223372036854775807),
        "OutboundStandbyTaskMissingEventsDiscardDelay is the equivalent of\nStandbyTaskMissingEventsDiscardDelay for outbound standby task processor.",
    );
pub static OUTBOUND_QUEUE_MAX_PREDICATE_SIZE: Setting<i64, Global> = Setting::new(
    "history.outboundqueuemaxpredicatesize",
    || 10240,
    "The max size of the multi-cursor predicate structure stored in the shard info record for the outbound queue. 0\nis considered unlimited. When the predicate size is surpassed for a given scope, the predicate is converted to a\nuniversal predicate, which causes all tasks in the scope's range to eventually be reprocessed without applying any\nfiltering logic.\n",
);
pub static OUTBOUND_QUEUE_MAX_READER_COUNT: Setting<i64, Global> = Setting::new(
    "history.outboundqueuemaxreadercount",
    || 4,
    "OutboundQueueMaxReaderCount is the max number of readers in one multi-cursor outbound queue",
);
pub static OUTBOUND_QUEUE_PENDING_TASK_CRITICAL_COUNT: Setting<i64, Global> = Setting::new(
    "history.outboundqueuependingtaskcriticalcount",
    || 9000,
    "Max number of pending tasks in the outbound queue before triggering slice splitting and unloading.",
);
pub static OUTBOUND_QUEUE_PENDING_TASK_MAX_COUNT: Setting<i64, Global> = Setting::new(
    "history.outboundqueuependingtasksmaxcount",
    || 10000,
    "The max number of task pending tasks in the outbound queue before stopping loading new tasks into memory. This\nlimit is in addition to outboundQueuePendingTaskCriticalCount which controls when to unload already loaded tasks but\ndoesn't prevent loading new tasks. Ideally this max count limit should not be hit and task unloading should happen once\ncritical count is exceeded. But since queue action is async, we need this hard limit.\n",
);
pub static OUTBOUND_TASK_BATCH_SIZE: Setting<i64, Global> = Setting::new(
    "history.outboundtaskbatchsize",
    || 100,
    "OutboundTaskBatchSize is batch size for outboundQueueFactory",
);
pub static PARENT_CLOSE_POLICY_THRESHOLD: Setting<i64, Namespace> = Setting::new(
    "history.parentclosepolicythreshold",
    || 10,
    "ParentClosePolicyThreshold decides that parent close policy will be processed by sys workers(if enabled) if\nthe number of children greater than or equal to this threshold",
);
pub static HISTORY_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS: Setting<
    DynamicRateLimitingParams,
    Global,
> = Setting::structure(
    "history.persistencedynamicratelimitingparams",
    || DynamicRateLimitingParams {
        refresh_interval: Duration::from_secs(10),
        rate_backoff_step_size: 0.3,
        rate_increase_step_size: 0.1,
        rate_multi_min: 0.8,
        rate_multi_max: 1.0,
        ..Default::default()
    },
    "HistoryPersistenceDynamicRateLimitingParams is a struct that contains all adjustable dynamic rate limiting params.\nFields: Enabled, RefreshInterval, LatencyThreshold, ErrorThreshold, RateBackoffStepSize, RateIncreaseStepSize, RateMultiMin, RateMultiMax.\nSee DynamicRateLimitingParams comments for more details.",
);
pub static HISTORY_PERSISTENCE_GLOBAL_MAX_QPS: Setting<i64, Global> = Setting::new(
    "history.persistenceglobalmaxqps",
    || 0,
    "HistoryPersistenceGlobalMaxQPS is the max qps history cluster can query DB",
);
pub static HISTORY_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS: Setting<i64, Namespace> = Setting::new(
    "history.persistenceglobalnamespacemaxqps",
    || 0,
    "HistoryPersistenceNamespaceMaxQPS is the max qps each namespace in history cluster can query DB",
);
pub static HISTORY_PERSISTENCE_MAX_QPS: Setting<i64, Global> = Setting::new(
    "history.persistencemaxqps",
    || 9000,
    "HistoryPersistenceMaxQPS is the max qps history host can query DB",
);
pub static HISTORY_PERSISTENCE_NAMESPACE_MAX_QPS: Setting<i64, Namespace> = Setting::new(
    "history.persistencenamespacemaxqps",
    || 0,
    "HistoryPersistenceNamespaceMaxQPS is the max qps each namespace on history host can query DB\nIf value less or equal to 0, will fall back to HistoryPersistenceMaxQPS",
);
pub static HISTORY_PERSISTENCE_PER_SHARD_NAMESPACE_MAX_QPS: Setting<i64, Namespace> = Setting::new(
    "history.persistencepershardnamespacemaxqps",
    || 0,
    "HistoryPersistencePerShardNamespaceMaxQPS is the max qps each namespace on a shard can query DB",
);
pub static QUEUE_CRITICAL_SLICES_COUNT: Setting<i64, Global> = Setting::new(
    "history.queuecriticalslicescount",
    || 50,
    "QueueCriticalSlicesCount is the max number of slices in one queue\nbefore force compacting slices",
);
pub static QUEUE_MAX_PREDICATE_SIZE: Setting<i64, Global> = Setting::new(
    "history.queuemaxpredicatesize",
    || 10240,
    "The max size of the multi-cursor predicate structure stored in the shard info record. 0 is considered\nunlimited. When the predicate size is surpassed for a given scope, the predicate is converted to a universal predicate,\nwhich causes all tasks in the scope's range to eventually be reprocessed without applying any filtering logic.\nNOTE: The outbound queue has a separate configuration: outboundQueueMaxPredicateSize.\n",
);
pub static QUEUE_MOVE_GROUP_TASK_COUNT_BASE: Setting<i64, Global> = Setting::new(
    "history.queuemovegrouptaskcountbase",
    || 500,
    "The base number of pending tasks count for a task group to be moved to the next level reader.\nThe actual count is calculated as base * (multiplier ^ level)",
);
pub static QUEUE_MOVE_GROUP_TASK_COUNT_MULTIPLIER: Setting<f64, Global> = Setting::new(
    "history.queuemovegrouptaskcountmultiplier",
    || 3.0,
    "The multiplier used to calculate the number of pending tasks for a task group to be moved to the next level reader.\nThe actual count is calculated as base * (multiplier ^ level)",
);
pub static QUEUE_PENDING_TASK_CRITICAL_COUNT: Setting<i64, Global> = Setting::new(
    "history.queuependingtaskcriticalcount",
    || 9000,
    "Max number of pending tasks in a history queue before triggering slice splitting and unloading.\nNOTE: The outbound queue has a separate configuration: outboundQueuePendingTaskCriticalCount.",
);
pub static QUEUE_PENDING_TASK_MAX_COUNT: Setting<i64, Global> = Setting::new(
    "history.queuependingtasksmaxcount",
    || 10000,
    "The max number of task pending tasks in a history queue before stopping loading new tasks into memory. This\nlimit is in addition to queuePendingTaskCriticalCount which controls when to unload already loaded tasks but doesn't\nprevent loading new tasks. Ideally this max count limit should not be hit and task unloading should happen once critical\ncount is exceeded. But since queue action is async, we need this hard limit.\nNOTE: The outbound queue has a separate configuration: outboundQueuePendingTaskMaxCount.\n",
);
pub static QUEUE_RANGE_COMPLETE_BATCH_SIZE: Setting<i64, Global> = Setting::new(
    "history.queuerangecompletebatchsize",
    || 0,
    "Max number of completed tasks one statement deletes when a history queue cleans up its completed range.\nOnly SQL persistence honors it. Each batch commits on its own, so a large range makes progress even when the whole\ncleanup doesn't finish within history.queueRangeCompleteTimeout. A value <= 0 deletes the whole range in one statement.",
);
pub static QUEUE_RANGE_COMPLETE_BELOW_PERSISTED_STATE: Setting<bool, Global> = Setting::new(
    "history.queuerangecompletebelowpersistedstate",
    || false,
    "Makes scheduled queues (timer and archival) delete completed tasks only below the queue state saved in the shard record,\nso a shard's previous owner cannot delete tasks written by its new owner. Work in progress.",
);
pub static QUEUE_RANGE_COMPLETE_TIMEOUT: Setting<Duration, Global> = Setting::new(
    "history.queuerangecompletetimeout",
    || Duration::from_secs(5),
    "Timeout for one cleanup of a history queue's completed task range, covering all of its delete batches.\nA longer timeout can delay new task pickup and shard unload while a large range is cleaned up.",
);
pub static QUEUE_READER_STUCK_CRITICAL_ATTEMPTS: Setting<i64, Global> = Setting::new(
    "history.queuereaderstuckcriticalattempts",
    || 3,
    "QueueReaderStuckCriticalAttempts is the max number of task loading attempts for a certain task range\nbefore that task range is split into a separate slice to unblock loading for later range.\ncurrently only work for scheduled queues and the task range is 1s.",
);
pub static QUEUE_READER_STUCK_SHADOW_MODE: Setting<bool, Global> = Setting::new(
    "history.queuereaderstuckshadowmode",
    || false,
    "QueueReaderStuckShadowMode controls whether reader stuck alerts are suppressed and only logged.",
);
pub static QUEUE_SHRINK_PREDICATE_MAX_PENDING_KEYS: Setting<i64, Global> = Setting::new(
    "history.queueshrinkpredicatemaxpendingkeys",
    || 10,
    "Max number of pending task keys for which a multi-cursor slice shrinks its predicate back to exactly those\nkeys.",
);
pub static REPLICATION_DLQ_MAX_RETRY_ATTEMPTS: Setting<i64, Global> = Setting::new(
    "history.replicationdlqmaxretryattempts",
    || 0,
    "ReplicationDLQMaxRetryAttempts is the maximum number of failed attempts to enqueue a replication task to the DLQ before discarding it. Set to 0 to retry indefinitely. Discarding a task may cause replication data loss.",
);
pub static REPLICATION_ENABLE_DLQ_METRICS: Setting<bool, Global> = Setting::new(
    "history.replicationenabledlqmetrics",
    || true,
    "ReplicationEnableDLQMetrics is the flag to emit DLQ metrics",
);
pub static REPLICATION_ENABLE_RATE_LIMIT: Setting<bool, Global> = Setting::new(
    "history.replicationenableratelimit",
    || true,
    "ReplicationEnableRateLimit is the feature flag to enable replication global rate limiter",
);
pub static REPLICATION_ENABLE_RATE_LIMIT_SHADOW_MODE: Setting<bool, Global> = Setting::new(
    "history.replicationenableratelimitshadowmode",
    || false,
    "ReplicationEnableRateLimitShadowMode enables shadow mode for replication rate limiter (emit metrics only, no throttling)",
);
pub static REPLICATION_ENABLE_UPDATE_WITH_NEW_TASK_MERGE: Setting<bool, Global> = Setting::new(
    "history.replicationenableupdatewithnewtaskmerge",
    || false,
    "ReplicationEnableUpdateWithNewTaskMerge is the flag controlling whether replication task merging logic\nshould be enabled for non continuedAsNew workflow UpdateWithNew case.",
);
pub static REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_BACKOFF_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.replicationexecutabletaskerrorretrybackoffcoefficient",
        || 1.2,
        "ReplicationExecutableTaskErrorRetryBackoffCoefficient is the retry wait backoff time coefficient",
    );
pub static REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_EXPIRATION: Setting<Duration, Global> =
    Setting::new(
        "history.replicationexecutabletaskerrorretryexpiration",
        || Duration::from_mins(10),
        "ReplicationExecutableTaskErrorRetryExpiration is the max retry duration for executing replication tasks",
    );
pub static REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_MAX_ATTEMPTS: Setting<i64, Global> =
    Setting::new(
        "history.replicationexecutabletaskerrorretrymaxattempts",
        || 80,
        "ReplicationExecutableTaskErrorRetryMaxAttempts is the max retry attempts for executing replication tasks",
    );
pub static REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_MAX_INTERVAL: Setting<Duration, Global> =
    Setting::new(
        "history.replicationexecutabletaskerrorretrymaxinterval",
        || Duration::from_secs(5),
        "ReplicationExecutableTaskErrorRetryMaxInterval is the retry wait backoff max duration",
    );
pub static REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_WAIT: Setting<Duration, Global> = Setting::new(
    "history.replicationexecutabletaskerrorretrywait",
    || Duration::from_secs(1),
    "ReplicationExecutableTaskErrorRetryWait is the initial retry wait when we see errors in executing replication tasks",
);
pub static REPLICATION_LOW_PRIORITY_PROCESSOR_SCHEDULER_WORKER_COUNT: Setting<i64, Global> =
    Setting::new(
        "history.replicationlowpriorityprocessorschedulerworkercount",
        || 128,
        "ReplicationLowPriorityProcessorSchedulerWorkerCount is the low priority replication task executor worker count",
    );
pub static REPLICATION_LOW_PRIORITY_TASK_PARALLELISM: Setting<i64, Global> = Setting::new(
    "history.replicationlowprioritytaskparallelism",
    || 1,
    "ReplicationLowPriorityTaskParallelism is the number of executions' low priority replication tasks that can be processed in parallel",
);
pub static REPLICATION_MULTIPLE_BATCHES: Setting<bool, Global> = Setting::new(
    "history.replicationmultiplebatches",
    || false,
    "ReplicationMultipleBatches is the flag to enable replication of multiple history event batches",
);
pub static REPLICATION_PROCESSOR_SCHEDULER_QUEUE_SIZE: Setting<i64, Global> = Setting::new(
    "history.replicationprocessorschedulerqueuesize",
    || 128,
    "ReplicationProcessorSchedulerQueueSize is the replication task executor queue size",
);
pub static REPLICATION_PROCESSOR_SCHEDULER_WORKER_COUNT: Setting<i64, Global> = Setting::new(
    "history.replicationprocessorschedulerworkercount",
    || 512,
    "ReplicationProcessorSchedulerWorkerCount is the replication task executor worker count",
);
pub static REPLICATION_PROGRESS_CACHE_MAX_SIZE: Setting<i64, Global> = Setting::new(
    "history.replicationprogresscachemaxsize",
    || 128000,
    "ReplicationProgressCacheMaxSize is the maximum accounted payload size in bytes of the replication progress cache per history host. The size is checked every minute. Changes recreate the cache without a restart, discarding cached progress",
);
pub static REPLICATION_PROGRESS_CACHE_TTL: Setting<Duration, Global> = Setting::new(
    "history.replicationprogresscachettl",
    || Duration::from_hours(1),
    "ReplicationProgressCacheTTL is TTL of replication progress cache",
);
pub static REPLICATION_STREAM_RECEIVER_LIVENESS_MULTIPLIER: Setting<i64, Global> = Setting::new(
    "history.replicationreceiverlivenessmultiplier",
    || 3,
    "ReplicationStreamSendEmptyTask is the multiplier of liveness check interval on stream receiver",
);
pub static REPLICATION_RECEIVER_MAX_OUTSTANDING_TASK_COUNT: Setting<i64, Global> = Setting::new(
    "history.replicationreceivermaxoutstandingtaskcount",
    || 500,
    "Maximum number of outstanding tasks allowed for a single shard in the stream receiver",
);
pub static REPLICATION_RECEIVER_SLOW_SUBMISSION_WINDOW: Setting<Duration, Global> = Setting::new(
    "history.replicationreceiverslowsubmissionwindow",
    || Duration::from_secs(10),
    "Time window within which a slow submission will pause replication flow control",
);
pub static REPLICATION_RECEIVER_SLOW_SUBMISSION_LATENCY_THRESHOLD: Setting<Duration, Global> =
    Setting::new(
        "history.replicationreceiversubmissionlatencythreshold",
        || Duration::from_secs(1),
        "Scheduler latency threshold for recording slow scheduler submission",
    );
pub static REPLICATION_RESEND_MAX_BATCH_COUNT: Setting<i64, Global> = Setting::new(
    "history.replicationresendmaxbatchcount",
    || 10,
    "Maximum number of resend events batch for a single replication request",
);
pub static REPLICATION_STREAM_EVENT_LOOP_RETRY_MAX_ATTEMPTS: Setting<i64, Global> = Setting::new(
    "history.replicationstreameventloopretrymaxattempts",
    || 100,
    "Max attempts for retrying replication stream event loop",
);
pub static REPLICATION_STREAM_MAX_LIFETIME: Setting<Duration, Global> = Setting::new(
    "history.replicationstreammaxlifetime",
    || Duration::ZERO,
    "ReplicationStreamMaxLifetime, if greater than 0, bounds how long a single replication\nstream may live before the stream receiver gracefully recycles it (stops it, after which the\nstream receiver monitor reopens a fresh stream). A jitter is applied to spread recycling across\nstreams. This lets proxies (e.g. Envoy) gracefully drain connections that would otherwise be\npinned open indefinitely by endless replication streams. 0 disables the max lifetime (default).",
);
pub static REPLICATION_STREAM_MAX_LIFETIME_JITTER: Setting<f64, Global> = Setting::new(
    "history.replicationstreammaxlifetimejitter",
    || 0.1,
    "ReplicationStreamMaxLifetimeJitter is the +/- jitter coefficient applied to\nReplicationStreamMaxLifetime so that streams sharing a connection do not all recycle at the same\ntime (mirrors gRPC MaxConnectionAge's +/-10% jitter). Values outside [0, 1] are clamped.",
);
pub static REPLICATION_STREAM_READ_BUFFER_SIZE: Setting<i64, Global> = Setting::new(
    "history.replicationstreamreadbuffersize",
    || 0,
    "ReplicationStreamReadBufferSize is the per-shard capacity, in tasks, of the read-through\nbuffer over the replication task queue's tip. All replication stream senders on a shard (every\nremote cluster, every priority lane) scan the same queue; the buffer lets those overlapping\nscans share one persistence read, with only readers below the buffered range falling through\nto persistence. The buffer holds slim queue rows (task metadata, not event payloads).\n0 disables the buffer.",
);
pub static REPLICATION_STREAM_SEND_EMPTY_TASK_DURATION: Setting<Duration, Global> = Setting::new(
    "history.replicationstreamsendemptytaskduration",
    || Duration::from_mins(1),
    "ReplicationStreamSendEmptyTaskDuration is the interval to sync status when there is no replication task",
);
pub static REPLICATION_STREAM_SENDER_ERROR_RETRY_BACKOFF_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.replicationstreamsendererrorretrybackoffcoefficient",
        || 1.2,
        "ReplicationStreamSenderErrorRetryBackoffCoefficient is the retry wait backoff time coefficient",
    );
pub static REPLICATION_STREAM_SENDER_ERROR_RETRY_EXPIRATION: Setting<Duration, Global> =
    Setting::new(
        "history.replicationstreamsendererrorretryexpiration",
        || Duration::from_mins(3),
        "ReplicationStreamSenderErrorRetryExpiration is the max retry duration for sending replication tasks",
    );
pub static REPLICATION_STREAM_SENDER_ERROR_RETRY_MAX_ATTEMPTS: Setting<i64, Global> = Setting::new(
    "history.replicationstreamsendererrorretrymaxattempts",
    || 80,
    "ReplicationStreamSenderErrorRetryMaxAttempts is the max retry attempts for sending replication tasks",
);
pub static REPLICATION_STREAM_SENDER_ERROR_RETRY_MAX_INTERVAL: Setting<Duration, Global> =
    Setting::new(
        "history.replicationstreamsendererrorretrymaxinterval",
        || Duration::from_secs(3),
        "ReplicationStreamSenderErrorRetryMaxInterval is the retry wait backoff max duration",
    );
pub static REPLICATION_STREAM_SENDER_ERROR_RETRY_WAIT: Setting<Duration, Global> = Setting::new(
    "history.replicationstreamsendererrorretrywait",
    || Duration::from_secs(1),
    "ReplicationStreamSenderErrorRetryWait is the initial retry wait when we see errors in sending replication tasks",
);
pub static REPLICATION_STREAM_SENDER_HIGH_PRIORITY_QPS: Setting<i64, Global> = Setting::new(
    "history.replicationstreamsenderhighpriorityqps",
    || 100,
    "Maximum number of high priority replication tasks that can be sent per second per shard",
);
pub static REPLICATION_STREAM_SENDER_LIVENESS_MULTIPLIER: Setting<i64, Global> = Setting::new(
    "history.replicationstreamsenderlivenessmultiplier",
    || 10,
    "ReplicationStreamSenderLivenessMultiplier is the multiplier of liveness check interval on stream sender",
);
pub static REPLICATION_STREAM_SENDER_LOW_PRIORITY_QPS: Setting<i64, Global> = Setting::new(
    "history.replicationstreamsenderlowpriorityqps",
    || 100,
    "Maximum number of low priority replication tasks that can be sent per second per shard",
);
pub static REPLICATION_STREAM_SENDER_SKIP_STUCK_TASK: Setting<bool, Global> = Setting::new(
    "history.replicationstreamsenderskipstucktask",
    || false,
    "ReplicationStreamSenderSkipStuckTask, when true, logs, emits a metric, and skips a task after conversion exhausts retries with an explicitly identified unknown task type, unsupported task type during serialization, or missing event/version in the source version histories. Other conversion errors and replication stream send errors fail the stream without skipping the task.",
);
pub static REPLICATION_STREAM_SYNC_STATUS_DURATION: Setting<Duration, Global> = Setting::new(
    "history.replicationstreamsyncstatusduration",
    || Duration::from_secs(1),
    "ReplicationStreamSyncStatusDuration sync replication status duration",
);
pub static REPLICATION_TASK_APPLY_TIMEOUT: Setting<Duration, Global> = Setting::new(
    "history.replicationtaskapplytimeout",
    || Duration::from_secs(20),
    "ReplicationTaskApplyTimeout is the context timeout for replication task apply, and for\nstandby parent-child verification resends",
);
pub static REPLICATION_TASK_CONVERTER_LOW_PRIORITY_LOCK_MAX_ATTEMPTS: Setting<i64, Global> =
    Setting::new(
        "history.replicationtaskconverterlowprioritylockmaxattempts",
        || 3,
        "ReplicationTaskConverterLowPriorityLockMaxAttempts is the number of busy-workflow conversion failures using\na low priority workflow lock before subsequent stream sender conversion attempts use a high priority lock.",
    );
pub static REPLICATION_TASK_FETCHER_AGGREGATION_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.replicationtaskfetcheraggregationinterval",
    || Duration::from_secs(2),
    "ReplicationTaskFetcherAggregationInterval determines how frequently the fetch requests are sent",
);
pub static REPLICATION_TASK_FETCHER_ERROR_RETRY_WAIT: Setting<Duration, Global> = Setting::new(
    "history.replicationtaskfetchererrorretrywait",
    || Duration::from_secs(1),
    "ReplicationTaskFetcherErrorRetryWait is the wait time when fetcher encounters error",
);
pub static REPLICATION_TASK_FETCHER_PARALLELISM: Setting<i64, Global> = Setting::new(
    "history.replicationtaskfetcherparallelism",
    || 4,
    "ReplicationTaskFetcherParallelism determines how many go routines we spin up for fetching tasks",
);
pub static REPLICATION_TASK_FETCHER_TIMER_JITTER_COEFFICIENT: Setting<f64, Global> = Setting::new(
    "history.replicationtaskfetchertimerjittercoefficient",
    || 0.15,
    "ReplicationTaskFetcherTimerJitterCoefficient is the jitter for fetcher timer",
);
pub static REPLICATION_TASK_PROCESSOR_CLEANUP_INTERVAL: Setting<Duration, ShardId> = Setting::new(
    "history.replicationtaskprocessorcleanupinterval",
    || Duration::from_mins(1),
    "ReplicationTaskProcessorCleanupInterval determines how frequently the cleanup replication queue",
);
pub static REPLICATION_TASK_PROCESSOR_CLEANUP_JITTER_COEFFICIENT: Setting<f64, ShardId> =
    Setting::new(
        "history.replicationtaskprocessorcleanupjittercoefficient",
        || 0.15,
        "ReplicationTaskProcessorCleanupJitterCoefficient is the jitter for cleanup timer",
    );
pub static REPLICATION_TASK_PROCESSOR_ERROR_RETRY_BACKOFF_COEFFICIENT: Setting<f64, ShardId> =
    Setting::new(
        "history.replicationtaskprocessorerrorretrybackoffcoefficient",
        || 1.2,
        "ReplicationTaskProcessorErrorRetryBackoffCoefficient is the retry wait backoff time coefficient",
    );
pub static REPLICATION_TASK_PROCESSOR_ERROR_RETRY_EXPIRATION: Setting<Duration, ShardId> =
    Setting::new(
        "history.replicationtaskprocessorerrorretryexpiration",
        || Duration::from_mins(5),
        "ReplicationTaskProcessorErrorRetryExpiration is the max retry duration for applying replication tasks",
    );
pub static REPLICATION_TASK_PROCESSOR_ERROR_RETRY_MAX_ATTEMPTS: Setting<i64, ShardId> =
    Setting::new(
        "history.replicationtaskprocessorerrorretrymaxattempts",
        || 80,
        "ReplicationTaskProcessorErrorRetryMaxAttempts is the max retry attempts for applying replication tasks",
    );
pub static REPLICATION_TASK_PROCESSOR_ERROR_RETRY_MAX_INTERVAL: Setting<Duration, ShardId> =
    Setting::new(
        "history.replicationtaskprocessorerrorretrymaxinterval",
        || Duration::from_secs(5),
        "ReplicationTaskProcessorErrorRetryMaxInterval is the retry wait backoff max duration",
    );
pub static REPLICATION_TASK_PROCESSOR_ERROR_RETRY_WAIT: Setting<Duration, ShardId> = Setting::new(
    "history.replicationtaskprocessorerrorretrywait",
    || Duration::from_secs(1),
    "ReplicationTaskProcessorErrorRetryWait is the initial retry wait when we see errors in applying replication tasks",
);
pub static REPLICATION_TASK_PROCESSOR_HOST_QPS: Setting<f64, Global> = Setting::new(
    "history.replicationtaskprocessorhostqps",
    || 1500.0,
    "ReplicationTaskProcessorHostQPS is the qps of task processing rate limiter on host level",
);
pub static REPLICATION_TASK_PROCESSOR_NO_TASK_INITIAL_WAIT: Setting<Duration, ShardId> =
    Setting::new(
        "history.replicationtaskprocessornotaskinitialwait",
        || Duration::from_secs(2),
        "ReplicationTaskProcessorNoTaskInitialWait is the wait time when not ask is returned",
    );
pub static REPLICATION_TASK_PROCESSOR_SHARD_QPS: Setting<f64, Global> = Setting::new(
    "history.replicationtaskprocessorshardqps",
    || 30.0,
    "ReplicationTaskProcessorShardQPS is the qps of task processing rate limiter on shard level",
);
pub static REPLICATOR_MAX_SKIP_TASK_COUNT: Setting<i64, Global> = Setting::new(
    "history.replicatormaxskiptaskcount",
    || 250,
    "ReplicatorMaxSkipTaskCount is maximum number of tasks that can be skipped during tasks pagination due to not meeting filtering conditions (e.g. missed namespace).",
);
pub static REPLICATOR_PROCESSOR_MAX_POLL_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.replicatorprocessormaxpollinterval",
    || Duration::from_mins(1),
    "ReplicatorProcessorMaxPollInterval is max poll interval for ReplicatorProcessor",
);
pub static REPLICATOR_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.replicatorprocessormaxpollintervaljittercoefficient",
        || 0.15,
        "ReplicatorProcessorMaxPollIntervalJitterCoefficient is the max poll interval jitter coefficient",
    );
pub static REPLICATOR_TASK_BATCH_SIZE: Setting<i64, Global> = Setting::new(
    "history.replicatortaskbatchsize",
    || 100,
    "ReplicatorTaskBatchSize is batch size for ReplicatorProcessor",
);
pub static REQUEST_ID_MAX_AGE: Setting<Duration, Namespace> = Setting::new(
    "history.requestidmaxage",
    || Duration::from_hours(168),
    "RequestIDMaxAge is the maximum age of a CHASM-attached request ID used for idempotency. In the\nexecution state (start request IDs), older request IDs are swept when a new one is added. In the CHASM request IDs\ndata node (update request IDs), older request IDs are no longer treated as duplicates, and are dropped first when\nthe node is trimmed. Set to 0 to disable age-based expiry.",
);
pub static RETENTION_TIMER_JITTER_DURATION: Setting<Duration, Global> = Setting::new(
    "history.retentiontimerjitterduration",
    || Duration::from_mins(30),
    "RetentionTimerJitterDuration is a time duration jitter to distribute timer from T0 to T0 + jitter duration",
);
pub static ROUTING_INFO_CACHE_MAX_SIZE: Setting<i64, Global> = Setting::new(
    "history.routinginfocachemaxsize",
    || 10000,
    "Maximum number of entries in the routing info cache.",
);
pub static ROUTING_INFO_CACHE_TTL: Setting<Duration, Global> = Setting::new(
    "history.routinginfocachettl",
    || Duration::from_secs(1),
    "TTL for caching task queue routing info (deployment versions and ramping state).",
);
pub static HISTORY_RPS: Setting<i64, Global> = Setting::new(
    "history.rps",
    || 3000,
    "HistoryRPS is request rate per second for each history host",
);
pub static SEND_RAW_HISTORY_BETWEEN_INTERNAL_SERVICES: Setting<bool, Global> = Setting::new(
    "history.sendrawhistorybetweeninternalservices",
    || false,
    "SendRawHistoryBetweenInternalServices is whether to send raw history events between internal temporal services",
);
pub static SEND_RAW_HISTORY_BYTES_TO_MATCHING_SERVICE: Setting<bool, Global> = Setting::new(
    "history.sendrawhistorybytestomatchingservice",
    || false,
    "SendRawHistoryBytesToMatchingService controls whether to use the new raw_history_bytes field (21) instead of raw_history field (20) when sending history to matching service. Only enable after all services are upgraded. NOTE: This flag only has effect when SendRawHistoryBetweenInternalServices is also enabled.",
);
pub static SEND_TRANSIENT_OR_SPECULATIVE_WORKFLOW_TASK_EVENTS: Setting<bool, Namespace> =
    Setting::new(
        "history.sendtransientorspeculativeworkflowtaskevents",
        || true,
        "SendTransientOrSpeculativeWorkflowTaskEvents controls whether GetWorkflowExecutionHistory returns non-durable transient or speculative workflow task events. Enabled by default but can be disabled per namespace if it causes compatibility problems.",
    );
pub static SHARD_FINALIZER_TIMEOUT: Setting<Duration, Global> = Setting::new(
    "history.shardfinalizertimeout",
    || Duration::from_secs(2),
    "ShardFinalizerTimeout configures if and for how long the shard will attempt\nto cleanup any of its associated data, such as workflow contexts. If set to zero, the finalizer is disabled.",
);
pub static SHARD_FIRST_UPDATE_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.shardfirstupdateinterval",
    || Duration::from_secs(10),
    "ShardFirstUpdateInterval is the time interval after which the first shard info update will happen.\n\t\tIt should be smaller than ShardUpdateMinInterval",
);
pub static SHARD_IO_CONCURRENCY: Setting<i64, Global> = Setting::new(
    "history.shardioconcurrency",
    || 1,
    "ShardIOConcurrency controls the concurrency of persistence operations in shard context",
);
pub static SHARD_IO_TIMEOUT: Setting<Duration, Global> = Setting::new(
    "history.shardiotimeout",
    || Duration::from_secs(5),
    "ShardIOTimeout sets the timeout for persistence operations in the shard context",
);
pub static SHARD_LINGER_OWNERSHIP_CHECK_QPS: Setting<i64, Global> = Setting::new(
    "history.shardlingerownershipcheckqps",
    || 4,
    "ShardLingerOwnershipCheckQPS is the frequency to perform shard ownership\nchecks while a shard is lingering.",
);
pub static SHARD_LINGER_TIME_LIMIT: Setting<Duration, Global> = Setting::new(
    "history.shardlingertimelimit",
    || Duration::ZERO,
    "ShardLingerTimeLimit configures if and for how long the shard controller\nwill temporarily delay closing shards after a membership update, awaiting a\nshard ownership lost error from persistence. If set to zero, shards will not delay closing.\nDo NOT use non-zero value with persistence layers that are missing AssertShardOwnership support.",
);
pub static SHARD_SYNC_MIN_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.shardsyncmininterval",
    || Duration::from_mins(5),
    "ShardSyncMinInterval is the minimal time interval which the shard info should be sync to remote",
);
pub static SHARD_UPDATE_MIN_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.shardupdatemininterval",
    || Duration::from_mins(5),
    "ShardUpdateMinInterval is the minimal time interval which the shard info can be updated",
);
pub static SHARD_UPDATE_MIN_TASKS_COMPLETED: Setting<i64, Global> = Setting::new(
    "history.shardupdatemintaskscompleted",
    || 1000,
    "ShardUpdateMinTasksCompleted is the minimum number of tasks which must be completed (across all queues) before the shard info can be updated.\nNote that once history.shardUpdateMinInterval amount of time has passed we'll update the shard info regardless of the number of tasks completed.\nWhen the this config is zero or lower we will only update shard info at most once every history.shardUpdateMinInterval.",
);
pub static HISTORY_SHUTDOWN_DRAIN_DURATION: Setting<Duration, Global> = Setting::new(
    "history.shutdowndrainduration",
    || Duration::ZERO,
    "HistoryShutdownDrainDuration is the duration of traffic drain during shutdown",
);
pub static SKIP_REAPPLICATION_BY_NAMESPACE_ID: Setting<bool, NamespaceId> = Setting::new(
    "history.skipreapplicationbynamespaceid",
    || false,
    "SkipReapplicationByNamespaceID is whether skipping a event re-application for a namespace",
);
pub static STANDBY_CLUSTER_DELAY: Setting<Duration, Global> = Setting::new(
    "history.standbyclusterdelay",
    || Duration::from_mins(5),
    "StandbyClusterDelay is the artificial delay added to standby cluster's view of active cluster's time",
);
pub static STANDBY_TASK_MISSING_EVENTS_DISCARD_DELAY: Setting<Duration, HistoryTaskType> =
    Setting::new(
        "history.standbytaskmissingeventsdiscarddelay",
        || Duration::from_mins(15),
        "StandbyTaskMissingEventsDiscardDelay is the amount of time standby cluster's will wait (if events are missing)\nbefore discarding the task",
    );
pub static STANDBY_TASK_MISSING_EVENTS_RESEND_DELAY: Setting<Duration, HistoryTaskType> =
    Setting::new(
        "history.standbytaskmissingeventsresenddelay",
        || Duration::from_mins(10),
        "StandbyTaskMissingEventsResendDelay is the amount of time standby cluster's will wait (if events are missing)\nbefore calling remote for missing events",
    );
pub static STANDBY_TASK_RE_REPLICATION_CONTEXT_TIMEOUT: Setting<Duration, NamespaceId> =
    Setting::new(
        "history.standbytaskrereplicationcontexttimeout",
        || Duration::from_secs(30),
        "StandbyTaskReReplicationContextTimeout is the context timeout for standby task re-replication",
    );
pub static HISTORY_STARTUP_MEMBERSHIP_JOIN_DELAY: Setting<Duration, Global> = Setting::new(
    "history.startupmembershipjoindelay",
    || Duration::ZERO,
    "HistoryStartupMembershipJoinDelay is the duration a history instance waits\nbefore joining membership after starting.",
);
pub static HISTORY_TASK_DLQ_ENABLED: Setting<bool, Global> = Setting::new(
    "history.taskdlqenabled",
    || true,
    "HistoryTaskDLQEnabled enables the history task DLQ. This applies to internal tasks like transfer and timer tasks.",
);
pub static HISTORY_TASK_DLQ_ERROR_RULES: Setting<Vec<converters::TaskDlqErrorRule>, Global> =
    Setting::with_converter(
        "history.taskdlqerrorrules",
        converters::task_dlq_error_rules,
        Vec::new,
        "HistoryTaskDLQErrorRules is a list of rules. A task whose processing error matches any rule is sent to DLQ.",
    );
pub static HISTORY_TASK_DLQ_INTERNAL_ERRORS: Setting<bool, Global> = Setting::new(
    "history.taskdlqinternalerrors",
    || false,
    "HistoryTaskDLQInternalErrors causes history task processing to send tasks failing with serviceerror.Internal to\nthe dlq (or will drop them if not enabled)",
);
pub static HISTORY_TASK_DLQ_UNEXPECTED_ERROR_ATTEMPTS: Setting<i64, Global> = Setting::new(
    "history.taskdlqunexpectederrorattempts",
    || 70,
    "HistoryTaskDLQUnexpectedErrorAttempts is the number of task execution attempts before sending the task to DLQ.",
);
pub static TASK_SCHEDULER_ENABLE_EXECUTION_QUEUE_SCHEDULER: Setting<bool, Global> = Setting::new(
    "history.taskschedulerenableexecutionqueuescheduler",
    || false,
    "TaskSchedulerEnableExecutionQueueScheduler enables the execution queue scheduler\nthat processes tasks for contended workflows sequentially to avoid busy workflow errors",
);
pub static TASK_SCHEDULER_ENABLE_RATE_LIMITER: Setting<bool, Global> = Setting::new(
    "history.taskschedulerenableratelimiter",
    || false,
    "TaskSchedulerEnableRateLimiter indicates if task scheduler rate limiter should be enabled",
);
pub static TASK_SCHEDULER_ENABLE_RATE_LIMITER_SHADOW_MODE: Setting<bool, Global> = Setting::new(
    "history.taskschedulerenableratelimitershadowmode",
    || true,
    "TaskSchedulerEnableRateLimiterShadowMode indicates if task scheduler rate limiter should run in shadow mode\ni.e. through rate limiter and emit metrics but do not actually block/throttle task scheduling",
);
pub static TASK_SCHEDULER_EXECUTION_QUEUE_SCHEDULER_MAX_QUEUES: Setting<i64, Global> = Setting::new(
    "history.taskschedulerexecutionqueueschedulermaxqueues",
    || 500,
    "TaskSchedulerExecutionQueueSchedulerMaxQueues is the maximum number of concurrent per-workflow queues in the execution queue scheduler.\nWhen this limit is reached, new workflows will fall back to the base FIFO scheduler.",
);
pub static TASK_SCHEDULER_EXECUTION_QUEUE_SCHEDULER_QUEUE_CONCURRENCY: Setting<i64, Global> =
    Setting::new(
        "history.taskschedulerexecutionqueueschedulerqueueconcurrency",
        || 2,
        "TaskSchedulerExecutionQueueSchedulerQueueConcurrency is the max number of worker goroutines per workflow queue.\nHigher values allow limited parallelism per workflow. Values <= 0 are capped to 1.",
    );
pub static TASK_SCHEDULER_EXECUTION_QUEUE_SCHEDULER_QUEUE_TTL: Setting<Duration, Global> =
    Setting::new(
        "history.taskschedulerexecutionqueueschedulerqueuettl",
        || Duration::from_secs(5),
        "TaskSchedulerExecutionQueueSchedulerQueueTTL is how long a per-workflow queue goroutine waits idle before exiting.",
    );
pub static TASK_SCHEDULER_GLOBAL_MAX_QPS: Setting<i64, Global> = Setting::new(
    "history.taskschedulerglobalmaxqps",
    || 0,
    "TaskSchedulerGlobalMaxQPS is the max qps all task schedulers in the cluster can schedule tasks\nIf value less or equal to 0, will fall back to TaskSchedulerMaxQPS",
);
pub static TASK_SCHEDULER_GLOBAL_NAMESPACE_MAX_QPS: Setting<i64, Namespace> = Setting::new(
    "history.taskschedulerglobalnamespacemaxqps",
    || 0,
    "TaskSchedulerGlobalNamespaceMaxQPS is the max qps all task schedulers in the cluster can schedule tasks for a certain namespace\nIf value less or equal to 0, will fall back to TaskSchedulerNamespaceMaxQPS",
);
pub static TASK_SCHEDULER_INACTIVE_CHANNEL_DELETION_DELAY: Setting<Duration, Global> = Setting::new(
    "history.taskschedulerinactivechanneldeletiondelay",
    || Duration::from_hours(1),
    "TaskSchedulerInactiveChannelDeletionDelay the time delay before a namespace's' channel is removed from the scheduler",
);
pub static TASK_SCHEDULER_MAX_QPS: Setting<i64, Global> = Setting::new(
    "history.taskschedulermaxqps",
    || 0,
    "TaskSchedulerMaxQPS is the max qps task schedulers on a host can schedule tasks\nIf value less or equal to 0, will fall back to HistoryPersistenceMaxQPS",
);
pub static TASK_SCHEDULER_NAMESPACE_MAX_QPS: Setting<i64, Namespace> = Setting::new(
    "history.taskschedulernamespacemaxqps",
    || 0,
    "TaskSchedulerNamespaceMaxQPS is the max qps task schedulers on a host can schedule tasks for a certain namespace\nIf value less or equal to 0, will fall back to HistoryPersistenceNamespaceMaxQPS",
);
pub static TASK_SCHEDULER_RATE_LIMITER_STARTUP_DELAY: Setting<Duration, Global> = Setting::new(
    "history.taskschedulerratelimiterstartupdelay",
    || Duration::from_secs(5),
    "TaskSchedulerRateLimiterStartupDelay is the duration to wait after startup before enforcing task scheduler rate limiting",
);
pub static TASK_THROTTLE_CONTROLLER: Setting<TaskThrottleControllerSettings, Global> =
    Setting::structure(
        "history.taskthrottlecontroller",
        || TaskThrottleControllerSettings {
            min_rate: 1.0,
            max_rate: 10000.0,
            initial_rate: 1000.0,
            key_ttl: Duration::from_mins(5),
            beta: 0.85,
            increase_ratio: 0.1,
            loss_threshold: 0.05,
            window: Duration::from_secs(1),
            max_keys: 1024,
            ..Default::default()
        },
        "TaskThrottleController tunes host level pacing of history task retries refused by namespace\nAPS, persistence, or remote Nexus caller RPS limits. Outbound caller RPS retries also require\nhistory.enableOutboundTaskThrottleController. Unset fields keep their defaults.\nFields: Enabled, MinRate, MaxRate, InitialRate, KeyTTL, Beta, IncreaseRatio, LossThreshold,\nWindow, MaxKeys. See TaskThrottleControllerSettings comments for details.",
    );
pub static HISTORY_THROTTLED_LOG_RPS: Setting<i64, Global> = Setting::new(
    "history.throttledlogrps",
    || 4,
    "HistoryThrottledLogRPS is the rate limit on number of log messages emitted per second for throttled logger",
);
pub static TIMER_PROCESSOR_MAX_POLL_HOST_RPS: Setting<i64, Global> = Setting::new(
    "history.timerprocessormaxpollhostrps",
    || 0,
    "TimerProcessorMaxPollHostRPS is max poll rate per second for all timer processor on a host",
);
pub static TIMER_PROCESSOR_MAX_POLL_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.timerprocessormaxpollinterval",
    || Duration::from_mins(5),
    "TimerProcessorMaxPollInterval is max poll interval for timer processor",
);
pub static TIMER_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.timerprocessormaxpollintervaljittercoefficient",
        || 0.15,
        "TimerProcessorMaxPollIntervalJitterCoefficient is the max poll interval jitter coefficient",
    );
pub static TIMER_PROCESSOR_MAX_POLL_RPS: Setting<i64, Global> = Setting::new(
    "history.timerprocessormaxpollrps",
    || 20,
    "TimerProcessorMaxPollRPS is max poll rate per second for timer processor",
);
pub static TIMER_PROCESSOR_MAX_TIME_SHIFT: Setting<Duration, Global> = Setting::new(
    "history.timerprocessormaxtimeshift",
    || Duration::from_secs(1),
    "TimerProcessorMaxTimeShift is the max shift timer processor can have",
);
pub static TIMER_PROCESSOR_POLL_BACKOFF_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.timerprocessorpollbackoffinterval",
    || Duration::from_secs(5),
    "TimerProcessorPollBackoffInterval is the poll backoff interval if task redispatcher's size exceeds limit for timer processor",
);
pub static TIMER_PROCESSOR_SCHEDULER_ACTIVE_ROUND_ROBIN_WEIGHTS: Setting<Map, Namespace> =
    Setting::new(
        "history.timerprocessorscheduleractiveroundrobinweights",
        Map::new,
        "TimerProcessorSchedulerActiveRoundRobinWeights is the priority round robin weights used by timer task scheduler for active namespaces",
    );
pub static TIMER_PROCESSOR_SCHEDULER_STANDBY_ROUND_ROBIN_WEIGHTS: Setting<Map, Namespace> =
    Setting::new(
        "history.timerprocessorschedulerstandbyroundrobinweights",
        Map::new,
        "TimerProcessorSchedulerStandbyRoundRobinWeights is the priority round robin weights used by timer task scheduler for standby namespaces",
    );
pub static TIMER_PROCESSOR_SCHEDULER_WORKER_COUNT: Setting<i64, Global> = Setting::new(
    "history.timerprocessorschedulerworkercount",
    || 512,
    "TimerProcessorSchedulerWorkerCount is the number of workers in the host level task scheduler for timer processor",
);
pub static TIMER_PROCESSOR_UPDATE_ACK_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.timerprocessorupdateackinterval",
    || Duration::from_secs(30),
    "TimerProcessorUpdateAckInterval is update interval for timer processor",
);
pub static TIMER_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.timerprocessorupdateackintervaljittercoefficient",
        || 0.15,
        "TimerProcessorUpdateAckIntervalJitterCoefficient is the update interval jitter coefficient",
    );
pub static TIMER_QUEUE_MAX_READER_COUNT: Setting<i64, Global> = Setting::new(
    "history.timerqueuemaxreadercount",
    || 2,
    "TimerQueueMaxReaderCount is the max number of readers in one multi-cursor timer queue",
);
pub static TIMER_TASK_BATCH_SIZE: Setting<i64, Global> = Setting::new(
    "history.timertaskbatchsize",
    || 100,
    "TimerTaskBatchSize is batch size for timer processor to process tasks",
);
pub static TRANSFER_PROCESSOR_ENSURE_CLOSE_BEFORE_DELETE: Setting<bool, Global> = Setting::new(
    "history.transferprocessorensureclosebeforedelete",
    || true,
    "TransferProcessorEnsureCloseBeforeDelete means we ensure the execution is closed before we delete it",
);
pub static TRANSFER_PROCESSOR_MAX_POLL_HOST_RPS: Setting<i64, Global> = Setting::new(
    "history.transferprocessormaxpollhostrps",
    || 0,
    "TransferProcessorMaxPollHostRPS is max poll rate per second for all transferQueueProcessor on a host",
);
pub static TRANSFER_PROCESSOR_MAX_POLL_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.transferprocessormaxpollinterval",
    || Duration::from_mins(1),
    "TransferProcessorMaxPollInterval max poll interval for transferQueueProcessor",
);
pub static TRANSFER_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.transferprocessormaxpollintervaljittercoefficient",
        || 0.15,
        "TransferProcessorMaxPollIntervalJitterCoefficient is the max poll interval jitter coefficient",
    );
pub static TRANSFER_PROCESSOR_MAX_POLL_RPS: Setting<i64, Global> = Setting::new(
    "history.transferprocessormaxpollrps",
    || 20,
    "TransferProcessorMaxPollRPS is max poll rate per second for transferQueueProcessor",
);
pub static TRANSFER_PROCESSOR_POLL_BACKOFF_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.transferprocessorpollbackoffinterval",
    || Duration::from_secs(5),
    "TransferProcessorPollBackoffInterval is the poll backoff interval if task redispatcher's size exceeds limit for transferQueueProcessor",
);
pub static TRANSFER_PROCESSOR_SCHEDULER_ACTIVE_ROUND_ROBIN_WEIGHTS: Setting<Map, Namespace> =
    Setting::new(
        "history.transferprocessorscheduleractiveroundrobinweights",
        Map::new,
        "TransferProcessorSchedulerActiveRoundRobinWeights is the priority round robin weights used by transfer task scheduler for active namespaces",
    );
pub static TRANSFER_PROCESSOR_SCHEDULER_STANDBY_ROUND_ROBIN_WEIGHTS: Setting<Map, Namespace> =
    Setting::new(
        "history.transferprocessorschedulerstandbyroundrobinweights",
        Map::new,
        "TransferProcessorSchedulerStandbyRoundRobinWeights is the priority round robin weights used by transfer task scheduler for standby namespaces",
    );
pub static TRANSFER_PROCESSOR_SCHEDULER_WORKER_COUNT: Setting<i64, Global> = Setting::new(
    "history.transferprocessorschedulerworkercount",
    || 512,
    "TransferProcessorSchedulerWorkerCount is the number of workers in the host level task scheduler for transferQueueProcessor",
);
pub static TRANSFER_PROCESSOR_UPDATE_ACK_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.transferprocessorupdateackinterval",
    || Duration::from_secs(30),
    "TransferProcessorUpdateAckInterval is update interval for transferQueueProcessor",
);
pub static TRANSFER_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.transferprocessorupdateackintervaljittercoefficient",
        || 0.15,
        "TransferProcessorUpdateAckIntervalJitterCoefficient is the update interval jitter coefficient",
    );
pub static TRANSFER_QUEUE_MAX_READER_COUNT: Setting<i64, Global> = Setting::new(
    "history.transferqueuemaxreadercount",
    || 2,
    "TransferQueueMaxReaderCount is the max number of readers in one multi-cursor transfer queue",
);
pub static TRANSFER_TASK_BATCH_SIZE: Setting<i64, Global> = Setting::new(
    "history.transfertaskbatchsize",
    || 100,
    "TransferTaskBatchSize is batch size for transferQueueProcessor",
);
pub static VALIDATE_REPLICATION_TASK_SOURCE_CLUSTER: Setting<bool, Global> = Setting::new(
    "history.validatereplicationtasksourcecluster",
    || true,
    "ValidateReplicationTaskSourceCluster controls whether inbound workflow replication tasks are accepted only from clusters in the namespace cluster list.",
);
pub static VERIFY_CHASM_SKIP_CLEAN_UPDATES: Setting<bool, Namespace> = Setting::new(
    "history.verifychasmskipcleanupdates",
    || false,
    "VerifyCHASMSkipCleanUpdates makes a CHASM UpdateComponent call that would skip persisting a clean update persist\nit anyway, and log a failed assertion (\"CHASM transaction judged clean has changes to persist\") if the write changes\nanything that skipping it would have dropped. It takes precedence over history.enableCHASMSkipCleanUpdates, and costs a\ncopy of the execution info and state per transaction of a non-workflow execution.\nThis setting is temporary, for the rollout of history.enableCHASMSkipCleanUpdates: turn it on first, and turn on the\nskip only after it has run for a while without logging that assertion. Functional tests run with it on. It will be\nremoved once the skip is enabled by default.",
);
pub static VERSION_MEMBERSHIP_CACHE_MAX_SIZE: Setting<i64, Global> = Setting::new(
    "history.versionmembershipcachemaxsize",
    || 10000,
    "Maximum number of entries in the version membership cache.",
);
pub static VERSION_MEMBERSHIP_CACHE_TTL: Setting<Duration, Global> = Setting::new(
    "history.versionmembershipcachettl",
    || Duration::from_secs(1),
    "TTL for caching RPC results that check whether a version is present in a task queue.",
);
pub static VISIBILITY_PROCESSOR_ENABLE_CLOSE_WORKFLOW_CLEANUP: Setting<bool, Namespace> =
    Setting::new(
        "history.visibilityprocessorenablecloseworkflowcleanup",
        || false,
        "VisibilityProcessorEnableCloseWorkflowCleanup to clean up the mutable state after visibility\nclose task has been processed. Must use Elasticsearch as visibility store, otherwise workflow\ndata (eg: search attributes) will be lost after workflow is closed.",
    );
pub static VISIBILITY_PROCESSOR_ENSURE_CLOSE_BEFORE_DELETE: Setting<bool, Global> = Setting::new(
    "history.visibilityprocessorensureclosebeforedelete",
    || false,
    "VisibilityProcessorEnsureCloseBeforeDelete means we ensure the visibility of an execution is closed before we delete its visibility records",
);
pub static VISIBILITY_PROCESSOR_MAX_POLL_HOST_RPS: Setting<i64, Global> = Setting::new(
    "history.visibilityprocessormaxpollhostrps",
    || 0,
    "VisibilityProcessorMaxPollHostRPS is max poll rate per second for all visibilityQueueProcessor on a host",
);
pub static VISIBILITY_PROCESSOR_MAX_POLL_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.visibilityprocessormaxpollinterval",
    || Duration::from_mins(1),
    "VisibilityProcessorMaxPollInterval max poll interval for visibilityQueueProcessor",
);
pub static VISIBILITY_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.visibilityprocessormaxpollintervaljittercoefficient",
        || 0.15,
        "VisibilityProcessorMaxPollIntervalJitterCoefficient is the max poll interval jitter coefficient",
    );
pub static VISIBILITY_PROCESSOR_MAX_POLL_RPS: Setting<i64, Global> = Setting::new(
    "history.visibilityprocessormaxpollrps",
    || 20,
    "VisibilityProcessorMaxPollRPS is max poll rate per second for visibilityQueueProcessor",
);
pub static VISIBILITY_PROCESSOR_POLL_BACKOFF_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.visibilityprocessorpollbackoffinterval",
    || Duration::from_secs(5),
    "VisibilityProcessorPollBackoffInterval is the poll backoff interval if task redispatcher's size exceeds limit for visibilityQueueProcessor",
);
pub static VISIBILITY_PROCESSOR_RELOCATE_ATTRIBUTES_MIN_BLOB_SIZE: Setting<i64, Namespace> =
    Setting::new(
        "history.visibilityprocessorrelocateattributesminblobsize",
        || 0,
        "VisibilityProcessorRelocateAttributesMinBlobSize is the minimum size in bytes of memo or search\nattributes.",
    );
pub static VISIBILITY_PROCESSOR_SCHEDULER_ACTIVE_ROUND_ROBIN_WEIGHTS: Setting<Map, Namespace> =
    Setting::new(
        "history.visibilityprocessorscheduleractiveroundrobinweights",
        Map::new,
        "VisibilityProcessorSchedulerActiveRoundRobinWeights is the priority round robin weights by visibility task scheduler for active namespaces",
    );
pub static VISIBILITY_PROCESSOR_SCHEDULER_STANDBY_ROUND_ROBIN_WEIGHTS: Setting<Map, Namespace> =
    Setting::new(
        "history.visibilityprocessorschedulerstandbyroundrobinweights",
        Map::new,
        "VisibilityProcessorSchedulerStandbyRoundRobinWeights is the priority round robin weights by visibility task scheduler for standby namespaces",
    );
pub static VISIBILITY_PROCESSOR_SCHEDULER_WORKER_COUNT: Setting<i64, Global> = Setting::new(
    "history.visibilityprocessorschedulerworkercount",
    || 512,
    "VisibilityProcessorSchedulerWorkerCount is the number of workers in the host level task scheduler for visibilityQueueProcessor",
);
pub static VISIBILITY_PROCESSOR_UPDATE_ACK_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.visibilityprocessorupdateackinterval",
    || Duration::from_secs(30),
    "VisibilityProcessorUpdateAckInterval is update interval for visibilityQueueProcessor",
);
pub static VISIBILITY_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT: Setting<f64, Global> =
    Setting::new(
        "history.visibilityprocessorupdateackintervaljittercoefficient",
        || 0.15,
        "VisibilityProcessorUpdateAckIntervalJitterCoefficient is the update interval jitter coefficient",
    );
pub static VISIBILITY_QUEUE_MAX_READER_COUNT: Setting<i64, Global> = Setting::new(
    "history.visibilityqueuemaxreadercount",
    || 2,
    "VisibilityQueueMaxReaderCount is the max number of readers in one multi-cursor visibility queue",
);
pub static VISIBILITY_TASK_BATCH_SIZE: Setting<i64, Global> = Setting::new(
    "history.visibilitytaskbatchsize",
    || 100,
    "VisibilityTaskBatchSize is batch size for visibilityQueueProcessor",
);
pub static WORKFLOW_HEARTBEAT_NOTIFICATION_DISPATCH_TIMEOUT: Setting<Duration, Namespace> =
    Setting::new(
        "history.workflowheartbeatnotificationdispatchtimeout",
        || Duration::from_millis(600),
        "WorkflowHeartbeatNotificationDispatchTimeout limits how long History waits for Matching to dispatch a Workflow Task heartbeat notification and receive a worker response.\nIf any Matching host still uses component.nexusoperations.limit.dispatch.task.timeout.min for worker commands,\nthis timeout must exceed that buffer by enough time for dispatch and response delivery.",
    );
pub static WORKFLOW_HEARTBEAT_NOTIFICATION_ROLLOUT_PERCENT: Setting<i64, Namespace> = Setting::new(
    "history.workflowheartbeatnotificationrolloutpercent",
    || 0,
    "WorkflowHeartbeatNotificationRolloutPercent selects a stable percentage of workflows per namespace for heartbeat notifications. Zero selects none; 100 selects all.\nKeep at zero until all Matching hosts support matching.latencySensitiveMinDispatchTimeout. Disable before rolling Matching back to a version without that support.",
);
pub static WORKFLOW_ID_REUSE_MINIMAL_INTERVAL: Setting<Duration, Namespace> = Setting::new(
    "history.workflowidreuseminimalinterval",
    || Duration::from_secs(1),
    "WorkflowIdReuseMinimalInterval is used for timing how soon users can create new workflow with the same workflow ID.",
);
pub static WORKFLOW_RESEND_HOST_MAX_IN_FLIGHT: Setting<i64, Global> = Setting::new(
    "history.workflowresendhostmaxinflight",
    || 16,
    "WorkflowResendHostMaxInFlight caps the total number of asynchronous parent and child workflow\nresends that may run concurrently on a history host. Values less than one reject all asynchronous\nworkflow resends.",
);
pub static WORKFLOW_TASK_COMPLETION_BUFFER_NAMESPACE_RATIO: Setting<f64, Namespace> = Setting::new(
    "history.workflowtaskcompletionbuffernamespaceratio",
    || 0.5,
    "WorkflowTaskCompletionBufferNamespaceRatio is the fraction of the process-wide pagination buffer\n\t\tlimit (WorkflowTaskCompletionBufferTotalSizeLimit) that a single namespace may hold at once, so one\n\t\tnamespace cannot exhaust the whole process budget.",
);
pub static WORKFLOW_TASK_COMPLETION_BUFFER_NEW_PAGINATION_RATIO: Setting<f64, Namespace> =
    Setting::new(
        "history.workflowtaskcompletionbuffernewpaginationratio",
        || 0.75,
        "WorkflowTaskCompletionBufferNewPaginationRatio controls when the server stops accepting new paginated\n\t\tRespondWorkflowTaskCompleted requests. Once the pagination buffers use more than this fraction of\n\t\tWorkflowTaskCompletionBufferTotalSizeLimit (or of a namespace's share), a new request is rejected\n\t\twhen its first page arrives, but in-flight requests are still accepted up to the full\n\t\tlimit. Values outside (0, 1] are treated as 1.",
    );
pub static WORKFLOW_TASK_COMPLETION_BUFFER_SIZE_LIMIT: Setting<i64, Namespace> = Setting::new(
    "history.workflowtaskcompletionbuffersizelimit",
    || 41943040,
    "WorkflowTaskCompletionBufferSizeLimit is the limit in bytes on the total\n\t\tsize of buffered pages in paginated RespondWorkflowTaskCompleted requests for a single workflow task.",
);
pub static WORKFLOW_TASK_COMPLETION_BUFFER_TOTAL_SIZE_LIMIT: Setting<i64, Global> = Setting::new(
    "history.workflowtaskcompletionbuffertotalsizelimit",
    || 1073741824,
    "WorkflowTaskCompletionBufferTotalSizeLimit is the process wide limit in bytes on the total\n\t\tsize of buffers allocated for in-flight pages of RespondWorkflowTaskCompleted requests. A page that would push\n\t\tthe total over this limit is rejected. Setting to 0 disables the limit.",
);
pub static WORKFLOW_TASK_CRITICAL_ATTEMPTS: Setting<i64, Global> = Setting::new(
    "history.workflowtaskcriticalattempt",
    || 10,
    "WorkflowTaskCriticalAttempts is the number of attempts for a workflow task that's regarded as critical",
);
pub static WORKFLOW_TASK_HEARTBEAT_TIMEOUT: Setting<Duration, Namespace> = Setting::new(
    "history.workflowtaskheartbeattimeout",
    || Duration::from_mins(30),
    "WorkflowTaskHeartbeatTimeout for workflow task heartbeat",
);
pub static WORKFLOW_TASK_RETRY_MAX_INTERVAL: Setting<Duration, Global> = Setting::new(
    "history.workflowtaskretrymaxinterval",
    || Duration::from_mins(10),
    "WorkflowTaskRetryMaxInterval is the maximum interval added to a workflow task's startToClose timeout for slowing down retry",
);
pub static XDC_CACHE_MAX_SIZE_BYTES: Setting<i64, Global> = Setting::new(
    "history.xdccachemaxsizebytes",
    || 8388608,
    "XDCCacheMaxSizeBytes is max size of events cache in bytes",
);
pub static INTERNAL_FRONTEND_GLOBAL_NAMESPACE_RPS: Setting<i64, Namespace> = Setting::new(
    "internal-frontend.globalnamespacerps",
    || 0,
    "InternalFrontendGlobalNamespaceRPS is workflow namespace rate limit per second across\nall internal-frontends.",
);
pub static INTERNAL_FRONTEND_GLOBAL_NAMESPACE_VISIBILITY_RPS: Setting<i64, Namespace> =
    Setting::new(
        "internal-frontend.globalnamespacerps.visibility",
        || 0,
        "InternalFrontendGlobalNamespaceVisibilityRPS is workflow namespace rate limit per second\nacross all internal-frontends.\nThis config is EXPERIMENTAL and may be changed or removed in a later release.",
    );
pub static BLOB_SIZE_LIMIT_ERROR: Setting<i64, Namespace> = Setting::new(
    "limit.blobsize.error",
    || 2097152,
    "BlobSizeLimitError is the per event blob size limit",
);
pub static BLOB_SIZE_LIMIT_WARN: Setting<i64, Namespace> = Setting::new(
    "limit.blobsize.warn",
    || 524288,
    "BlobSizeLimitWarn is the per event blob size limit for warning",
);
pub static NEXUS_ENDPOINT_DESCRIPTION_MAX_SIZE: Setting<i64, Namespace> = Setting::new(
    "limit.endpointdescriptionmaxsize",
    || 20000,
    "Maximum size of Nexus Endpoint description payload in bytes including data and metadata.",
);
pub static NEXUS_ENDPOINT_EXTERNAL_URL_MAX_LENGTH: Setting<i64, Global> = Setting::new(
    "limit.endpointexternalurlmaxlength",
    || 4096,
    "NexusEndpointExternalURLMaxLength is the maximum length of a Nexus endpoint external target URL.",
);
pub static NEXUS_ENDPOINT_LIST_DEFAULT_PAGE_SIZE: Setting<i64, Global> = Setting::new(
    "limit.endpointlistdefaultpagesize",
    || 100,
    "NexusEndpointListDefaultPageSize is the default page size for listing Nexus endpoints.",
);
pub static NEXUS_ENDPOINT_LIST_MAX_PAGE_SIZE: Setting<i64, Global> = Setting::new(
    "limit.endpointlistmaxpagesize",
    || 1000,
    "NexusEndpointListMaxPageSize is the maximum page size for listing Nexus endpoints.",
);
pub static NEXUS_ENDPOINT_NAME_MAX_LENGTH: Setting<i64, Global> = Setting::new(
    "limit.endpointnamemaxlength",
    || 200,
    "NexusEndpointNameMaxLength is the maximum length of a Nexus endpoint name.",
);
pub static HISTORY_COUNT_LIMIT_ERROR: Setting<i64, Namespace> = Setting::new(
    "limit.historycount.error",
    || 51200,
    "HistoryCountLimitError is the per workflow execution history event count limit",
);
pub static HISTORY_COUNT_SUGGEST_CONTINUE_AS_NEW: Setting<i64, Namespace> = Setting::new(
    "limit.historycount.suggestcontinueasnew",
    || 4096,
    "HistoryCountSuggestContinueAsNew is the workflow execution history event count limit to\nsuggest continue-as-new (in workflow task started event)",
);
pub static HISTORY_COUNT_LIMIT_WARN: Setting<i64, Namespace> = Setting::new(
    "limit.historycount.warn",
    || 10240,
    "HistoryCountLimitWarn is the per workflow execution history event count limit for warning",
);
pub static HISTORY_MAX_PAGE_SIZE: Setting<i64, Namespace> = Setting::new(
    "limit.historymaxpagesize",
    || 256,
    "HistoryMaxPageSize is default max size for GetWorkflowExecutionHistory in one page",
);
pub static HISTORY_SIZE_LIMIT_ERROR: Setting<i64, Namespace> = Setting::new(
    "limit.historysize.error",
    || 52428800,
    "HistorySizeLimitError is the per workflow execution history size limit",
);
pub static HISTORY_SIZE_SUGGEST_CONTINUE_AS_NEW: Setting<i64, Namespace> = Setting::new(
    "limit.historysize.suggestcontinueasnew",
    || 4194304,
    "HistorySizeSuggestContinueAsNew is the workflow execution history size limit to suggest\ncontinue-as-new (in workflow task started event)",
);
pub static HISTORY_SIZE_LIMIT_WARN: Setting<i64, Namespace> = Setting::new(
    "limit.historysize.warn",
    || 10485760,
    "HistorySizeLimitWarn is the per workflow execution history size limit for warning",
);
pub static MAX_ID_LENGTH_LIMIT: Setting<i64, Global> = Setting::new(
    "limit.maxidlength",
    || 1000,
    "MaxIDLengthLimit is the length limit for various IDs, including: Namespace, TaskQueue, WorkflowID, ActivityID, TimerID,\nWorkflowType, ActivityType, SignalName, MarkerName, ErrorReason/FailureReason/CancelCause, Identity, RequestID",
);
pub static MEMO_SIZE_LIMIT_ERROR: Setting<i64, Namespace> = Setting::new(
    "limit.memosize.error",
    || 2097152,
    "MemoSizeLimitError is the per event memo size limit",
);
pub static MEMO_SIZE_LIMIT_WARN: Setting<i64, Namespace> = Setting::new(
    "limit.memosize.warn",
    || 2048,
    "MemoSizeLimitWarn is the per event memo size limit for warning",
);
pub static MUTABLE_STATE_ACTIVITY_FAILURE_SIZE_LIMIT_ERROR: Setting<i64, Namespace> = Setting::new(
    "limit.mutablestateactivityfailuresize.error",
    || 4096,
    "MutableStateActivityFailureSizeLimitError is the per activity failure size limit for workflow mutable state.\nIf exceeded, failure will be truncated before being stored in mutable state.",
);
pub static MUTABLE_STATE_ACTIVITY_FAILURE_SIZE_LIMIT_WARN: Setting<i64, Namespace> = Setting::new(
    "limit.mutablestateactivityfailuresize.warn",
    || 2048,
    "MutableStateActivityFailureSizeLimitWarn is the per activity failure size warning limit for workflow mutable state",
);
pub static MUTABLE_STATE_ACTIVITY_FAILURE_TOTAL_SIZE_LIMIT_ERROR: Setting<i64, Namespace> =
    Setting::new(
        "limit.mutablestateactivityfailuretotalsize.error",
        || 4194304,
        "MutableStateActivityFailureTotalSizeLimitError is the limit on the total size of the last failures\nretained across all of a workflow's pending activities. Once the total is exceeded, newly recorded activity\nfailures will be truncated. Set to 0 for no limit.",
    );
pub static MUTABLE_STATE_ACTIVITY_FAILURE_TOTAL_SIZE_LIMIT_WARN: Setting<i64, Namespace> =
    Setting::new(
        "limit.mutablestateactivityfailuretotalsize.warn",
        || 2097152,
        "MutableStateActivityFailureTotalSizeLimitWarn is the warning limit on the total size of the last\nfailures retained across all of a workflow's pending activities. Controls what is logged without changing what is stored.\nSet to 0 for no limit.",
    );
pub static MUTABLE_STATE_SIZE_LIMIT_ERROR: Setting<i64, Global> = Setting::new(
    "limit.mutablestatesize.error",
    || 8388608,
    "MutableStateSizeLimitError is the per workflow execution mutable state size limit in bytes",
);
pub static MUTABLE_STATE_SIZE_LIMIT_WARN: Setting<i64, Global> = Setting::new(
    "limit.mutablestatesize.warn",
    || 1048576,
    "MutableStateSizeLimitWarn is the per workflow execution mutable state size limit in bytes for warning",
);
pub static MUTABLE_STATE_TOMBSTONE_COUNT_LIMIT: Setting<i64, Global> = Setting::new(
    "limit.mutablestatetombstonecountlimit",
    || 16,
    "MutableStateTombstoneCountLimit is the maximum number of deleted sub state machines tracked in mutable state.",
);
pub static NUM_PENDING_ACTIVITIES_LIMIT_ERROR: Setting<i64, Namespace> = Setting::new(
    "limit.numpendingactivities.error",
    || 2000,
    "NumPendingActivitiesLimitError is the maximum number of pending activities a workflow can have before\nScheduleActivityTask will fail.",
);
pub static NUM_PENDING_CANCEL_REQUESTS_LIMIT_ERROR: Setting<i64, Namespace> = Setting::new(
    "limit.numpendingcancelrequests.error",
    || 2000,
    "NumPendingCancelRequestsLimitError is the maximum number of pending requests to cancel other workflows a workflow can have before\nRequestCancelExternalWorkflowExecution commands will fail.",
);
pub static NUM_PENDING_CHILD_EXECUTIONS_LIMIT_ERROR: Setting<i64, Namespace> = Setting::new(
    "limit.numpendingchildexecutions.error",
    || 2000,
    "NumPendingChildExecutionsLimitError is the maximum number of pending child workflows a workflow can have before\nStartChildWorkflowExecution commands will fail.",
);
pub static NUM_PENDING_SIGNALS_LIMIT_ERROR: Setting<i64, Namespace> = Setting::new(
    "limit.numpendingsignals.error",
    || 2000,
    "NumPendingSignalsLimitError is the maximum number of pending signals a workflow can have before\nSignalExternalWorkflowExecution commands from this workflow will fail.",
);
pub static REACHABILITY_QUERY_BUILD_ID_LIMIT: Setting<i64, Global> = Setting::new(
    "limit.reachabilityquerybuildids",
    || 5,
    "ReachabilityQueryBuildIdLimit limits the number of build ids that can be requested in a single call to the\nDescribeTaskQueue API with ReportTaskQueueReachability==true, or to the GetWorkerTaskReachability API.",
);
pub static REACHABILITY_TASK_QUEUE_SCAN_LIMIT: Setting<i64, Global> = Setting::new(
    "limit.reachabilitytaskqueuescan",
    || 20,
    "ReachabilityTaskQueueScanLimit limits the number of task queues to scan when responding to a\nGetWorkerTaskReachability query.",
);
pub static TASK_QUEUES_PER_BUILD_ID_LIMIT: Setting<i64, Namespace> = Setting::new(
    "limit.taskqueuesperbuildid",
    || 20,
    "TaskQueuesPerBuildIdLimit limits the number of task queue names that can be mapped to a single build id.",
);
pub static MAX_USER_METADATA_DETAILS_SIZE: Setting<i64, Namespace> = Setting::new(
    "limit.usermetadatadetailssize",
    || 20000,
    "MaxUserMetadataDetailsSize is the maximum size of user metadata details payloads in bytes.",
);
pub static MAX_USER_METADATA_SUMMARY_SIZE: Setting<i64, Namespace> = Setting::new(
    "limit.usermetadatasummarysize",
    || 400,
    "MaxUserMetadataSummarySize is the maximum size of user metadata summary payloads in bytes.",
);
pub static VERSION_BUILD_ID_LIMIT_PER_QUEUE: Setting<i64, Namespace> = Setting::new(
    "limit.versionbuildidlimitperqueue",
    || 100,
    "VersionBuildIdLimitPerQueue is the max number of build IDs allowed to be defined in the versioning data for a\ntask queue. Update requests which would cause the versioning data to exceed this number will fail with a\nFailedPrecondition error.",
);
pub static VERSION_COMPATIBLE_SET_LIMIT_PER_QUEUE: Setting<i64, Namespace> = Setting::new(
    "limit.versioncompatiblesetlimitperqueue",
    || 10,
    "VersionCompatibleSetLimitPerQueue is the max number of compatible sets allowed in the versioning data for a task\nqueue. Update requests which would cause the versioning data to exceed this number will fail with a\nFailedPrecondition error.",
);
pub static WORKER_BUILD_ID_SIZE_LIMIT: Setting<i64, Global> = Setting::new(
    "limit.workerbuildidsize",
    || 255,
    "WorkerBuildIdSizeLimit is the byte length limit for a worker build id as used in the rpc methods for updating\nthe version sets for a task queue.\nDo not set this to a value higher than 255 for clusters using SQL based persistence due to predefined VARCHAR\ncolumn width.",
);
pub static ASSIGNMENT_RULE_LIMIT_PER_QUEUE: Setting<i64, Namespace> = Setting::new(
    "limit.wv.assignmentrulelimitperqueue",
    || 100,
    "AssignmentRuleLimitPerQueue is the max number of Build ID assignment rules allowed to be defined in the\nversioning data for a task queue. Update requests which would cause the versioning data to exceed this number\nwill fail with a FailedPrecondition error.",
);
pub static REDIRECT_RULE_LIMIT_PER_QUEUE: Setting<i64, Namespace> = Setting::new(
    "limit.wv.redirectrulelimitperqueue",
    || 500,
    "RedirectRuleLimitPerQueue is the max number of compatible redirect rules allowed to be defined\nin the versioning data for a task queue. Update requests which would cause the versioning data to exceed this\nnumber will fail with a FailedPrecondition error.",
);
pub static REDIRECT_RULE_MAX_UPSTREAM_BUILD_I_DS_PER_QUEUE: Setting<i64, Namespace> = Setting::new(
    "limit.wv.redirectrulemaxupstreambuildidsperqueue",
    || 50,
    "RedirectRuleMaxUpstreamBuildIDsPerQueue is the max number of compatible redirect rules allowed to be connected\nin one chain in the versioning data for a task queue. Update requests which would cause the versioning data\nto exceed this number will fail with a FailedPrecondition error.",
);
pub static MATCHING_ALIGN_MEMBERSHIP_CHANGE: Setting<Duration, Global> = Setting::new(
    "matching.alignmembershipchange",
    || Duration::ZERO,
    "MatchingAlignMembershipChange is a duration to align matching's membership changes to.\nThis can help reduce effects of task queue movement.",
);
pub static MATCHING_BACKLOG_METRICS_EMIT_INTERVAL: Setting<Duration, TaskQueue> = Setting::new(
    "matching.backlogmetricsemitinterval",
    || Duration::from_mins(1),
    "How often to emit version-attributed backlog metrics. Done on an interval because accurate attribution requires checking the routing config of a task queue to correctly attribute the default queue's tasks to the appropriate current or ramping versions. Set to zero to disable version-attributed backlog metrics.",
);
pub static MATCHING_BACKLOG_NEGLIGIBLE_AGE: Setting<Duration, TaskQueue> = Setting::new(
    "matching.backlognegligibleage",
    || Duration::from_secs(5),
    "MatchingBacklogNegligibleAge is a threshold for negligible vs significant backlogs:\nIf the head of the backlog is older than this, then we stop sync match and forwarding to ensure\nmore equal dispatch order among partitions. We also forward sticky polls to partitions with\nhigher-priority backlog.",
);
pub static MATCHING_BACKLOG_TASK_FORWARD_TIMEOUT: Setting<Duration, TaskQueue> = Setting::new(
    "matching.backlogtaskforwardtimeout",
    || Duration::from_mins(1),
    "Timeout for forwarded backlog task (requires new matcher)",
);
pub static MATCHING_CONNECTION_CLOSE_DELAY: Setting<Duration, Global> = Setting::new(
    "matching.connectionclosedelay",
    || Duration::from_secs(30),
    "MatchingConnectionCloseDelay delays closing a cached matching client connection after its host\nleaves the membership ring, giving in-flight long-polls time to drain before the connection is closed.",
);
pub static MATCHING_DEPLOYMENT_VERSION_MONITOR_GRACE_PERIOD: Setting<Duration, TaskQueue> =
    Setting::new(
        "matching.deploymentversionmonitorgraceperiod",
        || Duration::from_mins(5),
        "Grace period after a deployment version is registered before the monitor starts checking whether it appeared in task queue user data. If the version is still missing after this period, a counter is emitted every MatchingDeploymentVersionMonitorInterval.",
    );
pub static MATCHING_DEPLOYMENT_VERSION_MONITOR_INTERVAL: Setting<Duration, TaskQueue> =
    Setting::new(
        "matching.deploymentversionmonitorinterval",
        || Duration::from_mins(1),
        "How often to check and emit deployment_version_missing_from_user_data after the grace period has elapsed.",
    );
pub static MATCHING_DEPLOYMENT_WORKFLOW_VERSION: Setting<i64, Namespace> = Setting::new(
    "matching.deploymentworkflowversion",
    || 2,
    "MatchingDeploymentWorkflowVersion controls what version of the logic should the manager workflows use.",
);
pub static MATCHING_EMIT_TASK_DISPATCH_LATENCY_AT_POLL: Setting<bool, TaskQueue> = Setting::new(
    "matching.emittaskdispatchlatencyatpoll",
    || true,
    "When enabled, TaskDispatchLatencyPerTaskQueue is emitted when responding to poll requests (with extra tags\nlike partition and worker-version) instead of being emitted at the matcher level.",
);
pub static MATCHING_ENABLE_FAIRNESS: Setting<GradualChange<bool>, TaskQueue> =
    Setting::with_converter(
        "matching.enablefairness",
        gradual_change,
        || GradualChange::fixed(false),
        "Enable fairness for task dispatching.",
    );
pub static MATCHING_ENABLE_POLLER_AUTOSCALING_METRICS: Setting<bool, Global> = Setting::new(
    "matching.enablepollerautoscalingmetrics",
    || false,
    "MatchingEnablePollerAutoscalingMetrics controls whether to export poller autoscaling metrics.\nThe metric has dimensions: namespace, taskqueue, and task_type (Workflow, Activity, Nexus). Disabled by\ndefault as namespace cardinality can be high and this requires a metrics collection system that can handle it.",
);
pub static MATCHING_ENABLE_POLLER_SCALING_DECISION_METRICS: Setting<bool, TaskQueue> = Setting::new(
    "matching.enablepollerscalingdecisionmetrics",
    || true,
    "MatchingEnablePollerScalingDecisionMetrics, when enabled, causes matching to emit the poller_scale_decision\nmetric describing why pollers are scaled up, down, or held for a physical task queue. Enabled by default; can be\ndisabled or scoped by namespace and/or task queue.",
);
pub static MATCHING_ENABLE_TASK_QUEUE_CONCURRENCY_LIMITS: Setting<bool, Namespace> = Setting::new(
    "matching.enabletaskqueueconcurrencylimits",
    || false,
    "Enables configuring and enforcing task queue concurrency limits in the namespace.",
);
pub static MATCHING_ENABLE_TASK_QUEUE_USER_DATA_REVISION_MERGE: Setting<bool, Namespace> =
    Setting::new(
        "matching.enabletaskqueueuserdatarevisionmerge",
        || true,
        "When enabled, merges incoming and current worker deployment data by revision when needed to preserve delayed updates.\nWhen disabled, always uses the deployment snapshot selected by the parent clock without merging.",
    );
pub static MATCHING_ENABLE_WORKER_CONFIG_EVENTS: Setting<bool, Namespace> = Setting::new(
    "matching.enableworkerconfigevents",
    || true,
    "MatchingEnableWorkerConfigEvents controls whether to emit worker_config wide events when a worker first registers.",
);
pub static MATCHING_ENABLE_WORKER_DEPLOYMENT_VERSION_DEMOTION_SIGNAL: Setting<bool, Global> =
    Setting::new(
        "matching.enableworkerdeploymentversiondemotionsignal",
        || false,
        "MatchingEnableWorkerDeploymentVersionDemotionSignal enables the new signal-based implementation for propagating Worker Deployment Version demotions. When disabled, the existing update-based implementation is used.",
    );
pub static MATCHING_ENABLE_WORKER_METRICS_EVENTS: Setting<bool, Namespace> = Setting::new(
    "matching.enableworkermetricsevents",
    || true,
    "MatchingEnableWorkerMetricsEvents controls whether to emit worker_metrics wide events from worker heartbeats.",
);
pub static MATCHING_ENABLE_WORKER_PLUGIN_METRICS: Setting<bool, Global> = Setting::new(
    "matching.enableworkerpluginmetrics",
    || false,
    "MatchingEnableWorkerPluginMetrics controls whether to export worker plugin metrics.\nThe metric has 2 dimensions: namespace_id and plugin_name. Disabled by default as this is\nan optional feature and also requires a metrics collection system that can handle higher cardinalities.",
);
pub static MATCHING_EPHEMERAL_DATA_UPDATE_INTERVAL: Setting<Duration, TaskQueue> = Setting::new(
    "matching.ephemeraldataupdateinterval",
    || Duration::from_secs(5),
    "How often to update ephemeral data (e.g. backlog size for forwarding sticky polls).\nSet to zero to disable ephemeral data updates.",
);
pub static MATCHING_FAIRNESS_COUNTER: Setting<CounterParams, TaskQueue> = Setting::structure(
    "matching.fairnesscounter",
    || CounterParams {
        map_limit: 100,
        cms: CmSketchParams {
            w: 100,
            d: 5,
            grow: CmsGrowParams {
                skip_rate_decay: 10000,
                threshold: 0.35,
                ratio: 1.5,
                max_w: 10000,
            },
            reseed: CmsReseedParams { interval: 250000 },
        },
    },
    "Configuration for counter used in matching fairness.",
);
pub static MATCHING_FAIRNESS_KEY_RATE_LIMIT_CACHE_SIZE: Setting<i64, TaskQueue> = Setting::new(
    "matching.fairnesskeyratelimitcachesize",
    || 2000,
    "Cache size for fairness key rate limits.",
);
pub static MATCHING_FAIRNESS_PASS_DITHER: Setting<bool, TaskQueue> = Setting::new(
    "matching.fairnesspassdither",
    || false,
    "When true, dither the starting pass of new/reset fairness keys over their initial\nstride instead of starting them all at the ack level. This spreads low-weight keys ahead\nin pass-space so they don't clump at the front after a counter reset (e.g. partition\nmovement), at the cost of cross-key FIFO ordering for bursts of equal-weight new keys.",
);
pub static MATCHING_FORWARDER_MAX_CHILDREN_PER_NODE: Setting<i64, TaskQueue> = Setting::new(
    "matching.forwardermaxchildrenpernode",
    || 20,
    "MatchingForwarderMaxChildrenPerNode is the max number of children per node in the task queue partition tree",
);
pub static MATCHING_FORWARDER_MAX_OUTSTANDING_POLLS: Setting<i64, TaskQueue> = Setting::new(
    "matching.forwardermaxoutstandingpolls",
    || 1,
    "MatchingForwarderMaxOutstandingPolls is the max number of inflight polls from the forwarder",
);
pub static MATCHING_FORWARDER_MAX_OUTSTANDING_TASKS: Setting<i64, TaskQueue> = Setting::new(
    "matching.forwardermaxoutstandingtasks",
    || 1,
    "MatchingForwarderMaxOutstandingTasks is the max number of inflight addTask/queryTask from the forwarder",
);
pub static MATCHING_FORWARDER_MAX_RATE_PER_SECOND: Setting<f64, TaskQueue> = Setting::new(
    "matching.forwardermaxratepersecond",
    || 10.0,
    "MatchingForwarderMaxRatePerSecond is the max rate at which add/query can be forwarded",
);
pub static MATCHING_FORWARD_POLL_RETRY_MAX_INTERVAL: Setting<Duration, TaskQueue> = Setting::new(
    "matching.forwardpollretrymaxinterval",
    || Duration::from_secs(10),
    "Max backoff interval when retrying a rate-limited ForwardPoll from a child partition",
);
pub static MATCHING_GET_TASKS_BATCH_SIZE: Setting<i64, TaskQueue> = Setting::new(
    "matching.gettasksbatchsize",
    || 1000,
    "How many backlog tasks to read from persistence at once",
);
pub static MATCHING_GET_TASKS_RELOAD_AT: Setting<i64, TaskQueue> = Setting::new(
    "matching.gettasksreloadat",
    || 100,
    "Reload a batch of tasks when there are this many remaining. Must be less than MatchingGetTasksBatchSize.",
);
pub static MATCHING_GET_USER_DATA_LONG_POLL_TIMEOUT: Setting<Duration, Global> = Setting::new(
    "matching.getuserdatalongpolltimeout",
    || Duration::from_secs(290),
    "MatchingGetUserDataLongPollTimeout is the max length of long polls for GetUserData calls between partitions.",
);
pub static MATCHING_GET_USER_DATA_REFRESH: Setting<Duration, Global> = Setting::new(
    "matching.getuserdatarefresh",
    || Duration::from_mins(5),
    "MatchingGetUserDataRefresh is how often the user data owner refreshes data from persistence.",
);
pub static MATCHING_GRADUAL_MEMBERSHIP_CHANGE: Setting<Duration, Global> = Setting::new(
    "matching.gradualmembershipchange",
    || Duration::ZERO,
    "MatchingGradualMembershipChange is the duration over which task queue partitions are\nmoved due to a membership change. Requires matching.alignMembershipChange, which must be under\nabout 12 seconds: a change scheduled 15 seconds or more ahead happens immediately, with no window.\nAll of the cluster must be running a version that understands gradual membership changes before\nthis is enabled, and it must be disabled before downgrading to a version that doesn't. Capped at\n4 minutes.\nNote: This extends the time for matching nodes to shut down by up to this duration, so the\ntermination grace period in your deployment configuration must cover it.\n",
);
pub static MATCHING_HISTORY_MAX_PAGE_SIZE: Setting<i64, Namespace> = Setting::new(
    "matching.historymaxpagesize",
    || 256,
    "MatchingHistoryMaxPageSize is the maximum page size of history events returned on PollWorkflowTaskQueue requests",
);
pub static MATCHING_LATENCY_SENSITIVE_MIN_DISPATCH_TIMEOUT: Setting<Duration, Namespace> =
    Setting::new(
        "matching.latencysensitivemindispatchtimeout",
        || Duration::from_millis(100),
        "MatchingLatencySensitiveMinDispatchTimeout is the time Matching reserves before the request deadline to return a timeout.\nFor worker commands, including Workflow Task heartbeat notifications, it replaces component.nexusoperations.limit.dispatch.task.timeout.min.",
    );
pub static MATCHING_LIST_NEXUS_ENDPOINTS_LONG_POLL_TIMEOUT: Setting<Duration, Global> =
    Setting::new(
        "matching.listnexusendpointslongpolltimeout",
        || Duration::from_secs(290),
        "MatchingListNexusEndpointsLongPollTimeout is the max length of long polls for ListNexusEndpoints calls.",
    );
pub static MATCHING_LONG_POLL_EXPIRATION_INTERVAL: Setting<Duration, TaskQueue> = Setting::new(
    "matching.longpollexpirationinterval",
    || Duration::from_mins(1),
    "MatchingLongPollExpirationInterval is the long poll expiration interval in the matching service",
);
pub static MATCHING_MAX_DEPLOYMENTS: Setting<i64, Namespace> = Setting::new(
    "matching.maxdeployments",
    || 100,
    "MatchingMaxDeployments represents the maximum number of worker deployments that can be registered in a single namespace",
);
pub static MATCHING_MAX_FAIRNESS_KEY_WEIGHT_OVERRIDES: Setting<i64, TaskQueue> = Setting::new(
    "matching.maxfairnesskeyweightoverrides",
    || 1000,
    "Maximum number of fairness key weight overrides that can be configured for a task queue at a time.",
);
pub static MATCHING_MAX_LOADED_SINGLE_SESSION_QUEUES_GLOBAL: Setting<i64, Global> = Setting::new(
    "matching.maxloadedsinglesessionqueuesglobal",
    || 1000,
    "Cluster-wide maximum number of loaded single-session sticky partitions per namespace.\nEach matching node enforces the limit divided by the number of matching nodes, rounded down.\nA non-positive value disables enforcement.",
);
pub static MATCHING_MAX_TASK_BATCH_SIZE: Setting<i64, TaskQueue> = Setting::new(
    "matching.maxtaskbatchsize",
    || 100,
    "MatchingMaxTaskBatchSize is max batch size for task writer",
);
pub static MATCHING_MAX_TASK_DELETE_BATCH_SIZE: Setting<i64, TaskQueue> = Setting::new(
    "matching.maxtaskdeletebatchsize",
    || 100,
    "MatchingMaxTaskDeleteBatchSize is the max batch size for range deletion of tasks",
);
pub static MATCHING_MAX_TASK_QUEUE_CONCURRENCY_LIMIT: Setting<i64, Namespace> = Setting::new(
    "matching.maxtaskqueueconcurrencylimit",
    || 1000,
    "Maximum task queue concurrency limit that can be set in the namespace. Existing limits are unaffected.",
);
pub static MATCHING_MAX_TASK_QUEUE_IDLE_TIME: Setting<Duration, TaskQueue> = Setting::new(
    "matching.maxtaskqueueidletime",
    || Duration::from_mins(5),
    "MatchingMaxTaskQueueIdleTime is the time after which an idle task queue will be unloaded.\nNote: this should be greater than matching.longPollExpirationInterval and matching.getUserDataLongPollTimeout.",
);
pub static MATCHING_MAX_TASK_QUEUES_IN_DEPLOYMENT: Setting<i64, Namespace> = Setting::new(
    "matching.maxtaskqueuesindeployment",
    || 1000,
    "MatchingMaxTaskQueuesInDeployment represents the maximum number of task-queues that can be registed in a single deployment",
);
pub static MATCHING_MAX_TASK_QUEUES_IN_DEPLOYMENT_VERSION: Setting<i64, Namespace> = Setting::new(
    "matching.maxtaskqueuesindeploymentversion",
    || 100,
    "MatchingMaxTaskQueuesInDeployment represents the maximum number of task-queues that can be registered in a single worker deployment version",
);
pub static MATCHING_MAX_VERSIONS_IN_DEPLOYMENT: Setting<i64, Namespace> = Setting::new(
    "matching.maxversionsindeployment",
    || 100,
    "MatchingMaxVersionsInDeployment represents the maximum number of versions that can be registered in a single worker deployment",
);
pub static MATCHING_MAX_VERSIONS_IN_TASK_QUEUE: Setting<i64, Namespace> = Setting::new(
    "matching.maxversionsintaskqueue",
    || 200,
    "MatchingMaxVersionsInTaskQueue represents the maximum number of versions that can be registered in a single task queue.\n Should be larger than MatchingMaxVersionsInDeployment because a task queue can be in versions spanning across more than one deployments.",
);
pub static MATCHING_MAX_WAIT_FOR_POLLER_BEFORE_FWD: Setting<Duration, TaskQueue> = Setting::new(
    "matching.maxwaitforpollerbeforefwd",
    || Duration::from_millis(200),
    "MatchingMaxWaitForPollerBeforeFwd in presence of a non-negligible backlog, we resume forwarding tasks if the\nduration since last poll exceeds this threshold.",
);
pub static MATCHING_MEMBERSHIP_UNLOAD_DELAY: Setting<Duration, Global> = Setting::new(
    "matching.membershipunloaddelay",
    || Duration::from_millis(500),
    "MatchingMembershipUnloadDelay is how long to wait to re-confirm loss of ownership before unloading a task queue.\nSet to zero to disable proactive unload.",
);
pub static MATCHING_METADATA_UPDATE_ON_APPEND_INTERVAL: Setting<Duration, TaskQueue> = Setting::new(
    "matching.metadataupdateonappendinterval",
    || Duration::from_secs(5),
    "MatchingMetadataUpdateOnAppendInterval controls how often task queue metadata (e.g.\napproximate backlog count) is written along with task appends. When using Cassandra, task appends\nalways require an LWT for the range ID check, but updating the full metadata on every append adds\nextra write cost. This setting limits metadata updates to at most once per interval, piggybacking\non the append LWT. A value of 0 means always update metadata on every append (previous behavior).",
);
pub static MATCHING_NAMESPACE_RPS: Setting<i64, Namespace> = Setting::new(
    "matching.namespacerps",
    || 0,
    "MatchingNamespaceRPS is namespace rate limit per second for each matching host.\nIf value less or equal to 0, will fall back to MatchingRPS",
);
pub static MATCHING_NEXUS_ENDPOINTS_REFRESH_INTERVAL: Setting<Duration, Global> = Setting::new(
    "matching.nexusendpointsrefreshinterval",
    || Duration::from_secs(10),
    "Time to wait between calls to check that the in-memory view of Nexus endpoints matches the persisted state.",
);
pub static MATCHING_NUM_TASKQUEUE_READ_PARTITIONS: Setting<i64, TaskQueue> =
    Setting::with_constrained_defaults(
        "matching.numtaskqueuereadpartitions",
        || {
            vec![
                (
                    Constraints {
                        task_queue_name: "temporal-sys-per-ns-tq".to_owned(),
                        ..Constraints::default()
                    },
                    1,
                ),
                (
                    Constraints {
                        namespace: "temporal-system".to_owned(),
                        task_queue_name: "temporal-sys-add-search-attributes-activity-tq"
                            .to_owned(),
                        ..Constraints::default()
                    },
                    1,
                ),
                (
                    Constraints {
                        namespace: "temporal-system".to_owned(),
                        task_queue_name: "temporal-sys-delete-namespace-activity-tq".to_owned(),
                        ..Constraints::default()
                    },
                    1,
                ),
                (
                    Constraints {
                        namespace: "temporal-system".to_owned(),
                        task_queue_name: "temporal-sys-migration-activity-tq".to_owned(),
                        ..Constraints::default()
                    },
                    1,
                ),
                (Constraints::default(), 4),
            ]
        },
        "MatchingNumTaskqueueReadPartitions is the number of read partitions for a task queue",
    );
pub static MATCHING_NUM_TASKQUEUE_WRITE_PARTITIONS: Setting<i64, TaskQueue> =
    Setting::with_constrained_defaults(
        "matching.numtaskqueuewritepartitions",
        || {
            vec![
                (
                    Constraints {
                        task_queue_name: "temporal-sys-per-ns-tq".to_owned(),
                        ..Constraints::default()
                    },
                    1,
                ),
                (
                    Constraints {
                        namespace: "temporal-system".to_owned(),
                        task_queue_name: "temporal-sys-add-search-attributes-activity-tq"
                            .to_owned(),
                        ..Constraints::default()
                    },
                    1,
                ),
                (
                    Constraints {
                        namespace: "temporal-system".to_owned(),
                        task_queue_name: "temporal-sys-delete-namespace-activity-tq".to_owned(),
                        ..Constraints::default()
                    },
                    1,
                ),
                (
                    Constraints {
                        namespace: "temporal-system".to_owned(),
                        task_queue_name: "temporal-sys-migration-activity-tq".to_owned(),
                        ..Constraints::default()
                    },
                    1,
                ),
                (Constraints::default(), 4),
            ]
        },
        "MatchingNumTaskqueueWritePartitions is the number of write partitions for a task queue",
    );
pub static MATCHING_OUTSTANDING_TASK_APPENDS_THRESHOLD: Setting<i64, TaskQueue> = Setting::new(
    "matching.outstandingtaskappendsthreshold",
    || 250,
    "MatchingOutstandingTaskAppendsThreshold is the threshold for outstanding task appends",
);
pub static MATCHING_PARTITION_SCALE_ALLOWED_DRIFT: Setting<PartitionScaleAllowedDrift, TaskQueue> =
    Setting::structure(
        "matching.partitionscalealloweddrift",
        || PartitionScaleAllowedDrift {
            delta: 1,
            ratio: 1.5,
        },
        "How far off client partition scale values have to be to reject RPCs.",
    );
pub static MATCHING_PARTITION_SCALE_MANAGER: Setting<PartitionScaleManagerSettings, TaskQueue> =
    Setting::structure(
        "matching.partitionscalemanager",
        || PartitionScaleManagerSettings {
            max_rate: 0.33,
            shrink_ratio: 0.1,
            shrink_delta: 8,
            batch_size: 100,
            background_interval: Duration::from_secs(23),
            drain_buffer_time: Duration::from_secs(15),
            shadow_mode_log_interval: Duration::from_secs(30),
            ..Default::default()
        },
        "Settings for partition scale manager. Note: Partition scale manager is experimental.",
    );
pub static MATCHING_PARTITION_SCALER: Setting<SimplePartitionScalerSettings, TaskQueue> =
    Setting::with_converter(
        "matching.partitionscaler",
        converters::simple_partition_scaler,
        SimplePartitionScalerSettings::default,
        "Settings for simple partition scaler. Note: Partition scale manager is experimental.",
    );
pub static MATCHING_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS: Setting<
    DynamicRateLimitingParams,
    Global,
> = Setting::structure(
    "matching.persistencedynamicratelimitingparams",
    || DynamicRateLimitingParams {
        refresh_interval: Duration::from_secs(10),
        rate_backoff_step_size: 0.3,
        rate_increase_step_size: 0.1,
        rate_multi_min: 0.8,
        rate_multi_max: 1.0,
        ..Default::default()
    },
    "MatchingPersistenceDynamicRateLimitingParams is a struct that contains all adjustable dynamic rate limiting params.\nFields: Enabled, RefreshInterval, LatencyThreshold, ErrorThreshold, RateBackoffStepSize, RateIncreaseStepSize, RateMultiMin, RateMultiMax.\nSee DynamicRateLimitingParams comments for more details.",
);
pub static MATCHING_PERSISTENCE_GLOBAL_MAX_QPS: Setting<i64, Global> = Setting::new(
    "matching.persistenceglobalmaxqps",
    || 0,
    "MatchingPersistenceGlobalMaxQPS is the max qps matching cluster can query DB",
);
pub static MATCHING_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS: Setting<i64, Namespace> = Setting::new(
    "matching.persistenceglobalnamespacemaxqps",
    || 0,
    "MatchingPersistenceNamespaceMaxQPS is the max qps each namespace in matching cluster can query DB",
);
pub static MATCHING_PERSISTENCE_MAX_QPS: Setting<i64, Global> = Setting::new(
    "matching.persistencemaxqps",
    || 3000,
    "MatchingPersistenceMaxQPS is the max qps matching host can query DB",
);
pub static MATCHING_PERSISTENCE_NAMESPACE_MAX_QPS: Setting<i64, Namespace> = Setting::new(
    "matching.persistencenamespacemaxqps",
    || 0,
    "MatchingPersistenceNamespaceMaxQPS is the max qps each namespace on matching host can query DB",
);
pub static POLLER_HISTORY_TTL: Setting<Duration, Namespace> = Setting::new(
    "matching.pollerhistoryttl",
    || Duration::from_mins(5),
    "PollerHistoryTTL is the time to live for poller histories in the pollerHistory cache of a physical task queue. Poller histories are fetched when\n\t\trequiring a list of pollers that polled a given task queue.",
);
pub static MATCHING_POLLER_SCALING_DECISIONS_PER_SECOND: Setting<f64, TaskQueue> = Setting::new(
    "matching.pollerscalingdecisionspersecond",
    || 10.0,
    "MatchingPollerScalingDecisionsPerSecond is the maximum number of scaling decisions that will be issued per\nsecond per poller by one physical queue manager",
);
pub static MATCHING_POLLER_SCALING_BACKLOG_AGE_SCALE_UP: Setting<Duration, TaskQueue> =
    Setting::new(
        "matching.pollerscalingminimumbacklog",
        || Duration::from_millis(200),
        "MatchingPollerScalingBacklogAgeScaleUp is the minimum backlog age that must be accumulated before\na decision to scale up the number of pollers will be issued. If MatchingUseSignalsV2ForPollerScaling is true,\nthis is instead the maximum age of a dispatched task (measured from its create time) above which a scale-up\nwill be issued.",
    );
pub static MATCHING_POLLER_SCALING_TASK_ADD_TO_DISPATCH_RATIO: Setting<f64, TaskQueue> =
    Setting::new(
        "matching.pollerscalingtaskaddtodispatchratio",
        || 1.05,
        "MatchingPollerScalingTaskAddToDispatchRatio is the ratio of task add rate to task\ndispatch rate above which a decision to scale up the number of pollers will be issued. If MatchingUseSignalsV2ForPollerScaling\nis true, this is instead the ratio of task add rate to task sync match rate.",
    );
pub static MATCHING_POLLER_SCALING_WAIT_TIME: Setting<Duration, TaskQueue> = Setting::new(
    "matching.pollerscalingwaittime",
    || Duration::from_secs(5),
    "MatchingPollerScalingWaitTime is the duration a sync-matched poller must exceed before\na decision to scale down the number of pollers will be issued",
);
pub static MATCHING_PRIORITY_BACKLOG_FORWARDING: Setting<bool, TaskQueue> = Setting::new(
    "matching.prioritybacklogforwarding",
    || true,
    "Whether to forward polls to partitions with higher-priority backlog.",
);
pub static MATCHING_PRIORITY_LEVELS: Setting<i64, TaskQueue> = Setting::new(
    "matching.prioritylevels",
    || 5,
    "Number of simple priority levels (requires new matcher)",
);
pub static QUERY_POLLER_UNAVAILABLE_WINDOW: Setting<Duration, Global> = Setting::new(
    "matching.querypollerunavailablewindow",
    || Duration::from_secs(20),
    "QueryPollerUnavailableWindow WF Queries are rejected after a while if no poller has been seen within the window",
);
pub static MATCHING_QUERY_WORKFLOW_TASK_TIMEOUT_LOG_RATE: Setting<f64, TaskQueue> = Setting::new(
    "matching.queryworkflowtasktimeoutlograte",
    || 0.0,
    "MatchingQueryWorkflowTaskTimeoutLogRate defines the sampling rate for logs when a query workflow task times out. Since\nthese log lines can be noisy, we want to be able to turn on and sample selectively for each affected namespace.",
);
pub static MATCHING_RPS: Setting<i64, Global> = Setting::new(
    "matching.rps",
    || 1200,
    "MatchingRPS is request rate per second for each matching host",
);
pub static MATCHING_SESSION_WORKER_QUEUE_DRAIN_MAX_RATE_PER_SECOND: Setting<f64, TaskQueue> =
    Setting::new(
        "matching.sessionworkerqueuedrainmaxratepersecond",
        || 100.0,
        "MatchingSessionWorkerQueueDrainMaxRatePerSecond is the max rate at which a dead multi-session worker's queue asks\nHistory to unbind the workflows of its backlog tasks",
    );
pub static MATCHING_SHUTDOWN_DRAIN_DURATION: Setting<Duration, Global> = Setting::new(
    "matching.shutdowndrainduration",
    || Duration::ZERO,
    "MatchingShutdownDrainDuration is the duration of traffic drain during shutdown",
);
pub static MATCHING_SPREAD_ROUTING_BATCH_SIZE: Setting<GradualChange<i64>, Global> =
    Setting::with_converter(
        "matching.spreadroutingbatchsize",
        gradual_change,
        || GradualChange::fixed(0),
        "If non-zero, try to spread task queue partitions across matching nodes better, using the given batch size.\nDon't change this on a live cluster without using the gradual change mechanism.\n",
    );
pub static MATCHING_TASK_DELETE_INTERVAL: Setting<Duration, TaskQueue> = Setting::new(
    "matching.taskdeleteinterval",
    || Duration::from_secs(15),
    "MatchingTaskDeleteInterval is the minimum interval between task range deletions",
);
pub static TASK_QUEUE_INFO_BY_BUILD_ID_TTL: Setting<Duration, TaskQueue> = Setting::new(
    "matching.taskqueueinfobybuildidttl",
    || Duration::from_secs(5),
    "TaskQueueInfoByBuildIdTTL serves as a TTL for the cache holding DescribeTaskQueue partition results",
);
pub static MATCHING_THROTTLED_LOG_RPS: Setting<i64, Global> = Setting::new(
    "matching.throttledlogrps",
    || 20,
    "MatchingThrottledLogRPS is the rate limit on number of log messages emitted per second for throttled logger",
);
pub static MATCHING_UPDATE_ACK_INTERVAL: Setting<Duration, TaskQueue> =
    Setting::with_constrained_defaults(
        "matching.updateackinterval",
        || {
            vec![
                (
                    Constraints {
                        task_queue_name: "temporal-sys-per-ns-tq".to_owned(),
                        ..Constraints::default()
                    },
                    Duration::from_mins(5),
                ),
                (Constraints::default(), Duration::from_mins(1)),
            ]
        },
        "MatchingUpdateAckInterval is the interval for update ack",
    );
pub static MATCHING_USE_SIGNALS_V2_FOR_POLLER_SCALING: Setting<bool, TaskQueue> = Setting::new(
    "matching.usesignalsv2forpollerscaling",
    || true,
    "MatchingUseSignalsV2ForPollerScaling, when enabled, uses v2 scaling signals for poller autoscaling:\n(1) sync match rate instead of total dispatch rate for the add-to-dispatch ratio check, and\n(2) task dispatch latency instead of backlog age stats for the backlog scale-up check.",
);
pub static MATCHING_VALIDATOR_BATCH_SIZE: Setting<i64, TaskQueue> = Setting::new(
    "matching.validatorbatchsize",
    || 10,
    "MatchingValidatorBatchSize is the number of local-backlog tasks the matcher\nvalidator pulls and validates concurrently per batch. Values are clamped to the\nrange [1, 100].",
);
pub static MATCHING_VALIDATOR_VALIDATION_THRESHOLD: Setting<Duration, TaskQueue> = Setting::new(
    "matching.validatorvalidationthreshold",
    || Duration::from_mins(10),
    "MatchingValidatorValidationThreshold is the minimum time since task creation or\nthe last successful validation before the backlog task validator checks task validity.",
);
pub static WORKER_CONTROLLER_NO_POLLER_HOOK_WINDOW: Setting<Duration, Global> = Setting::new(
    "matching.workercontrollernopollerhookwindow",
    || Duration::from_secs(5),
    "WorkerControllerNoPollerHookWindow controls how recently a worker must have polled before skipping the WCI scale-up signal on an incoming query or Nexus task dispatch",
);
pub static MATCHING_WORKER_METRICS_EVENT_INTERVAL: Setting<Duration, Namespace> = Setting::new(
    "matching.workermetricseventinterval",
    || Duration::from_mins(5),
    "Minimum interval for emitting worker_metrics events for each worker instance.\nEmitting these events can be expensive. The server controls their emission frequency independently\nof the user-configured SDK heartbeat interval.",
);
pub static MATCHING_WORKER_REGISTRY_ENTRY_TTL: Setting<Duration, Global> = Setting::new(
    "matching.workerregistryentryttl",
    || Duration::from_mins(5),
    "MatchingWorkerRegistryEntryTTL is the time after which worker heartbeat entries are considered expired\nand eligible for eviction. Workers typically heartbeat every 30-60 seconds, so 5 minutes without a\nheartbeat indicates the worker is likely dead.",
);
pub static MATCHING_WORKER_REGISTRY_EVICTION_INTERVAL: Setting<Duration, Global> = Setting::new(
    "matching.workerregistryevictioninterval",
    || Duration::from_mins(1),
    "MatchingWorkerRegistryEvictionInterval is how often the worker registry runs background eviction\nto remove expired entries. Should be shorter than EntryTTL for timely cleanup. Lower values mean faster cleanup but more CPU overhead.",
);
pub static MATCHING_WORKER_REGISTRY_MAX_ENTRIES: Setting<i64, Global> = Setting::new(
    "matching.workerregistrymaxentries",
    || 1000000,
    "MatchingWorkerRegistryMaxEntries is the maximum number of worker heartbeat entries allowed across\nall namespaces. When exceeded, the oldest entries (older than MinEvictAge) are evicted.",
);
pub static MATCHING_WORKER_REGISTRY_MIN_EVICT_AGE: Setting<Duration, Global> = Setting::new(
    "matching.workerregistryminevictage",
    || Duration::from_mins(1),
    "MatchingWorkerRegistryMinEvictAge is the minimum age of worker heartbeat entries before they can be\nevicted due to capacity pressure. This prevents evicting recently-heartbeated workers even when\nthe registry is at capacity. Lower values help handle crash-looping workers more aggressively.",
);
pub static MATCHING_WORKER_REGISTRY_NUM_BUCKETS: Setting<i64, Global> = Setting::new(
    "matching.workerregistrynumbuckets",
    || 10,
    "MatchingWorkerRegistryNumBuckets is the number of buckets used to partition the worker registry\nkeyspace for reduced lock contention. Changes require a restart to take effect.",
);
pub static MATCHING_DELETED_RULE_RETENTION_TIME: Setting<Duration, Namespace> = Setting::new(
    "matching.wv.deletedruleretentiontime",
    || Duration::from_hours(336),
    "MatchingDeletedRuleRetentionTime is the length of time that deleted Version Assignment Rules and\nDeleted Redirect Rules will be kept in the DB (with DeleteTimestamp). After this time, the tombstones are deleted at the next time update of versioning data for the task queue.",
);
pub static REACHABILITY_BUILD_ID_VISIBILITY_GRACE_PERIOD: Setting<Duration, Namespace> =
    Setting::new(
        "matching.wv.reachabilitybuildidvisibilitygraceperiod",
        || Duration::from_mins(3),
        "ReachabilityBuildIdVisibilityGracePeriod is the time period for which deleted versioning rules are still considered active\nto account for the delay in updating the build id field in visibility. Not yet supported for GetDeploymentReachability. We recommend waiting\nat least 2 minutes between changing the current deployment and calling GetDeployment, so that newly started workflow executions using the\nrecently-current deployment can arrive in visibility.",
    );
pub static REACHABILITY_CACHE_CLOSED_W_FS_TTL: Setting<Duration, Global> = Setting::new(
    "matching.wv.reachabilitycacheclosedwfsttl",
    || Duration::from_mins(10),
    "ReachabilityCacheClosedWFsTTL is the TTL for the reachability closed workflows cache.",
);
pub static REACHABILITY_CACHE_OPEN_W_FS_TTL: Setting<Duration, Global> = Setting::new(
    "matching.wv.reachabilitycacheopenwfsttl",
    || Duration::from_mins(1),
    "ReachabilityCacheOpenWFsTTL is the TTL for the reachability open workflows cache.",
);
pub static VERSION_DRAINAGE_STATUS_REFRESH_INTERVAL: Setting<Duration, Namespace> = Setting::new(
    "matching.wv.versiondrainagestatusrefreshinterval",
    || Duration::from_mins(3),
    "VersionDrainageStatusRefreshInterval is the interval at which each draining deployment version refreshes its\nDrainage Status by querying visibility for open pinned workflows using that version.",
);
pub static VERSION_DRAINAGE_STATUS_VISIBILITY_GRACE_PERIOD: Setting<Duration, Namespace> =
    Setting::new(
        "matching.wv.versiondrainagestatusvisibilitygraceperiod",
        || Duration::from_mins(3),
        "VersionDrainageStatusVisibilityGracePeriod is the time period for which non-current / non-ramping worker deployment versions\nare still considered active to account for the delay in updating the build id field in visibility.",
    );
pub static METRICS_BREAKDOWN_BY_BUILD_ID: Setting<bool, TaskQueue> = Setting::new(
    "metrics.breakdownbybuildid",
    || true,
    "MetricsBreakdownByBuildID determines if Worker Deployment tags in Matching and History metrics should\ncontain actual deployment and build ID values. When disabled, the deployment and build ID tags are empty, and the\n'worker_version' tag in metrics contains a generic \"__versioned__\" value. Regardless of this config, the\n'worker_version' tag value for unversioned task queues is \"__unversioned__\". Disable this option if the version cardinality\nis too high for your observability stack. Disabling this option will disable all the per-Task Queue gauges such as\nbacklog lag, count, and age for VERSIONED queues.",
);
pub static METRICS_BREAKDOWN_BY_PARTITION: Setting<bool, TaskQueue> = Setting::new(
    "metrics.breakdownbypartition",
    || true,
    "MetricsBreakdownByPartition determines if the 'partition' tag in Matching metrics should\ncontain the actual normal partition ID or a generic __normal__ value. Regardless of this config, the tag value for sticky\nqueues will be \"__sticky__\". Disable this option if the partition cardinality is too high for your\nobservability stack. Disabling this option will disable all the per-Task Queue gauges such as backlog lag, count, and age.",
);
pub static METRICS_BREAKDOWN_BY_TASK_QUEUE: Setting<bool, TaskQueue> = Setting::new(
    "metrics.breakdownbytaskqueue",
    || true,
    "MetricsBreakdownByTaskQueue determines if the 'taskqueue' tag in Matching and History metrics should\ncontain the actual TQ name or a generic __omitted__ value. Disable this option if the cardinality is too high for your\nobservability stack. Disabling this option will disable all the per-Task Queue gauges such as backlog lag, count, and age.",
);
pub static SLOW_REQUEST_LOGGING_THRESHOLD: Setting<Duration, Global> = Setting::new(
    "rpc.slowrequestloggingthreshold",
    || Duration::from_secs(5),
    "SlowRequestLoggingThreshold is the threshold above which a gRPC request is considered slow and logged.",
);
pub static SCHEDULER_SPEC_MAX_ITERATIONS: Setting<i64, Global> = Setting::new(
    "scheduler.specmaxiterations",
    || 1209600,
    "SchedulerSpecMaxIterations is the hard bound on how many excluded candidate times the\nscheduler evaluates while searching for a schedule's next action time before giving up with an\nerror and stopping the schedule.",
);
pub static SCHEDULER_SPEC_WARN_ITERATIONS: Setting<i64, Global> = Setting::new(
    "scheduler.specwarniterations",
    || 86400,
    "SchedulerSpecWarnIterations is how many excluded candidate times the scheduler evaluates\nwhile searching for a schedule's next action time before emitting a warning (metric + log). It\nis non-fatal: the search continues past this threshold.",
);
pub static CHASM_SCHEDULER_TIME_SKIPPING_ENABLED: Setting<bool, Namespace> = Setting::new(
    "system.chasmschedulertimeskippingenabled",
    || false,
    "CHASMSchedulerTimeSkippingEnabled allows time skipping for CHASM schedules.",
);
pub static CLUSTER_METADATA_REFRESH_INTERVAL: Setting<Duration, Global> = Setting::new(
    "system.clustermetadatarefreshinterval",
    || Duration::from_mins(1),
    "ClusterMetadataRefreshInterval is config to manage cluster metadata table refresh interval",
);
pub static DEADLOCK_ABORT_PROCESS: Setting<bool, Global> = Setting::new(
    "system.deadlock.abortprocess",
    || false,
    "Whether the deadlock detector should abort the process",
);
pub static DEADLOCK_DUMP_GOROUTINES: Setting<bool, Global> = Setting::new(
    "system.deadlock.dumpgoroutines",
    || true,
    "Whether the deadlock detector should dump goroutines",
);
pub static DEADLOCK_FAIL_HEALTH_CHECK: Setting<bool, Global> = Setting::new(
    "system.deadlock.failhealthcheck",
    || false,
    "Whether the deadlock detector should cause the grpc server to fail health checks",
);
pub static DEADLOCK_INTERVAL: Setting<Duration, Global> = Setting::new(
    "system.deadlock.interval",
    || Duration::from_mins(1),
    "How often the detector checks each root.",
);
pub static DEADLOCK_MAX_WORKERS_PER_ROOT: Setting<i64, Global> = Setting::new(
    "system.deadlock.maxworkersperroot",
    || 10,
    "How many extra goroutines can be created per root.",
);
pub static DISABLE_STREAMING_AUTHORIZER: Setting<bool, Global> = Setting::new(
    "system.disablestreamingauthorizer",
    || false,
    "DisableStreamingAuthorizer is the key to disable the auth on streaming endpoint",
);
pub static DISALLOW_QUERY: Setting<bool, Namespace> = Setting::new(
    "system.disallowquery",
    || false,
    "DisallowQuery is the key to disallow query for a namespace",
);
pub static EMIT_NAMESPACE_LIFECYCLE_EVENTS: Setting<bool, Global> = Setting::new(
    "system.emitnamespacelifecycleevents",
    || false,
    "EmitNamespaceLifecycleEvents controls whether services emit NamespaceLifecycle and NamespaceReplicationLifecycle wide events. Cluster-level; default off.",
);
pub static ENABLE_ACTIVITY_EAGER_DISPATCH_CHECK: Setting<bool, Namespace> = Setting::new(
    "system.enableactivityeagerdispatchcheck",
    || false,
    "EnableActivityEagerDispatchCheck controls whether history asks matching for a grant before eagerly dispatching an activity.",
);
pub static ENABLE_ACTIVITY_EAGER_EXECUTION: Setting<bool, Namespace> = Setting::new(
    "system.enableactivityeagerexecution",
    || true,
    "EnableActivityEagerExecution indicates if activity eager execution is enabled per namespace",
);
pub static ENABLE_ACTIVITY_RETRY_STAMP_INCREMENT: Setting<bool, Global> = Setting::new(
    "system.enableactivityretrystampincrement",
    || false,
    "EnableActivityRetryStampIncrement indicates if activity retry stamp increment is enabled",
);
pub static ENABLE_CANCEL_ACTIVITY_WORKER_COMMAND: Setting<bool, Namespace> = Setting::new(
    "system.enablecancelactivityworkercommand",
    || true,
    "EnableCancelActivityWorkerCommand enables pushing activity cancellation to workers via Nexus worker commands",
);
pub static ENABLE_CROSS_NAMESPACE_COMMANDS: Setting<bool, Global> = Setting::new(
    "system.enablecrossnamespacecommands",
    || false,
    "EnableCrossNamespaceCommands is the key to enable commands for external namespaces",
);
pub static ENABLE_DATA_LOSS_METRICS: Setting<bool, Global> = Setting::new(
    "system.enabledatalossmetrics",
    || false,
    "EnableDataLossMetrics determines whether dataloss metrics are emitted when dataloss errors are encountered",
);
pub static ENABLE_DEPLOYMENTS: Setting<bool, Namespace> = Setting::new(
    "system.enabledeployments",
    || false,
    "EnableDeployments enables deployments (deprecated versioning v3 pre-release) in all services,\nincluding deployment-related RPCs in the frontend, deployment entity workflows in the worker,\nand deployment interaction in matching and history.",
);
pub static ENABLE_DEPLOYMENT_VERSIONS: Setting<bool, Namespace> = Setting::new(
    "system.enabledeploymentversions",
    || true,
    "EnableDeploymentVersions enables deployment versions (versioning v3) in all services,\nincluding deployment-related RPCs in the frontend, deployment version entity workflows in the worker,\nand deployment interaction in matching and history.",
);
pub static ENABLE_EAGER_WORKFLOW_START: Setting<bool, Namespace> = Setting::new(
    "system.enableeagerworkflowstart",
    || true,
    "Toggles \"eager workflow start\" - returning the first workflow task inline in the\nresponse to a StartWorkflowExecution request and skipping the trip through matching.",
);
pub static ENABLE_INTERNODE_CLIENT_KEEP_ALIVE: Setting<bool, Global> = Setting::new(
    "system.enableinternodeclientkeepalive",
    || false,
    "enableInternodeClientKeepAlive is the config to enable keep alive for inter-node connections on client side.",
);
pub static ENABLE_INTERNODE_SERVER_KEEP_ALIVE: Setting<bool, Global> = Setting::new(
    "system.enableinternodeserverkeepalive",
    || false,
    "enableInternodeServerKeepAlive is the config to enable keep alive for inter-node connections on server side.",
);
pub static ENABLE_NAMESPACE_NOT_ACTIVE_AUTO_FORWARDING: Setting<bool, Namespace> = Setting::new(
    "system.enablenamespacenotactiveautoforwarding",
    || true,
    "EnableNamespaceNotActiveAutoForwarding whether enabling DC auto forwarding to active cluster\nfor signal / start / signal with start API if namespace is not active",
);
pub static ENABLE_PARENT_CLOSE_POLICY_WORKER: Setting<bool, Global> = Setting::new(
    "system.enableparentclosepolicyworker",
    || true,
    "EnableParentClosePolicyWorker decides whether or not enable system workers for processing parent close policy task",
);
pub static ENABLE_READ_FROM_HISTORY_ARCHIVAL: Setting<bool, Global> = Setting::new(
    "system.enablereadfromhistoryarchival",
    || false,
    "EnableReadFromHistoryArchival is key for enabling reading history from archival store",
);
pub static ENABLE_READ_FROM_SECONDARY_VISIBILITY: Setting<bool, Namespace> = Setting::new(
    "system.enablereadfromsecondaryvisibility",
    || false,
    "EnableReadFromSecondaryVisibility is the config to enable read from secondary visibility",
);
pub static ENABLE_READ_FROM_VISIBILITY_ARCHIVAL: Setting<bool, Global> = Setting::new(
    "system.enablereadfromvisibilityarchival",
    || false,
    "EnableReadFromVisibilityArchival is key for enabling reading visibility from archival store",
);
pub static ENABLE_RINGPOP_TLS: Setting<bool, Global> = Setting::new(
    "system.enableringpoptls",
    || false,
    "EnableRingpopTLS controls whether to use TLS for ringpop, using the same \"internode\" TLS\nconfig as the other services.",
);
pub static ENABLE_SEND_TARGET_VERSION_CHANGED: Setting<bool, Namespace> = Setting::new(
    "system.enablesendtargetversionchanged",
    || true,
    "EnableSendTargetVersionChanged lets Pinned workflows receive TargetWorkerDeploymentVersionChanged=true when a new target version is available for that workflow.",
);
pub static ENABLE_STICKY_QUERY: Setting<bool, Namespace> = Setting::new(
    "system.enablestickyquery",
    || true,
    "EnableStickyQuery indicates if sticky query should be enabled per namespace",
);
pub static ENABLE_SUGGEST_CA_N_ON_NEW_TARGET_VERSION: Setting<bool, Namespace> = Setting::new(
    "system.enablesuggestcanonnewtargetversion",
    || false,
    "EnableSuggestCaNOnNewTargetVersion lets Pinned workflows receive SuggestContinueAsNew when a new target version is available.",
);
pub static ENABLE_WORKFLOW_EAGER_DISPATCH_CHECK: Setting<bool, Namespace> = Setting::new(
    "system.enableworkfloweagerdispatchcheck",
    || false,
    "EnableWorkflowEagerDispatchCheck controls whether history asks matching for a grant before eagerly starting a workflow.",
);
pub static FORCE_NAMESPACE_SELECTED_API_AUTO_FORWARDING: Setting<bool, Namespace> = Setting::new(
    "system.forcenamespaceselectedapiautoforwarding",
    || false,
    "ForceNamespaceSelectedAPIAutoForwarding forces selective (whitelist) API forwarding for the namespace when true, overriding all-apis-forwarding policy for that namespace",
);
pub static FORCE_NEXUS_ENDPOINT_REFRESH_ON_READ: Setting<bool, Global> = Setting::new(
    "system.forcenexusendpointrefreshonread",
    || false,
    "ForceNexusEndpointRefreshOnRead forces the Nexus endpoint registry to refresh from matching service on read.\nThis effectively bypasses the cache so that endpoint writes are visible to readers immediately, instead of after the\nnext background long-poll refresh. This should not be turned on in production, as it would introduce scalability\nand reliability problems.",
);
pub static FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ: Setting<bool, Global> = Setting::new(
    "system.forcesearchattributescacherefreshonread",
    || false,
    "ForceSearchAttributesCacheRefreshOnRead forces refreshing search attributes cache on a read operation, so we always\nget the latest data from DB. This effectively bypasses cache value and is used to facilitate testing of changes in\nsearch attributes. This should not be turned on in production.",
);
pub static HEALTH_CHECK_HISTORY_GRPC_SETTINGS: Setting<HealthSettings, Global> = Setting::structure(
    "system.healthcheckhistorygrpcsettings",
    HealthSettings::default,
    "controls history gRPC latency and error-ratio health check thresholds: an overall bucket across all endpoints plus optional named endpoint groups; empty disables the group checks",
);
pub static HISTORY_ARCHIVAL_STATE: Setting<String, Global> = Setting::new(
    "system.historyarchivalstate",
    String::new,
    "HistoryArchivalState is key for the state of history archival",
);
pub static HISTORY_HEALTH_SIGNAL_LATENCY_WINDOW_COUNT: Setting<i64, Global> = Setting::new(
    "system.historyhealthsignallatencywindowcount",
    || 10,
    "historyHealthSignalLatencyWindowCount is the number of signal windows to compute latencies over",
);
pub static HISTORY_HEALTH_SIGNAL_LATENCY_WINDOW_SIZE: Setting<Duration, Global> = Setting::new(
    "system.historyhealthsignallatencywindowsize",
    || Duration::from_secs(5),
    "historyHealthSignalLatencyWindowSize is the time window size in seconds for aggregating latencies",
);
pub static HISTORY_HEALTH_SIGNAL_METRICS_ENABLED: Setting<bool, Global> = Setting::new(
    "system.historyhealthsignalmetricsenabled",
    || true,
    "HistoryHealthSignalMetricsEnabled determines whether history service RPC metrics are emitted",
);
pub static HISTORY_HEALTH_SIGNAL_PERCENTILE_LATENCY_SETTINGS: Setting<
    LatencyHealthChecksPerPercentile,
    Global,
> = Setting::structure(
    "system.historyhealthsignalpercentilelatencysettings",
    LatencyHealthChecksPerPercentile::default,
    "historyHealthSignalPercentileLatencySettings controls what latency health checks are enabled and enforced for the history system",
);
pub static HISTORY_HEALTH_SIGNAL_USE_PERCENTILES: Setting<bool, Global> = Setting::new(
    "system.historyhealthsignalusepercentiles",
    || false,
    "historyHealthSignalUsePercentiles controls whether we use the p99 latency for health checking instead of the mean latency",
);
pub static LOG_ALL_REQ_ERRORS: Setting<bool, Namespace> = Setting::new(
    "system.logallreqerrors",
    || false,
    "When set to true, logs all RPC/request errors for the namespace, not just unexpected ones.",
);
pub static MAX_CALLBACKS_PER_WORKFLOW: Setting<i64, Namespace> = Setting::new(
    "system.maxcallbacksperworkflow",
    || 32,
    "MaxCallbacksPerWorkflow is the maximum number of callbacks that can be attached to a workflow.",
);
pub static MAX_SERVICE_ERROR_MESSAGE_LENGTH: Setting<i64, Global> = Setting::new(
    "system.maxserviceerrormessagelength",
    || 4000,
    "MaxServiceErrorMessageLength is the max length of service error message. If it's longer, it will be truncated.",
);
pub static NAMESPACE_CACHE_REFRESH_INTERVAL: Setting<Duration, Global> = Setting::new(
    "system.namespacecacherefreshinterval",
    || Duration::from_secs(2),
    "NamespaceCacheRefreshInterval is the key for namespace cache refresh interval dynamic config",
);
pub static NAMESPACE_MIN_RETENTION_GLOBAL: Setting<Duration, Global> = Setting::new(
    "system.namespaceminretentionglobal",
    || Duration::from_hours(24),
    "Minimum retention duration for global namespaces. This value should only be lowered for testing purposes.",
);
pub static NAMESPACE_MIN_RETENTION_LOCAL: Setting<Duration, Global> = Setting::new(
    "system.namespaceminretentionlocal",
    || Duration::from_hours(1),
    "Minimum retention duration for local namespaces. This value should only be lowered for testing purposes.",
);
pub static NAMESPACE_REPLICATION_TRANSPORT_MODE: Setting<String, Global> = Setting::with_converter(
    "system.namespacereplicationtransportmode",
    |v| convert::string_enum(v, &["legacy", "shadow", "chasm"]),
    || "legacy".to_owned(),
    "NamespaceReplicationTransportMode selects the outgoing namespace replication transport: legacy, shadow, or chasm.\nEnable chasm only after compatible frontend/history binaries and authoritative replication observability are deployed on every participating cluster.\nChanging this setting does not disable incoming authoritative deliveries or stop existing CHASM executions.",
);
pub static HTTP_TRACE_CONFIG: Setting<HttpClientTraceConfig, Global> = Setting::with_converter(
    "system.nexushttptraceconfig",
    converters::http_client_trace,
    converters::default_http_client_trace,
    "Configuration options for controlling additional tracing for Nexus HTTP requests. Fields: Enabled, ForwardingEnabled, MinAttempt, MaxAttempt, Hooks. See HTTPClientTraceConfig comments for more detail.",
);
pub static NEXUS_READ_THROUGH_CACHE_SIZE: Setting<i64, Global> = Setting::new(
    "system.nexusreadthroughcachesize",
    || 100,
    "The size of the Nexus endpoint registry's readthrough LRU cache - the cache is a secondary cache and is only\nused when the first cache layer has a miss. Requires server restart for change to be applied.",
);
pub static NEXUS_READ_THROUGH_CACHE_TTL: Setting<Duration, Global> = Setting::new(
    "system.nexusreadthroughcachettl",
    || Duration::from_secs(30),
    "The TTL of the Nexus endpoint registry's readthrough LRU cache - the cache is a secondary cache and is only\nused when the first cache layer has a miss. Requires server restart for change to be applied.",
);
pub static NUM_CONSECUTIVE_WORKFLOW_TASK_PROBLEMS_TO_TRIGGER_SEARCH_ATTRIBUTE: Setting<
    i64,
    Namespace,
> = Setting::new(
    "system.numconsecutiveworkflowtaskproblemstotriggersearchattribute",
    || 5,
    "NumConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute is the number of consecutive workflow task problems to trigger the TemporalReportedProblems search attribute.\nSetting this to 0 prevents the search attribute from being set when a problem is detected, and unset when the problem is resolved.",
);
pub static OPERATOR_RPS_RATIO: Setting<f64, Global> = Setting::new(
    "system.operatorrpsratio",
    || 0.2,
    "OperatorRPSRatio is the percentage of the rate limit provided to priority rate limiters that should be used for\noperator API calls (highest priority). Should be >0.0 and <= 1.0 (defaults to 20% if not specified)",
);
pub static PERSISTENCE_HEALTH_SIGNAL_AGGREGATION_ENABLED: Setting<bool, Global> = Setting::new(
    "system.persistencehealthsignalaggregationenabled",
    || true,
    "PersistenceHealthSignalAggregationEnabled determines whether persistence latency and error averages are tracked",
);
pub static PERSISTENCE_HEALTH_SIGNAL_BUFFER_SIZE: Setting<i64, Global> = Setting::new(
    "system.persistencehealthsignalbuffersize",
    || 5000,
    "PersistenceHealthSignalBufferSize is the maximum number of persistence signals to buffer in memory per signal key",
);
pub static PERSISTENCE_HEALTH_SIGNAL_LATENCY_WINDOW_COUNT: Setting<i64, Global> = Setting::new(
    "system.persistencehealthsignallatencywindowcount",
    || 10,
    "PersistenceHealthSignalLatencyWindowCount is the number of signal windows to compute latencies over",
);
pub static PERSISTENCE_HEALTH_SIGNAL_LATENCY_WINDOW_SIZE: Setting<Duration, Global> = Setting::new(
    "system.persistencehealthsignallatencywindowsize",
    || Duration::from_secs(5),
    "PersistenceHealthSignalLatencyWindowSize is the time window size in seconds for aggregating latencies",
);
pub static PERSISTENCE_HEALTH_SIGNAL_METRICS_ENABLED: Setting<bool, Global> = Setting::new(
    "system.persistencehealthsignalmetricsenabled",
    || true,
    "PersistenceHealthSignalMetricsEnabled determines whether persistence shard RPS metrics are emitted",
);
pub static PERSISTENCE_HEALTH_SIGNAL_PERCENTILE_LATENCY_SETTINGS: Setting<
    LatencyHealthChecksPerPercentile,
    Global,
> = Setting::structure(
    "system.persistencehealthsignalpercentilelatencysettings",
    LatencyHealthChecksPerPercentile::default,
    "persistenceHealthSignalPercentileLatencySettings controls what latency health checks are enabled and enforced for the persistence system",
);
pub static PERSISTENCE_HEALTH_SIGNAL_PERCENTILES_ENABLED: Setting<bool, Global> = Setting::new(
    "system.persistencehealthsignalpercentilesenabled",
    || false,
    "PersistenceHealthSignalPercentilesEnabled determines whether persistence latency is tracked using distribution objects",
);
pub static PERSISTENCE_HEALTH_SIGNAL_WINDOW_SIZE: Setting<Duration, Global> = Setting::new(
    "system.persistencehealthsignalwindowsize",
    || Duration::from_secs(10),
    "PersistenceHealthSignalWindowSize is the time window size in seconds for aggregating persistence signals",
);
pub static PERSISTENCE_QPS_BURST_RATIO: Setting<f64, Global> = Setting::new(
    "system.persistenceqpsburstratio",
    || 1.0,
    "PersistenceQPSBurstRatio is the burst ratio for persistence QPS. This flag controls the burst ratio for all services.",
);
pub static POLL_WAIT_FOR_NAMESPACE_RATE_LIMIT_TOKEN: Setting<bool, Namespace> = Setting::new(
    "system.pollwaitfornamespaceratelimittoken",
    || false,
    "PollWaitForNamespaceRateLimitToken controls whether poll requests wait for\na namespace RPS rate limit token to become available instead of immediately rejecting\nwith ResourceExhausted. When enabled, poll requests block until a token is available\nor the request context deadline is reached. The concurrent request rate limiter fires\nbefore this limiter and will still reject requests that exceed the concurrent limit.",
);
pub static REFRESH_NEXUS_ENDPOINTS_LONG_POLL_TIMEOUT: Setting<Duration, Global> = Setting::new(
    "system.refreshnexusendpointslongpolltimeout",
    || Duration::from_mins(5),
    "RefreshNexusEndpointsLongPollTimeout is the maximum duration of background long poll requests to update Nexus endpoints.",
);
pub static REFRESH_NEXUS_ENDPOINTS_MIN_WAIT: Setting<Duration, Global> = Setting::new(
    "system.refreshnexusendpointsminwait",
    || Duration::from_secs(1),
    "RefreshNexusEndpointsMinWait is the minimum wait time between background long poll requests to update Nexus endpoints.",
);
pub static REMOTE_FRONTEND_GRPC_CONNECTION_POOL_SIZE: Setting<i64, Global> = Setting::new(
    "system.remotefrontendgrpcconnectionpoolsize",
    || 1,
    "RemoteFrontendGRPCConnectionPoolSize is the number of gRPC client connections each process opens to a\nremote cluster's frontend for forwarded calls. gRPC opens one HTTP/2 connection per resolved address and\nmultiplexes every call onto it, so a remote endpoint behind a load balancer with few IPs gets few\nconnections; a pool of N gives N connections per resolved address. Values below 2 use a single shared\nconnection. Read at startup, so a change takes effect after a restart.",
);
pub static RETRY_UNBOUNDED_ON_SYSTEM_RESOURCE_EXHAUSTED: Setting<bool, Global> = Setting::new(
    "system.retryunboundedonsystemresourceexhausted",
    || false,
    "RetryUnboundedOnSystemResourceExhausted controls retry behavior of inter-service\ncalls (frontend, CHASM, etc.) to history and matching on system-scoped ResourceExhausted\nerrors. When false (the default), these calls follow the standard 2-attempt cap. When\ntrue, they ignore the attempt cap and keep retrying for up to the policy's expiration\ninterval (1 minute) or until the caller's context is cancelled, whichever comes first.",
);
pub static RINGPOP_APPROXIMATE_MAX_PROPAGATION_TIME: Setting<Duration, Global> = Setting::new(
    "system.ringpopapproximatemaxpropagationtime",
    || Duration::from_secs(3),
    "RingpopApproximateMaxPropagationTime is used for timing certain startup and shutdown processes.\n(It is not and doesn't have to be a guarantee.)",
);
pub static RINGPOP_REPLICA_POINTS: Setting<i64, Global> = Setting::new(
    "system.ringpopreplicapoints",
    || 100,
    "RingpopReplicaPoints is the number of virtual nodes (replica points) per physical host\nin the consistent hash ring used by ringpop. Changing it may cause service disruption during deployment.",
);
pub static SECONDARY_VISIBILITY_WRITING_MODE: Setting<String, Global> = Setting::with_converter(
    "system.secondaryvisibilitywritingmode",
    |v| convert::string_enum(v, &["off", "on", "dual"]),
    || "off".to_owned(),
    "SecondaryVisibilityWritingMode is key for how to write to secondary visibility",
);
pub static SUPPRESS_ERROR_SET_SYSTEM_SEARCH_ATTRIBUTE: Setting<bool, Namespace> = Setting::new(
    "system.suppresserrorsetsystemsearchattribute",
    || false,
    "SuppressErrorSetSystemSearchAttribute suppresses errors when trying to set\nvalues in system search attributes.",
);
pub static TASK_QUEUE_USER_DATA_REPLICATION_EVENTS: Setting<bool, Global> = Setting::new(
    "system.taskqueueuserdatareplicationevents",
    || false,
    "Controls emission of task queue user data replication wide events. When enabled, every worker apply, root apply, owner write, and DLQ write is emitted, except tasks dropped because their namespace is not registered on this cluster.",
);
pub static TIME_SKIPPING_MAX_ACCUMULATED_DURATION: Setting<Duration, Global> = Setting::new(
    "system.timeskippingmaxaccumulatedduration",
    || Duration::from_hours(87600),
    "TimeSkippingMaxAccumulatedDuration caps the total time skipped by an execution.",
);
pub static TIME_SKIPPING_MAX_SKIP_PER_SESSION: Setting<i64, Namespace> = Setting::new(
    "system.timeskippingmaxskippersession",
    || 200,
    "TimeSkippingMaxSkipPerSession is the default max-skip-per-session applied to requests that don't set one; callers may override it with a higher value.",
);
pub static TRANSACTION_SIZE_LIMIT: Setting<i64, Global> = Setting::new(
    "system.transactionsizelimit",
    || 4194304,
    "TransactionSizeLimit is the largest allowed transaction size to persistence",
);
pub static USE_REVISION_NUMBER_FOR_WORKER_VERSIONING: Setting<bool, Namespace> = Setting::new(
    "system.userevisionnumberforworkerversioning",
    || true,
    "UseRevisionNumberForWorkerVersioning enables the use of revision number to resolve consistency problems that may arise during task dispatch time.",
);
pub static VISIBILITY_ALLOW_LIST: Setting<bool, Namespace> = Setting::new(
    "system.visibilityallowlist",
    || false,
    "VisibilityAllowList is the config to allow list of values for regular types",
);
pub static VISIBILITY_ARCHIVAL_STATE: Setting<String, Global> = Setting::new(
    "system.visibilityarchivalstate",
    String::new,
    "VisibilityArchivalState is key for the state of visibility archival",
);
pub static VISIBILITY_DISABLE_ORDER_BY_CLAUSE: Setting<bool, Namespace> = Setting::new(
    "system.visibilitydisableorderbyclause",
    || true,
    "VisibilityDisableOrderByClause is the config to disable ORDERY BY clause for Elasticsearch",
);
pub static VISIBILITY_ENABLE_MANUAL_PAGINATION: Setting<bool, Namespace> = Setting::new(
    "system.visibilityenablemanualpagination",
    || true,
    "VisibilityEnableManualPagination is the config to enable manual pagination for Elasticsearch",
);
pub static VISIBILITY_ENABLE_SHADOW_READ_MODE: Setting<bool, Global> = Setting::new(
    "system.visibilityenableshadowreadmode",
    || false,
    "VisibilityEnableShadowReadMode is the config to enable shadow read from secondary visibility",
);
pub static VISIBILITY_PERSISTENCE_MAX_READ_QPS: Setting<i64, Global> = Setting::new(
    "system.visibilitypersistencemaxreadqps",
    || 9000,
    "VisibilityPersistenceMaxReadQPS is the max QPC system host can query visibility DB for read.",
);
pub static VISIBILITY_PERSISTENCE_MAX_WRITE_QPS: Setting<i64, Global> = Setting::new(
    "system.visibilitypersistencemaxwriteqps",
    || 9000,
    "VisibilityPersistenceMaxWriteQPS is the max QPC system host can query visibility DB for write.",
);
pub static VISIBILITY_PERSISTENCE_SLOW_QUERY_THRESHOLD: Setting<Duration, Global> = Setting::new(
    "system.visibilitypersistenceslowquerythreshold",
    || Duration::from_secs(1),
    "VisibilityPersistenceSlowQueryThreshold is the threshold above which a query is considered slow and logged.",
);
pub static WORKER_COMMANDS_DISPATCH_TIMEOUT: Setting<Duration, Global> = Setting::new(
    "system.workercommandsdispatchtimeout",
    || Duration::from_secs(5),
    "WorkerCommandsDispatchTimeout is the timeout for dispatching worker commands to a worker via Nexus. A small value is used to detect missing workers sooner — otherwise the outbound executor thread is held waiting for a poller that will never arrive.",
);
pub static WORKER_COMMANDS_MAX_ATTEMPTS: Setting<i64, Global> = Setting::new(
    "system.workercommandsmaxattempts",
    || 30,
    "WorkerCommandsMaxAttempts is the maximum number of dispatch attempts for a worker commands task before dropping it. This only applies to transport errors (e.g. matching server unavailable) — missing poller timeouts are not retried. Set high enough to ride out matching server rolling restarts — with the default backoff (initial=1s, coefficient=1.1), 30 attempts spreads retries over ~2 minutes. Transport errors fail fast, so more attempts are cheap.",
);
pub static WORKFLOW_TIME_SKIPPING_ENABLED: Setting<bool, Namespace> = Setting::new(
    "system.workflowtimeskippingenabled",
    || false,
    "WorkflowTimeSkippingEnabled is a \"feature enable\" flag. When enabled it allows clients to skip time in executions.",
);
pub static TESTING_FAILPOINT_RULES: Setting<converters::FailpointRules, Global> =
    Setting::with_converter(
        "testing.failpointrules",
        converters::failpoint_rules,
        converters::FailpointRules::default,
        "testing.failpointRules configures the failpoint rules of servers with failpoints enabled.\nA server doesn't start with an invalid value, and keeps the previous rules if the value becomes invalid.",
    );
pub static ADMIN_BATCHER_GLOBAL_RPS: Setting<i64, Global> = Setting::new(
    "worker.adminbatcherglobalrps",
    || 0,
    "AdminBatcherGlobalRPS controls the rps of all admin batch operations across all worker hosts.\nThe configured value will be divided by the number of worker hosts to get the per host rps limit.\n0 means no global limit and each host will use AdminBatcherHostRPS.",
);
pub static ADMIN_BATCHER_HOST_RPS: Setting<i64, Global> = Setting::new(
    "worker.adminbatcherhostrps",
    || 100,
    "AdminBatcherHostRPS controls the rps of all admin batch operations per host",
);
pub static BATCHER_CONCURRENCY: Setting<i64, Namespace> = Setting::new(
    "worker.batcherconcurrency",
    || 5,
    "BatcherConcurrency controls the concurrency of one batch or admin batch operation",
);
pub static BATCHER_RPS: Setting<i64, Namespace> = Setting::new(
    "worker.batcherrps",
    || 50,
    "BatcherRPS controls number the rps of one batch operation",
);
pub static BUILD_ID_SCAVENGER_ENABLED: Setting<bool, Global> = Setting::new(
    "worker.buildidscavengerenabled",
    || false,
    "BuildIdScavengerEnabled indicates if the build id scavenger should be started as part of worker.Scanner",
);
pub static BUILD_ID_SCAVENGER_VISIBILITY_RPS: Setting<f64, Global> = Setting::new(
    "worker.buildidscavengervisibilityrps",
    || 1.0,
    "BuildIdScavengerVisibilityRPS is the rate limit for visibility calls from the build id scavenger",
);
pub static WORKER_DELETE_NAMESPACE_ACTIVITY_LIMITS: Setting<SdkWorkerOptions, Global> =
    Setting::structure(
        "worker.deletenamespaceactivitylimitsconfig",
        SdkWorkerOptions::default,
        "WorkerDeleteNamespaceActivityLimitsConfig is a struct with relevant sdkworker.Options\nsettings for controlling remote activity concurrency for delete namespace workflows.\nValid fields: MaxConcurrentActivityExecutionSize, TaskQueueActivitiesPerSecond,\nWorkerActivitiesPerSecond, MaxConcurrentActivityTaskPollers.\n",
    );
pub static WORKER_ENABLE_HISTORY_RATE_LIMITER: Setting<bool, Global> = Setting::new(
    "worker.enablehistoryratelimiter",
    || false,
    "WorkerEnableHistoryRateLimiter decides whether to generate migration tasks with history length rate limiter.",
);
pub static ENABLE_BATCHER_NAMESPACE: Setting<bool, Namespace> = Setting::new(
    "worker.enablenamespacebatcher",
    || true,
    "EnableBatcher decides whether to start new (per-namespace) batcher in our worker",
);
pub static WORKER_ENABLE_SCHEDULER: Setting<bool, Namespace> = Setting::new(
    "worker.enablescheduler",
    || true,
    "WorkerEnableScheduler controls whether to start the worker for scheduled workflows",
);
pub static WORKER_ES_PROCESSOR_ACK_TIMEOUT: Setting<Duration, Global> = Setting::new(
    "worker.esprocessoracktimeout",
    || Duration::from_secs(30),
    "WorkerESProcessorAckTimeout is the timeout that store will wait to get ack signal from ES processor.\nShould be at least WorkerESProcessorFlushInterval+<time to process request>.",
);
pub static WORKER_ES_PROCESSOR_BULK_ACTIONS: Setting<i64, Global> = Setting::new(
    "worker.esprocessorbulkactions",
    || 500,
    "WorkerESProcessorBulkActions is max number of requests in bulk for esProcessor",
);
pub static WORKER_ES_PROCESSOR_BULK_SIZE: Setting<i64, Global> = Setting::new(
    "worker.esprocessorbulksize",
    || 16777216,
    "WorkerESProcessorBulkSize is max total size of bulk in bytes for esProcessor",
);
pub static WORKER_ES_PROCESSOR_FLUSH_INTERVAL: Setting<Duration, Global> = Setting::new(
    "worker.esprocessorflushinterval",
    || Duration::from_secs(1),
    "WorkerESProcessorFlushInterval is flush interval for esProcessor",
);
pub static WORKER_ES_PROCESSOR_NUM_OF_WORKERS: Setting<i64, Global> = Setting::new(
    "worker.esprocessornumofworkers",
    || 2,
    "WorkerESProcessorNumOfWorkers is num of workers for esProcessor",
);
pub static EXECUTION_DATA_DURATION_BUFFER: Setting<Duration, Global> = Setting::new(
    "worker.executiondatadurationbuffer",
    || Duration::from_hours(2160),
    "ExecutionDataDurationBuffer is the data TTL duration buffer of execution data",
);
pub static EXECUTION_SCANNER_HISTORY_EVENT_ID_VALIDATOR: Setting<bool, Global> = Setting::new(
    "worker.executionenablehistoryeventidvalidator",
    || true,
    "ExecutionScannerHistoryEventIdValidator is the flag to enable history event id validator",
);
pub static EXECUTION_SCANNER_PER_HOST_QPS: Setting<i64, Global> = Setting::new(
    "worker.executionscannerperhostqps",
    || 10,
    "ExecutionScannerPerHostQPS is the maximum rate of calls per host from executions.Scanner",
);
pub static EXECUTION_SCANNER_PER_SHARD_QPS: Setting<i64, Global> = Setting::new(
    "worker.executionscannerpershardqps",
    || 1,
    "ExecutionScannerPerShardQPS is the maximum rate of calls per shard from executions.Scanner",
);
pub static EXECUTION_SCANNER_WORKER_COUNT: Setting<i64, Global> = Setting::new(
    "worker.executionscannerworkercount",
    || 8,
    "ExecutionScannerWorkerCount is the execution scavenger worker count",
);
pub static EXECUTIONS_SCANNER_ENABLED: Setting<bool, Global> = Setting::new(
    "worker.executionsscannerenabled",
    || false,
    "ExecutionsScannerEnabled indicates if executions scanner should be started as part of worker.Scanner. This flag has no effect when SQL persistence is used,\nbecause executions scanner support for SQL is not yet implemented.",
);
pub static WORKER_GENERATE_MIGRATION_TASK_VIA_FRONTEND: Setting<bool, Global> = Setting::new(
    "worker.generatemigrationtaskviafrontend",
    || false,
    "WorkerGenerateMigrationTaskViaFrontend controls whether to generate migration tasks via frontend admin service.",
);
pub static HISTORY_SCANNER_DATA_MIN_AGE: Setting<Duration, Global> = Setting::new(
    "worker.historyscannerdataminage",
    || Duration::from_hours(1440),
    "HistoryScannerDataMinAge indicates the history scanner cleanup minimum age.",
);
pub static HISTORY_SCANNER_ENABLED: Setting<bool, Global> = Setting::new(
    "worker.historyscannerenabled",
    || true,
    "HistoryScannerEnabled indicates if history scanner should be started as part of worker.Scanner",
);
pub static HISTORY_SCANNER_VERIFY_RETENTION: Setting<bool, Global> = Setting::new(
    "worker.historyscannerverifyretention",
    || true,
    "HistoryScannerVerifyRetention indicates if the history scavenger should verify data retention.\nWhen enabled, the scavenger will delete completed workflow execution data that are older than the namespace retention period plus worker.executionDataDurationBuffer.",
);
pub static WORKER_INDEXER_CONCURRENCY: Setting<i64, Global> = Setting::new(
    "worker.indexerconcurrency",
    || 100,
    "WorkerIndexerConcurrency is the max concurrent messages to be processed at any given time",
);
pub static NAMESPACE_RESTORE_REFRESH_CONCURRENCY: Setting<i64, Global> = Setting::new(
    "worker.namespacerestorerefreshconcurrency",
    || 20,
    "NamespaceRestoreRefreshConcurrency is the number of executions a namespace restore job refreshes\nconcurrently. Read at the start of each page of executions.",
);
pub static NAMESPACE_RESTORE_REFRESH_RPS: Setting<i64, Namespace> = Setting::new(
    "worker.namespacerestorerefreshrps",
    || 100,
    "NamespaceRestoreRefreshRPS is the rate at which the restore job of a namespace sends refresh\nrequests. Each execution is refreshed on every cluster that holds it, one request per cluster, and\nfailed requests are retried. Can be changed while a restore runs, to slow a restore whose tasks\nhistory can't keep up with.",
);
pub static WORKER_PARENT_CLOSE_MAX_CONCURRENT_ACTIVITY_EXECUTION_SIZE: Setting<i64, Global> =
    Setting::new(
        "worker.parentclosemaxconcurrentactivityexecutionsize",
        || 1000,
        "WorkerParentCloseMaxConcurrentActivityExecutionSize indicates worker parent close worker max concurrent activity execution size",
    );
pub static WORKER_PARENT_CLOSE_MAX_CONCURRENT_ACTIVITY_TASK_POLLERS: Setting<i64, Global> =
    Setting::new(
        "worker.parentclosemaxconcurrentactivitytaskpollers",
        || 4,
        "WorkerParentCloseMaxConcurrentActivityTaskPollers indicates worker parent close worker max concurrent activity pollers",
    );
pub static WORKER_PARENT_CLOSE_MAX_CONCURRENT_WORKFLOW_TASK_EXECUTION_SIZE: Setting<i64, Global> =
    Setting::new(
        "worker.parentclosemaxconcurrentworkflowtaskexecutionsize",
        || 1000,
        "WorkerParentCloseMaxConcurrentWorkflowTaskExecutionSize indicates worker parent close worker max concurrent workflow execution size",
    );
pub static WORKER_PARENT_CLOSE_MAX_CONCURRENT_WORKFLOW_TASK_POLLERS: Setting<i64, Global> =
    Setting::new(
        "worker.parentclosemaxconcurrentworkflowtaskpollers",
        || 4,
        "WorkerParentCloseMaxConcurrentWorkflowTaskPollers indicates worker parent close worker max concurrent workflow pollers",
    );
pub static WORKER_PER_NAMESPACE_WORKER_COUNT: Setting<i64, Namespace> = Setting::new(
    "worker.pernamespaceworkercount",
    || 1,
    "WorkerPerNamespaceWorkerCount controls number of per-ns (scheduler, batcher, etc.) workers to run per namespace",
);
pub static WORKER_PER_NAMESPACE_WORKER_OPTIONS: Setting<SdkWorkerOptions, Namespace> =
    Setting::structure(
        "worker.pernamespaceworkeroptions",
        SdkWorkerOptions::default,
        "WorkerPerNamespaceWorkerOptions are SDK worker options for per-namespace workers",
    );
pub static WORKER_PER_NAMESPACE_WORKER_START_RATE: Setting<f64, Global> = Setting::new(
    "worker.pernamespaceworkerstartrate",
    || 10.0,
    "WorkerPerNamespaceWorkerStartRate controls how fast per-namespace workers can be started (workers/second)",
);
pub static WORKER_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS: Setting<
    DynamicRateLimitingParams,
    Global,
> = Setting::structure(
    "worker.persistencedynamicratelimitingparams",
    || DynamicRateLimitingParams {
        refresh_interval: Duration::from_secs(10),
        rate_backoff_step_size: 0.3,
        rate_increase_step_size: 0.1,
        rate_multi_min: 0.8,
        rate_multi_max: 1.0,
        ..Default::default()
    },
    "WorkerPersistenceDynamicRateLimitingParams is a struct that contains all adjustable dynamic rate limiting params.\nFields: Enabled, RefreshInterval, LatencyThreshold, ErrorThreshold, RateBackoffStepSize, RateIncreaseStepSize, RateMultiMin, RateMultiMax.\nSee DynamicRateLimitingParams comments for more details.",
);
pub static WORKER_PERSISTENCE_GLOBAL_MAX_QPS: Setting<i64, Global> = Setting::new(
    "worker.persistenceglobalmaxqps",
    || 0,
    "WorkerPersistenceGlobalMaxQPS is the max qps worker cluster can query DB",
);
pub static WORKER_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS: Setting<i64, Namespace> = Setting::new(
    "worker.persistenceglobalnamespacemaxqps",
    || 0,
    "WorkerPersistenceNamespaceMaxQPS is the max qps each namespace in worker cluster can query DB",
);
pub static WORKER_PERSISTENCE_MAX_QPS: Setting<i64, Global> = Setting::new(
    "worker.persistencemaxqps",
    || 500,
    "WorkerPersistenceMaxQPS is the max qps worker host can query DB",
);
pub static WORKER_PERSISTENCE_NAMESPACE_MAX_QPS: Setting<i64, Namespace> = Setting::new(
    "worker.persistencenamespacemaxqps",
    || 0,
    "WorkerPersistenceNamespaceMaxQPS is the max qps each namespace on worker host can query DB",
);
pub static PROTECTED_NAMESPACES: Setting<Vec<String>, Global> = Setting::structure(
    "worker.protectednamespaces",
    Vec::new,
    "List of namespace names that can't be deleted.",
);
pub static REACTIVATION_SIGNAL_DEDUP_CACHE_MAX_SIZE: Setting<i64, Global> = Setting::new(
    "worker.reactivationsignaldedupcachemaxsize",
    || 10000,
    "Maximum number of entries in the per-pod reactivation-signal dedup cache on the\n\t\tworker deployment client. Each entry tracks the highest revision signaled for one\n\t\ttarget version workflow.",
);
pub static REMOVABLE_BUILD_ID_DURATION_SINCE_DEFAULT: Setting<Duration, Global> = Setting::new(
    "worker.removablebuildiddurationsincedefault",
    || Duration::from_hours(1),
    "RemovableBuildIdDurationSinceDefault is the minimum duration since a build id was last default in its containing\nset for it to be considered for removal, used by the build id scavenger.\nThis setting allows some propagation delay of versioning data, which may happen for the following reasons:\n1. There are no workflows currently marked as open in the visibility store but a worker for the demoted version\nis currently processing a task.\n2. There are delays in the visibility task processor (which is asynchronous).\n3. There's propagation delay of the versioning data between matching nodes.",
);
pub static WORKER_SCANNER_MAX_CONCURRENT_ACTIVITY_EXECUTION_SIZE: Setting<i64, Global> =
    Setting::new(
        "worker.scannermaxconcurrentactivityexecutionsize",
        || 10,
        "WorkerScannerMaxConcurrentActivityExecutionSize indicates worker scanner max concurrent activity execution size",
    );
pub static WORKER_SCANNER_MAX_CONCURRENT_ACTIVITY_TASK_POLLERS: Setting<i64, Global> = Setting::new(
    "worker.scannermaxconcurrentactivitytaskpollers",
    || 8,
    "WorkerScannerMaxConcurrentActivityTaskPollers indicates worker scanner max concurrent activity pollers",
);
pub static WORKER_SCANNER_MAX_CONCURRENT_WORKFLOW_TASK_EXECUTION_SIZE: Setting<i64, Global> =
    Setting::new(
        "worker.scannermaxconcurrentworkflowtaskexecutionsize",
        || 10,
        "WorkerScannerMaxConcurrentWorkflowTaskExecutionSize indicates worker scanner max concurrent workflow execution size",
    );
pub static WORKER_SCANNER_MAX_CONCURRENT_WORKFLOW_TASK_POLLERS: Setting<i64, Global> = Setting::new(
    "worker.scannermaxconcurrentworkflowtaskpollers",
    || 8,
    "WorkerScannerMaxConcurrentWorkflowTaskPollers indicates worker scanner max concurrent workflow pollers",
);
pub static SCANNER_PERSISTENCE_MAX_QPS: Setting<i64, Global> = Setting::new(
    "worker.scannerpersistencemaxqps",
    || 100,
    "ScannerPersistenceMaxQPS is the maximum rate of persistence calls from worker.Scanner",
);
pub static SCHEDULE_INVARIANTS_SCANNER_OPTIONS: Setting<ScheduleInvariantsScannerParams, Global> =
    Setting::structure(
        "worker.scheduleinvariantsscanneroptions",
        || ScheduleInvariantsScannerParams {
            overdue_next_action_time_tolerance: Duration::from_mins(10),
            overdue_next_action_time_max_checks_per_namespace: 100,
            visibility_rps: 1.0,
            scan_interval: Duration::from_mins(15),
            stuck_open_idle_time_buffer_multiplier: 2,
            ..Default::default()
        },
        "ScheduleInvariantsScannerOptions configures the schedule-invariants scanners.\nFields: OverdueNextActionTimeEnabled, StuckOpenEnabled, UnknownStateEnabled (per-invariant\ntoggles, all default false), OverdueNextActionTimeTolerance, OverdueNextActionTimeMaxChecksPerNamespace,\nVisibilityRPS, ScanInterval, and StuckOpenIdleTimeBufferMultiplier. See\nScheduleInvariantsScannerParams comments for details.",
    );
pub static SCHEDULER_LOCAL_ACTIVITY_SLEEP_LIMIT: Setting<Duration, Namespace> = Setting::new(
    "worker.schedulerlocalactivitysleeplimit",
    || Duration::from_secs(5),
    "How long to sleep within a local activity before pushing to workflow level sleep (don't make this\nclose to or more than the workflow task timeout)",
);
pub static SCHEDULER_NAMESPACE_START_WORKFLOW_RPS: Setting<f64, Namespace> = Setting::new(
    "worker.schedulernamespacestartworkflowrps",
    || 30.0,
    "SchedulerNamespaceStartWorkflowRPS is the per-namespace limit for starting workflows by schedules",
);
pub static SCHEDULER_V1_VERSION_CEILING: Setting<i64, Namespace> = Setting::new(
    "worker.schedulerv1versionceiling",
    || -1,
    "SchedulerV1VersionCeiling caps the workflow version the V1 scheduler records into history, so histories written on this cluster stay replayable on peer clusters that do not support newer versions. Set it to the highest scheduler version supported by the lowest peer. Intended for multi-cluster failover and rollback. The supported floor is version 1 (OSS v1.20). A negative value (the default) disables the cap.\nThe ceiling is reread on every tweakables evaluation. The version never decreases within a run, but raising or removing a ceiling can advance it on the next evaluation. A lower ceiling is recorded immediately; if it is below the version already recorded for the run, that version is retained.\nOperational notes: (1) A ceiling below 12 holds fresh or not-yet-advanced runs below CHASM migration support, so it pauses their V1->V2 CHASM migrations until the ceiling is lifted (deferred, not dropped). It cannot downgrade a version already recorded in an existing run. (2) A ceiling below 6 skips custom search-attribute updates on schedule edits in fresh or not-yet-advanced runs. (3) This caps V1 scheduler histories only; schedules already migrated to CHASM V2 are not made rollback-safe by it.",
);
pub static SCHEDULER_V1_VERSION_OVERRIDE: Setting<i64, Namespace> = Setting::new(
    "worker.schedulerv1versionoverride",
    || -1,
    "SchedulerV1VersionOverride selects a supported V1 scheduler workflow version without waiting for a server release to change the default. Set it to a version from the current default through the latest version supported by this binary. A negative value (the default), a value below the default, or a value above the latest supported version is ignored.\nThe override is reread during every scheduler tweakables evaluation through MutableSideEffect. It can advance the version in the current workflow run at the next evaluation, subject to the current SchedulerV1VersionCeiling. Neither a lower override nor a newly lower ceiling can reduce a version already recorded in that run.",
);
pub static WORKER_STICKY_CACHE_SIZE: Setting<i64, Global> = Setting::new(
    "worker.stickycachesize",
    || 0,
    "WorkerStickyCacheSize controls the sticky cache size for SDK workers on worker nodes\n(shared between all workers in the process, cannot be changed after startup)",
);
pub static TASK_QUEUE_SCANNER_ENABLED: Setting<bool, Global> = Setting::new(
    "worker.taskqueuescannerenabled",
    || true,
    "TaskQueueScannerEnabled indicates if task queue scanner should be started as part of worker.Scanner",
);
pub static WORKER_THROTTLED_LOG_RPS: Setting<i64, Global> = Setting::new(
    "worker.throttledlogrps",
    || 20,
    "WorkerThrottledLogRPS is the rate limit on number of log messages emitted per second for throttled logger",
);

pub mod activity {
    use super::*;

    pub static ENABLE_CALLBACKS: Setting<bool, Namespace> = Setting::new(
        "activity.enablecallbacks",
        || false,
        "Allows attaching completion callbacks to standalone activity executions.",
    );
    pub static ENABLED_CALLBACK_KINDS: Setting<Vec<CallbackKind>, Namespace> =
        Setting::with_converter(
            "activity.enabledcallbackkinds",
            converters::callback_kinds,
            || vec![CallbackKind::Nexus],
            "The list of completion callback kinds that may be attached to a standalone activity execution.\nOnly consulted when activity.enableCallbacks is set.",
        );
    pub static ENABLE_EAGER_START: Setting<bool, Namespace> = Setting::new(
        "activity.enableeagerstart",
        || true,
        "Allows the first standalone activity task to be returned directly by StartActivityExecution.",
    );
    pub static ENABLED: Setting<bool, Namespace> = Setting::new(
        "activity.enablestandalone",
        || true,
        "Toggles standalone activity functionality on the server.",
    );
    pub static LONG_POLL_BUFFER: Setting<Duration, Namespace> = Setting::new(
        "activity.longpollbuffer",
        || Duration::from_secs(1),
        "A buffer used to adjust the activity long-poll timeouts.\n Specifically, activity long-poll requests are timed out at a time which leaves at least the buffer's duration\n remaining before the caller's deadline, if permitted by the caller's deadline.",
    );
    pub static LONG_POLL_TIMEOUT: Setting<Duration, Namespace> = Setting::new(
        "activity.longpolltimeout",
        || Duration::from_mins(1),
        "Timeout for activity long-poll requests.",
    );
    pub static START_DELAY_ENABLED: Setting<bool, Namespace> = Setting::new(
        "activity.startdelayenabled",
        || true,
        "Allows non-zero start_delay on StartActivityExecution requests.",
    );
    pub static ENABLE_STANDALONE_ACTIVITY_OPERATOR_COMMANDS: Setting<bool, Namespace> =
        Setting::new(
            "history.enablestandaloneactivityoperatorcommands",
            || false,
            "Enables reset, pause, unpause, and update options commands for standalone activities.",
        );
}

pub mod callback {
    use super::*;

    pub static ALLOWED_ADDRESSES: Setting<converters::AddressMatchRules, Namespace> =
        Setting::with_converter(
            "callback.allowedaddresses",
            converters::allowed_addresses,
            converters::AddressMatchRules::default,
            "The per-namespace list of addresses that are allowed for callbacks and whether secure connections (https) are required.\nURLs: \"temporal://system\" and \"temporal://internal\" are always allowed. The default is no address rules.\nURLs are checked against each in order when starting a workflow or activitiy with attached callbacks or a standalone\ncallback and only need to match one to pass validation.  This configuration is required for external endpoint targets;\nany invalid entries are ignored. Each entry is a map with possible values:\n     - \"Pattern\":string (required) the host:port pattern to which this config applies.\n        Wildcards, '*', are supported and can match any number of characters (e.g. '*' matches everything,\n        'prefix.*.domain' matches 'prefix.a.domain' as well as 'prefix.a.b.domain').\n     - \"AllowInsecure\":bool (optional, default=false) indicates whether https is required",
        );
    pub static ENCODE_INTERNAL_TOKEN_WITH_ENVELOPE: Setting<bool, Namespace> = Setting::new(
        "callback.encodeinternaltokenwithenvelope",
        || true,
        "Controls how the internal CHASM Nexus completion callback token is encoded. When true the token is\nencoded as a NexusOperationCompletion envelope. This can be removed in future and existed only as a means to control a breaking enconding change from a buggy one.",
    );
    pub static INSPECT_SOURCE_HEADER: Setting<bool, Global> = Setting::new(
        "callback.inspectsourceheader",
        || false,
        "Controls whether the legacy \"source\" header should be inspected to determine if a Nexus callback request is internal\nor external. This header was used before worker callbacks used the temporal://system URL. Leave this disabled unless it\nis required for mixed-version compatibility because trusting a caller-controlled header can route external requests\ninternally.",
    );
    pub static MAX_PER_EXECUTION: Setting<i64, Namespace> = Setting::new(
        "callback.maxperexecution",
        || 2000,
        "MaxPerExecution is the maximum number of callbacks that can be attached to an execution (workflow or standalone activity).",
    );
    pub static NEXUS_HANDLER_SOURCE_CONTEXT_MAX_SIZE: Setting<i64, Namespace> = Setting::new(
        "callback.nexushandler.sourcecontext.maxsize",
        || 1048576,
        "The maximum allowed size, in bytes, of the opaque source context attached to a single NexusHandler\ncompletion callback. The server carries this payload to the callback's handler untouched.",
    );
    pub static REQUEST_TIMEOUT: Setting<Duration, Destination> = Setting::new(
        "callback.request.timeout",
        || Duration::from_secs(10),
        "RequestTimeout is the timeout for executing a single callback request.",
    );
    pub static RETRY_POLICY_INITIAL_INTERVAL: Setting<Duration, Global> = Setting::new(
        "callback.retrypolicy.initialinterval",
        || Duration::from_secs(1),
        "The initial backoff interval between every callback request attempt for a given callback.",
    );
    pub static RETRY_POLICY_MAXIMUM_INTERVAL: Setting<Duration, Global> = Setting::new(
        "callback.retrypolicy.maxinterval",
        || Duration::from_hours(1),
        "The maximum backoff interval between every callback request attempt for a given callback.",
    );
    pub static TOTAL_MAX_SIZE_PER_EXECUTION: Setting<i64, Namespace> = Setting::new(
        "callback.totalmaxsizeperexecution",
        || 2097152,
        "The maximum allowed total size, in bytes, of all [commonpb.Callback]s attached to a single\nexecution. This includes things like links, URLs, headers, etc.",
    );
}

pub mod flow_control {
    use super::*;

    pub static HISTORY_CLIENT_BATCHER_OPTIONS: Setting<BatcherOptions, Global> = Setting::structure(
        "flowcontrol.concurrency.historyclientbatcher",
        || BatcherOptions {
            max_items: 50,
            min_delay: Duration::from_millis(5),
            max_delay: Duration::from_millis(10),
            idle_time: Duration::from_mins(1),
            clear_interval: Duration::from_hours(1),
        },
        "Batcher options for concurrency limiter releases from history transfer queue/CHASM activities. Requires server restart.",
    );
    pub static MATCHING_CLIENT_BATCHER_OPTIONS: Setting<BatcherOptions, Global> =
        Setting::structure(
            "flowcontrol.concurrency.matchingclientbatcher",
            || BatcherOptions {
                max_items: 50,
                min_delay: Duration::from_millis(5),
                max_delay: Duration::from_millis(10),
                idle_time: Duration::from_mins(1),
                clear_interval: Duration::from_hours(1),
            },
            "Batcher options for concurrency limiter requests from matching. Requires server restart.",
        );
    pub static RESERVE_TIMEOUT: Setting<Duration, Global> = Setting::new(
        "flowcontrol.concurrency.reservetimeout",
        || Duration::from_secs(30),
        "How long a concurrency limiter slot reservation lasts before it expires if not committed.",
    );
    pub static SERVER_BATCHER_OPTIONS: Setting<BatcherOptions, Global> = Setting::structure(
        "flowcontrol.concurrency.serverbatcher",
        || BatcherOptions {
            max_items: 100,
            min_delay: Duration::from_millis(5),
            max_delay: Duration::from_millis(10),
            idle_time: Duration::from_mins(1),
            clear_interval: Duration::from_hours(1),
        },
        "Batcher options for concurrency limiter requests on server. Requires server restart.",
    );
    pub static STAGED_WAKE: Setting<StagedWakeOptions, Global> = Setting::structure(
        "flowcontrol.concurrency.stagedwake",
        || StagedWakeOptions {
            interval: Duration::from_secs(1),
            max_stage: 8,
        },
        "Options for waking concurrency limiter waiters in stages when slots become available.",
    );
    pub static WAIT_LONG_POLL: Setting<WaitLongPollOptions, Global> = Setting::structure(
        "flowcontrol.concurrency.waitlongpoll",
        || WaitLongPollOptions {
            timeout: Duration::from_mins(1),
            buffer: Duration::from_secs(1),
        },
        "Long-poll timeout and buffer for concurrency limiter Wait calls. Since reservation expiry is\nnoticed lazily, Timeout also bounds how long a waiter may take to notice a slot freed by an\nexpired reservation.",
    );
}

pub mod history {
    use super::*;

    pub static ENABLE_UPDATE_CALLBACK_REQUEST_ID_MIRRORING: Setting<bool, Namespace> = Setting::new(
        "history.enableupdatecallbackrequestidmirroring",
        || true,
        "Controls whether new CHASM-owned Workflow Update callback attachments also write a reference to the legacy WorkflowExecutionState.RequestIds map.\nDisable only after active and failover History servers and rollback targets can read CHASM-only attachments.\nChanging this setting leaves existing entries in place. When History reapplies events during replication, a rebuild, or a reset,\nit uses the setting in effect at apply time. The legacy map can therefore differ across clusters or after a rebuild or reset.",
    );
}

pub mod hsm_callback {
    use super::*;

    pub static REQUEST_TIMEOUT: Setting<Duration, Destination> = Setting::new(
        "component.callbacks.request.timeout",
        || Duration::from_secs(10),
        "RequestTimeout is the timeout for executing a single callback request.",
    );
    pub static RETRY_POLICY_INITIAL_INTERVAL: Setting<Duration, Global> = Setting::new(
        "component.callbacks.retrypolicy.initialinterval",
        || Duration::from_secs(1),
        "The initial backoff interval between every callback request attempt for a given callback.",
    );
    pub static RETRY_POLICY_MAXIMUM_INTERVAL: Setting<Duration, Global> = Setting::new(
        "component.callbacks.retrypolicy.maxinterval",
        || Duration::from_hours(1),
        "The maximum backoff interval between every callback request attempt for a given callback.",
    );
}

pub mod hsm_nexus_operation {
    use super::*;

    pub static CALLBACK_URL_TEMPLATE: Setting<String, Global> = Setting::new(
        "component.nexusoperations.callback.endpoint.template",
        || "unset".to_owned(),
        "Controls the template for generating callback URLs included in Nexus operation requests, which are used to deliver asynchronous completion.\nThe template can be used to interpolate the {{.NamepaceName}} and {{.NamespaceID}} parameters to construct a publicly accessible URL.\nMust be set in order to use Nexus Operations.",
    );
    pub static DISALLOWED_OPERATION_HEADERS: Setting<Vec<String>, Global> = Setting::with_converter(
        "component.nexusoperations.disallowedheaders",
        convert::lower_case_list,
        || {
            vec![
                "request-timeout".to_owned(),
                "xdc-redirection-api".to_owned(),
                "xdc-redirection-source-cell".to_owned(),
                "xdc-redirection".to_owned(),
                "caller-name".to_owned(),
                "caller-type".to_owned(),
                "call-initiation".to_owned(),
                "temporal-principal-type".to_owned(),
                "temporal-principal-name".to_owned(),
                "temporal-principal-auth-context-bin".to_owned(),
            ]
        },
        "Case insensitive list of disallowed header keys for Nexus Operations.\nScheduleNexusOperation commands with a \"nexus_header\" field that contains any of these disallowed keys will be\nrejected.",
    );
    pub static MIN_DISPATCH_TASK_TIMEOUT: Setting<Duration, Namespace> = Setting::new(
        "component.nexusoperations.limit.dispatch.task.timeout.min",
        || Duration::from_secs(1),
        "MinDispatchTaskTimeout is the minimum time remaining for a request to be dispatched to the handler worker.\nIf the remaining request timeout is less than this value, a timeout error will be returned. Working in conjunction with\nMinRequestTimeout, both configs help ensure that the server has enough time to complete a Nexus request.",
    );
    pub static MAX_OPERATION_HEADER_SIZE: Setting<i64, Namespace> = Setting::new(
        "component.nexusoperations.limit.header.size",
        || 8192,
        "The maximum allowed header size for a Nexus Operation.\nScheduleNexusOperation commands with a \"nexus_header\" field that exceeds this limit will be rejected.\nUses Go's len() function on header keys and values to determine the total size.",
    );
    pub static MAX_CONCURRENT_OPERATIONS: Setting<i64, Namespace> = Setting::new(
        "component.nexusoperations.limit.operation.concurrency",
        || 30,
        "MaxConcurrentOperations limits the maximum allowed concurrent Nexus Operations for a given workflow execution.\nOnce the limit is reached, ScheduleNexusOperation commands will be rejected.",
    );
    pub static MAX_OPERATION_NAME_LENGTH: Setting<i64, Namespace> = Setting::new(
        "component.nexusoperations.limit.operation.name.length",
        || 1000,
        "MaxOperationNameLength limits the maximum allowed length for a Nexus Operation name.\nScheduleNexusOperation commands with an operation name that exceeds this limit will be rejected.\nUses Go's len() function to determine the length.",
    );
    pub static MAX_OPERATION_TOKEN_LENGTH: Setting<i64, Namespace> = Setting::new(
        "component.nexusoperations.limit.operation.token.length",
        || 4096,
        "Limits the maximum allowed length for a Nexus Operation token. Tokens returned via start responses or via async\ncompletions that exceed this limit will be rejected. Uses Go's len() function to determine the length.\nLeave this limit long enough to fit a workflow ID and namespace name plus padding at minimum since that's what the SDKs\nuse as the token.",
    );
    pub static MIN_REQUEST_TIMEOUT: Setting<Duration, Namespace> = Setting::new(
        "component.nexusoperations.limit.request.timeout.min",
        || Duration::from_millis(1500),
        "MinRequestTimeout is the minimum time remaining for a request to complete for the server to make\nRPCs. If the remaining request timeout is less than this value, a non-retryable timeout error will be returned.",
    );
    pub static MAX_OPERATION_SCHEDULE_TO_CLOSE_TIMEOUT: Setting<Duration, Namespace> = Setting::new(
        "component.nexusoperations.limit.scheduletoclosetimeout",
        || Duration::ZERO,
        "MaxOperationScheduleToCloseTimeout limits the maximum allowed duration of a Nexus Operation. ScheduleOperation\ncommands that specify no schedule-to-close timeout or a longer timeout than permitted will have their\nschedule-to-close timeout capped to this value. 0 implies no limit.",
    );
    pub static MAX_SERVICE_NAME_LENGTH: Setting<i64, Namespace> = Setting::new(
        "component.nexusoperations.limit.service.name.length",
        || 1000,
        "MaxServiceNameLength limits the maximum allowed length for a Nexus Service name.\nScheduleNexusOperation commands with a service name that exceeds this limit will be rejected.\nUses Go's len() function to determine the length.",
    );
    pub static METRIC_TAG_CONFIGURATION: Setting<NexusMetricTagConfig, Global> = Setting::structure(
        "component.nexusoperations.metrics.tags",
        NexusMetricTagConfig::default,
        "Controls which metric tags are included with Nexus operation metrics. This configuration supports:\n1. Service name tag - adds the Nexus service name as a metric dimension (IncludeServiceTag). Used by callers and handlers.\n2. Operation name tag - adds the Nexus operation name as a metric dimension (IncludeOperationTag). Used by callers and handlers.\n3. Backend tag - adds the HSM or CHASM backend to caller outcome and latency metrics (IncludeBackendTag).\n4. Header-based tags - maps values from request headers to metric tags (HeaderTagMappings). Only used by handlers.\n\nNote: default metric tags (like namespace, endpoint) are always included and not affected by this configuration.\nAdding high-cardinality tags (like unique operation names) can significantly increase metric storage\nrequirements and query complexity. Consider the cardinality impact when enabling these tags.",
    );
    pub static RECORD_CANCEL_REQUEST_COMPLETION_EVENTS: Setting<bool, Global> = Setting::new(
        "component.nexusoperations.recordcancelrequestcompletionevents",
        || true,
        "Boolean flag to control whether to record NexusOperationCancelRequestCompleted and\nNexusOperationCancelRequestFailed events. Default true.",
    );
    pub static REQUEST_TIMEOUT: Setting<Duration, Destination> = Setting::new(
        "component.nexusoperations.request.timeout",
        || Duration::from_secs(10),
        "RequestTimeout is the timeout for making a single nexus start or cancel request.",
    );
    pub static RETRY_POLICY_INITIAL_INTERVAL: Setting<Duration, Global> = Setting::new(
        "component.nexusoperations.retrypolicy.initialinterval",
        || Duration::from_secs(1),
        "The initial backoff interval between every nexus StartOperation or CancelOperation request for a given operation.",
    );
    pub static RETRY_POLICY_MAXIMUM_INTERVAL: Setting<Duration, Global> = Setting::new(
        "component.nexusoperations.retrypolicy.maxinterval",
        || Duration::from_hours(1),
        "The maximum backoff interval between every nexus StartOperation or CancelOperation request for a given operation.",
    );
}

pub mod matching_flow_control {
    use super::*;

    pub static READINESS_CANCEL_RESERVATION_TIMEOUT: Setting<Duration, Global> = Setting::new(
        "matching.fc.cancelreservationtimeout",
        || Duration::from_secs(5),
        "Timeout for best-effort cancellation of a concurrency reservation during rollback.",
    );
    pub static READINESS_CLEANUP_OPTIONS: Setting<CleanupOptions, Global> = Setting::structure(
        "matching.fc.cleanupoptions",
        || CleanupOptions {
            batch_size: 256,
            scans_per_creation: 2,
            busy_interval: Duration::from_millis(5),
            idle_interval: Duration::from_secs(5),
            sweep_interval: Duration::from_mins(1),
        },
        "Readiness cache cleanup scheduling. BatchSize bounds candidate examinations per batch;\nScansPerCreation supplies scan credits per newly allocated limiter. BusyInterval paces batches\nwith outstanding credits, IdleInterval polls for new allocations, and SweepInterval supplies a\nfull traversal's worth of credits even without allocations. Invalid options use the defaults.",
    );
    pub static READINESS_CONCURRENCY_BLOCKED_RETENTION: Setting<Duration, Global> = Setting::new(
        "matching.fc.concurrencyblockedretention",
        || Duration::from_mins(1),
        "How long to retain a concurrency limiter with zero tokens after its last transaction lookup.",
    );
}

pub mod namespace_replication {
    use super::*;

    pub static LOCAL_RETRY_EXPIRATION_INTERVAL: Setting<Duration, Global> = Setting::new(
        "namespacereplication.chasm.localretry.expirationinterval",
        || Duration::from_mins(5),
        "The total time to retry an unresolved local namespace mutation before recording an indeterminate terminal outcome.",
    );
    pub static PEER_RETRY_EXPIRATION_INTERVAL: Setting<Duration, Global> = Setting::new(
        "namespacereplication.chasm.peerretry.expirationinterval",
        || Duration::from_hours(168),
        "The total time to retry applying a namespace mutation to a peer cluster before recording a terminal failure.",
    );
    pub static PEER_RETRY_INITIAL_INTERVAL: Setting<Duration, Global> = Setting::new(
        "namespacereplication.chasm.peerretry.initialinterval",
        || Duration::from_secs(1),
        "The initial backoff interval between attempts to apply a namespace mutation to a peer cluster.",
    );
    pub static PEER_RETRY_MAXIMUM_INTERVAL: Setting<Duration, Global> = Setting::new(
        "namespacereplication.chasm.peerretry.maxinterval",
        || Duration::from_mins(5),
        "The maximum backoff interval between attempts to apply a namespace mutation to a peer cluster.",
    );
}

pub mod nexus_operation {
    use super::*;

    pub static CALLBACK_URL_TEMPLATE: Setting<Option<Template>, Global> = Setting::with_converter(
        "nexusoperation.callback.endpoint.template",
        converters::callback_url_template,
        || None,
        "Controls the template for generating callback URLs included in Nexus operation requests, which are used to deliver\nasynchronous completion for external endpoint targets. The template can be used to interpolate the {{.NamepaceName}}\nand {{.NamespaceID}} parameters to construct a publicly accessible URL.\nMust be set to call external endpoints.",
    );
    pub static CHASM_WORKFLOW_OPERATIONS_ROLLOUT_PERCENT: Setting<i64, Namespace> = Setting::new(
        "nexusoperation.chasmworkflowoperationsrolloutpercent",
        || 0,
        "Per-namespace percentage [0,100] of workflows whose new Nexus Operations are created on the CHASM-based\nimplementation instead of the legacy HSM-based implementation. This setting is only consulted when\nenableChasmWorkflowOperations is true and is re-evaluated on every ScheduleNexusOperation command. Membership is\ndecided by a stable hash of the namespace and workflow ID, so a given workflow consistently lands on the same\nimplementation across all of its operations and dialing the percentage up is monotonic. Defaults to 0 (conservative\ndial-up model): even when enableChasmWorkflowOperations is on, no operations are routed to CHASM until the percentage\nis explicitly dialed up.",
    );
    pub static DISALLOWED_OPERATION_HEADERS: Setting<Vec<String>, Global> = Setting::with_converter(
        "nexusoperation.disallowedheaders",
        convert::lower_case_list,
        || {
            vec![
                "request-timeout".to_owned(),
                "xdc-redirection-api".to_owned(),
                "xdc-redirection-source-cell".to_owned(),
                "xdc-redirection".to_owned(),
                "caller-name".to_owned(),
                "caller-type".to_owned(),
                "call-initiation".to_owned(),
                "temporal-principal-type".to_owned(),
                "temporal-principal-name".to_owned(),
                "temporal-principal-auth-context-bin".to_owned(),
            ]
        },
        "Case insensitive list of disallowed header keys for Nexus Operations. ScheduleNexusOperation commands with a\n\"nexus_header\" field that contains any of these disallowed keys will be rejected.",
    );
    pub static ENABLE_CHASM_WORKFLOW_OPERATIONS: Setting<bool, Namespace> = Setting::new(
        "nexusoperation.enablechasmworkflowoperations",
        || false,
        "Feature flag that controls whether the legacy HSM-based implementation (when flag is false; default) or the newer\nCHASM-based implementation of Nexus will be used when scheduling new Nexus Operations.",
    );
    pub static ENABLED_CALLBACK_KINDS: Setting<Vec<CallbackKind>, Namespace> =
        Setting::with_converter(
            "nexusoperation.enabledcallbackkinds",
            converters::callback_kinds,
            Vec::new,
            "The list of completion callback kinds that may be attached to a standalone Nexus operation execution.",
        );
    pub static ENABLE_NEXUS_ENDPOINT_NAME_FALLBACK: Setting<bool, Namespace> = Setting::new(
        "nexusoperation.enableendpointnamefallback",
        || true,
        "Controls whether Nexus operation tasks fall back to looking up Endpoints by name when lookup by ID returns\nNotFound during dispatch. Defaults to true for backward compatibility when Endpoints are deleted and recreated or\nmanually replicated with different IDs across clusters. Set to false to require exact endpoint ID matching.",
    );
    pub static ENABLED: Setting<bool, Namespace> = Setting::new(
        "nexusoperation.enablestandalone",
        || true,
        "Toggles standalone Nexus operation functionality on the server.",
    );
    pub static MIN_DISPATCH_TASK_TIMEOUT: Setting<Duration, Namespace> = Setting::new(
        "nexusoperation.limit.dispatch.task.timeout.min",
        || Duration::from_secs(1),
        "Minimum time remaining for a request to be dispatched to the handler worker. If the remaining request timeout is less\nthan this value, a timeout error will be returned. Working in conjunction with MinOutboundRequestTimeout, both configs help\nensure that the server has enough time to complete a Nexus request.",
    );
    pub static MAX_OPERATION_HEADER_SIZE: Setting<i64, Namespace> = Setting::new(
        "nexusoperation.limit.header.size",
        || 8192,
        "The maximum allowed header size for a Nexus Operation.\nScheduleNexusOperation commands with a \"nexus_header\" field that exceeds this limit will be rejected.\nUses Go's len() function on header keys and values to determine the total size.",
    );
    pub static MAX_CONCURRENT_OPERATIONS_PER_WORKFLOW: Setting<i64, Namespace> = Setting::new(
        "nexusoperation.limit.operation.concurrencyperworkflow.max",
        || 2000,
        "Limits the maximum allowed concurrent Nexus Operations for a given workflow execution. Once the limit is reached,\nScheduleNexusOperation commands will be rejected.",
    );
    pub static MAX_OPERATION_NAME_LENGTH: Setting<i64, Namespace> = Setting::new(
        "nexusoperation.limit.operation.name.length",
        || 1000,
        "Limits the maximum allowed length for a Nexus Operation name. ScheduleNexusOperation commands with an operation name\nthat exceeds this limit will be rejected.  Uses Go's len() function to determine the length.",
    );
    pub static MAX_OPERATION_TOKEN_LENGTH: Setting<i64, Namespace> = Setting::new(
        "nexusoperation.limit.operation.token.length",
        || 4096,
        "Limits the maximum allowed length for a Nexus Operation token. Tokens returned via start responses or via async\ncompletions that exceed this limit will be rejected. Uses Go's len() function to determine the length.\nLeave this limit long enough to fit a workflow ID and namespace name plus padding at minimum since that's what the SDKs\nuse as the token.",
    );
    pub static MIN_OUTBOUND_REQUEST_TIMEOUT: Setting<Duration, Namespace> = Setting::new(
        "nexusoperation.limit.outboundrequest.timeout.min",
        || Duration::from_millis(1500),
        "Minimum time remaining for a request to an external Nexus endpoint to complete for the server to make it. Does not\napply to the system endpoint, which is served in-process. If the remaining operation timeout is less than this value,\nthe operation fails with a non-retryable timeout error. If the time left on the task deadline minus StateAccessBuffer\nis less than this value, the attempt fails with a retryable request timeout error.",
    );
    pub static MAX_REASON_LENGTH: Setting<i64, Namespace> = Setting::new(
        "nexusoperation.limit.reasonlength",
        || 1000,
        "Limits the maximum allowed length for a reason string in Nexus operation requests.\nUses Go's len() function to determine the length.",
    );
    pub static MAX_OPERATION_SCHEDULE_TO_CLOSE_TIMEOUT: Setting<Duration, Namespace> = Setting::new(
        "nexusoperation.limit.scheduletoclosetimeout",
        || Duration::ZERO,
        "Maximum allowed duration of a Nexus Operation. ScheduleOperation commands that specify no schedule-to-close timeout\nor a longer timeout than permitted will have their schedule-to-close timeout capped to this value. 0 implies no limit.",
    );
    pub static MAX_SERVICE_NAME_LENGTH: Setting<i64, Namespace> = Setting::new(
        "nexusoperation.limit.service.name.length",
        || 1000,
        "Limits the maximum allowed length for a Nexus Service name. ScheduleNexusOperation commands with a service name that\nexceeds this limit will be rejected.  Uses Go's len() function to determine the length.",
    );
    pub static LONG_POLL_BUFFER: Setting<Duration, Namespace> = Setting::new(
        "nexusoperation.longpollbuffer",
        || Duration::from_secs(1),
        "A buffer used to adjust the nexus operation long-poll timeouts.\n Specifically, nexus operation long-poll requests are timed out at a time which leaves at least the buffer's duration\n remaining before the caller's deadline, if permitted by the caller's deadline.",
    );
    pub static LONG_POLL_TIMEOUT: Setting<Duration, Namespace> = Setting::new(
        "nexusoperation.longpolltimeout",
        || Duration::from_mins(1),
        "Maximum timeout for nexus operation long-poll requests. Actual wait may be shorter to leave\nlongPollBuffer before the caller deadline.",
    );
    pub static METRIC_TAG_CONFIGURATION: Setting<NexusMetricTagConfig, Global> = Setting::structure(
        "nexusoperation.metrics.tags",
        NexusMetricTagConfig::default,
        "Controls which metric tags are included with Nexus operation metrics. This configuration supports:\n1. Service name tag - adds the Nexus service name as a metric dimension (IncludeServiceTag)\n2. Operation name tag - adds the Nexus operation name as a metric dimension (IncludeOperationTag)\n3. Backend tag - adds the HSM or CHASM backend to caller outcome and latency metrics (IncludeBackendTag).\n4. Header-based tags - maps values from request headers to metric tags (HeaderTagMappings)\n\nNote: default metric tags (like namespace, endpoint) are always included and not affected by this configuration.\nAdding high-cardinality tags (like unique operation names) can significantly increase metric storage requirements and\nquery complexity. Consider the cardinality impact when enabling these tags.",
    );
    pub static REJECTED_HEADER_PREFIXES: Setting<Vec<String>, Namespace> = Setting::with_converter(
        "nexusoperation.rejectedheaderprefixes",
        convert::header_prefixes,
        Vec::new,
        "Case insensitive list of Nexus header key prefixes to reject. ScheduleNexusOperation commands and\nStartNexusOperationExecution requests with \"nexus_header\" keys that start with any of these prefixes will be rejected.\nRejections are counted via the nexus_header_prefix_usage metric with rejected=true.",
    );
    pub static STATE_ACCESS_BUFFER: Setting<Duration, Namespace> = Setting::new(
        "nexusoperation.request.stateaccessbuffer",
        || Duration::from_secs(1),
        "Time reserved at the end of a Nexus start or cancel task for saving the result of the request. The task executor\nbounds each task with a deadline that covers loading the operation, the request, and saving the result: 11s on the\noutbound queue and 3s on the transfer queue, which runs system endpoint requests. The request gets the time left until\nthat deadline minus this buffer, further capped by the remaining operation timeout.",
    );
    pub static RETRY_POLICY: Setting<RetryPolicyConfig, Global> = Setting::structure(
        "nexusoperation.retrypolicy",
        || RetryPolicyConfig {
            initial_interval: Duration::from_secs(1),
            max_interval: Duration::from_hours(1),
        },
        "The retry policy for nexus StartOperation or CancelOperation requests for a given operation.",
    );
    pub static TRACKED_HEADER_PREFIXES: Setting<Vec<String>, Namespace> = Setting::with_converter(
        "nexusoperation.trackedheaderprefixes",
        convert::header_prefixes,
        || vec!["temporal-".to_owned()],
        "Case insensitive list of Nexus header key prefixes to track. ScheduleNexusOperation commands and\nStartNexusOperationExecution requests with \"nexus_header\" keys that start with any of these prefixes are counted via the\nnexus_header_prefix_usage metric, tagged by prefix, and logged.",
    );
    pub static USE_NEW_FAILURE_WIRE_FORMAT: Setting<bool, Namespace> = Setting::new(
        "nexusoperation.usenewfailurewireformat",
        || true,
        "Controls whether to use the new failure wire format via an HTTP header that is attached to Nexus operation requests.\nAdded for safety. Defaults to true. Likely to be removed in future server versions.",
    );
}

pub mod scheduler {
    use super::*;

    pub static RETRY_POLICY_INITIAL_INTERVAL: Setting<Duration, Global> = Setting::new(
        "scheduler.retrypolicy.initialinterval",
        || Duration::from_secs(1),
        "The initial backoff interval when retrying a failed task.",
    );
    pub static RETRY_POLICY_MAXIMUM_INTERVAL: Setting<Duration, Global> = Setting::new(
        "scheduler.retrypolicy.maxinterval",
        || Duration::from_mins(1),
        "The maximum backoff interval when retrying a failed task.",
    );
    pub static SERVICE_CALL_TIMEOUT: Setting<Duration, Global> = Setting::new(
        "scheduler.servicecalltimeout",
        || Duration::from_secs(2),
        "The upper bound on how long a service call can take before being timed out.",
    );
    pub static CURRENT_TWEAKABLES: Setting<Tweakables, Namespace> = Setting::structure(
        "scheduler.tweakables",
        || Tweakables {
            default_catchup_window: Duration::from_hours(8760),
            min_catchup_window: Duration::from_secs(10),
            max_buffer_size: 1000,
            generator_buffer_reserve_size: 50,
            max_actions_per_execution: 5,
            enable_generator_jitter_fix: true,
            enable_pending_start_idle_fix: true,
            enable_versioning_override: true,
            idle_time: Duration::from_hours(168),
            event_log_max_entries: 30,
            event_log_max_message_len: 1000,
            ..Default::default()
        },
        "A set of tweakable parameters for the CHASM scheduler.",
    );
}

pub mod worker {
    use super::*;

    pub static ENABLE_DURABLE_WORKER_HEARTBEATS: Setting<bool, Namespace> = Setting::new(
        "worker.enabledurableworkerheartbeats",
        || false,
        "Enable forwarding worker heartbeats from Frontend to the worker state machine.",
    );
    pub static WORKER_GROUP_RETENTION: Setting<Duration, Namespace> = Setting::new(
        "worker.groupretention",
        || Duration::from_hours(24),
        "How long closed worker groups are kept. Non-positive values use namespace retention. Namespace minimum retention still applies.",
    );
    pub static MIN_WORKER_HEARTBEAT_TIMEOUT: Setting<Duration, Namespace> = Setting::new(
        "worker.minheartbeattimeout",
        || Duration::from_mins(2),
        "Minimum allowed worker heartbeat timeout.",
    );
}

pub mod worker_controller {
    use super::*;

    pub static WORKER_CONTROLLER_AWS_INTERMEDIARY_ROLES: Setting<
        Vec<Vec<AwsiamRoleRequest>>,
        Global,
    > = Setting::structure(
        "workercontroller.compute_providers.aws.intermediary_roles",
        Vec::new,
        "WorkerControllerAWSIntermediaryRoles defines the role chain to assume before assuming the per-provider role.",
    );
    pub static WORKER_CONTROLLER_AWS_REQUIRE_ROLE_AND_EXTERNAL_ID: Setting<bool, Global> =
        Setting::new(
            "workercontroller.compute_providers.aws.require_role_and_external_id",
            || true,
            "WorkerControllerAWSRequireRoleAndExternalID controls whether AWS compute providers require a role ARN and external ID. Defaults to true. Set to false to allow configurations without these fields and accepting the associated security risks.",
        );
    pub static WORKER_CONTROLLER_ENABLED_COMPUTE_PROVIDERS: Setting<Vec<String>, Namespace> =
        Setting::structure(
            "workercontroller.compute_providers.enabled",
            Vec::new,
            "WorkerControllerEnabledComputeProviders defines the list of compute providers enabled for use. Namespace-scoped: a namespace-level value overrides the cell-wide (global) value, and namespaces without an entry inherit the cell value.",
        );
    pub static WORKER_CONTROLLER_GCP_FIRST_DELEGATE_AS_BASE: Setting<bool, Global> = Setting::new(
        "workercontroller.compute_providers.gcp.first_delegate_as_base",
        || false,
        "WorkerControllerGCPFirstDelegateAsBase controls how the first entry of the resolved GCP impersonation chain is treated. When true, the first delegate is the identity the pod's ambient Workload Identity can *directly* impersonate (roles/iam.workloadIdentityUser -> getAccessToken): it is used as the base credential of the chain, and the remaining delegates are passed as token-creator delegates to the target. When false, the entire chain is passed as token-creator delegates starting from the ambient ADC (default), which requires the ambient identity to hold implicitDelegation on the first delegate.",
    );
    pub static WORKER_CONTROLLER_GCP_INTERMEDIARY_SERVICE_ACCOUNTS: Setting<
        Vec<Vec<GcpiamServiceAccountRequest>>,
        Global,
    > = Setting::structure(
        "workercontroller.compute_providers.gcp.intermediary_service_accounts",
        Vec::new,
        "WorkerControllerGCPIntermediaryServiceAccounts defines the service account chaining to assume before assuming the per-provider role.",
    );
    pub static WORKER_CONTROLLER_ENABLED: Setting<bool, Namespace> = Setting::new(
        "workercontroller.enabled",
        || false,
        "WorkerControllerEnabled is a \"feature enable\" flag. When enabled it allows clients to configure compute providers.",
    );
    pub static WORKER_CONTROLLER_MIN_SIGNAL_INTERVAL_NO_SYNC_MATCH_MILLISECONDS: Setting<
        i64,
        Namespace,
    > = Setting::new(
        "workercontroller.hook.min_signal_interval_no_sync_match",
        || 500,
        "WorkerControllerMinSignalIntervalNoSyncMatchMilliseconds controls the batching interval of no-sync matches grouped by WCI in milliseconds (per namespace). Each batch triggers a signal. ",
    );
    pub static WORKER_CONTROLLER_MIN_SIGNAL_INTERVAL_SYNC_MATCH_MILLISECONDS: Setting<
        i64,
        Namespace,
    > = Setting::new(
        "workercontroller.hook.min_signal_interval_sync_match",
        || 60000,
        "WorkerControllerMinSignalIntervalSyncMatchMilliseconds controls the batching interval of sync matches grouped by WCI in milliseconds (per namespace). Each batch triggers a signal.",
    );
    pub static WORKER_CONTROLLER_INSTANCE_WORKFLOW_VERSION: Setting<i64, Namespace> = Setting::new(
        "workercontroller.instanceworkflowversion",
        || 4,
        "WorkerControllerInstanceWorkflowVersion controls what version of the logic should the manager workflows use.",
    );
    pub static WORKER_CONTROLLER_MAX_INSTANCES: Setting<i64, Namespace> = Setting::new(
        "workercontroller.maxinstances",
        || 100,
        "WorkerControllerMaxInstances represents the maximum number of worker controller instances that can be registered in a single namespace",
    );
    pub static WORKER_CONTROLLER_PERIODIC_VALIDATION_INTERVAL_SECONDS: Setting<i64, Global> =
        Setting::new(
            "workercontroller.periodic_validation_interval_s",
            || 21600,
            "WorkerControllerPeriodicValidationIntervalSeconds controls the interval between periodic spec validation checks in seconds.",
        );
    pub static WORKER_CONTROLLER_ENABLED_SCALING_ALGORITHMS: Setting<Vec<String>, Global> =
        Setting::structure(
            "workercontroller.scaling_algorithms.enabled",
            Vec::new,
            "WorkerControllerEnabledScalingAlgorithm defines the list of scaling algorithms enabled for use.",
        );
    pub static WORKER_CONTROLLER_VALIDATE_WORKFLOW_VERSION: Setting<i64, Namespace> = Setting::new(
        "workercontroller.validateworkflowversion",
        || 1,
        "WorkerControllerValidateWorkflowVersion controls what version of the logic should the validate workflows use.",
    );
}

pub mod workflow {
    use super::*;

    pub static ENABLED_CALLBACK_KINDS: Setting<Vec<CallbackKind>, Namespace> =
        Setting::with_converter(
            "workflow.enabledcallbackkinds",
            converters::callback_kinds,
            || vec![CallbackKind::Nexus],
            "The list of completion callback kinds that may be attached to a workflow execution.",
        );
}

/// Sorted by key.
pub static ALL: &[&dyn GenericSetting] = &[
    &activity::ENABLE_CALLBACKS,
    &activity::ENABLED_CALLBACK_KINDS,
    &activity::ENABLE_EAGER_START,
    &activity::ENABLED,
    &activity::LONG_POLL_BUFFER,
    &activity::LONG_POLL_TIMEOUT,
    &activity::START_DELAY_ENABLED,
    &ADMIN_ENABLE_LIST_HISTORY_TASKS,
    &ADMIN_ENABLE_POD_LEVEL_RATE_LIMIT,
    &ADMIN_MATCHING_NAMESPACE_TASKQUEUE_TO_PARTITION_DISPATCH_RATE,
    &ADMIN_MATCHING_NAMESPACE_TO_PARTITION_DISPATCH_RATE,
    &callback::ALLOWED_ADDRESSES,
    &callback::ENCODE_INTERNAL_TOKEN_WITH_ENVELOPE,
    &callback::INSPECT_SOURCE_HEADER,
    &callback::MAX_PER_EXECUTION,
    &callback::NEXUS_HANDLER_SOURCE_CONTEXT_MAX_SIZE,
    &callback::REQUEST_TIMEOUT,
    &callback::RETRY_POLICY_INITIAL_INTERVAL,
    &callback::RETRY_POLICY_MAXIMUM_INTERVAL,
    &callback::TOTAL_MAX_SIZE_PER_EXECUTION,
    &MAX_LINKS_PER_COMPONENT,
    &TOTAL_LINKS_MAX_SIZE_PER_COMPONENT,
    &hsm_callback::REQUEST_TIMEOUT,
    &hsm_callback::RETRY_POLICY_INITIAL_INTERVAL,
    &hsm_callback::RETRY_POLICY_MAXIMUM_INTERVAL,
    &hsm_nexus_operation::CALLBACK_URL_TEMPLATE,
    &hsm_nexus_operation::DISALLOWED_OPERATION_HEADERS,
    &hsm_nexus_operation::MIN_DISPATCH_TASK_TIMEOUT,
    &hsm_nexus_operation::MAX_OPERATION_HEADER_SIZE,
    &hsm_nexus_operation::MAX_CONCURRENT_OPERATIONS,
    &hsm_nexus_operation::MAX_OPERATION_NAME_LENGTH,
    &hsm_nexus_operation::MAX_OPERATION_TOKEN_LENGTH,
    &hsm_nexus_operation::MIN_REQUEST_TIMEOUT,
    &hsm_nexus_operation::MAX_OPERATION_SCHEDULE_TO_CLOSE_TIMEOUT,
    &hsm_nexus_operation::MAX_SERVICE_NAME_LENGTH,
    &hsm_nexus_operation::METRIC_TAG_CONFIGURATION,
    &hsm_nexus_operation::RECORD_CANCEL_REQUEST_COMPLETION_EVENTS,
    &hsm_nexus_operation::REQUEST_TIMEOUT,
    &hsm_nexus_operation::RETRY_POLICY_INITIAL_INTERVAL,
    &hsm_nexus_operation::RETRY_POLICY_MAXIMUM_INTERVAL,
    &DYNAMIC_CONFIG_SUBSCRIPTION_POLL_INTERVAL,
    &flow_control::HISTORY_CLIENT_BATCHER_OPTIONS,
    &flow_control::MATCHING_CLIENT_BATCHER_OPTIONS,
    &flow_control::RESERVE_TIMEOUT,
    &flow_control::SERVER_BATCHER_OPTIONS,
    &flow_control::STAGED_WAKE,
    &flow_control::WAIT_LONG_POLL,
    &ALLOW_DELETE_NAMESPACE_IF_NEXUS_ENDPOINT_TARGET,
    &FRONTEND_ALLOWED_EXPERIMENTS,
    &FRONTEND_BLOCK_OLD_VERSIONING_POLLERS,
    &FRONTEND_CALLBACK_HEADER_MAX_SIZE,
    &FRONTEND_CALLBACK_URL_MAX_LENGTH,
    &FRONTEND_CONTEXT_METADATA_SET_TRAILER,
    &DELETE_NAMESPACE_CONCURRENT_DELETE_EXECUTIONS_ACTIVITIES,
    &DELETE_NAMESPACE_DELETE_ACTIVITY_RPS,
    &DELETE_NAMESPACE_PAGE_SIZE,
    &DELETE_NAMESPACE_NAMESPACE_DELETE_DELAY,
    &DELETE_NAMESPACE_PAGES_PER_EXECUTION,
    &DELETE_NAMESPACE_USE_CHASM_DELETE_EXECUTION,
    &FRONTEND_DISABLED_SCHEDULE_VALIDATIONS,
    &DISABLE_LIST_VISIBILITY_BY_FILTER,
    &FRONTEND_ENABLE_BATCHER,
    &FRONTEND_ENABLE_BATCH_OPERATIONS_FOR_STANDALONE_ACTIVITIES,
    &FRONTEND_ENABLE_BATCH_OPERATIONS_FOR_STANDALONE_NEXUS_OPERATIONS,
    &ENABLE_CANCEL_WORKER_POLLS_ON_SHUTDOWN,
    &ENABLE_ELASTICSEARCH_NAMESPACE_SEARCH_ATTRIBUTE_ALIASES,
    &ENABLE_MATCHING_FAN_OUT_FOR_POLL_CANCELLATION,
    &ENABLE_MULTI_SESSION_WORKERS,
    &ENABLE_NAMESPACE_SOFT_DELETE,
    &ENABLE_PRINCIPAL_HEADER,
    &ENABLE_PRINCIPAL_PROPAGATION,
    &FRONTEND_ENABLE_SCHEDULES,
    &ENABLE_SERVER_VERSION_CHECK,
    &ENABLE_SINGLE_SESSION_WORKERS,
    &ENABLE_STANDALONE_ACTIVITY_PRINCIPAL_PROPAGATION,
    &ENABLE_TOKEN_NAMESPACE_ENFORCEMENT,
    &FRONTEND_ENABLE_UPDATE_WORKFLOW_EXECUTION,
    &FRONTEND_ENABLE_UPDATE_WORKFLOW_EXECUTION_ASYNC_ACCEPTED,
    &EXPOSE_AUTHORIZER_ERRORS,
    &FRONTEND_GLOBAL_INTERNAL_PER_NS_MAX_CONCURRENT_LONG_RUNNING_REQUESTS,
    &FRONTEND_GLOBAL_MAX_CONCURRENT_LONG_RUNNING_REQUESTS,
    &FRONTEND_GLOBAL_NAMESPACE_RPS,
    &FRONTEND_GLOBAL_NAMESPACE_NAMESPACE_REPLICATION_INDUCING_AP_IS_RPS,
    &FRONTEND_GLOBAL_NAMESPACE_VISIBILITY_RPS,
    &FRONTEND_GLOBAL_WORKER_DEPLOYMENT_READ_BURST_RATIO,
    &FRONTEND_GLOBAL_WORKER_DEPLOYMENT_READ_RPS,
    &FRONTEND_GLOBAL_RPS,
    &HISTORY_HOST_ERROR_PERCENTAGE,
    &FRONTEND_HISTORY_MAX_PAGE_SIZE,
    &FRONTEND_HTTP_ALLOWED_HOSTS,
    &FRONTEND_INTERNAL_PER_NS_MAX_CONCURRENT_LONG_RUNNING_REQUESTS_PER_INSTANCE,
    &KEEP_ALIVE_MAX_CONNECTION_AGE,
    &KEEP_ALIVE_MAX_CONNECTION_AGE_GRACE,
    &KEEP_ALIVE_MAX_CONNECTION_IDLE,
    &KEEP_ALIVE_MIN_TIME,
    &KEEP_ALIVE_PERMIT_WITHOUT_STREAM,
    &KEEP_ALIVE_TIME,
    &KEEP_ALIVE_TIMEOUT,
    &FRONTEND_LINK_MAX_SIZE,
    &LIST_WORKERS_ENABLED,
    &FRONTEND_MASK_INTERNAL_ERROR_DETAILS,
    &FRONTEND_MAX_BAD_BINARIES,
    &FRONTEND_MAX_CONCURRENT_ADMIN_BATCH_OPERATION,
    &FRONTEND_MAX_CONCURRENT_ADMIN_BATCH_OPERATION_PER_NAMESPACE,
    &FRONTEND_MAX_CONCURRENT_BATCH_OPERATION_PER_NAMESPACE,
    &FRONTEND_MAX_EXECUTION_COUNT_BATCH_OPERATION_PER_NAMESPACE,
    &FRONTEND_MAX_LINKS_PER_REQUEST,
    &MAX_WORKFLOW_RULES_PER_NAMESPACE,
    &FRONTEND_MAX_NAMESPACE_BURST_RATIO_PER_INSTANCE,
    &FRONTEND_MAX_NAMESPACE_NAMESPACE_REPLICATION_INDUCING_AP_IS_BURST_RATIO_PER_INSTANCE,
    &FRONTEND_MAX_NAMESPACE_VISIBILITY_BURST_RATIO_PER_INSTANCE,
    &FRONTEND_MAX_CONCURRENT_LONG_RUNNING_REQUESTS_PER_INSTANCE,
    &NAMESPACE_RESTORE_CONVERGENCE_WAIT,
    &FRONTEND_MAX_NAMESPACE_RPS_PER_INSTANCE,
    &FRONTEND_MAX_NAMESPACE_NAMESPACE_REPLICATION_INDUCING_AP_IS_RPS_PER_INSTANCE,
    &FRONTEND_MAX_NAMESPACE_VISIBILITY_RPS_PER_INSTANCE,
    &FRONTEND_NEXUS_ENFORCE_JWT_AUDIENCE,
    &FRONTEND_NEXUS_FORWARD_REQUEST_USE_ENDPOINT_DISPATCH,
    &FRONTEND_NEXUS_REQUEST_HEADERS_BLACKLIST,
    &FRONTEND_OMIT_BATCH_OPERATION_EXECUTIONS_IN_MEMO,
    &FRONTEND_PEER_HEALTH_CHECK_ENABLED,
    &FRONTEND_PEER_HEALTH_CHECK_SETTINGS,
    &FRONTEND_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS,
    &FRONTEND_PERSISTENCE_GLOBAL_MAX_QPS,
    &FRONTEND_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS,
    &FRONTEND_PERSISTENCE_MAX_QPS,
    &FRONTEND_PERSISTENCE_NAMESPACE_MAX_QPS,
    &POLLER_AUTOSCALING_AUTO_ENROLL,
    &REACHABILITY_QUERY_SET_DURATION_SINCE_DEFAULT,
    &FRONTEND_REJECT_NEXUS_SYSTEM_CALLBACK_HEADERS,
    &FRONTEND_RESOURCE_EXHAUSTED_RETRY_DELAY_FLOOR,
    &FRONTEND_RPS,
    &FRONTEND_NAMESPACE_REPLICATION_INDUCING_AP_IS_RPS,
    &SEARCH_ATTRIBUTES_NUMBER_OF_KEYS_LIMIT,
    &SEARCH_ATTRIBUTES_SIZE_OF_VALUE_LIMIT,
    &SEARCH_ATTRIBUTES_TOTAL_SIZE_LIMIT,
    &SEND_RAW_WORKFLOW_HISTORY,
    &FRONTEND_SHUTDOWN_DRAIN_DURATION,
    &FRONTEND_SHUTDOWN_FAIL_HEALTH_CHECK_DURATION,
    &FRONTEND_STRIP_V2_SCHEDULE_INFO_MEMO,
    &FRONTEND_THROTTLED_LOG_RPS,
    &VISIBILITY_ARCHIVAL_QUERY_MAX_PAGE_SIZE,
    &FRONTEND_VISIBILITY_MAX_PAGE_SIZE,
    &WORKER_COMMANDS_ENABLED,
    &WORKER_HEARTBEATS_ENABLED,
    &FRONTEND_ENABLE_WORKER_VERSIONING_DATA_AP_IS,
    &FRONTEND_ENABLE_WORKER_VERSIONING_RULE_AP_IS,
    &FRONTEND_ENABLE_WORKER_VERSIONING_WORKFLOW_AP_IS,
    &WORKFLOW_PAUSE_ENABLED,
    &WORKFLOW_RULES_AP_IS_ENABLED,
    &ACQUIRE_SHARD_CONCURRENCY,
    &ACQUIRE_SHARD_INTERVAL,
    &HISTORY_ALIGN_MEMBERSHIP_CHANGE,
    &ALLOW_RESET_WITH_PENDING_CHILDREN,
    &ARCHIVAL_BACKEND_MAX_RPS,
    &ARCHIVAL_PROCESSOR_ARCHIVE_DELAY,
    &ARCHIVAL_PROCESSOR_MAX_POLL_HOST_RPS,
    &ARCHIVAL_PROCESSOR_MAX_POLL_INTERVAL,
    &ARCHIVAL_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT,
    &ARCHIVAL_PROCESSOR_MAX_POLL_RPS,
    &ARCHIVAL_PROCESSOR_POLL_BACKOFF_INTERVAL,
    &ARCHIVAL_PROCESSOR_SCHEDULER_WORKER_COUNT,
    &ARCHIVAL_PROCESSOR_UPDATE_ACK_INTERVAL,
    &ARCHIVAL_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT,
    &ARCHIVAL_QUEUE_MAX_READER_COUNT,
    &ARCHIVAL_TASK_BATCH_SIZE,
    &BUSINESS_ID_REUSE_BURST_RATIO,
    &BUSINESS_ID_REUSE_LIMITER_CACHE_SIZE,
    &BUSINESS_ID_REUSE_LIMITER_CACHE_TTL,
    &BUSINESS_ID_REUSE_RATE,
    &HISTORY_CACHE_BACKGROUND_EVICT,
    &HISTORY_CACHE_NON_USER_CONTEXT_LOCK_TIMEOUT,
    &HISTORY_CACHE_SIZE_BASED_LIMIT,
    &HISTORY_CACHE_TTL,
    &CHASM_DLQ_SCHEDULED_PURE_TASK_ON_VALIDATION,
    &CHASM_LOGICAL_TASK_COUNT_ALERT_THRESHOLD,
    &CHASM_MAX_IN_MEMORY_PURE_TASKS,
    &CHASM_SCHEDULER_CREATION_ROLLOUT_PERCENT,
    &CHASM_SCHEDULER_MIGRATION_ROLLOUT_PERCENT,
    &CHASM_STANDBY_TASK_DISCARD_DELAY,
    &HISTORY_CLIENT_OWNERSHIP_CACHING_ENABLED,
    &HISTORY_CLIENT_OWNERSHIP_CACHING_STALE_TTL,
    &HISTORY_CONNECTION_CLOSE_DELAY,
    &DEFAULT_ACTIVITY_RETRY_POLICY,
    &DEFAULT_WORKFLOW_RETRY_POLICY,
    &DEFAULT_WORKFLOW_TASK_TIMEOUT,
    &DISABLE_FETCH_RELOCATABLE_ATTRIBUTES_FROM_VISIBILITY,
    &DISCARD_SPECULATIVE_WORKFLOW_TASK_MAXIMUM_EVENTS_COUNT,
    &EMIT_IMMEDIATE_QUEUE_BACKLOG_AGE,
    &EMIT_REPLICATION_LIFECYCLE_EVENTS,
    &EMIT_SHARD_LAG_LOG,
    &ENABLE_ASYNC_PARENT_WORKFLOW_RESEND,
    &ENABLE_BEST_EFFORT_DELETE_TASKS_ON_WORKFLOW_UPDATE,
    &ENABLE_CHASM,
    &ENABLE_CHASM_CALLBACKS,
    &ENABLE_CHASM_REQUEST_ID_DATA_NODE,
    &ENABLE_CHASM_SCHEDULER_CREATION,
    &ENABLE_CHASM_SCHEDULER_MIGRATION,
    &ENABLE_CHASM_SCHEDULER_MIGRATION_WITH_RUNNING_WORKFLOWS,
    &ENABLE_CHASM_SCHEDULER_ROUTING,
    &ENABLE_CHASM_SCHEDULER_SENTINELS,
    &ENABLE_CHASM_SIGNAL_BACKLINKS,
    &ENABLE_CHASM_SKIP_CLEAN_UPDATES,
    &ENABLE_CHASM_SKIP_PERSISTENCE,
    &ENABLE_CHASM_WORKFLOW_ROOT_ON_START,
    &ENABLE_CHILD_WORKFLOW_COMPLETION_RECOVERY,
    &ENABLE_CHILD_WORKFLOW_RESEND,
    &ENABLE_CLOSE_INBOUND_REPLICATION_STREAM_ON_SHUTDOWN,
    &ENABLE_CROSS_RUN_REQUEST_ID_DEDUP,
    &ENABLE_DROP_REPEATED_WORKFLOW_TASK_FAILURES,
    &ENABLE_HISTORY_NODE_TRANSACTION_ID_VALIDATION,
    &ENABLE_HISTORY_REPLICATION_DLQV2,
    &HISTORY_REPLICATION_RATE_LIMITER,
    &ENABLE_HOST_LEVEL_EVENTS_CACHE,
    &ENABLE_ORPHANED_CHILD_WORKFLOW_REPLACEMENT,
    &ENABLE_OUTBOUND_TASK_THROTTLE_CONTROLLER,
    &ENABLE_PAGINATION_TOKEN_BRANCH_REPLACEMENT,
    &ENABLE_PAGINATION_TOKEN_BRANCH_VALIDATION,
    &ENABLE_PAGINATION_TOKEN_BRANCH_VALIDATION_SHADOW_MODE,
    &ENABLE_PARENT_CLOSE_POLICY,
    &ENABLE_QUEUE_STATE_COMPACTION,
    &ENABLE_REPLICATION_CONTINUE_AS_NEW_HISTORY_BATCHING,
    &ENABLE_REPLICATION_GRADUAL_CONNECT,
    &ENABLE_REPLICATION_READER_GROUP,
    &ENABLE_REPLICATION_RECEIVER_SLOW_SUBMISSION_FLOW_CONTROL,
    &ENABLE_REPLICATION_STREAM,
    &ENABLE_REPLICATION_TASK_BATCHING,
    &ENABLE_REPLICATION_TASK_TIERED_PROCESSING,
    &ENABLE_RESET_WORKFLOW_REQUEST_ID_DEDUPLICATION,
    &ENABLE_SEPARATE_REPLICATION_ENABLE_FLAG,
    &ENABLE_SIGNAL_WITH_START_FROM_WORKFLOW,
    &ENABLE_SIGNAL_WITH_START_REQUEST_ID_DEDUPLICATION,
    &ENABLE_SIGNAL_WITH_START_WORKFLOW_TASK_BACKOFF,
    &activity::ENABLE_STANDALONE_ACTIVITY_OPERATOR_COMMANDS,
    &ENABLE_TRANSITION_HISTORY,
    &history::ENABLE_UPDATE_CALLBACK_REQUEST_ID_MIRRORING,
    &ENABLE_WORKFLOW_UPDATE_CALLBACKS,
    &ENABLE_UPDATE_WITH_START_RETRYABLE_ERROR_ON_CLOSED_WORKFLOW_ABORT,
    &ENABLE_UPDATE_WITH_START_RETRY_ON_CLOSED_WORKFLOW_ABORT,
    &ENABLE_UPDATE_WORKFLOW_MODE_IGNORE_CURRENT,
    &ENABLE_VERSION_REACTIVATION_SIGNALS,
    &ENABLE_VISIBILITY_ARCHIVAL_RECORD_DEDUPLICATION,
    &ENABLE_WORKFLOW_EXECUTION_TIMEOUT_TIMER,
    &ENABLE_WORKFLOW_ID_REUSE_START_TIME_VALIDATION,
    &ENABLE_WORKFLOW_TASK_COMPLETION_PAGINATION,
    &ENABLE_WORKFLOW_TASK_STAMP_INCREMENT_ON_FAILURE,
    &EVENTS_CACHE_MAX_SIZE_BYTES,
    &EVENTS_CACHE_TTL,
    &EVENTS_HOST_LEVEL_CACHE_MAX_SIZE_BYTES,
    &EXTERNAL_PAYLOADS_ENABLED,
    &HEALTH_HISTORY_INITIALIZATION_TIME,
    &HEALTH_PERSISTENCE_ERROR_RATIO,
    &HEALTH_PERSISTENCE_LATENCY_FAILURE,
    &HEALTH_RPC_ERROR_RATIO,
    &HEALTH_RPC_LATENCY_FAILURE,
    &HISTORY_MAX_AUTO_RESET_POINTS,
    &HISTORY_CACHE_HOST_LEVEL_MAX_SIZE,
    &HISTORY_CACHE_HOST_LEVEL_MAX_SIZE_BYTES,
    &HISTORY_LONG_POLL_EXPIRATION_INTERVAL,
    &MAX_BUFFERED_QUERY_COUNT,
    &MAXIMUM_BUFFERED_EVENTS_BATCH,
    &MAXIMUM_BUFFERED_EVENTS_SIZE_IN_BYTES,
    &MAXIMUM_EVENT_BATCH_SIZE_IN_BYTES,
    &MAXIMUM_REQUEST_I_DS_IN_CHASM_DATA_NODE,
    &MAXIMUM_REQUEST_I_DS_PER_EXECUTION,
    &MAXIMUM_SIGNALS_PER_EXECUTION,
    &WORKFLOW_EXECUTION_MAX_IN_FLIGHT_UPDATE_PAYLOADS,
    &WORKFLOW_EXECUTION_MAX_IN_FLIGHT_UPDATES,
    &MAX_LOCAL_PARENT_WORKFLOW_VERIFICATION_DURATION,
    &WORKFLOW_EXECUTION_MAX_TOTAL_UPDATES,
    &WORKFLOW_EXECUTION_MAX_TOTAL_UPDATES_SUGGEST_CONTINUE_AS_NEW_THRESHOLD,
    &MEMORY_TIMER_PROCESSOR_CHASM_TIMER_SCHEDULER_WORKER_COUNT,
    &MEMORY_TIMER_PROCESSOR_SCHEDULER_WORKER_COUNT,
    &MUTABLE_STATE_CHECKSUM_GEN_PROBABILITY,
    &MUTABLE_STATE_CHECKSUM_INVALIDATE_BEFORE,
    &MUTABLE_STATE_CHECKSUM_VERIFY_PROBABILITY,
    &HISTORY_NAMESPACE_RPS,
    &NUM_PARENT_CLOSE_POLICY_SYSTEM_WORKFLOWS,
    &OUTBOUND_PROCESSOR_MAX_POLL_HOST_RPS,
    &OUTBOUND_PROCESSOR_MAX_POLL_INTERVAL,
    &OUTBOUND_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT,
    &OUTBOUND_PROCESSOR_MAX_POLL_RPS,
    &OUTBOUND_PROCESSOR_POLL_BACKOFF_INTERVAL,
    &OUTBOUND_PROCESSOR_UPDATE_ACK_INTERVAL,
    &OUTBOUND_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT,
    &OUTBOUND_QUEUE_CIRCUIT_BREAKER_SETTINGS,
    &OUTBOUND_QUEUE_GROUP_LIMITER_BUFFER_SIZE,
    &OUTBOUND_QUEUE_GROUP_LIMITER_CONCURRENCY,
    &OUTBOUND_QUEUE_HOST_SCHEDULER_MAX_TASK_RPS,
    &OUTBOUND_STANDBY_TASK_MISSING_EVENTS_DESTINATION_DOWN_ERR,
    &OUTBOUND_STANDBY_TASK_MISSING_EVENTS_DISCARD_DELAY,
    &OUTBOUND_QUEUE_MAX_PREDICATE_SIZE,
    &OUTBOUND_QUEUE_MAX_READER_COUNT,
    &OUTBOUND_QUEUE_PENDING_TASK_CRITICAL_COUNT,
    &OUTBOUND_QUEUE_PENDING_TASK_MAX_COUNT,
    &OUTBOUND_TASK_BATCH_SIZE,
    &PARENT_CLOSE_POLICY_THRESHOLD,
    &HISTORY_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS,
    &HISTORY_PERSISTENCE_GLOBAL_MAX_QPS,
    &HISTORY_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS,
    &HISTORY_PERSISTENCE_MAX_QPS,
    &HISTORY_PERSISTENCE_NAMESPACE_MAX_QPS,
    &HISTORY_PERSISTENCE_PER_SHARD_NAMESPACE_MAX_QPS,
    &QUEUE_CRITICAL_SLICES_COUNT,
    &QUEUE_MAX_PREDICATE_SIZE,
    &QUEUE_MOVE_GROUP_TASK_COUNT_BASE,
    &QUEUE_MOVE_GROUP_TASK_COUNT_MULTIPLIER,
    &QUEUE_PENDING_TASK_CRITICAL_COUNT,
    &QUEUE_PENDING_TASK_MAX_COUNT,
    &QUEUE_RANGE_COMPLETE_BATCH_SIZE,
    &QUEUE_RANGE_COMPLETE_BELOW_PERSISTED_STATE,
    &QUEUE_RANGE_COMPLETE_TIMEOUT,
    &QUEUE_READER_STUCK_CRITICAL_ATTEMPTS,
    &QUEUE_READER_STUCK_SHADOW_MODE,
    &QUEUE_SHRINK_PREDICATE_MAX_PENDING_KEYS,
    &REPLICATION_DLQ_MAX_RETRY_ATTEMPTS,
    &REPLICATION_ENABLE_DLQ_METRICS,
    &REPLICATION_ENABLE_RATE_LIMIT,
    &REPLICATION_ENABLE_RATE_LIMIT_SHADOW_MODE,
    &REPLICATION_ENABLE_UPDATE_WITH_NEW_TASK_MERGE,
    &REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_BACKOFF_COEFFICIENT,
    &REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_EXPIRATION,
    &REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_MAX_ATTEMPTS,
    &REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_MAX_INTERVAL,
    &REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_WAIT,
    &REPLICATION_LOW_PRIORITY_PROCESSOR_SCHEDULER_WORKER_COUNT,
    &REPLICATION_LOW_PRIORITY_TASK_PARALLELISM,
    &REPLICATION_MULTIPLE_BATCHES,
    &REPLICATION_PROCESSOR_SCHEDULER_QUEUE_SIZE,
    &REPLICATION_PROCESSOR_SCHEDULER_WORKER_COUNT,
    &REPLICATION_PROGRESS_CACHE_MAX_SIZE,
    &REPLICATION_PROGRESS_CACHE_TTL,
    &REPLICATION_STREAM_RECEIVER_LIVENESS_MULTIPLIER,
    &REPLICATION_RECEIVER_MAX_OUTSTANDING_TASK_COUNT,
    &REPLICATION_RECEIVER_SLOW_SUBMISSION_WINDOW,
    &REPLICATION_RECEIVER_SLOW_SUBMISSION_LATENCY_THRESHOLD,
    &REPLICATION_RESEND_MAX_BATCH_COUNT,
    &REPLICATION_STREAM_EVENT_LOOP_RETRY_MAX_ATTEMPTS,
    &REPLICATION_STREAM_MAX_LIFETIME,
    &REPLICATION_STREAM_MAX_LIFETIME_JITTER,
    &REPLICATION_STREAM_READ_BUFFER_SIZE,
    &REPLICATION_STREAM_SEND_EMPTY_TASK_DURATION,
    &REPLICATION_STREAM_SENDER_ERROR_RETRY_BACKOFF_COEFFICIENT,
    &REPLICATION_STREAM_SENDER_ERROR_RETRY_EXPIRATION,
    &REPLICATION_STREAM_SENDER_ERROR_RETRY_MAX_ATTEMPTS,
    &REPLICATION_STREAM_SENDER_ERROR_RETRY_MAX_INTERVAL,
    &REPLICATION_STREAM_SENDER_ERROR_RETRY_WAIT,
    &REPLICATION_STREAM_SENDER_HIGH_PRIORITY_QPS,
    &REPLICATION_STREAM_SENDER_LIVENESS_MULTIPLIER,
    &REPLICATION_STREAM_SENDER_LOW_PRIORITY_QPS,
    &REPLICATION_STREAM_SENDER_SKIP_STUCK_TASK,
    &REPLICATION_STREAM_SYNC_STATUS_DURATION,
    &REPLICATION_TASK_APPLY_TIMEOUT,
    &REPLICATION_TASK_CONVERTER_LOW_PRIORITY_LOCK_MAX_ATTEMPTS,
    &REPLICATION_TASK_FETCHER_AGGREGATION_INTERVAL,
    &REPLICATION_TASK_FETCHER_ERROR_RETRY_WAIT,
    &REPLICATION_TASK_FETCHER_PARALLELISM,
    &REPLICATION_TASK_FETCHER_TIMER_JITTER_COEFFICIENT,
    &REPLICATION_TASK_PROCESSOR_CLEANUP_INTERVAL,
    &REPLICATION_TASK_PROCESSOR_CLEANUP_JITTER_COEFFICIENT,
    &REPLICATION_TASK_PROCESSOR_ERROR_RETRY_BACKOFF_COEFFICIENT,
    &REPLICATION_TASK_PROCESSOR_ERROR_RETRY_EXPIRATION,
    &REPLICATION_TASK_PROCESSOR_ERROR_RETRY_MAX_ATTEMPTS,
    &REPLICATION_TASK_PROCESSOR_ERROR_RETRY_MAX_INTERVAL,
    &REPLICATION_TASK_PROCESSOR_ERROR_RETRY_WAIT,
    &REPLICATION_TASK_PROCESSOR_HOST_QPS,
    &REPLICATION_TASK_PROCESSOR_NO_TASK_INITIAL_WAIT,
    &REPLICATION_TASK_PROCESSOR_SHARD_QPS,
    &REPLICATOR_MAX_SKIP_TASK_COUNT,
    &REPLICATOR_PROCESSOR_MAX_POLL_INTERVAL,
    &REPLICATOR_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT,
    &REPLICATOR_TASK_BATCH_SIZE,
    &REQUEST_ID_MAX_AGE,
    &RETENTION_TIMER_JITTER_DURATION,
    &ROUTING_INFO_CACHE_MAX_SIZE,
    &ROUTING_INFO_CACHE_TTL,
    &HISTORY_RPS,
    &SEND_RAW_HISTORY_BETWEEN_INTERNAL_SERVICES,
    &SEND_RAW_HISTORY_BYTES_TO_MATCHING_SERVICE,
    &SEND_TRANSIENT_OR_SPECULATIVE_WORKFLOW_TASK_EVENTS,
    &SHARD_FINALIZER_TIMEOUT,
    &SHARD_FIRST_UPDATE_INTERVAL,
    &SHARD_IO_CONCURRENCY,
    &SHARD_IO_TIMEOUT,
    &SHARD_LINGER_OWNERSHIP_CHECK_QPS,
    &SHARD_LINGER_TIME_LIMIT,
    &SHARD_SYNC_MIN_INTERVAL,
    &SHARD_UPDATE_MIN_INTERVAL,
    &SHARD_UPDATE_MIN_TASKS_COMPLETED,
    &HISTORY_SHUTDOWN_DRAIN_DURATION,
    &SKIP_REAPPLICATION_BY_NAMESPACE_ID,
    &STANDBY_CLUSTER_DELAY,
    &STANDBY_TASK_MISSING_EVENTS_DISCARD_DELAY,
    &STANDBY_TASK_MISSING_EVENTS_RESEND_DELAY,
    &STANDBY_TASK_RE_REPLICATION_CONTEXT_TIMEOUT,
    &HISTORY_STARTUP_MEMBERSHIP_JOIN_DELAY,
    &HISTORY_TASK_DLQ_ENABLED,
    &HISTORY_TASK_DLQ_ERROR_RULES,
    &HISTORY_TASK_DLQ_INTERNAL_ERRORS,
    &HISTORY_TASK_DLQ_UNEXPECTED_ERROR_ATTEMPTS,
    &TASK_SCHEDULER_ENABLE_EXECUTION_QUEUE_SCHEDULER,
    &TASK_SCHEDULER_ENABLE_RATE_LIMITER,
    &TASK_SCHEDULER_ENABLE_RATE_LIMITER_SHADOW_MODE,
    &TASK_SCHEDULER_EXECUTION_QUEUE_SCHEDULER_MAX_QUEUES,
    &TASK_SCHEDULER_EXECUTION_QUEUE_SCHEDULER_QUEUE_CONCURRENCY,
    &TASK_SCHEDULER_EXECUTION_QUEUE_SCHEDULER_QUEUE_TTL,
    &TASK_SCHEDULER_GLOBAL_MAX_QPS,
    &TASK_SCHEDULER_GLOBAL_NAMESPACE_MAX_QPS,
    &TASK_SCHEDULER_INACTIVE_CHANNEL_DELETION_DELAY,
    &TASK_SCHEDULER_MAX_QPS,
    &TASK_SCHEDULER_NAMESPACE_MAX_QPS,
    &TASK_SCHEDULER_RATE_LIMITER_STARTUP_DELAY,
    &TASK_THROTTLE_CONTROLLER,
    &HISTORY_THROTTLED_LOG_RPS,
    &TIMER_PROCESSOR_MAX_POLL_HOST_RPS,
    &TIMER_PROCESSOR_MAX_POLL_INTERVAL,
    &TIMER_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT,
    &TIMER_PROCESSOR_MAX_POLL_RPS,
    &TIMER_PROCESSOR_MAX_TIME_SHIFT,
    &TIMER_PROCESSOR_POLL_BACKOFF_INTERVAL,
    &TIMER_PROCESSOR_SCHEDULER_ACTIVE_ROUND_ROBIN_WEIGHTS,
    &TIMER_PROCESSOR_SCHEDULER_STANDBY_ROUND_ROBIN_WEIGHTS,
    &TIMER_PROCESSOR_SCHEDULER_WORKER_COUNT,
    &TIMER_PROCESSOR_UPDATE_ACK_INTERVAL,
    &TIMER_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT,
    &TIMER_QUEUE_MAX_READER_COUNT,
    &TIMER_TASK_BATCH_SIZE,
    &TRANSFER_PROCESSOR_ENSURE_CLOSE_BEFORE_DELETE,
    &TRANSFER_PROCESSOR_MAX_POLL_HOST_RPS,
    &TRANSFER_PROCESSOR_MAX_POLL_INTERVAL,
    &TRANSFER_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT,
    &TRANSFER_PROCESSOR_MAX_POLL_RPS,
    &TRANSFER_PROCESSOR_POLL_BACKOFF_INTERVAL,
    &TRANSFER_PROCESSOR_SCHEDULER_ACTIVE_ROUND_ROBIN_WEIGHTS,
    &TRANSFER_PROCESSOR_SCHEDULER_STANDBY_ROUND_ROBIN_WEIGHTS,
    &TRANSFER_PROCESSOR_SCHEDULER_WORKER_COUNT,
    &TRANSFER_PROCESSOR_UPDATE_ACK_INTERVAL,
    &TRANSFER_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT,
    &TRANSFER_QUEUE_MAX_READER_COUNT,
    &TRANSFER_TASK_BATCH_SIZE,
    &VALIDATE_REPLICATION_TASK_SOURCE_CLUSTER,
    &VERIFY_CHASM_SKIP_CLEAN_UPDATES,
    &VERSION_MEMBERSHIP_CACHE_MAX_SIZE,
    &VERSION_MEMBERSHIP_CACHE_TTL,
    &VISIBILITY_PROCESSOR_ENABLE_CLOSE_WORKFLOW_CLEANUP,
    &VISIBILITY_PROCESSOR_ENSURE_CLOSE_BEFORE_DELETE,
    &VISIBILITY_PROCESSOR_MAX_POLL_HOST_RPS,
    &VISIBILITY_PROCESSOR_MAX_POLL_INTERVAL,
    &VISIBILITY_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT,
    &VISIBILITY_PROCESSOR_MAX_POLL_RPS,
    &VISIBILITY_PROCESSOR_POLL_BACKOFF_INTERVAL,
    &VISIBILITY_PROCESSOR_RELOCATE_ATTRIBUTES_MIN_BLOB_SIZE,
    &VISIBILITY_PROCESSOR_SCHEDULER_ACTIVE_ROUND_ROBIN_WEIGHTS,
    &VISIBILITY_PROCESSOR_SCHEDULER_STANDBY_ROUND_ROBIN_WEIGHTS,
    &VISIBILITY_PROCESSOR_SCHEDULER_WORKER_COUNT,
    &VISIBILITY_PROCESSOR_UPDATE_ACK_INTERVAL,
    &VISIBILITY_PROCESSOR_UPDATE_ACK_INTERVAL_JITTER_COEFFICIENT,
    &VISIBILITY_QUEUE_MAX_READER_COUNT,
    &VISIBILITY_TASK_BATCH_SIZE,
    &WORKFLOW_HEARTBEAT_NOTIFICATION_DISPATCH_TIMEOUT,
    &WORKFLOW_HEARTBEAT_NOTIFICATION_ROLLOUT_PERCENT,
    &WORKFLOW_ID_REUSE_MINIMAL_INTERVAL,
    &WORKFLOW_RESEND_HOST_MAX_IN_FLIGHT,
    &WORKFLOW_TASK_COMPLETION_BUFFER_NAMESPACE_RATIO,
    &WORKFLOW_TASK_COMPLETION_BUFFER_NEW_PAGINATION_RATIO,
    &WORKFLOW_TASK_COMPLETION_BUFFER_SIZE_LIMIT,
    &WORKFLOW_TASK_COMPLETION_BUFFER_TOTAL_SIZE_LIMIT,
    &WORKFLOW_TASK_CRITICAL_ATTEMPTS,
    &WORKFLOW_TASK_HEARTBEAT_TIMEOUT,
    &WORKFLOW_TASK_RETRY_MAX_INTERVAL,
    &XDC_CACHE_MAX_SIZE_BYTES,
    &INTERNAL_FRONTEND_GLOBAL_NAMESPACE_RPS,
    &INTERNAL_FRONTEND_GLOBAL_NAMESPACE_VISIBILITY_RPS,
    &BLOB_SIZE_LIMIT_ERROR,
    &BLOB_SIZE_LIMIT_WARN,
    &NEXUS_ENDPOINT_DESCRIPTION_MAX_SIZE,
    &NEXUS_ENDPOINT_EXTERNAL_URL_MAX_LENGTH,
    &NEXUS_ENDPOINT_LIST_DEFAULT_PAGE_SIZE,
    &NEXUS_ENDPOINT_LIST_MAX_PAGE_SIZE,
    &NEXUS_ENDPOINT_NAME_MAX_LENGTH,
    &HISTORY_COUNT_LIMIT_ERROR,
    &HISTORY_COUNT_SUGGEST_CONTINUE_AS_NEW,
    &HISTORY_COUNT_LIMIT_WARN,
    &HISTORY_MAX_PAGE_SIZE,
    &HISTORY_SIZE_LIMIT_ERROR,
    &HISTORY_SIZE_SUGGEST_CONTINUE_AS_NEW,
    &HISTORY_SIZE_LIMIT_WARN,
    &MAX_ID_LENGTH_LIMIT,
    &MEMO_SIZE_LIMIT_ERROR,
    &MEMO_SIZE_LIMIT_WARN,
    &MUTABLE_STATE_ACTIVITY_FAILURE_SIZE_LIMIT_ERROR,
    &MUTABLE_STATE_ACTIVITY_FAILURE_SIZE_LIMIT_WARN,
    &MUTABLE_STATE_ACTIVITY_FAILURE_TOTAL_SIZE_LIMIT_ERROR,
    &MUTABLE_STATE_ACTIVITY_FAILURE_TOTAL_SIZE_LIMIT_WARN,
    &MUTABLE_STATE_SIZE_LIMIT_ERROR,
    &MUTABLE_STATE_SIZE_LIMIT_WARN,
    &MUTABLE_STATE_TOMBSTONE_COUNT_LIMIT,
    &NUM_PENDING_ACTIVITIES_LIMIT_ERROR,
    &NUM_PENDING_CANCEL_REQUESTS_LIMIT_ERROR,
    &NUM_PENDING_CHILD_EXECUTIONS_LIMIT_ERROR,
    &NUM_PENDING_SIGNALS_LIMIT_ERROR,
    &REACHABILITY_QUERY_BUILD_ID_LIMIT,
    &REACHABILITY_TASK_QUEUE_SCAN_LIMIT,
    &TASK_QUEUES_PER_BUILD_ID_LIMIT,
    &MAX_USER_METADATA_DETAILS_SIZE,
    &MAX_USER_METADATA_SUMMARY_SIZE,
    &VERSION_BUILD_ID_LIMIT_PER_QUEUE,
    &VERSION_COMPATIBLE_SET_LIMIT_PER_QUEUE,
    &WORKER_BUILD_ID_SIZE_LIMIT,
    &ASSIGNMENT_RULE_LIMIT_PER_QUEUE,
    &REDIRECT_RULE_LIMIT_PER_QUEUE,
    &REDIRECT_RULE_MAX_UPSTREAM_BUILD_I_DS_PER_QUEUE,
    &MATCHING_ALIGN_MEMBERSHIP_CHANGE,
    &MATCHING_BACKLOG_METRICS_EMIT_INTERVAL,
    &MATCHING_BACKLOG_NEGLIGIBLE_AGE,
    &MATCHING_BACKLOG_TASK_FORWARD_TIMEOUT,
    &MATCHING_CONNECTION_CLOSE_DELAY,
    &MATCHING_DEPLOYMENT_VERSION_MONITOR_GRACE_PERIOD,
    &MATCHING_DEPLOYMENT_VERSION_MONITOR_INTERVAL,
    &MATCHING_DEPLOYMENT_WORKFLOW_VERSION,
    &MATCHING_EMIT_TASK_DISPATCH_LATENCY_AT_POLL,
    &MATCHING_ENABLE_FAIRNESS,
    &MATCHING_ENABLE_POLLER_AUTOSCALING_METRICS,
    &MATCHING_ENABLE_POLLER_SCALING_DECISION_METRICS,
    &MATCHING_ENABLE_TASK_QUEUE_CONCURRENCY_LIMITS,
    &MATCHING_ENABLE_TASK_QUEUE_USER_DATA_REVISION_MERGE,
    &MATCHING_ENABLE_WORKER_CONFIG_EVENTS,
    &MATCHING_ENABLE_WORKER_DEPLOYMENT_VERSION_DEMOTION_SIGNAL,
    &MATCHING_ENABLE_WORKER_METRICS_EVENTS,
    &MATCHING_ENABLE_WORKER_PLUGIN_METRICS,
    &MATCHING_EPHEMERAL_DATA_UPDATE_INTERVAL,
    &MATCHING_FAIRNESS_COUNTER,
    &MATCHING_FAIRNESS_KEY_RATE_LIMIT_CACHE_SIZE,
    &MATCHING_FAIRNESS_PASS_DITHER,
    &matching_flow_control::READINESS_CANCEL_RESERVATION_TIMEOUT,
    &matching_flow_control::READINESS_CLEANUP_OPTIONS,
    &matching_flow_control::READINESS_CONCURRENCY_BLOCKED_RETENTION,
    &MATCHING_FORWARDER_MAX_CHILDREN_PER_NODE,
    &MATCHING_FORWARDER_MAX_OUTSTANDING_POLLS,
    &MATCHING_FORWARDER_MAX_OUTSTANDING_TASKS,
    &MATCHING_FORWARDER_MAX_RATE_PER_SECOND,
    &MATCHING_FORWARD_POLL_RETRY_MAX_INTERVAL,
    &MATCHING_GET_TASKS_BATCH_SIZE,
    &MATCHING_GET_TASKS_RELOAD_AT,
    &MATCHING_GET_USER_DATA_LONG_POLL_TIMEOUT,
    &MATCHING_GET_USER_DATA_REFRESH,
    &MATCHING_GRADUAL_MEMBERSHIP_CHANGE,
    &MATCHING_HISTORY_MAX_PAGE_SIZE,
    &MATCHING_LATENCY_SENSITIVE_MIN_DISPATCH_TIMEOUT,
    &MATCHING_LIST_NEXUS_ENDPOINTS_LONG_POLL_TIMEOUT,
    &MATCHING_LONG_POLL_EXPIRATION_INTERVAL,
    &MATCHING_MAX_DEPLOYMENTS,
    &MATCHING_MAX_FAIRNESS_KEY_WEIGHT_OVERRIDES,
    &MATCHING_MAX_LOADED_SINGLE_SESSION_QUEUES_GLOBAL,
    &MATCHING_MAX_TASK_BATCH_SIZE,
    &MATCHING_MAX_TASK_DELETE_BATCH_SIZE,
    &MATCHING_MAX_TASK_QUEUE_CONCURRENCY_LIMIT,
    &MATCHING_MAX_TASK_QUEUE_IDLE_TIME,
    &MATCHING_MAX_TASK_QUEUES_IN_DEPLOYMENT,
    &MATCHING_MAX_TASK_QUEUES_IN_DEPLOYMENT_VERSION,
    &MATCHING_MAX_VERSIONS_IN_DEPLOYMENT,
    &MATCHING_MAX_VERSIONS_IN_TASK_QUEUE,
    &MATCHING_MAX_WAIT_FOR_POLLER_BEFORE_FWD,
    &MATCHING_MEMBERSHIP_UNLOAD_DELAY,
    &MATCHING_METADATA_UPDATE_ON_APPEND_INTERVAL,
    &MATCHING_NAMESPACE_RPS,
    &MATCHING_NEXUS_ENDPOINTS_REFRESH_INTERVAL,
    &MATCHING_NUM_TASKQUEUE_READ_PARTITIONS,
    &MATCHING_NUM_TASKQUEUE_WRITE_PARTITIONS,
    &MATCHING_OUTSTANDING_TASK_APPENDS_THRESHOLD,
    &MATCHING_PARTITION_SCALE_ALLOWED_DRIFT,
    &MATCHING_PARTITION_SCALE_MANAGER,
    &MATCHING_PARTITION_SCALER,
    &MATCHING_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS,
    &MATCHING_PERSISTENCE_GLOBAL_MAX_QPS,
    &MATCHING_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS,
    &MATCHING_PERSISTENCE_MAX_QPS,
    &MATCHING_PERSISTENCE_NAMESPACE_MAX_QPS,
    &POLLER_HISTORY_TTL,
    &MATCHING_POLLER_SCALING_DECISIONS_PER_SECOND,
    &MATCHING_POLLER_SCALING_BACKLOG_AGE_SCALE_UP,
    &MATCHING_POLLER_SCALING_TASK_ADD_TO_DISPATCH_RATIO,
    &MATCHING_POLLER_SCALING_WAIT_TIME,
    &MATCHING_PRIORITY_BACKLOG_FORWARDING,
    &MATCHING_PRIORITY_LEVELS,
    &QUERY_POLLER_UNAVAILABLE_WINDOW,
    &MATCHING_QUERY_WORKFLOW_TASK_TIMEOUT_LOG_RATE,
    &MATCHING_RPS,
    &MATCHING_SESSION_WORKER_QUEUE_DRAIN_MAX_RATE_PER_SECOND,
    &MATCHING_SHUTDOWN_DRAIN_DURATION,
    &MATCHING_SPREAD_ROUTING_BATCH_SIZE,
    &MATCHING_TASK_DELETE_INTERVAL,
    &TASK_QUEUE_INFO_BY_BUILD_ID_TTL,
    &MATCHING_THROTTLED_LOG_RPS,
    &MATCHING_UPDATE_ACK_INTERVAL,
    &MATCHING_USE_SIGNALS_V2_FOR_POLLER_SCALING,
    &MATCHING_VALIDATOR_BATCH_SIZE,
    &MATCHING_VALIDATOR_VALIDATION_THRESHOLD,
    &WORKER_CONTROLLER_NO_POLLER_HOOK_WINDOW,
    &MATCHING_WORKER_METRICS_EVENT_INTERVAL,
    &MATCHING_WORKER_REGISTRY_ENTRY_TTL,
    &MATCHING_WORKER_REGISTRY_EVICTION_INTERVAL,
    &MATCHING_WORKER_REGISTRY_MAX_ENTRIES,
    &MATCHING_WORKER_REGISTRY_MIN_EVICT_AGE,
    &MATCHING_WORKER_REGISTRY_NUM_BUCKETS,
    &MATCHING_DELETED_RULE_RETENTION_TIME,
    &REACHABILITY_BUILD_ID_VISIBILITY_GRACE_PERIOD,
    &REACHABILITY_CACHE_CLOSED_W_FS_TTL,
    &REACHABILITY_CACHE_OPEN_W_FS_TTL,
    &VERSION_DRAINAGE_STATUS_REFRESH_INTERVAL,
    &VERSION_DRAINAGE_STATUS_VISIBILITY_GRACE_PERIOD,
    &METRICS_BREAKDOWN_BY_BUILD_ID,
    &METRICS_BREAKDOWN_BY_PARTITION,
    &METRICS_BREAKDOWN_BY_TASK_QUEUE,
    &namespace_replication::LOCAL_RETRY_EXPIRATION_INTERVAL,
    &namespace_replication::PEER_RETRY_EXPIRATION_INTERVAL,
    &namespace_replication::PEER_RETRY_INITIAL_INTERVAL,
    &namespace_replication::PEER_RETRY_MAXIMUM_INTERVAL,
    &nexus_operation::CALLBACK_URL_TEMPLATE,
    &nexus_operation::CHASM_WORKFLOW_OPERATIONS_ROLLOUT_PERCENT,
    &nexus_operation::DISALLOWED_OPERATION_HEADERS,
    &nexus_operation::ENABLE_CHASM_WORKFLOW_OPERATIONS,
    &nexus_operation::ENABLED_CALLBACK_KINDS,
    &nexus_operation::ENABLE_NEXUS_ENDPOINT_NAME_FALLBACK,
    &nexus_operation::ENABLED,
    &nexus_operation::MIN_DISPATCH_TASK_TIMEOUT,
    &nexus_operation::MAX_OPERATION_HEADER_SIZE,
    &nexus_operation::MAX_CONCURRENT_OPERATIONS_PER_WORKFLOW,
    &nexus_operation::MAX_OPERATION_NAME_LENGTH,
    &nexus_operation::MAX_OPERATION_TOKEN_LENGTH,
    &nexus_operation::MIN_OUTBOUND_REQUEST_TIMEOUT,
    &nexus_operation::MAX_REASON_LENGTH,
    &nexus_operation::MAX_OPERATION_SCHEDULE_TO_CLOSE_TIMEOUT,
    &nexus_operation::MAX_SERVICE_NAME_LENGTH,
    &nexus_operation::LONG_POLL_BUFFER,
    &nexus_operation::LONG_POLL_TIMEOUT,
    &nexus_operation::METRIC_TAG_CONFIGURATION,
    &nexus_operation::REJECTED_HEADER_PREFIXES,
    &nexus_operation::STATE_ACCESS_BUFFER,
    &nexus_operation::RETRY_POLICY,
    &nexus_operation::TRACKED_HEADER_PREFIXES,
    &nexus_operation::USE_NEW_FAILURE_WIRE_FORMAT,
    &SLOW_REQUEST_LOGGING_THRESHOLD,
    &scheduler::RETRY_POLICY_INITIAL_INTERVAL,
    &scheduler::RETRY_POLICY_MAXIMUM_INTERVAL,
    &scheduler::SERVICE_CALL_TIMEOUT,
    &SCHEDULER_SPEC_MAX_ITERATIONS,
    &SCHEDULER_SPEC_WARN_ITERATIONS,
    &scheduler::CURRENT_TWEAKABLES,
    &CHASM_SCHEDULER_TIME_SKIPPING_ENABLED,
    &CLUSTER_METADATA_REFRESH_INTERVAL,
    &DEADLOCK_ABORT_PROCESS,
    &DEADLOCK_DUMP_GOROUTINES,
    &DEADLOCK_FAIL_HEALTH_CHECK,
    &DEADLOCK_INTERVAL,
    &DEADLOCK_MAX_WORKERS_PER_ROOT,
    &DISABLE_STREAMING_AUTHORIZER,
    &DISALLOW_QUERY,
    &EMIT_NAMESPACE_LIFECYCLE_EVENTS,
    &ENABLE_ACTIVITY_EAGER_DISPATCH_CHECK,
    &ENABLE_ACTIVITY_EAGER_EXECUTION,
    &ENABLE_ACTIVITY_RETRY_STAMP_INCREMENT,
    &ENABLE_CANCEL_ACTIVITY_WORKER_COMMAND,
    &ENABLE_CROSS_NAMESPACE_COMMANDS,
    &ENABLE_DATA_LOSS_METRICS,
    &ENABLE_DEPLOYMENTS,
    &ENABLE_DEPLOYMENT_VERSIONS,
    &ENABLE_EAGER_WORKFLOW_START,
    &ENABLE_INTERNODE_CLIENT_KEEP_ALIVE,
    &ENABLE_INTERNODE_SERVER_KEEP_ALIVE,
    &ENABLE_NAMESPACE_NOT_ACTIVE_AUTO_FORWARDING,
    &ENABLE_PARENT_CLOSE_POLICY_WORKER,
    &ENABLE_READ_FROM_HISTORY_ARCHIVAL,
    &ENABLE_READ_FROM_SECONDARY_VISIBILITY,
    &ENABLE_READ_FROM_VISIBILITY_ARCHIVAL,
    &ENABLE_RINGPOP_TLS,
    &ENABLE_SEND_TARGET_VERSION_CHANGED,
    &ENABLE_STICKY_QUERY,
    &ENABLE_SUGGEST_CA_N_ON_NEW_TARGET_VERSION,
    &ENABLE_WORKFLOW_EAGER_DISPATCH_CHECK,
    &FORCE_NAMESPACE_SELECTED_API_AUTO_FORWARDING,
    &FORCE_NEXUS_ENDPOINT_REFRESH_ON_READ,
    &FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ,
    &HEALTH_CHECK_HISTORY_GRPC_SETTINGS,
    &HISTORY_ARCHIVAL_STATE,
    &HISTORY_HEALTH_SIGNAL_LATENCY_WINDOW_COUNT,
    &HISTORY_HEALTH_SIGNAL_LATENCY_WINDOW_SIZE,
    &HISTORY_HEALTH_SIGNAL_METRICS_ENABLED,
    &HISTORY_HEALTH_SIGNAL_PERCENTILE_LATENCY_SETTINGS,
    &HISTORY_HEALTH_SIGNAL_USE_PERCENTILES,
    &LOG_ALL_REQ_ERRORS,
    &MAX_CALLBACKS_PER_WORKFLOW,
    &MAX_SERVICE_ERROR_MESSAGE_LENGTH,
    &NAMESPACE_CACHE_REFRESH_INTERVAL,
    &NAMESPACE_MIN_RETENTION_GLOBAL,
    &NAMESPACE_MIN_RETENTION_LOCAL,
    &NAMESPACE_REPLICATION_TRANSPORT_MODE,
    &HTTP_TRACE_CONFIG,
    &NEXUS_READ_THROUGH_CACHE_SIZE,
    &NEXUS_READ_THROUGH_CACHE_TTL,
    &NUM_CONSECUTIVE_WORKFLOW_TASK_PROBLEMS_TO_TRIGGER_SEARCH_ATTRIBUTE,
    &OPERATOR_RPS_RATIO,
    &PERSISTENCE_HEALTH_SIGNAL_AGGREGATION_ENABLED,
    &PERSISTENCE_HEALTH_SIGNAL_BUFFER_SIZE,
    &PERSISTENCE_HEALTH_SIGNAL_LATENCY_WINDOW_COUNT,
    &PERSISTENCE_HEALTH_SIGNAL_LATENCY_WINDOW_SIZE,
    &PERSISTENCE_HEALTH_SIGNAL_METRICS_ENABLED,
    &PERSISTENCE_HEALTH_SIGNAL_PERCENTILE_LATENCY_SETTINGS,
    &PERSISTENCE_HEALTH_SIGNAL_PERCENTILES_ENABLED,
    &PERSISTENCE_HEALTH_SIGNAL_WINDOW_SIZE,
    &PERSISTENCE_QPS_BURST_RATIO,
    &POLL_WAIT_FOR_NAMESPACE_RATE_LIMIT_TOKEN,
    &REFRESH_NEXUS_ENDPOINTS_LONG_POLL_TIMEOUT,
    &REFRESH_NEXUS_ENDPOINTS_MIN_WAIT,
    &REMOTE_FRONTEND_GRPC_CONNECTION_POOL_SIZE,
    &RETRY_UNBOUNDED_ON_SYSTEM_RESOURCE_EXHAUSTED,
    &RINGPOP_APPROXIMATE_MAX_PROPAGATION_TIME,
    &RINGPOP_REPLICA_POINTS,
    &SECONDARY_VISIBILITY_WRITING_MODE,
    &SUPPRESS_ERROR_SET_SYSTEM_SEARCH_ATTRIBUTE,
    &TASK_QUEUE_USER_DATA_REPLICATION_EVENTS,
    &TIME_SKIPPING_MAX_ACCUMULATED_DURATION,
    &TIME_SKIPPING_MAX_SKIP_PER_SESSION,
    &TRANSACTION_SIZE_LIMIT,
    &USE_REVISION_NUMBER_FOR_WORKER_VERSIONING,
    &VISIBILITY_ALLOW_LIST,
    &VISIBILITY_ARCHIVAL_STATE,
    &VISIBILITY_DISABLE_ORDER_BY_CLAUSE,
    &VISIBILITY_ENABLE_MANUAL_PAGINATION,
    &VISIBILITY_ENABLE_SHADOW_READ_MODE,
    &VISIBILITY_PERSISTENCE_MAX_READ_QPS,
    &VISIBILITY_PERSISTENCE_MAX_WRITE_QPS,
    &VISIBILITY_PERSISTENCE_SLOW_QUERY_THRESHOLD,
    &WORKER_COMMANDS_DISPATCH_TIMEOUT,
    &WORKER_COMMANDS_MAX_ATTEMPTS,
    &WORKFLOW_TIME_SKIPPING_ENABLED,
    &TESTING_FAILPOINT_RULES,
    &ADMIN_BATCHER_GLOBAL_RPS,
    &ADMIN_BATCHER_HOST_RPS,
    &BATCHER_CONCURRENCY,
    &BATCHER_RPS,
    &BUILD_ID_SCAVENGER_ENABLED,
    &BUILD_ID_SCAVENGER_VISIBILITY_RPS,
    &WORKER_DELETE_NAMESPACE_ACTIVITY_LIMITS,
    &worker::ENABLE_DURABLE_WORKER_HEARTBEATS,
    &WORKER_ENABLE_HISTORY_RATE_LIMITER,
    &ENABLE_BATCHER_NAMESPACE,
    &WORKER_ENABLE_SCHEDULER,
    &WORKER_ES_PROCESSOR_ACK_TIMEOUT,
    &WORKER_ES_PROCESSOR_BULK_ACTIONS,
    &WORKER_ES_PROCESSOR_BULK_SIZE,
    &WORKER_ES_PROCESSOR_FLUSH_INTERVAL,
    &WORKER_ES_PROCESSOR_NUM_OF_WORKERS,
    &EXECUTION_DATA_DURATION_BUFFER,
    &EXECUTION_SCANNER_HISTORY_EVENT_ID_VALIDATOR,
    &EXECUTION_SCANNER_PER_HOST_QPS,
    &EXECUTION_SCANNER_PER_SHARD_QPS,
    &EXECUTION_SCANNER_WORKER_COUNT,
    &EXECUTIONS_SCANNER_ENABLED,
    &WORKER_GENERATE_MIGRATION_TASK_VIA_FRONTEND,
    &worker::WORKER_GROUP_RETENTION,
    &HISTORY_SCANNER_DATA_MIN_AGE,
    &HISTORY_SCANNER_ENABLED,
    &HISTORY_SCANNER_VERIFY_RETENTION,
    &WORKER_INDEXER_CONCURRENCY,
    &worker::MIN_WORKER_HEARTBEAT_TIMEOUT,
    &NAMESPACE_RESTORE_REFRESH_CONCURRENCY,
    &NAMESPACE_RESTORE_REFRESH_RPS,
    &WORKER_PARENT_CLOSE_MAX_CONCURRENT_ACTIVITY_EXECUTION_SIZE,
    &WORKER_PARENT_CLOSE_MAX_CONCURRENT_ACTIVITY_TASK_POLLERS,
    &WORKER_PARENT_CLOSE_MAX_CONCURRENT_WORKFLOW_TASK_EXECUTION_SIZE,
    &WORKER_PARENT_CLOSE_MAX_CONCURRENT_WORKFLOW_TASK_POLLERS,
    &WORKER_PER_NAMESPACE_WORKER_COUNT,
    &WORKER_PER_NAMESPACE_WORKER_OPTIONS,
    &WORKER_PER_NAMESPACE_WORKER_START_RATE,
    &WORKER_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS,
    &WORKER_PERSISTENCE_GLOBAL_MAX_QPS,
    &WORKER_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS,
    &WORKER_PERSISTENCE_MAX_QPS,
    &WORKER_PERSISTENCE_NAMESPACE_MAX_QPS,
    &PROTECTED_NAMESPACES,
    &REACTIVATION_SIGNAL_DEDUP_CACHE_MAX_SIZE,
    &REMOVABLE_BUILD_ID_DURATION_SINCE_DEFAULT,
    &WORKER_SCANNER_MAX_CONCURRENT_ACTIVITY_EXECUTION_SIZE,
    &WORKER_SCANNER_MAX_CONCURRENT_ACTIVITY_TASK_POLLERS,
    &WORKER_SCANNER_MAX_CONCURRENT_WORKFLOW_TASK_EXECUTION_SIZE,
    &WORKER_SCANNER_MAX_CONCURRENT_WORKFLOW_TASK_POLLERS,
    &SCANNER_PERSISTENCE_MAX_QPS,
    &SCHEDULE_INVARIANTS_SCANNER_OPTIONS,
    &SCHEDULER_LOCAL_ACTIVITY_SLEEP_LIMIT,
    &SCHEDULER_NAMESPACE_START_WORKFLOW_RPS,
    &SCHEDULER_V1_VERSION_CEILING,
    &SCHEDULER_V1_VERSION_OVERRIDE,
    &WORKER_STICKY_CACHE_SIZE,
    &TASK_QUEUE_SCANNER_ENABLED,
    &WORKER_THROTTLED_LOG_RPS,
    &worker_controller::WORKER_CONTROLLER_AWS_INTERMEDIARY_ROLES,
    &worker_controller::WORKER_CONTROLLER_AWS_REQUIRE_ROLE_AND_EXTERNAL_ID,
    &worker_controller::WORKER_CONTROLLER_ENABLED_COMPUTE_PROVIDERS,
    &worker_controller::WORKER_CONTROLLER_GCP_FIRST_DELEGATE_AS_BASE,
    &worker_controller::WORKER_CONTROLLER_GCP_INTERMEDIARY_SERVICE_ACCOUNTS,
    &worker_controller::WORKER_CONTROLLER_ENABLED,
    &worker_controller::WORKER_CONTROLLER_MIN_SIGNAL_INTERVAL_NO_SYNC_MATCH_MILLISECONDS,
    &worker_controller::WORKER_CONTROLLER_MIN_SIGNAL_INTERVAL_SYNC_MATCH_MILLISECONDS,
    &worker_controller::WORKER_CONTROLLER_INSTANCE_WORKFLOW_VERSION,
    &worker_controller::WORKER_CONTROLLER_MAX_INSTANCES,
    &worker_controller::WORKER_CONTROLLER_PERIODIC_VALIDATION_INTERVAL_SECONDS,
    &worker_controller::WORKER_CONTROLLER_ENABLED_SCALING_ALGORITHMS,
    &worker_controller::WORKER_CONTROLLER_VALIDATE_WORKFLOW_VERSION,
    &workflow::ENABLED_CALLBACK_KINDS,
];

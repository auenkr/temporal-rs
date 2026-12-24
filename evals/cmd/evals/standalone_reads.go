package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	activitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	computepb "go.temporal.io/api/compute/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	nexusoperationpb "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

const (
	rustActivity  = "from-rust"
	rustOperation = "from-rust"
)

func activityStart(ns, id string) *workflowservice.StartActivityExecutionRequest {
	return &workflowservice.StartActivityExecutionRequest{
		Namespace: ns, ActivityId: id, RequestId: uuid.NewString(),
		ActivityType:           &commonpb.ActivityType{Name: "StartedByRust"},
		TaskQueue:              &taskqueuepb.TaskQueue{Name: "standalone-reads"},
		ScheduleToCloseTimeout: durationpb.New(10 * time.Minute),
	}
}

func (s *standaloneTargets) nexusStart(ns, id string) *workflowservice.StartNexusOperationExecutionRequest {
	return &workflowservice.StartNexusOperationExecutionRequest{
		Namespace: ns, OperationId: id, RequestId: uuid.NewString(),
		Endpoint: s.endpoint, Service: "Eval", Operation: "StartedByRust",
		NexusHeader:            map[string]string{"Upper-Case": "value"},
		ScheduleToCloseTimeout: durationpb.New(10 * time.Minute),
	}
}

// startNexusThroughRust leaves a closed operation for standaloneAnswers.
func (s *standaloneTargets) startNexusThroughRust(ctx context.Context, svc workflowservice.WorkflowServiceClient, ns string) error {
	req := s.nexusStart(ns, rustOperation)
	first, err := svc.StartNexusOperationExecution(ctx, req)
	if err != nil {
		return fmt.Errorf("start Nexus: %w", err)
	}
	if !first.GetStarted() || first.GetRunId() == "" {
		return fmt.Errorf("unexpected Nexus start: %v", first)
	}
	again, err := svc.StartNexusOperationExecution(ctx, req)
	if err != nil || again.GetRunId() != first.GetRunId() {
		return fmt.Errorf("repeated Nexus start returned %v: %v", again, err)
	}
	_, err = svc.TerminateNexusOperationExecution(ctx, &workflowservice.TerminateNexusOperationExecutionRequest{Namespace: ns, OperationId: rustOperation, RunId: first.GetRunId(), Reason: "eval"})
	if err != nil {
		return fmt.Errorf("terminate Nexus: %w", err)
	}
	return nil
}

// startThroughRust leaves a closed activity for standaloneAnswers.
func startThroughRust(ctx context.Context, svc workflowservice.WorkflowServiceClient, ns string) error {
	req := activityStart(ns, rustActivity)
	first, err := svc.StartActivityExecution(ctx, req)
	if err != nil {
		return fmt.Errorf("start activity: %w", err)
	}
	if !first.GetStarted() || first.GetRunId() == "" {
		return fmt.Errorf("unexpected start: %v", first)
	}
	again, err := svc.StartActivityExecution(ctx, req)
	if err != nil || again.GetRunId() != first.GetRunId() {
		return fmt.Errorf("repeated start returned %v: %v", again, err)
	}
	described, err := svc.DescribeActivityExecution(ctx, &workflowservice.DescribeActivityExecutionRequest{Namespace: ns, ActivityId: rustActivity, RunId: first.GetRunId()})
	if err != nil {
		return fmt.Errorf("describe activity: %w", err)
	}
	if described.GetInfo().GetStatus() != enumspb.ACTIVITY_EXECUTION_STATUS_RUNNING || len(described.GetLongPollToken()) == 0 {
		return fmt.Errorf("unexpected description: %v", described)
	}
	// Both long polls must end because of the termination.
	pollCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	errs := make(chan error, 2)
	go func() {
		resp, err := svc.DescribeActivityExecution(pollCtx, &workflowservice.DescribeActivityExecutionRequest{Namespace: ns, ActivityId: rustActivity, RunId: first.GetRunId(), LongPollToken: described.GetLongPollToken()})
		if err == nil && resp.GetInfo().GetStatus() != enumspb.ACTIVITY_EXECUTION_STATUS_TERMINATED {
			err = fmt.Errorf("long poll of the description returned %v", resp)
		}
		errs <- err
	}()
	go func() {
		resp, err := svc.PollActivityExecution(pollCtx, &workflowservice.PollActivityExecutionRequest{Namespace: ns, ActivityId: rustActivity, RunId: first.GetRunId()})
		if err == nil && resp.GetOutcome().GetFailure() == nil {
			err = fmt.Errorf("poll of the outcome returned %v", resp)
		}
		errs <- err
	}()
	time.Sleep(500 * time.Millisecond)
	_, err = svc.TerminateActivityExecution(ctx, &workflowservice.TerminateActivityExecutionRequest{Namespace: ns, ActivityId: rustActivity, RunId: first.GetRunId(), Reason: "eval"})
	if err != nil {
		return fmt.Errorf("terminate activity: %w", err)
	}
	for range 2 {
		if err := <-errs; err != nil {
			return err
		}
	}
	return nil
}

type standaloneAnswer struct {
	name string
	resp proto.Message
	err  error
}

// standaloneAnswers sends requests that change nothing, so that both frontends must answer the same.
func (s *standaloneTargets) standaloneAnswers(ctx context.Context, svc workflowservice.WorkflowServiceClient, ns, namespaceID string) ([]standaloneAnswer, error) {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	history := nexusoperationpb.NewNexusOperationServiceClient(conn)
	var answers []standaloneAnswer
	add := func(name string, resp proto.Message, err error) {
		answers = append(answers, standaloneAnswer{name, resp, err})
	}
	for _, version := range []*deploymentpb.WorkerDeploymentVersion{nil, {DeploymentName: "missing"}, {DeploymentName: "missing", BuildId: "v1"}} {
		described, err := svc.DescribeWorkerDeploymentVersion(ctx, &workflowservice.DescribeWorkerDeploymentVersionRequest{Namespace: ns, DeploymentVersion: version, ReportTaskQueueStats: true})
		add("describe worker deployment version "+version.GetDeploymentName()+":"+version.GetBuildId(), described, err)
		created, err := svc.CreateWorkerDeploymentVersion(ctx, &workflowservice.CreateWorkerDeploymentVersionRequest{Namespace: ns, DeploymentVersion: version, RequestId: "missing-version"})
		add("create worker deployment version "+version.GetDeploymentName()+":"+version.GetBuildId(), created, err)
		compute, err := svc.UpdateWorkerDeploymentVersionComputeConfig(ctx, &workflowservice.UpdateWorkerDeploymentVersionComputeConfigRequest{Namespace: ns, DeploymentVersion: version, RequestId: "missing-config"})
		add("update compute config "+version.GetDeploymentName()+":"+version.GetBuildId(), compute, err)
	}
	for _, name := range []string{"", strings.Repeat("d", 1001)} {
		created, err := svc.CreateWorkerDeployment(ctx, &workflowservice.CreateWorkerDeploymentRequest{Namespace: ns, DeploymentName: name})
		add("invalid create deployment "+name, created, err)
	}
	for _, raw := range []string{"invalid", "other.v1", "missing.v1"} {
		current, err := svc.SetWorkerDeploymentCurrentVersion(ctx, &workflowservice.SetWorkerDeploymentCurrentVersionRequest{Namespace: ns, DeploymentName: "missing", Version: raw})
		add("current version "+raw, current, err)
	}
	for _, percent := range []float32{-1, 0, 25, 101} {
		ramp, err := svc.SetWorkerDeploymentRampingVersion(ctx, &workflowservice.SetWorkerDeploymentRampingVersionRequest{Namespace: ns, DeploymentName: "missing", Percentage: percent})
		add(fmt.Sprintf("ramping version %v", percent), ramp, err)
	}
	deleted, err := svc.DeleteWorkerDeployment(ctx, &workflowservice.DeleteWorkerDeploymentRequest{Namespace: ns, DeploymentName: "missing"})
	add("delete missing worker deployment", deleted, err)
	for _, version := range []string{"", "invalid", "missing.v1"} {
		removed, err := svc.DeleteWorkerDeploymentVersion(ctx, &workflowservice.DeleteWorkerDeploymentVersionRequest{Namespace: ns, Version: version})
		add("delete worker deployment version "+version, removed, err)
	}
	for _, validate := range []*workflowservice.ValidateWorkerDeploymentVersionComputeConfigRequest{
		{Namespace: ns},
		{Namespace: ns, RemoveComputeConfigScalingGroups: []string{"missing"}},
		{Namespace: ns, ComputeConfigScalingGroups: map[string]*computepb.ComputeConfigScalingGroupUpdate{"dry-run": {}}},
		{Namespace: ns, DeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: "missing", BuildId: "v1"}},
	} {
		response, err := svc.ValidateWorkerDeploymentVersionComputeConfig(ctx, validate)
		add("validate compute "+validate.String(), response, err)
	}
	for _, size := range []int32{0, 2147483647} {
		archives, err := svc.ListArchivedWorkflowExecutions(ctx, &workflowservice.ListArchivedWorkflowExecutionsRequest{Namespace: ns, PageSize: size})
		add(fmt.Sprintf("list archived workflows %d", size), archives, err)
	}
	createdRule, err := svc.CreateWorkflowRule(ctx, &workflowservice.CreateWorkflowRuleRequest{Namespace: ns})
	add("create rule without spec", createdRule, err)
	describedRule, err := svc.DescribeWorkflowRule(ctx, &workflowservice.DescribeWorkflowRuleRequest{Namespace: ns, RuleId: "missing"})
	add("describe missing rule", describedRule, err)
	deletedRule, err := svc.DeleteWorkflowRule(ctx, &workflowservice.DeleteWorkflowRuleRequest{Namespace: ns, RuleId: "missing"})
	add("delete missing rule", deletedRule, err)
	rules, err := svc.ListWorkflowRules(ctx, &workflowservice.ListWorkflowRulesRequest{Namespace: ns})
	add("list workflow rules", rules, err)
	trigger, err := svc.TriggerWorkflowRule(ctx, &workflowservice.TriggerWorkflowRuleRequest{Namespace: ns})
	add("trigger workflow rule", trigger, err)
	metadata, err := svc.UpdateWorkerDeploymentVersionMetadata(ctx, &workflowservice.UpdateWorkerDeploymentVersionMetadataRequest{Namespace: ns})
	add("empty deployment metadata update", metadata, err)
	for _, identity := range []string{"", "operator"} {
		manager, err := svc.SetWorkerDeploymentManager(ctx, &workflowservice.SetWorkerDeploymentManagerRequest{Namespace: ns, Identity: identity})
		add("empty deployment manager "+identity, manager, err)
	}
	deployments, err := svc.ListWorkerDeployments(ctx, &workflowservice.ListWorkerDeploymentsRequest{Namespace: ns, PageSize: 1})
	add("list worker deployments", deployments, err)
	for _, name := range []string{"", "missing", strings.Repeat("x", 1001)} {
		deployment, err := svc.DescribeWorkerDeployment(ctx, &workflowservice.DescribeWorkerDeploymentRequest{Namespace: ns, DeploymentName: name})
		add("describe worker deployment "+name, deployment, err)
	}
	for _, id := range []string{rustActivity, "target-1", "missing", "", strings.Repeat("a", 1001)} {
		describe, err := svc.DescribeActivityExecution(ctx, &workflowservice.DescribeActivityExecutionRequest{Namespace: ns, ActivityId: id, IncludeInput: true, IncludeOutcome: true})
		add("describe activity "+id, describe, err)
		poll, err := svc.PollActivityExecution(ctx, &workflowservice.PollActivityExecutionRequest{Namespace: ns, ActivityId: id})
		add("poll activity "+id, poll, err)
	}
	for _, id := range []string{rustOperation, "target-1", "missing", ""} {
		req := &workflowservice.DescribeNexusOperationExecutionRequest{Namespace: ns, OperationId: id, IncludeInput: true, IncludeOutcome: true}
		describe, err := svc.DescribeNexusOperationExecution(ctx, req)
		if err == nil {
			// History's approximate size can change across the swap. Check the full
			// response against History now, then compare stable fields across reads.
			direct, err := history.DescribeNexusOperation(ctx, &nexusoperationpb.DescribeNexusOperationRequest{NamespaceId: namespaceID, FrontendRequest: req})
			if err != nil {
				return nil, fmt.Errorf("describe Nexus %s via History: %w", id, err)
			}
			if describe.GetInfo().GetStateSizeBytes() <= 0 || !proto.Equal(describe, direct.GetFrontendResponse()) {
				return nil, fmt.Errorf("describe Nexus %s: frontend %v, History %v", id, describe, direct.GetFrontendResponse())
			}
			describe.Info.StateSizeBytes = 0
		}
		add("describe Nexus "+id, describe, err)
		poll, err := svc.PollNexusOperationExecution(ctx, &workflowservice.PollNexusOperationExecutionRequest{Namespace: ns, OperationId: id})
		add("poll Nexus "+id, poll, err)
	}
	token, err := svc.DescribeActivityExecution(ctx, &workflowservice.DescribeActivityExecutionRequest{Namespace: ns, ActivityId: "target-1", LongPollToken: []byte("x")})
	add("token without run", token, err)
	nexusToken, err := svc.DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{Namespace: ns, OperationId: "target-1", RunId: s.nexus[1], LongPollToken: []byte("x")})
	add("invalid Nexus token", nexusToken, err)

	for name, change := range map[string]func(*workflowservice.StartActivityExecutionRequest){
		"no ID":              func(r *workflowservice.StartActivityExecutionRequest) { r.ActivityId = "" },
		"no type":            func(r *workflowservice.StartActivityExecutionRequest) { r.ActivityType = nil },
		"no queue":           func(r *workflowservice.StartActivityExecutionRequest) { r.TaskQueue = nil },
		"no timeout":         func(r *workflowservice.StartActivityExecutionRequest) { r.ScheduleToCloseTimeout = nil },
		"negative heartbeat": func(r *workflowservice.StartActivityExecutionRequest) { r.HeartbeatTimeout = durationpb.New(-1) },
		"negative delay":     func(r *workflowservice.StartActivityExecutionRequest) { r.StartDelay = durationpb.New(-1) },
		"priority": func(r *workflowservice.StartActivityExecutionRequest) {
			r.Priority = &commonpb.Priority{PriorityKey: -1}
		},
		"retry policy": func(r *workflowservice.StartActivityExecutionRequest) {
			r.RetryPolicy = &commonpb.RetryPolicy{BackoffCoefficient: 0.5}
		},
		"callbacks": func(r *workflowservice.StartActivityExecutionRequest) {
			r.CompletionCallbacks = []*commonpb.Callback{{}}
		},
		"search attribute": func(r *workflowservice.StartActivityExecutionRequest) {
			r.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{"Unknown": {}}}
		},
		"rejected duplicate": func(r *workflowservice.StartActivityExecutionRequest) {
			r.ActivityId = rustActivity
			r.IdReusePolicy = enumspb.ACTIVITY_ID_REUSE_POLICY_REJECT_DUPLICATE
		},
	} {
		req := activityStart(ns, "invalid")
		change(req)
		resp, err := svc.StartActivityExecution(ctx, req)
		add("start with "+name, resp, err)
	}

	for name, change := range map[string]func(*workflowservice.StartNexusOperationExecutionRequest){
		"no ID":            func(r *workflowservice.StartNexusOperationExecutionRequest) { r.OperationId = "" },
		"long request ID":  func(r *workflowservice.StartNexusOperationExecutionRequest) { r.RequestId = strings.Repeat("a", 1001) },
		"no endpoint":      func(r *workflowservice.StartNexusOperationExecutionRequest) { r.Endpoint = "" },
		"unknown endpoint": func(r *workflowservice.StartNexusOperationExecutionRequest) { r.Endpoint = "missing" },
		"no service":       func(r *workflowservice.StartNexusOperationExecutionRequest) { r.Service = "" },
		"no operation":     func(r *workflowservice.StartNexusOperationExecutionRequest) { r.Operation = "" },
		"negative timeout": func(r *workflowservice.StartNexusOperationExecutionRequest) {
			r.StartToCloseTimeout = durationpb.New(-1)
		},
		"disallowed header": func(r *workflowservice.StartNexusOperationExecutionRequest) {
			r.NexusHeader = map[string]string{"Request-Timeout": "1s"}
		},
		"large header": func(r *workflowservice.StartNexusOperationExecutionRequest) {
			r.NexusHeader = map[string]string{"a": strings.Repeat("a", 8192)}
		},
		"callbacks": func(r *workflowservice.StartNexusOperationExecutionRequest) {
			r.CompletionCallbacks = []*commonpb.Callback{{}}
		},
		"search attribute": func(r *workflowservice.StartNexusOperationExecutionRequest) {
			r.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{"Unknown": {}}}
		},
		"rejected duplicate": func(r *workflowservice.StartNexusOperationExecutionRequest) {
			r.OperationId = rustOperation
			r.IdReusePolicy = enumspb.NEXUS_OPERATION_ID_REUSE_POLICY_REJECT_DUPLICATE
		},
	} {
		req := s.nexusStart(ns, "invalid")
		change(req)
		resp, err := svc.StartNexusOperationExecution(ctx, req)
		add("start Nexus with "+name, resp, err)
	}

	// Commands are off for standalone activities, but not for those of workflows.
	for _, workflow := range []string{"", "missing"} {
		pause, err := svc.PauseActivityExecution(ctx, &workflowservice.PauseActivityExecutionRequest{Namespace: ns, WorkflowId: workflow, ActivityId: "a"})
		add("pause "+workflow, pause, err)
		unpause, err := svc.UnpauseActivityExecution(ctx, &workflowservice.UnpauseActivityExecutionRequest{Namespace: ns, WorkflowId: workflow, ActivityId: "a"})
		add("unpause "+workflow, unpause, err)
		reset, err := svc.ResetActivityExecution(ctx, &workflowservice.ResetActivityExecutionRequest{Namespace: ns, WorkflowId: workflow, ActivityId: "a", Jitter: durationpb.New(-1)})
		add("reset "+workflow, reset, err)
		for _, path := range []string{"task_queue", "task_queue.name", "heartbeat_timeout", "retry_policy.backoff_coefficient"} {
			update, err := svc.UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{Namespace: ns, WorkflowId: workflow, ActivityId: "a", ActivityOptions: &activitypb.ActivityOptions{}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{path}}})
			add("update "+path+" "+workflow, update, err)
		}
	}
	return answers, nil
}

// isMissingQueue recognizes the one answer of a healthy cluster that is Unavailable: history wraps every error of
// reading a DLQ in it, also that there is no such queue.
func isMissingQueue(err error) bool {
	return strings.HasPrefix(status.Convert(err).Message(), "GetDLQTasks failed. Error: queue not found: ")
}

// compareAnswers also requires that enough requests succeeded.
func compareAnswers(kind string, minimum int, goAnswers, rustAnswers []standaloneAnswer) error {
	byName := map[string]standaloneAnswer{}
	for _, answer := range rustAnswers {
		byName[answer.name] = answer
	}
	succeeded := 0
	var different []error
	for _, want := range goAnswers {
		got, ok := byName[want.name]
		if !ok {
			return fmt.Errorf("%s: Rust was not asked", want.name)
		}
		if !proto.Equal(status.Convert(want.err).Proto(), status.Convert(got.err).Proto()) {
			different = append(different, fmt.Errorf("%s: Go returned error %v, Rust %v", want.name, want.err, got.err))
			continue
		}
		if want.err == nil {
			succeeded++
			if !proto.Equal(want.resp, got.resp) {
				different = append(different, fmt.Errorf("%s: Go returned %v, Rust %v", want.name, want.resp, got.resp))
			}
		} else if code := status.Code(want.err); code == codes.DeadlineExceeded || code == codes.Unavailable && !isMissingQueue(want.err) {
			different = append(different, fmt.Errorf("%s: no real answer: %v", want.name, want.err))
		}
	}
	if len(different) > 0 {
		return errors.Join(different...)
	}
	if succeeded < minimum {
		return fmt.Errorf("only %d %s requests succeeded", succeeded, kind)
	}
	fmt.Printf("Go and Rust frontends answered %d %s requests alike, %d of them without an error\n", len(goAnswers), kind, succeeded)
	return nil
}

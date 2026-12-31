// Package scenarios drives a running cluster through the Go SDK and checks observable behaviour.
package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	batchpb "go.temporal.io/api/batch/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

const taskQueue = "evals"

// Env is what scenarios run against.
type Env struct {
	Cluster    *cluster.Cluster
	Client     client.Client
	Namespace  string
	BatchOwner *string
	worker     worker.Worker
	observed   *[]client.WorkflowRun
	terminated []childClose
	drainPolls *drainReceipts
}

type Scenario struct {
	Name string
	// Once marks scenarios that are too disruptive or slow to repeat.
	Once bool
	// Pause follows each iteration and is not part of its latency.
	Pause            time.Duration
	Run              func(context.Context, *Env) error
	ObserveScheduler func()
}

var All = []Scenario{
	{Name: "workflow_complete", Run: workflowComplete},
	{Name: "namespace_registration", Run: namespaceRegistration},
	// Each iteration takes three tokens from the limit that namespaceRateLimit checks.
	{Name: "namespace_update", Pause: 3 * time.Second / namespaceRPS, Run: namespaceUpdate},
	{Name: "search_attributes", Pause: 3 * time.Second / namespaceRPS, Run: searchAttributes},
	{Name: "namespace_rate_limit", Once: true, Run: namespaceRateLimit},
	{Name: "workflow_activity", Run: workflowActivity},
	{Name: "signal", Run: signal},
	{Name: "query", Run: query},
	{Name: "update", Run: update},
	{Name: "timer", Run: timer},
	{Name: "child_workflow", Run: childWorkflow},
	{Name: "continue_as_new", Run: continueAsNew},
	{Name: "cancellation", Run: cancellation},
	{Name: "visibility_list", Run: visibilityList},
	{Name: "queue_executors", Run: queueExecutors},
	{Name: "transfer_dispatch", Run: transferDispatch},
	{Name: "restart_frontend", Once: true, Run: restart("frontend")},
	{Name: "restart_history", Once: true, Run: restart("history")},
	{Name: "restart_matching", Once: true, Run: restart("matching")},
	{Name: "restart_worker", Once: true, Run: restartWorker},
	{Name: "restart_matching_with_backlog", Once: true, Run: restartWithBacklog},
	{Name: "lose_frontend_while_polling", Once: true, Run: loseFrontendWhilePolling},
}

// Setup registers a fresh namespace and starts an SDK worker in it.
func Setup(ctx context.Context, c *cluster.Cluster) (*Env, error) {
	return SetupNamespace(ctx, c, "evals-"+uuid.NewString())
}

// SetupNamespace lets an isolated Worker and the scenario client share a fresh namespace.
func SetupNamespace(ctx context.Context, c *cluster.Cluster, namespace string) (*Env, error) {
	return setupNamespace(ctx, c, namespace, true)
}

func setupNamespace(ctx context.Context, c *cluster.Cluster, namespace string, startGoWorker bool) (*Env, error) {
	options := client.Options{HostPort: cluster.FrontendAddress, Namespace: namespace}
	if cluster.ContinuousNexusTLS() {
		cfg, err := cluster.NexusClientTLS()
		if err != nil {
			return nil, err
		}
		options.ConnectionOptions.TLS = cfg
	}
	if os.Getenv("SCHEDULER_LONG_OUTAGE") == "true" {
		options.ConnectionOptions.DialOptions = []grpc.DialOption{grpc.WithStatsHandler(blockerStats{})}
	}
	var receipts *drainReceipts
	if os.Getenv("MATCHING_SCALE_CRASH") == "true" {
		receipts = &drainReceipts{starts: make(map[string][]int64)}
		options.ConnectionOptions.DialOptions = append(options.ConnectionOptions.DialOptions, grpc.WithChainUnaryInterceptor(receipts.intercept))
	}
	sdk, err := client.DialContext(ctx, options)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	env := &Env{Cluster: c, Client: sdk, Namespace: namespace, drainPolls: receipts}
	if err := env.registerNamespace(ctx, namespace); err != nil {
		sdk.Close()
		return nil, fmt.Errorf("register namespace: %w", err)
	}
	// Other services learn about the namespace through a periodically refreshed cache.
	err = eventually(ctx, 30*time.Second, func() error {
		_, err := sdk.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: namespace})
		return err
	})
	if err != nil {
		sdk.Close()
		return nil, fmt.Errorf("namespace not usable: %w", err)
	}
	if !startGoWorker {
		return env, nil
	}
	env.worker = worker.New(sdk, taskQueue, worker.Options{})
	register(env.worker)
	if err := env.worker.Start(); err != nil {
		sdk.Close()
		return nil, fmt.Errorf("start SDK worker: %w", err)
	}
	return env, nil
}

func (e *Env) Close() {
	if e.worker != nil {
		e.worker.Stop()
	}
	e.Client.Close()
}

func (e *Env) registerNamespace(ctx context.Context, name string) error {
	_, err := e.Client.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
		Namespace:                        name,
		Description:                      "evals",
		WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	})
	return err
}

func (e *Env) start(ctx context.Context, wf any, args ...any) (client.WorkflowRun, error) {
	return e.startID(ctx, uuid.NewString(), wf, args...)
}

func (e *Env) startID(ctx context.Context, id string, wf any, args ...any) (client.WorkflowRun, error) {
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       id,
		TaskQueue:                taskQueue,
		WorkflowExecutionTimeout: 5 * time.Minute,
	}, wf, args...)
	if err == nil && e.observed != nil {
		*e.observed = append(*e.observed, run)
	}
	return run, err
}

func (e *Env) countEvents(ctx context.Context, run client.WorkflowRun, eventType enumspb.EventType) (int, error) {
	events := e.Client.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	count := 0
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			return 0, err
		}
		if event.GetEventType() == eventType {
			count++
		}
	}
	return count, nil
}

func (e *Env) wantEvents(ctx context.Context, run client.WorkflowRun, eventType enumspb.EventType, want int) error {
	got, err := e.countEvents(ctx, run, eventType)
	if err != nil {
		return err
	}
	return equal(eventType.String()+" events", got, want)
}

func (e *Env) queryState(ctx context.Context, run client.WorkflowRun) (string, error) {
	value, err := e.Client.QueryWorkflow(ctx, run.GetID(), run.GetRunID(), stateQuery)
	if err != nil {
		return "", err
	}
	var state string
	err = value.Get(&state)
	return state, err
}

func (e *Env) waitForState(ctx context.Context, run client.WorkflowRun, want string) error {
	return eventually(ctx, 30*time.Second, func() error {
		state, err := e.queryState(ctx, run)
		if err != nil {
			return err
		}
		return equal("state", state, want)
	})
}

func namespaceRegistration(ctx context.Context, e *Env) error {
	name := "evals-registration-" + uuid.NewString()
	if err := e.registerNamespace(ctx, name); err != nil {
		return err
	}
	response, err := e.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	if err := equal("description", response.GetNamespaceInfo().GetDescription(), "evals"); err != nil {
		return err
	}
	if err := equal("state", response.GetNamespaceInfo().GetState(), enumspb.NAMESPACE_STATE_REGISTERED); err != nil {
		return err
	}
	if err := equal("retention", response.GetConfig().GetWorkflowExecutionRetentionTtl().AsDuration(), 24*time.Hour); err != nil {
		return err
	}
	var exists *serviceerror.NamespaceAlreadyExists
	if err := e.registerNamespace(ctx, name); !errors.As(err, &exists) {
		return fmt.Errorf("second registration returned %v, want NamespaceAlreadyExists", err)
	}
	return nil
}

func namespaceUpdate(ctx context.Context, e *Env) error {
	name := "evals-update-" + uuid.NewString()
	if err := e.registerNamespace(ctx, name); err != nil {
		return err
	}
	svc := e.Client.WorkflowService()
	_, err := svc.UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
		Namespace: name, UpdateInfo: &namespacepb.UpdateNamespaceInfo{Description: "updated", OwnerEmail: "evals@example.org", Data: map[string]string{"source": "evals"}},
		Config: &namespacepb.NamespaceConfig{WorkflowExecutionRetentionTtl: durationpb.New(48 * time.Hour)},
	})
	if err != nil {
		return fmt.Errorf("update namespace: %w", err)
	}
	var invalid *serviceerror.InvalidArgument
	_, err = svc.UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
		Namespace: name, UpdateInfo: &namespacepb.UpdateNamespaceInfo{Description: "must not persist"},
		Config: &namespacepb.NamespaceConfig{WorkflowExecutionRetentionTtl: durationpb.New(-time.Hour)},
	})
	if !errors.As(err, &invalid) {
		return fmt.Errorf("invalid retention returned %v", err)
	}
	response, err := svc.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	info := response.GetNamespaceInfo()
	if info.GetDescription() != "updated" || info.GetOwnerEmail() != "evals@example.org" || info.GetData()["source"] != "evals" || response.GetConfig().GetWorkflowExecutionRetentionTtl().AsDuration() != 48*time.Hour {
		return fmt.Errorf("unexpected persisted namespace: %v", response)
	}
	return nil
}

func searchAttributes(ctx context.Context, e *Env) error {
	name := "evals-attributes-" + uuid.NewString()
	if err := e.registerNamespace(ctx, name); err != nil {
		return err
	}
	var invalid *serviceerror.InvalidArgument
	operator := e.Client.OperatorService()
	const alias = "EvalsKeyword"
	kind := enumspb.INDEXED_VALUE_TYPE_KEYWORD
	add := func(key string) error {
		_, err := operator.AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{Namespace: name, SearchAttributes: map[string]enumspb.IndexedValueType{key: kind}})
		return err
	}
	if err := add("WorkflowId"); !errors.As(err, &invalid) {
		return fmt.Errorf("reserved search attribute returned %v", err)
	}
	for range 2 {
		if err := add(alias); err != nil {
			return fmt.Errorf("add search attribute: %w", err)
		}
	}
	list := &operatorservice.ListSearchAttributesRequest{Namespace: name}
	before, err := operator.ListSearchAttributes(ctx, list)
	if err != nil {
		return err
	}
	if before.CustomAttributes[alias] != kind || before.SystemAttributes["WorkflowId"] != kind {
		return fmt.Errorf("missing search attribute: %v", before)
	}
	for range 2 {
		_, err = operator.RemoveSearchAttributes(ctx, &operatorservice.RemoveSearchAttributesRequest{Namespace: name, SearchAttributes: []string{alias}})
		if err != nil {
			return fmt.Errorf("remove search attribute: %w", err)
		}
	}
	after, err := operator.ListSearchAttributes(ctx, list)
	if err != nil {
		return err
	}
	if _, ok := after.CustomAttributes[alias]; ok {
		return fmt.Errorf("removed search attribute still present: %v", after)
	}
	return nil
}

// The server's defaults for RPCs that can cause namespace replication, for each frontend host.
const (
	namespaceRPS   = 20
	namespaceBurst = 2 * namespaceRPS
)

// exhaustNamespaceLimit registers an existing namespace until the host's limit rejects it, and returns
// how many attempts were admitted.
func exhaustNamespaceLimit(ctx context.Context, e *Env) (int, error) {
	for admitted := 0; ; admitted++ {
		err := e.registerNamespace(ctx, e.Namespace)
		var exists *serviceerror.NamespaceAlreadyExists
		if errors.As(err, &exists) {
			continue
		}
		var exhausted *serviceerror.ResourceExhausted
		if !errors.As(err, &exhausted) {
			return admitted, fmt.Errorf("attempt %d returned %v, want ResourceExhausted", admitted, err)
		}
		if exhausted.Cause != enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT || exhausted.Scope != enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM || exhausted.Message != "service rate limit exceeded" {
			return admitted, fmt.Errorf("unexpected limit: %v, cause %v, scope %v", exhausted, exhausted.Cause, exhausted.Scope)
		}
		return admitted, nil
	}
}

// namespaceRateLimit checks the size of the burst, and that a change of search attributes counts as the
// change of the namespace that it is.
func namespaceRateLimit(ctx context.Context, e *Env) error {
	// Until the burst is available again.
	time.Sleep(namespaceBurst/namespaceRPS*time.Second + 500*time.Millisecond)
	started := time.Now()
	admitted, err := exhaustNamespaceLimit(ctx, e)
	if err != nil {
		return err
	}
	limit := namespaceBurst + int(time.Since(started).Seconds()*namespaceRPS) + 1
	if admitted < namespaceBurst || admitted > limit {
		return fmt.Errorf("%d requests admitted, want %d to %d", admitted, namespaceBurst, limit)
	}
	// The server repeats a failed change after about 200 ms, when four tokens are back. So other requests
	// must take the tokens all the time.
	floodCtx, stop := context.WithCancel(ctx)
	flood := make(chan error, 1)
	go func() {
		flood <- floodHostLimit(floodCtx, e)
	}()
	err = limitedSearchAttribute(ctx, e)
	stop()
	return errors.Join(err, <-flood)
}

// floodHostLimit takes the tokens of the host's limit until the context ends. Each request has a new
// namespace, because the limit of one namespace also counts the requests that the host rejects. The
// requests are invalid, so that they create nothing.
func floodHostLimit(ctx context.Context, e *Env) error {
	for ctx.Err() == nil {
		_, err := e.Client.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
			Namespace: "evals-flood-" + uuid.NewString(),
		})
		var invalid *serviceerror.InvalidArgument
		var exhausted *serviceerror.ResourceExhausted
		switch {
		case ctx.Err() != nil || errors.As(err, &invalid):
		case errors.As(err, &exhausted) && exhausted.Scope == enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM:
			time.Sleep(time.Millisecond)
		default:
			return fmt.Errorf("flood of invalid registrations returned %v", err)
		}
	}
	return nil
}

func limitedSearchAttribute(ctx context.Context, e *Env) error {
	// A change can still be the first to get a new token.
	const attempts = 5
	for i := range attempts {
		_, err := e.Client.OperatorService().AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{
			Namespace:        e.Namespace,
			SearchAttributes: map[string]enumspb.IndexedValueType{fmt.Sprintf("EvalsLimit%d", i): enumspb.INDEXED_VALUE_TYPE_KEYWORD},
		})
		if err == nil {
			continue
		}
		var unavailable *serviceerror.Unavailable
		if !errors.As(err, &unavailable) {
			return fmt.Errorf("limited search attribute returned %v, want Unavailable", err)
		}
		if err := equal("error", unavailable.Message, "Unable to save search attributes: service rate limit exceeded."); err != nil {
			return err
		}
		// A rejected write must not change the alias map. Reads use a different budget.
		list, err := e.Client.OperatorService().ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{Namespace: e.Namespace})
		if err != nil {
			return fmt.Errorf("list during namespace write throttling: %w", err)
		}
		if _, found := list.CustomAttributes[fmt.Sprintf("EvalsLimit%d", i)]; found {
			return fmt.Errorf("throttled search attribute EvalsLimit%d was saved", i)
		}
		return nil
	}
	return fmt.Errorf("search attributes were changed %d times in spite of the limit", attempts)
}

func workflowActivity(ctx context.Context, e *Env) error {
	run, err := e.start(ctx, activityWorkflow, "hello")
	if err != nil {
		return err
	}
	if err := wantResult(ctx, run, "hello"); err != nil {
		return err
	}
	for _, check := range []struct {
		kind  enumspb.EventType
		count int
	}{
		{enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, 1},
		{enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, 1},
		{enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, 1},
		{enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 2},
	} {
		if err := e.wantEvents(ctx, run, check.kind, check.count); err != nil {
			return err
		}
	}
	return nil
}

func signal(ctx context.Context, e *Env) error {
	run, err := e.start(ctx, waitWorkflow)
	if err != nil {
		return err
	}
	if err := e.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, "payload"); err != nil {
		return err
	}
	if err := wantResult(ctx, run, "payload"); err != nil {
		return err
	}
	return e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, 1)
}

func query(ctx context.Context, e *Env) error {
	run, err := e.start(ctx, waitWorkflow)
	if err != nil {
		return err
	}
	if err := e.waitForState(ctx, run, waiting); err != nil {
		return err
	}
	if err := e.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, "done"); err != nil {
		return err
	}
	if err := wantResult(ctx, run, "done"); err != nil {
		return err
	}
	// Closed workflows can still be queried.
	state, err := e.queryState(ctx, run)
	if err != nil {
		return err
	}
	return equal("state after close", state, "finished:done")
}

func update(ctx context.Context, e *Env) error {
	run, err := e.start(ctx, updateWorkflow)
	if err != nil {
		return err
	}
	add := func(id string, n int) (int, error) {
		handle, err := e.Client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
			UpdateID:     id,
			WorkflowID:   run.GetID(),
			RunID:        run.GetRunID(),
			UpdateName:   addUpdate,
			Args:         []any{n},
			WaitForStage: client.WorkflowUpdateStageCompleted,
		})
		if err != nil {
			return 0, err
		}
		var total int
		err = handle.Get(ctx, &total)
		return total, err
	}
	first := uuid.NewString()
	for i, id := range []string{first, first, uuid.NewString()} {
		want := []int{2, 2, 4}[i]
		total, err := add(id, 2)
		if err != nil {
			return err
		}
		if err := equal(fmt.Sprintf("total after update %d", i+1), total, want); err != nil {
			return err
		}
	}
	if err := retryCompletedUpdate(ctx, e, run, first); err != nil {
		return err
	}
	var rejected *temporal.ApplicationError
	if _, err := add(uuid.NewString(), -1); !errors.As(err, &rejected) || rejected.Message() != "negative" {
		return fmt.Errorf("invalid update returned %v, want the validator's error", err)
	}
	if err := e.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, nil); err != nil {
		return err
	}
	if err := wantResult(ctx, run, 4); err != nil {
		return err
	}
	for _, kind := range []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED} {
		if err := e.wantEvents(ctx, run, kind, 2); err != nil {
			return err
		}
	}
	poll, err := e.Client.WorkflowService().PollWorkflowExecutionUpdate(ctx, &workflowservice.PollWorkflowExecutionUpdateRequest{
		Namespace: e.Namespace,
		UpdateRef: &updatepb.UpdateRef{UpdateId: first, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}},
	})
	if err != nil {
		return err
	}
	if poll.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED || poll.GetUpdateRef().GetWorkflowExecution().GetRunId() != run.GetRunID() {
		return fmt.Errorf("closed workflow returned unexpected update stage or run: %v", poll)
	}
	var value int
	if err := converter.GetDefaultDataConverter().FromPayloads(poll.GetOutcome().GetSuccess(), &value); err != nil {
		return err
	}
	if err := equal("stored first update outcome", value, 2); err != nil {
		return err
	}
	return retryCompletedUpdate(ctx, e, run, first)
}

func retryCompletedUpdate(ctx context.Context, env *Env, run client.WorkflowRun, id string) error {
	return callbackUpdate(ctx, env, run, id, uuid.NewString(), nil)
}

func callbackUpdate(ctx context.Context, env *Env, run client.WorkflowRun, id, requestID string, args *commonpb.Payloads) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	response, err := historyservice.NewHistoryServiceClient(conn).UpdateWorkflowExecution(ctx, &historyservice.UpdateWorkflowExecutionRequest{
		NamespaceId: ns.GetNamespaceInfo().GetId(),
		Request: &workflowservice.UpdateWorkflowExecutionRequest{
			Namespace:         env.Namespace,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
			WaitPolicy:        &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
			Request: &updatepb.Request{
				Meta:      &updatepb.Meta{UpdateId: id},
				Input:     &updatepb.Input{Name: addUpdate, Args: args},
				RequestId: requestID,
				CompletionCallbacks: []*commonpb.Callback{{Variant: &commonpb.Callback_Nexus_{
					Nexus: &commonpb.Callback_Nexus{Url: "http://127.0.0.1:18988/unused"},
				}}},
			},
		},
	})
	if err != nil {
		return fmt.Errorf("update with callback: %w", err)
	}
	result := response.GetResponse()
	if result.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED || result.GetUpdateRef().GetUpdateId() != id || result.GetUpdateRef().GetWorkflowExecution().GetRunId() != run.GetRunID() {
		return fmt.Errorf("unexpected duplicate update response: %v", result)
	}
	var value int
	if err := converter.GetDefaultDataConverter().FromPayloads(result.GetOutcome().GetSuccess(), &value); err != nil {
		return err
	}
	return equal("duplicate update outcome", value, 2)
}

func timer(ctx context.Context, e *Env) error {
	const duration = time.Second
	started := time.Now()
	run, err := e.start(ctx, timerWorkflow, duration)
	if err != nil {
		return err
	}
	if err := run.Get(ctx, nil); err != nil {
		return err
	}
	if elapsed := time.Since(started); elapsed < duration {
		return fmt.Errorf("timer fired after %s, want at least %s", elapsed, duration)
	}
	if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_TIMER_STARTED, 1); err != nil {
		return err
	}
	return e.wantEvents(ctx, run, enumspb.EVENT_TYPE_TIMER_FIRED, 1)
}

func childWorkflow(ctx context.Context, e *Env) error {
	run, err := e.start(ctx, parentWorkflow, "hello")
	if err != nil {
		return err
	}
	if err := wantResult(ctx, run, "child:hello"); err != nil {
		return err
	}
	if err := verifyChildHistory(ctx, e, run); err != nil {
		return err
	}
	if err := verifyCronChild(ctx, e); err != nil {
		return err
	}
	return verifyChildPolicies(ctx, e)
}

func continueAsNew(ctx context.Context, e *Env) error {
	observe := os.Getenv("EVALS_SCENARIO") == "continue_as_new" && os.Getenv("GITHUB_ACTIONS") == "true"
	if observe {
		if _, err := chainSQL(ctx, "", observeChain); err != nil {
			return err
		}
	}
	run, err := e.start(ctx, continueWorkflow, 2, 0)
	if err != nil {
		return err
	}
	firstRunID := run.GetRunID()
	if err := wantResult(ctx, run, 3); err != nil {
		return err
	}
	latest, err := e.Client.DescribeWorkflowExecution(ctx, run.GetID(), "")
	if err != nil {
		return err
	}
	if latest.GetWorkflowExecutionInfo().GetExecution().GetRunId() == firstRunID {
		return errors.New("latest run is still the first run")
	}
	if observe {
		if err := checkChain(ctx, run.GetID(), firstRunID, latest.GetWorkflowExecutionInfo().GetExecution().GetRunId()); err != nil {
			return err
		}
	}
	first, err := e.Client.DescribeWorkflowExecution(ctx, run.GetID(), firstRunID)
	if err != nil {
		return err
	}
	return equal("first run status", first.GetWorkflowExecutionInfo().GetStatus(), enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW)
}

func cancellation(ctx context.Context, e *Env) error {
	run, err := e.start(ctx, cancelWorkflow)
	if err != nil {
		return err
	}
	// Without this, cancellation could arrive before the workflow has started its timer.
	err = eventually(ctx, 30*time.Second, func() error {
		return e.wantEvents(ctx, run, enumspb.EVENT_TYPE_TIMER_STARTED, 1)
	})
	if err != nil {
		return err
	}
	if err := e.Client.CancelWorkflow(ctx, run.GetID(), run.GetRunID()); err != nil {
		return err
	}
	var canceled *temporal.CanceledError
	if err := run.Get(ctx, nil); !errors.As(err, &canceled) {
		return fmt.Errorf("workflow returned %v, want CanceledError", err)
	}
	if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_TIMER_CANCELED, 1); err != nil {
		return err
	}
	if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_TIMER_FIRED, 0); err != nil {
		return err
	}
	return e.wantEvents(ctx, run, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, 1)
}

func visibilityList(ctx context.Context, e *Env) error {
	const count = 3
	prefix := "visibility-" + uuid.NewString()
	for i := range count {
		run, err := e.startID(ctx, fmt.Sprintf("%s-%d", prefix, i), activityWorkflow, "hello")
		if err != nil {
			return err
		}
		if err := wantResult(ctx, run, "hello"); err != nil {
			return err
		}
	}
	filter := fmt.Sprintf("WorkflowId STARTS_WITH %q AND WorkflowType = 'activityWorkflow' AND ExecutionStatus = 'Completed'", prefix)
	return eventually(ctx, 30*time.Second, func() error {
		// A page size of 2 also exercises page tokens.
		seen := map[string]bool{}
		var token []byte
		for {
			page, err := e.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
				Namespace: e.Namespace, Query: filter, PageSize: 2, NextPageToken: token,
			})
			if err != nil {
				return err
			}
			for _, execution := range page.GetExecutions() {
				seen[execution.GetExecution().GetWorkflowId()] = true
			}
			if token = page.GetNextPageToken(); len(token) == 0 {
				break
			}
		}
		if err := equal("listed workflows", len(seen), count); err != nil {
			return err
		}
		counted, err := e.Client.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: e.Namespace, Query: filter})
		if err != nil {
			return err
		}
		return equal("counted workflows", counted.GetCount(), int64(count))
	})
}

// phasedTimer is long enough to still be pending when the restarted service has stopped.
const phasedTimer = 5 * time.Second

// restart restarts a service while a workflow has a pending timer and awaits a signal.
func restart(service string) func(context.Context, *Env) error {
	return func(ctx context.Context, e *Env) error {
		run, err := e.start(ctx, phasedWorkflow, phasedTimer)
		if err != nil {
			return err
		}
		if err := e.waitForState(ctx, run, waiting); err != nil {
			return err
		}
		if err := e.Cluster.StopService(service); err != nil {
			return err
		}
		if err := e.Cluster.StartService(ctx, service); err != nil {
			return err
		}
		// Clients may need a moment to reconnect.
		err = eventually(ctx, 30*time.Second, func() error {
			return e.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, "signal")
		})
		if err != nil {
			return err
		}
		return e.wantPhasedResult(ctx, run)
	}
}

// restartWorker relies on the batcher system workflow, which only the worker service executes.
func restartWorker(ctx context.Context, e *Env) error {
	run, err := e.start(ctx, phasedWorkflow, phasedTimer)
	if err != nil {
		return err
	}
	if err := e.waitForState(ctx, run, waiting); err != nil {
		return err
	}
	filter := fmt.Sprintf("WorkflowId = %q", run.GetID())
	err = eventually(ctx, 30*time.Second, func() error {
		counted, err := e.Client.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: e.Namespace, Query: filter})
		if err != nil {
			return err
		}
		return equal("visible workflows", counted.GetCount(), int64(1))
	})
	if err != nil {
		return err
	}

	if err := e.Cluster.StopService("worker"); err != nil {
		return err
	}
	input, err := converter.GetDefaultDataConverter().ToPayloads("signal")
	if err != nil {
		return err
	}
	svc := e.Client.WorkflowService()
	// A normal user workflow must never be stoppable through batch administration.
	_, err = svc.StopBatchOperation(ctx, &workflowservice.StopBatchOperationRequest{Namespace: e.Namespace, JobId: run.GetID(), Reason: "wrong type"})
	var invalid *serviceerror.InvalidArgument
	if !errors.As(err, &invalid) {
		return fmt.Errorf("stop non-batch workflow returned %v", err)
	}
	// The worker is offline. Inspect and stop a queued explicit job before
	// starting the query job that must survive the restart.
	explicit := uuid.NewString()
	_, err = svc.StartBatchOperation(ctx, &workflowservice.StartBatchOperationRequest{
		Namespace: e.Namespace, JobId: explicit, Reason: "stop before restart",
		TargetExecutions: []*commonpb.Execution{{Type: enumspb.EXECUTION_TYPE_WORKFLOW, BusinessId: run.GetID(), RunId: run.GetRunID()}},
		Operation: &workflowservice.StartBatchOperationRequest_SignalOperation{
			SignalOperation: &batchpb.BatchOperationSignal{Signal: finishSignal, Input: input, Identity: "evals"},
		},
	})
	if err != nil {
		return fmt.Errorf("start explicit batch: %w", err)
	}
	job, err := svc.DescribeBatchOperation(ctx, &workflowservice.DescribeBatchOperationRequest{Namespace: e.Namespace, JobId: explicit})
	if err != nil {
		return fmt.Errorf("describe explicit batch: %w", err)
	}
	if job.State != enumspb.BATCH_OPERATION_STATE_RUNNING || job.Identity != "evals" || job.Query != "" || len(job.Executions) != 1 || job.Executions[0].BusinessId != run.GetID() || job.Executions[0].RunId != run.GetRunID() {
		return fmt.Errorf("unexpected explicit batch: %v", job)
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		list, err := svc.ListBatchOperations(ctx, &workflowservice.ListBatchOperationsRequest{Namespace: e.Namespace})
		if err != nil {
			return err
		}
		for _, item := range list.OperationInfo {
			if item.JobId == explicit && item.OperationType == enumspb.BATCH_OPERATION_TYPE_SIGNAL_WORKFLOW {
				return nil
			}
		}
		return fmt.Errorf("batch %s missing from list", explicit)
	}); err != nil {
		return err
	}
	if _, err = svc.StopBatchOperation(ctx, &workflowservice.StopBatchOperationRequest{Namespace: e.Namespace, JobId: explicit, Reason: "evals"}); err != nil {
		return fmt.Errorf("stop explicit batch: %w", err)
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		count, err := svc.CountWorkflowExecutions(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: e.Namespace, Query: "TemporalNamespaceDivision = 'TemporalBatcher' AND ExecutionStatus = 1"})
		if err != nil {
			return err
		}
		return equal("open batches", count.Count, int64(0))
	}); err != nil {
		return err
	}
	jobID := uuid.NewString()
	_, err = svc.StartBatchOperation(ctx, &workflowservice.StartBatchOperationRequest{
		Namespace:       e.Namespace,
		JobId:           jobID,
		VisibilityQuery: filter,
		Reason:          "evals",
		Operation: &workflowservice.StartBatchOperationRequest_SignalOperation{
			SignalOperation: &batchpb.BatchOperationSignal{Signal: finishSignal, Input: input, Identity: "evals"},
		},
	})
	if err != nil {
		return err
	}
	time.Sleep(3 * time.Second)
	if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, 0); err != nil {
		return fmt.Errorf("while the worker service is down: %w", err)
	}
	if err := e.Cluster.StartService(ctx, "worker"); err != nil {
		return err
	}
	if err := e.wantPhasedResult(ctx, run); err != nil {
		return err
	}
	return eventually(ctx, 30*time.Second, func() error {
		job, err := svc.DescribeBatchOperation(ctx, &workflowservice.DescribeBatchOperationRequest{Namespace: e.Namespace, JobId: jobID})
		if err != nil {
			return err
		}
		if job.State != enumspb.BATCH_OPERATION_STATE_COMPLETED || job.Query != filter || job.CompleteOperationCount != 1 || job.FailureOperationCount != 0 || job.TotalOperationCount != 1 {
			return fmt.Errorf("unexpected completed batch: %v", job)
		}
		return checkBatchWire(ctx, e.Client, jobID, 1, e.BatchOwner)
	})
}

func (e *Env) wantPhasedResult(ctx context.Context, run client.WorkflowRun) error {
	if err := wantResult(ctx, run, "before,signal,after"); err != nil {
		return err
	}
	return e.wantEvents(ctx, run, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, 2)
}

func wantResult[T comparable](ctx context.Context, run client.WorkflowRun, want T) error {
	var got T
	if err := run.Get(ctx, &got); err != nil {
		return err
	}
	return equal("workflow result", got, want)
}

func equal[T comparable](what string, got, want T) error {
	if got != want {
		return fmt.Errorf("%s: got %v, want %v", what, got, want)
	}
	return nil
}

// eventually retries f until it succeeds and returns the last error after the timeout.
func eventually(ctx context.Context, timeout time.Duration, f func() error) error {
	deadline := time.Now().Add(timeout)
	for {
		err := f()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("after %s: %w", timeout, err)
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func workflowComplete(ctx context.Context, env *Env) error {
	input := uuid.NewString()
	run, err := env.start(ctx, completeWorkflow, input)
	if err != nil {
		return err
	}
	var result string
	if err := run.Get(ctx, &result); err != nil {
		return err
	}
	if err := equal("workflow result", result, "completed:"+input); err != nil {
		return err
	}
	events := env.Client.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for i, want := range []enumspb.EventType{
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
	} {
		if !events.HasNext() {
			return fmt.Errorf("missing event %d (%v)", i+1, want)
		}
		event, err := events.Next()
		if err != nil {
			return err
		}
		if event.GetEventId() != int64(i+1) || event.GetEventType() != want {
			return fmt.Errorf("expected event %d (%v), got %d (%v)", i+1, want, event.GetEventId(), event.GetEventType())
		}
	}
	if events.HasNext() {
		return fmt.Errorf("unexpected events after completion")
	}
	return nil
}

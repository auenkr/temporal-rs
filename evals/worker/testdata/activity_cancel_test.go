// Overlaid into the eval command to reuse its server configuration.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	workerservicepb "go.temporal.io/api/nexusservices/workerservice/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var (
	cancelUUID = regexp.MustCompile(`[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}`)
	// Depends on the lengths of the encoded times.
	cancelSize = regexp.MustCompile(`"historySizeBytes":"\d+"`)
)

// cancelRun is a workflow whose worker is the test, so that the order of the calls is fixed. It has
// queues of its own, and records everything that must not depend on the History service.
type cancelRun struct {
	t       *testing.T
	ctx     context.Context
	api     workflowservice.WorkflowServiceClient
	ns, id  string
	control string
	task    []byte
	// Tokens of the started activities, by activity ID.
	activities map[string][]byte

	mu sync.Mutex
	// The commands that came on the control queue, one line for each task.
	commands []string
	out      []string
}

func newCancelRun(ctx context.Context, t *testing.T, api workflowservice.WorkflowServiceClient, ns string) *cancelRun {
	t.Helper()
	id := uuid.NewString()
	r := &cancelRun{t: t, ctx: ctx, api: api, ns: ns, id: id, control: "temporal-sys/worker-commands/" + ns + "/" + id, activities: map[string][]byte{}}
	go r.collect()
	_, err := api.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: id, RequestId: uuid.NewString(), WorkflowType: &commonpb.WorkflowType{Name: "raw"}, TaskQueue: r.queue(),
	})
	r.must(err)
	return r
}

func (r *cancelRun) must(err error) {
	r.t.Helper()
	if err != nil {
		r.t.Fatal(err)
	}
}

func (r *cancelRun) queue() *taskqueuepb.TaskQueue {
	return &taskqueuepb.TaskQueue{Name: r.id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
}

func (r *cancelRun) plain(text string) string {
	return cancelUUID.ReplaceAllString(cancelSize.ReplaceAllString(text, `"historySizeBytes":"N"`), "UUID")
}

// answer records how the server took a call.
func (r *cancelRun) answer(name string, err error) error {
	s := status.Convert(err)
	text := name + ": " + s.Code().String() + " " + s.Message()
	for _, detail := range s.Proto().GetDetails() {
		text += " " + detail.TypeUrl
	}
	r.out = append(r.out, r.plain(text))
	return err
}

// collect answers the commands like an SDK does.
func (r *cancelRun) collect() {
	for r.ctx.Err() == nil {
		ctx, cancel := context.WithTimeout(r.ctx, 30*time.Second)
		task, err := r.api.PollNexusTaskQueue(ctx, &workflowservice.PollNexusTaskQueueRequest{
			Namespace: r.ns, Identity: "raw", TaskQueue: &taskqueuepb.TaskQueue{Name: r.control, Kind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS},
		})
		cancel()
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if len(task.GetTaskToken()) == 0 {
			continue
		}
		start := task.GetRequest().GetStartOperation()
		request := &workerservicepb.ExecuteCommandsRequest{}
		line := start.GetService() + " " + start.GetOperation()
		if err := proto.Unmarshal(start.GetPayload().GetData(), request); err != nil {
			line += " " + err.Error()
		}
		var results []*workerpb.WorkerCommandResult
		r.mu.Lock()
		for _, command := range request.Commands {
			given := command.GetCancelActivity().GetTaskToken()
			token := &tokenspb.Task{}
			if err := proto.Unmarshal(given, token); err != nil {
				line += " " + err.Error()
			}
			// SDKs find the activity by the bytes of the token.
			line += fmt.Sprintf(" | cancel %s of %s, attempt %d, event %d, version %d %d, known: %t", token.ActivityId, token.ActivityType,
				token.Attempt, token.ScheduledEventId, token.Version, token.StartVersion, bytes.Equal(given, r.activities[token.ActivityId]))
			results = append(results, &workerpb.WorkerCommandResult{Type: &workerpb.WorkerCommandResult_CancelActivity{CancelActivity: &workerpb.CancelActivityResult{}}})
		}
		r.commands = append(r.commands, r.plain(line))
		r.mu.Unlock()
		data, _ := proto.Marshal(&workerservicepb.ExecuteCommandsResponse{Results: results})
		_, _ = r.api.RespondNexusTaskCompleted(r.ctx, &workflowservice.RespondNexusTaskCompletedRequest{
			Namespace: r.ns, Identity: "raw", TaskToken: task.TaskToken,
			Response: &nexuspb.Response{Variant: &nexuspb.Response_StartOperation{StartOperation: &nexuspb.StartOperationResponse{
				Variant: &nexuspb.StartOperationResponse_SyncSuccess{SyncSuccess: &nexuspb.StartOperationResponse_Sync{Payload: &commonpb.Payload{Data: data}}},
			}}},
		})
	}
}

func (r *cancelRun) awaitCommand() {
	r.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		r.mu.Lock()
		count := len(r.commands)
		r.mu.Unlock()
		if count > 0 {
			return
		}
		if time.Now().After(deadline) {
			r.t.Fatal("no command on the control queue")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// poll takes the next workflow task.
func (r *cancelRun) poll() {
	r.t.Helper()
	for {
		ctx, cancel := context.WithTimeout(r.ctx, 30*time.Second)
		task, err := r.api.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: r.ns, TaskQueue: r.queue(), Identity: "raw", WorkerControlTaskQueue: r.control,
		})
		cancel()
		r.must(err)
		if len(task.TaskToken) > 0 {
			r.task = task.TaskToken
			return
		}
	}
}

func (r *cancelRun) signal() {
	r.t.Helper()
	_, err := r.api.SignalWorkflowExecution(r.ctx, &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: r.ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: r.id}, SignalName: "go", Identity: "raw", RequestId: uuid.NewString(),
	})
	r.must(err)
}

func (r *cancelRun) respond(commands ...*commandpb.Command) error {
	_, err := r.api.RespondWorkflowTaskCompleted(r.ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: r.ns, TaskToken: r.task, Identity: "raw", Commands: commands, WorkerControlTaskQueue: r.control,
	})
	return err
}

func (r *cancelRun) schedule(id string) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId: id, ActivityType: &commonpb.ActivityType{Name: "work"}, TaskQueue: r.queue(), StartToCloseTimeout: durationpb.New(5 * time.Minute),
			RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Hour)},
		}},
	}
}

func cancelActivityCommand(scheduled int64) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
		Attributes: &commandpb.Command_RequestCancelActivityTaskCommandAttributes{RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{
			ScheduledEventId: scheduled,
		}},
	}
}

func completeCommand() *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes:  &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{}},
	}
}

// begin schedules the activities, of which the first has event 5.
func (r *cancelRun) begin(ids ...string) {
	r.t.Helper()
	r.poll()
	var commands []*commandpb.Command
	for _, id := range ids {
		commands = append(commands, r.schedule(id))
	}
	r.must(r.respond(commands...))
}

func (r *cancelRun) startActivities(count int) {
	r.t.Helper()
	for count > 0 {
		ctx, cancel := context.WithTimeout(r.ctx, 30*time.Second)
		task, err := r.api.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
			Namespace: r.ns, TaskQueue: r.queue(), Identity: "raw", WorkerControlTaskQueue: r.control,
		})
		cancel()
		r.must(err)
		if len(task.TaskToken) > 0 {
			r.mu.Lock()
			r.activities[task.ActivityId] = task.TaskToken
			r.mu.Unlock()
			count--
		}
	}
}

func (r *cancelRun) completeActivity(id string) error {
	_, err := r.api.RespondActivityTaskCompleted(r.ctx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: r.ns, TaskToken: r.activities[id], Identity: "raw", Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("result")}}},
	})
	return err
}

func (r *cancelRun) cancelActivity(id string) error {
	_, err := r.api.RespondActivityTaskCanceled(r.ctx, &workflowservice.RespondActivityTaskCanceledRequest{
		Namespace: r.ns, TaskToken: r.activities[id], Identity: "raw", Details: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("details")}}},
	})
	return err
}

func (r *cancelRun) failActivity(id string) error {
	_, err := r.api.RespondActivityTaskFailed(r.ctx, &workflowservice.RespondActivityTaskFailedRequest{
		Namespace: r.ns, TaskToken: r.activities[id], Identity: "raw", Failure: &failurepb.Failure{
			Message: "failed", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "Retryable"}},
		},
	})
	return err
}

func (r *cancelRun) heartbeat(id string) {
	response, err := r.api.RecordActivityTaskHeartbeat(r.ctx, &workflowservice.RecordActivityTaskHeartbeatRequest{Namespace: r.ns, TaskToken: r.activities[id], Identity: "raw"})
	_ = r.answer("heartbeat", err)
	r.out = append(r.out, fmt.Sprintf("cancel requested: %t", response.GetCancelRequested()))
}

// finish takes the workflow task that the end of the activity has to add.
func (r *cancelRun) finish() {
	r.t.Helper()
	r.poll()
	r.must(r.respond(completeCommand()))
}

func cancelHistory(ctx context.Context, api workflowservice.WorkflowServiceClient, ns, id string) (*historypb.History, error) {
	history := &historypb.History{}
	var next []byte
	for {
		page, err := api.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: id}, NextPageToken: next,
		})
		if err != nil {
			return nil, err
		}
		history.Events = append(history.Events, page.GetHistory().GetEvents()...)
		if next = page.NextPageToken; len(next) == 0 {
			break
		}
	}
	for i, event := range history.Events {
		if event.EventId != int64(i+1) {
			return nil, fmt.Errorf("event %d of %s has ID %d", i+1, id, event.EventId)
		}
	}
	return history, nil
}

// result is everything about the run, once no more commands can come.
func (r *cancelRun) result() string {
	r.t.Helper()
	history, err := cancelHistory(r.ctx, r.api, r.ns, r.id)
	r.must(err)
	lines := slices.Clone(r.out)
	for _, event := range history.Events {
		event = proto.Clone(event).(*historypb.HistoryEvent)
		event.EventTime, event.TaskId = nil, 0
		data, err := protojson.Marshal(event)
		r.must(err)
		// protojson adds spaces at random.
		var compact bytes.Buffer
		r.must(json.Compact(&compact, data))
		lines = append(lines, r.plain(compact.String()))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(append(lines, r.commands...), "\n")
}

// The cancellation of an activity that a worker runs, one case for each order of the calls.
var cancelCases = []struct {
	name string
	run  func(*cancelRun)
	// Tasks on the control queue.
	commands int
	// Events and answers that prove that the case is what its name says.
	want []string
}{
	{"canceled", func(r *cancelRun) {
		r.begin("a")
		r.startActivities(1)
		_ = r.answer("cancel without a request", r.cancelActivity("a"))
		r.heartbeat("a")
		r.signal()
		r.poll()
		_ = r.answer("request", r.respond(cancelActivityCommand(5)))
		r.awaitCommand()
		r.heartbeat("a")
		_ = r.answer("cancel", r.cancelActivity("a"))
		_ = r.answer("complete too late", r.completeActivity("a"))
		r.finish()
	}, 1, []string{"cancel requested: true", "EVENT_TYPE_ACTIVITY_TASK_CANCELED", "complete too late: NotFound"}},
	{"completed-after-request", func(r *cancelRun) {
		r.begin("a")
		r.startActivities(1)
		r.signal()
		r.poll()
		_ = r.answer("request", r.respond(cancelActivityCommand(5)))
		r.awaitCommand()
		_ = r.answer("complete", r.completeActivity("a"))
		_ = r.answer("cancel too late", r.cancelActivity("a"))
		r.finish()
	}, 1, []string{"EVENT_TYPE_ACTIVITY_TASK_COMPLETED", "cancel too late: NotFound"}},
	// The activity ends while the workflow task that cancels it is on its way.
	{"completed-before-request", func(r *cancelRun) {
		r.begin("a")
		r.startActivities(1)
		r.signal()
		r.poll()
		_ = r.answer("complete", r.completeActivity("a"))
		_ = r.answer("request", r.respond(cancelActivityCommand(5)))
		r.finish()
	}, 0, []string{"request: OK", "EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED", "EVENT_TYPE_ACTIVITY_TASK_COMPLETED"}},
	{"failed-after-request", func(r *cancelRun) {
		r.begin("a")
		r.startActivities(1)
		r.signal()
		r.poll()
		_ = r.answer("request", r.respond(cancelActivityCommand(5)))
		r.awaitCommand()
		// There is no other attempt.
		_ = r.answer("fail", r.failActivity("a"))
		r.finish()
	}, 1, []string{"RETRY_STATE_CANCEL_REQUESTED"}},
	{"failed-before-request", func(r *cancelRun) {
		r.begin("a")
		r.startActivities(1)
		r.signal()
		r.poll()
		// Now it waits an hour for the next attempt.
		_ = r.answer("fail", r.failActivity("a"))
		_ = r.answer("request", r.respond(cancelActivityCommand(5)))
		r.finish()
	}, 0, []string{"EVENT_TYPE_ACTIVITY_TASK_CANCELED"}},
	{"not-started", func(r *cancelRun) {
		r.begin("a")
		r.signal()
		r.poll()
		_ = r.answer("request", r.respond(cancelActivityCommand(5)))
		r.finish()
	}, 0, []string{"EVENT_TYPE_ACTIVITY_TASK_CANCELED"}},
	{"two-activities", func(r *cancelRun) {
		r.begin("a", "b")
		r.startActivities(2)
		r.signal()
		r.poll()
		_ = r.answer("request", r.respond(cancelActivityCommand(6), cancelActivityCommand(5)))
		r.awaitCommand()
		_ = r.answer("cancel", r.cancelActivity("b"))
		_ = r.answer("complete", r.completeActivity("a"))
		r.finish()
	}, 1, []string{"EVENT_TYPE_ACTIVITY_TASK_CANCELED", "EVENT_TYPE_ACTIVITY_TASK_COMPLETED"}},
	{"twice", func(r *cancelRun) {
		r.begin("a")
		r.startActivities(1)
		r.signal()
		r.poll()
		_ = r.answer("request", r.respond(cancelActivityCommand(5), cancelActivityCommand(5)))
		r.heartbeat("a")
	}, 0, []string{"cancel requested: false", "BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES"}},
	{"unknown", func(r *cancelRun) {
		r.begin("a")
		r.startActivities(1)
		r.signal()
		r.poll()
		_ = r.answer("request", r.respond(cancelActivityCommand(5), cancelActivityCommand(4)))
		r.heartbeat("a")
	}, 0, []string{"cancel requested: false", "BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES"}},
	// Go tells the worker once for the request and once for the end of the run.
	{"request-and-close", func(r *cancelRun) {
		r.begin("a")
		r.startActivities(1)
		r.signal()
		r.poll()
		_ = r.answer("request", r.respond(cancelActivityCommand(5), completeCommand()))
		_ = r.answer("complete too late", r.completeActivity("a"))
	}, 2, []string{"complete too late: NotFound", "EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED"}},
}

// Runs whose History service is replaced between the two parts.
var cancelHandoffs = []struct {
	name          string
	before, after func(*cancelRun)
}{
	{"swap-before-request", func(r *cancelRun) {
		r.begin("a")
		r.startActivities(1)
	}, func(r *cancelRun) {
		r.signal()
		r.poll()
		_ = r.answer("request", r.respond(cancelActivityCommand(5)))
		r.awaitCommand()
		_ = r.answer("cancel", r.cancelActivity("a"))
		r.finish()
	}},
	{"swap-after-request-cancel", func(r *cancelRun) {
		r.begin("a")
		r.startActivities(1)
		r.signal()
		r.poll()
		_ = r.answer("request", r.respond(cancelActivityCommand(5)))
		r.awaitCommand()
	}, func(r *cancelRun) {
		r.heartbeat("a")
		_ = r.answer("cancel", r.cancelActivity("a"))
		r.finish()
	}},
	{"swap-after-request-complete", func(r *cancelRun) {
		r.begin("a")
		r.startActivities(1)
		r.signal()
		r.poll()
		_ = r.answer("request", r.respond(cancelActivityCommand(5)))
		r.awaitCommand()
	}, func(r *cancelRun) {
		_ = r.answer("complete", r.completeActivity("a"))
		r.finish()
	}},
}

type cancelInput struct {
	Mode   string `json:"mode"`
	Millis uint64 `json:"millis"`
}

// The same as in rust/crates/temporal-worker/examples/activity_cancel.rs.
func cancelActivityWork(ctx context.Context, input cancelInput) (string, error) {
	wait := 20 * time.Second
	if input.Mode == "finish" {
		wait = time.Duration(input.Millis) * time.Millisecond
	}
	select {
	case <-ctx.Done():
		if input.Mode == "ignore" {
			return "done", nil
		}
		return "", ctx.Err()
	case <-time.After(wait):
		if input.Mode == "finish" {
			return "done", nil
		}
		return "", temporal.NewNonRetryableApplicationError("the worker was not told", "NotTold", nil)
	}
}

func cancelActivityWorkflow(ctx workflow.Context, input cancelInput) (string, error) {
	outcome := ""
	if err := workflow.SetQueryHandler(ctx, "outcome", func() (string, error) { return outcome, nil }); err != nil {
		return "", err
	}
	activityCtx, cancel := workflow.WithCancel(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, WaitForCancellation: true}))
	future := workflow.ExecuteActivity(activityCtx, "work", input)
	workflow.GetSignalChannel(ctx, "cancel").Receive(ctx, nil)
	cancel()
	err := future.Get(ctx, &outcome)
	if temporal.IsCanceledError(err) {
		outcome = "canceled"
	} else if err != nil {
		outcome = err.Error()
	}
	return outcome, nil
}

// The cancellation of an activity that a worker runs, with History in Go and in Rust: the calls in
// each order, races between the activity and the request, replay, and the other History in between.
func TestActivityCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	serverEnv, err := serverEnvironment()
	must(t, err)
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")},
		Impl:     impl, Env: serverEnv, LogDir: t.TempDir(),
	})
	must(t, err)
	defer c.Kill()
	env, err := scenarios.Setup(ctx, c)
	must(t, err)
	defer env.Close()
	// A new History service needs a moment until the others find it.
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(`{"methodConfig":[{"name":[{}],"retryPolicy":{"maxAttempts":5,"initialBackoff":"0.2s","maxBackoff":"2s","backoffMultiplier":2,"retryableStatusCodes":["UNAVAILABLE"]}}]}`))
	must(t, err)
	defer conn.Close()
	api := workflowservice.NewWorkflowServiceClient(conn)
	newRun := func(t *testing.T) *cancelRun { return newCancelRun(ctx, t, api, env.Namespace) }

	// Compares with what the same case gave on Go.
	results := map[string]string{}
	compare := func(t *testing.T, name, got string) {
		t.Helper()
		want, ok := results[name]
		if !ok {
			results[name] = got
			t.Logf("on Go:\n%s", got)
			return
		}
		wantLines, gotLines := strings.Split(want, "\n"), strings.Split(got, "\n")
		for i := range max(len(wantLines), len(gotLines)) {
			var w, g string
			if i < len(wantLines) {
				w = wantLines[i]
			}
			if i < len(gotLines) {
				g = gotLines[i]
			}
			if w != g {
				t.Errorf("line %d differs\nGo:   %s\nRust: %s", i, w, g)
			}
		}
	}

	// Keep a real persistence continuation while committing more events. The
	// last page must include those writes, even if one of them closes the run.
	pagination := func(t *testing.T) {
		for _, mode := range []string{"running", "closed"} {
			t.Run(mode, func(t *testing.T) {
				r := newRun(t)
				r.begin("a")
				r.startActivities(1)
				r.signal()
				r.poll()
				if mode == "closed" {
					r.must(r.respond(cancelActivityCommand(5)))
					r.awaitCommand()
					r.must(r.cancelActivity("a"))
					r.poll()
				}
				before, err := cancelHistory(ctx, api, r.ns, r.id)
				r.must(err)
				req := &workflowservice.GetWorkflowExecutionHistoryRequest{
					Namespace: r.ns, Execution: &commonpb.WorkflowExecution{WorkflowId: r.id}, MaximumPageSize: 2,
				}
				page, err := api.GetWorkflowExecutionHistory(ctx, req)
				r.must(err)
				got := &historypb.History{Events: page.GetHistory().GetEvents()}
				if len(page.NextPageToken) == 0 || len(got.Events) == 0 || len(got.Events) >= len(before.Events) {
					t.Fatalf("expected a partial first page, got %d of %d events", len(got.Events), len(before.Events))
				}
				if mode == "closed" {
					r.must(r.respond(completeCommand()))
				} else {
					r.must(r.respond(cancelActivityCommand(5)))
					r.awaitCommand()
					r.must(r.cancelActivity("a"))
				}
				pages := 1
				for len(page.NextPageToken) > 0 {
					if pages > len(before.Events)+2 {
						t.Fatal("history pagination did not terminate")
					}
					req.NextPageToken = page.NextPageToken
					page, err = api.GetWorkflowExecutionHistory(ctx, req)
					r.must(err)
					got.Events = append(got.Events, page.GetHistory().GetEvents()...)
					pages++
				}
				want, err := cancelHistory(ctx, api, r.ns, r.id)
				r.must(err)
				if len(want.Events) <= len(before.Events) || !proto.Equal(got, want) {
					t.Fatalf("writes during pagination: before=%d paged=%v fresh=%v", len(before.Events), got, want)
				}
				if !cancelHas(got, enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED) ||
					cancelHas(got, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED) != (mode == "closed") {
					t.Fatalf("unexpected %s history %v", mode, got)
				}
				t.Logf("%s: %d pages, %d original events, %d after writes", mode, pages, len(before.Events), len(got.Events))
				compare(t, "pagination-"+mode, r.result())
				if mode == "running" {
					r.finish()
				}
			})
		}
	}

	raw := func(t *testing.T) {
		runs := map[string]*cancelRun{}
		for _, test := range cancelCases {
			t.Run(test.name, func(t *testing.T) {
				r := newRun(t)
				test.run(r)
				runs[test.name] = r
			})
		}
		// Commands that must not come.
		time.Sleep(3 * time.Second)
		for _, test := range cancelCases {
			t.Run("compare-"+test.name, func(t *testing.T) {
				r := runs[test.name]
				if r == nil {
					t.Fatal("it has not run")
				}
				r.t = t
				got := r.result()
				if len(r.commands) != test.commands {
					t.Errorf("commands: %q, want %d", r.commands, test.commands)
				}
				if strings.Contains(got, "known: false") {
					t.Error("the token of a command is not the one of the activity")
				}
				for _, want := range test.want {
					if !strings.Contains(got, want) {
						t.Errorf("no %q", want)
					}
				}
				compare(t, test.name, got)
			})
		}
	}

	// Both calls at the same moment. Either order is right, but nothing may be lost.
	rawRace := func(t *testing.T) {
		for i := range 30 {
			r := newRun(t)
			r.begin("a")
			r.startActivities(1)
			r.signal()
			r.poll()
			var group sync.WaitGroup
			errs := make([]error, 2)
			release := make(chan struct{})
			for j, call := range []func() error{
				func() error { return r.respond(cancelActivityCommand(5)) },
				func() error { return r.completeActivity("a") },
			} {
				group.Add(1)
				go func() {
					defer group.Done()
					<-release
					// Each of them comes first in some of the rounds.
					if i%3 == j+1 {
						time.Sleep(time.Duration(i) * 100 * time.Microsecond)
					}
					errs[j] = call()
				}()
			}
			close(release)
			group.Wait()
			must(t, errors.Join(errs...))
			r.finish()
			history, err := cancelHistory(ctx, api, env.Namespace, r.id)
			must(t, err)
			checkCancelHistory(t, history, "done")
			if !cancelHas(history, enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED) {
				t.Errorf("round %d: the request is lost", i)
			}
		}
	}

	rustCommand := func(args ...string) *exec.Cmd {
		return exec.CommandContext(ctx, os.Getenv("CANCEL_WORKER"), args...)
	}
	startWorker := func(t *testing.T, side, queue string) func() {
		if side == cluster.Rust {
			cmd := rustCommand()
			cmd.Env = append(os.Environ(), "TEMPORAL_ADDRESS="+cluster.FrontendAddress, "TEMPORAL_NAMESPACE="+env.Namespace, "TASK_QUEUE="+queue)
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			must(t, cmd.Start())
			return func() {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		}
		w := worker.New(env.Client, queue, worker.Options{})
		w.RegisterWorkflowWithOptions(cancelActivityWorkflow, workflow.RegisterOptions{Name: "activity-cancel"})
		w.RegisterActivityWithOptions(cancelActivityWork, activity.RegisterOptions{Name: "work"})
		must(t, w.Start())
		return w.Stop
	}
	replay := func(t *testing.T, side string, history *historypb.History) {
		t.Helper()
		if side == cluster.Go {
			replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: converter.GetDefaultDataConverter()})
			must(t, err)
			replayer.RegisterWorkflowWithOptions(cancelActivityWorkflow, workflow.RegisterOptions{Name: "activity-cancel"})
			if err := replayer.ReplayWorkflowHistory(nil, history); err != nil {
				t.Errorf("Go cannot replay it: %v", err)
			}
			return
		}
		data, err := proto.Marshal(history)
		must(t, err)
		cmd := rustCommand("--replay")
		cmd.Stdin = bytes.NewReader(data)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("Rust cannot replay it: %v: %s", err, output)
		}
	}
	workflows := func(t *testing.T, side string) {
		queue := "activity-cancel-" + uuid.NewString()
		stop := startWorker(t, side, queue)
		defer func() { stop() }()
		type closed struct{ id, outcome string }
		var all []closed
		run := func(t *testing.T, input cancelInput) (string, *historypb.History) {
			t.Helper()
			ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
			defer cancel()
			id := uuid.NewString()
			run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, "activity-cancel", input)
			must(t, err)
			for {
				d, err := env.Client.DescribeWorkflowExecution(ctx, id, "")
				must(t, err)
				if len(d.PendingActivities) == 1 && d.PendingActivities[0].State == enumspb.PENDING_ACTIVITY_STATE_STARTED {
					break
				}
				history, err := cancelHistory(ctx, api, env.Namespace, id)
				must(t, err)
				if cancelHas(history, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED) {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			must(t, env.Client.SignalWorkflow(ctx, id, "", "cancel", nil))
			var outcome string
			must(t, run.Get(ctx, &outcome))
			history, err := cancelHistory(ctx, api, env.Namespace, id)
			must(t, err)
			checkCancelHistory(t, history, outcome)
			replay(t, side, history)
			all = append(all, closed{id, outcome})
			return outcome, history
		}
		for mode, want := range map[string]string{"wait": "canceled", "ignore": "done"} {
			t.Run(mode, func(t *testing.T) {
				outcome, history := run(t, cancelInput{Mode: mode})
				if outcome != want || !cancelHas(history, enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED) {
					t.Errorf("outcome %q, want %q after a request", outcome, want)
				}
				var types []string
				for _, event := range history.Events {
					types = append(types, event.EventType.String())
				}
				compare(t, side+" worker "+mode, strings.Join(types, "\n"))
			})
		}
		t.Run("race", func(t *testing.T) {
			seen := map[string]int{}
			for i := range 20 {
				outcome, history := run(t, cancelInput{Mode: "finish", Millis: uint64(3 * i)})
				if cancelHas(history, enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED) {
					outcome += " after a request"
				}
				seen[outcome]++
			}
			t.Logf("outcomes: %v", seen)
		})
		// Another worker knows the runs only from their histories.
		t.Run("query", func(t *testing.T) {
			stop()
			stop = func() {}
			stop = startWorker(t, side, queue)
			for _, run := range all {
				ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
				value, err := env.Client.QueryWorkflow(ctx, run.id, "", "outcome")
				cancel()
				must(t, err)
				var outcome string
				must(t, value.Get(&outcome))
				if outcome != run.outcome {
					t.Errorf("after replay the outcome is %q, not %q", outcome, run.outcome)
				}
			}
		})
	}

	started := map[string]*cancelRun{}
	before := func(t *testing.T) {
		for _, test := range cancelHandoffs {
			r := newRun(t)
			test.before(r)
			started[test.name] = r
		}
	}
	after := func(t *testing.T) {
		for _, test := range cancelHandoffs {
			t.Run(test.name, func(t *testing.T) {
				r := started[test.name]
				r.t = t
				test.after(r)
				// The queue state is saved only now and then, so the next service, in Go too, may run the
				// outbound task once more.
				r.mu.Lock()
				t.Logf("%d commands", len(r.commands))
				r.commands = slices.Compact(r.commands)
				r.mu.Unlock()
				got := r.result()
				if len(r.commands) != 1 || strings.Contains(got, "known: false") {
					t.Errorf("commands: %q", r.commands)
				}
				compare(t, test.name, got)
			})
		}
	}
	all := func(t *testing.T) {
		t.Run("pagination", pagination)
		t.Run("calls", raw)
		t.Run("race", rawRace)
		for _, side := range []string{cluster.Go, cluster.Rust} {
			t.Run(side+"-worker", func(t *testing.T) { workflows(t, side) })
		}
	}

	t.Run("history-go", all)
	t.Run("without-swap", func(t *testing.T) {
		before(t)
		after(t)
	})
	before(t)
	must(t, c.SwapHistory(ctx, cluster.Go))
	t.Run("swap-go-go", after)
	before(t)
	must(t, c.SwapHistory(ctx, cluster.Rust))
	t.Run("swap-go-rust", after)
	t.Run("history-rust", all)
	before(t)
	must(t, c.SwapHistory(ctx, cluster.Go))
	t.Run("swap-rust-go", after)
}

func cancelHas(history *historypb.History, eventType enumspb.EventType) bool {
	return slices.ContainsFunc(history.Events, func(event *historypb.HistoryEvent) bool { return event.EventType == eventType })
}

// checkCancelHistory accepts every history that is right for the outcome of the activity.
func checkCancelHistory(t *testing.T, history *historypb.History, outcome string) {
	t.Helper()
	var ends []string
	requests, last := 0, enumspb.EVENT_TYPE_UNSPECIFIED
	for _, event := range history.Events {
		last = event.EventType
		switch event.EventType {
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
			ends = append(ends, "done")
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
			ends = append(ends, "canceled")
			if requests == 0 {
				t.Error("canceled without a request")
			}
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED, enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
			ends = append(ends, event.EventType.String())
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED:
			requests++
			if len(ends) > 0 {
				t.Error("the request comes after the end of the activity")
			}
		case enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED, enumspb.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT:
			t.Errorf("a workflow task failed: %v", event)
		}
	}
	if !slices.Equal(ends, []string{outcome}) || requests > 1 || last != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
		t.Errorf("the activity ended with %v after %d requests, want %s, and the last event is %s", ends, requests, outcome, last)
	}
}

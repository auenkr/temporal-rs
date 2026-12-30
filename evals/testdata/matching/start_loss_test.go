package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	queuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	// Long enough that the replacement serves before the lost attempt times out.
	lostTimeout  = 30 * time.Second
	historyReply = "history" // The reply of History to Matching is lost.
	forwardReply = "forward" // The reply of the root partition to the child that forwarded the poll is lost.
	pollReply    = "poll"    // The reply of Matching to the caller of the poll is lost.
)

// lostStart is a task whose start History has recorded, but whose worker never gets it.
type lostStart struct {
	kind   string // workflow, retry, once or beat
	stored bool   // The task was stored before a worker polled. Otherwise it goes straight to a waiting poll.
	point  string // historyReply or pollReply

	queue, driver string // Activities belong to a workflow whose own tasks are in the driver queue.
	execution     *commonpb.WorkflowExecution
	token         []byte // of the workflow task that schedules the activity
	started       time.Time
}

func (c *lostStart) name() string {
	mode := "sync"
	if c.stored {
		mode = "stored"
	}
	return c.kind + "-" + mode + "-" + c.point
}

// relays pass each unary call on unchanged. They hold the first reply that would hand over a task of
// a case, and note what History answers to each attempt to start one.
type relays struct {
	lock     sync.Mutex
	points   map[string]string        // by task queue
	held     map[string]chan struct{} // by task queue, closed when its reply is held
	calls    map[string][]string      // by task queue
	arrived  map[string]int           // forwarded polls that have reached the root, by task queue
	crashing bool
	problems []string
	crashed  chan struct{}
}

type rawCodec struct{}

func (rawCodec) Name() string { return "proto" }
func (rawCodec) Marshal(value any) ([]byte, error) {
	return *value.(*[]byte), nil
}
func (rawCodec) Unmarshal(data []byte, value any) error {
	*value.(*[]byte) = slices.Clone(data)
	return nil
}

func (r *relays) serve(listen, target string) (func(), error) {
	dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP("127.0.0.3")}}
	conn, err := grpc.NewClient("passthrough:///"+target, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(), grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
			return dialer.DialContext(ctx, "tcp", address)
		}),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(rawCodec{}), grpc.MaxCallRecvMsgSize(64<<20), grpc.MaxCallSendMsgSize(64<<20)),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.5, MaxDelay: 500 * time.Millisecond}, MinConnectTimeout: time.Second,
		}))
	if err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	server := grpc.NewServer(grpc.ForceServerCodec(rawCodec{}), grpc.MaxRecvMsgSize(64<<20), grpc.MaxSendMsgSize(64<<20),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: time.Millisecond, PermitWithoutStream: true}),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			method, _ := grpc.MethodFromServerStream(stream)
			ctx := stream.Context()
			var request, reply []byte
			if err := stream.RecvMsg(&request); err != nil {
				return err
			}
			name := method[strings.LastIndex(method, "/")+1:]
			r.arrive(name, request)
			incoming, _ := metadata.FromIncomingContext(ctx)
			var header, trailer metadata.MD
			err := conn.Invoke(metadata.NewOutgoingContext(ctx, incoming.Copy()), method, &request, &reply, grpc.Header(&header), grpc.Trailer(&trailer))
			if err := r.observe(ctx, target, name, request, reply, err); err != nil {
				return err
			}
			_ = stream.SetHeader(header)
			stream.SetTrailer(trailer)
			if err != nil {
				return err
			}
			return stream.SendMsg(&reply)
		}))
	go func() { _ = server.Serve(listener) }()
	return func() { server.Stop(); _ = conn.Close() }, nil
}

func (r *relays) problem(format string, args ...any) {
	r.lock.Lock()
	defer r.lock.Unlock()
	r.problems = append(r.problems, fmt.Sprintf(format, args...))
}

// baseQueue returns the task queue of a partition.
func baseQueue(name string) string {
	if rest, ok := strings.CutPrefix(name, "/_sys/"); ok {
		return rest[:strings.LastIndex(rest, "/")]
	}
	return name
}

// arrive notes a poll that a child partition has forwarded.
func (r *relays) arrive(method string, request []byte) {
	name := ""
	switch method {
	case "PollWorkflowTaskQueue":
		var message matching.PollWorkflowTaskQueueRequest
		if proto.Unmarshal(request, &message) == nil && message.ForwardedSource != "" {
			name = message.GetPollRequest().GetTaskQueue().GetName()
		}
	case "PollActivityTaskQueue":
		var message matching.PollActivityTaskQueueRequest
		if proto.Unmarshal(request, &message) == nil && message.ForwardedSource != "" {
			name = message.GetPollRequest().GetTaskQueue().GetName()
		}
	}
	if name != "" {
		r.lock.Lock()
		defer r.lock.Unlock()
		if r.arrived == nil {
			r.arrived = map[string]int{}
		}
		r.arrived[name]++
	}
}

// observe returns an error if the reply was lost.
func (r *relays) observe(ctx context.Context, target, method string, request, reply []byte, err error) error {
	var queue *queuepb.TaskQueue
	parse := func(data []byte, message proto.Message) {
		if err := proto.Unmarshal(data, message); err != nil {
			r.problem("%s: %v", method, err)
		}
	}
	point, delivers := "", err == nil
	switch method {
	case "RecordWorkflowTaskStarted":
		var message history.RecordWorkflowTaskStartedRequest
		parse(request, &message)
		queue, point = message.GetPollRequest().GetTaskQueue(), historyReply
	case "RecordActivityTaskStarted":
		var message history.RecordActivityTaskStartedRequest
		parse(request, &message)
		queue, point = message.GetPollRequest().GetTaskQueue(), historyReply
	case "PollWorkflowTaskQueue":
		var message matching.PollWorkflowTaskQueueRequest
		parse(request, &message)
		queue, point = message.GetPollRequest().GetTaskQueue(), pollReply
		if message.ForwardedSource != "" {
			point = forwardReply
		}
		var response matching.PollWorkflowTaskQueueResponse
		parse(reply, &response)
		delivers = delivers && len(response.TaskToken) > 0
	case "PollActivityTaskQueue":
		var message matching.PollActivityTaskQueueRequest
		parse(request, &message)
		queue, point = message.GetPollRequest().GetTaskQueue(), pollReply
		if message.ForwardedSource != "" {
			point = forwardReply
		}
		var response matching.PollActivityTaskQueueResponse
		parse(reply, &response)
		delivers = delivers && len(response.TaskToken) > 0
	case "AddWorkflowTask":
		var message matching.AddWorkflowTaskRequest
		parse(request, &message)
		queue = message.GetTaskQueue()
	case "AddActivityTask":
		var message matching.AddActivityTaskRequest
		parse(request, &message)
		queue = message.GetTaskQueue()
	default:
		return nil
	}
	name := baseQueue(queue.GetName())
	r.lock.Lock()
	want, ok := r.points[name]
	if !ok {
		r.lock.Unlock()
		return nil
	}
	if point != pollReply && point != forwardReply || delivers {
		phase := "before"
		if r.crashing {
			phase = "after"
		}
		if point == forwardReply {
			method = "Forwarded" + method
		}
		r.calls[name] = append(r.calls[name], fmt.Sprintf("%s %s %s %s", phase, method, status.Code(err), target[strings.LastIndex(target, ":")+1:]))
	}
	held := r.held[name]
	if point != want || !delivers || r.crashing || held == nil {
		r.lock.Unlock()
		return nil
	}
	select {
	case <-held:
		r.lock.Unlock()
		r.problem("%s: a second start before the crash", name)
		return nil
	default:
		close(held)
	}
	r.lock.Unlock()
	began := time.Now()
	select {
	case <-ctx.Done():
	case <-r.crashed:
		if point == historyReply {
			// History still runs. If the caller does too, only the end of the poll may end its call.
			select {
			case <-ctx.Done():
			case <-time.After(5 * time.Second):
				r.problem("%s: the call to History goes on after the crash", name)
			}
		}
	}
	r.lock.Lock()
	early := !r.crashing
	r.lock.Unlock()
	if early {
		r.problem("%s: the caller gave up after %v, before the crash", name, time.Since(began))
	}
	return status.Error(codes.Unavailable, "eval lost this reply")
}

func (r *relays) waitHeld(ctx context.Context, cases []*lostStart) error {
	for _, c := range cases {
		select {
		case <-r.held[c.queue]:
		case <-ctx.Done():
			return fmt.Errorf("%s: no start to lose: %w", c.name(), ctx.Err())
		}
	}
	return nil
}

type lossTest struct {
	frontend  wf.WorkflowServiceClient
	namespace string
	timeout   time.Duration // of the lost attempts
	// polls has the calls that poll the task queues of the cases. The others go through the Frontend.
	polls map[string]func(context.Context) (*polled, error)
}

func normalQueue(name string) *queuepb.TaskQueue {
	return &queuepb.TaskQueue{Name: name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
}

type polled struct {
	token      []byte
	workflowID string
	attempt    int32
}

// poll returns nil without a task.
func (l *lossTest) poll(ctx context.Context, queue string, activity bool) (*polled, error) {
	if poll := l.polls[queue]; poll != nil {
		return poll(ctx)
	}
	var got polled
	if activity {
		response, err := l.frontend.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: l.namespace, TaskQueue: normalQueue(queue), Identity: "start-loss"})
		if err != nil {
			return nil, err
		}
		got = polled{response.TaskToken, response.GetWorkflowExecution().GetWorkflowId(), response.Attempt}
	} else {
		response, err := l.frontend.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: l.namespace, TaskQueue: normalQueue(queue), Identity: "start-loss"})
		if err != nil {
			return nil, err
		}
		got = polled{response.TaskToken, response.GetWorkflowExecution().GetWorkflowId(), response.Attempt}
	}
	if len(got.token) == 0 {
		return nil, nil
	}
	return &got, nil
}

func (l *lossTest) await(ctx context.Context, queue string, activity bool) (*polled, error) {
	for {
		got, err := l.poll(ctx, queue, activity)
		if got != nil {
			return got, nil
		}
		if ctx.Err() != nil {
			return nil, fmt.Errorf("no task from %s: %w", queue, errors.Join(ctx.Err(), err))
		}
		if err != nil {
			time.Sleep(200 * time.Millisecond)
		}
	}
}

func (l *lossTest) nothing(ctx context.Context, queue string, activity bool) error {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	if got, _ := l.poll(ctx, queue, activity); got != nil {
		return fmt.Errorf("duplicate task from %s: attempt %d", queue, got.attempt)
	}
	return nil
}

func (l *lossTest) respond(ctx context.Context, token []byte, command *commandpb.Command) error {
	_, err := l.frontend.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: l.namespace, Identity: "start-loss", TaskToken: token, Commands: []*commandpb.Command{command},
	})
	return err
}

func (l *lossTest) complete(ctx context.Context, token []byte) error {
	return l.respond(ctx, token, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
		},
	})
}

func (l *lossTest) start(ctx context.Context, c *lostStart) error {
	queue, timeout := c.queue, l.timeout
	if c.kind != "workflow" {
		queue, timeout = c.driver, 100*time.Second
	}
	id := "wf-" + c.queue
	response, err := l.frontend.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
		Namespace: l.namespace, WorkflowId: id, RequestId: uuid.NewString(), TaskQueue: normalQueue(queue),
		WorkflowType: &commonpb.WorkflowType{Name: "start-loss"}, WorkflowTaskTimeout: durationpb.New(timeout),
	})
	c.execution = &commonpb.WorkflowExecution{WorkflowId: id, RunId: response.GetRunId()}
	return err
}

func (l *lossTest) schedule(ctx context.Context, c *lostStart) error {
	attributes := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId: "lost", ActivityType: &commonpb.ActivityType{Name: "start-loss"}, TaskQueue: normalQueue(c.queue),
		StartToCloseTimeout: durationpb.New(l.timeout), RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second)},
	}
	switch c.kind {
	case "once":
		attributes.RetryPolicy.MaximumAttempts = 1
	case "beat":
		attributes.StartToCloseTimeout = durationpb.New(10 * time.Minute)
		attributes.HeartbeatTimeout = durationpb.New(l.timeout)
	}
	return l.respond(ctx, c.token, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes:  &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: attributes},
	})
}

// trigger makes History send the task of the case to Matching.
func (l *lossTest) trigger(ctx context.Context, c *lostStart) error {
	if c.kind == "workflow" {
		return l.start(ctx, c)
	}
	return l.schedule(ctx, c)
}

// ready waits until the queue has a stored task or a waiting poll.
func (l *lossTest) ready(ctx context.Context, c *lostStart) error {
	kind := enumspb.TASK_QUEUE_TYPE_ACTIVITY
	if c.kind == "workflow" {
		kind = enumspb.TASK_QUEUE_TYPE_WORKFLOW
	}
	for {
		response, err := l.frontend.DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{
			Namespace: l.namespace, TaskQueue: normalQueue(c.queue), TaskQueueType: kind, ReportStats: true,
		})
		if err == nil && (c.stored && response.GetStats().GetApproximateBacklogCount() == 1 || !c.stored && len(response.GetPollers()) == 1) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s not ready: %v %v", c.name(), response, err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// recorded reads from History that the first attempt runs, although no worker has it.
func (l *lossTest) recorded(ctx context.Context, c *lostStart) error {
	response, err := l.frontend.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: l.namespace, Execution: c.execution})
	if err != nil {
		return err
	}
	if c.kind == "workflow" {
		task := response.GetPendingWorkflowTask()
		if task.GetState() != enumspb.PENDING_WORKFLOW_TASK_STATE_STARTED || task.GetAttempt() != 1 {
			return fmt.Errorf("%s: workflow task not started: %v", c.name(), task)
		}
		c.started = task.GetStartedTime().AsTime()
		return nil
	}
	if len(response.PendingActivities) != 1 {
		return fmt.Errorf("%s: pending activities %v", c.name(), response.PendingActivities)
	}
	activity := response.PendingActivities[0]
	if activity.GetState() != enumspb.PENDING_ACTIVITY_STATE_STARTED || activity.GetAttempt() != 1 {
		return fmt.Errorf("%s: activity not started: %v", c.name(), activity)
	}
	c.started = activity.GetLastStartedTime().AsTime()
	return nil
}

// recover is the worker after the takeover. It returns when the next attempt or the timeout arrived.
func (l *lossTest) recover(ctx context.Context, c *lostStart) (time.Time, error) {
	if c.kind == "once" {
		// There is no other attempt, so only the workflow hears of it.
		watch, stop := context.WithCancel(ctx)
		duplicate := make(chan *polled, 1)
		go func() {
			got, _ := l.await(watch, c.queue, true)
			duplicate <- got
		}()
		task, err := l.await(ctx, c.driver, false)
		arrived := time.Now()
		if err == nil {
			time.Sleep(3 * time.Second)
			err = l.complete(ctx, task.token)
		}
		stop()
		if got := <-duplicate; got != nil {
			err = errors.Join(err, fmt.Errorf("%s: a worker got attempt %d", c.name(), got.attempt))
		}
		return arrived, err
	}
	activity := c.kind != "workflow"
	task, err := l.await(ctx, c.queue, activity)
	arrived := time.Now()
	if err != nil {
		return arrived, err
	}
	if task.attempt != 2 || task.workflowID != c.execution.WorkflowId {
		return arrived, fmt.Errorf("%s: got attempt %d of %s", c.name(), task.attempt, task.workflowID)
	}
	if err := l.nothing(ctx, c.queue, activity); err != nil {
		return arrived, err
	}
	if activity {
		if _, err := l.frontend.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: l.namespace, TaskToken: task.token, Identity: "start-loss"}); err != nil {
			return arrived, err
		}
		if task, err = l.await(ctx, c.driver, false); err != nil {
			return arrived, err
		}
	}
	if err := l.complete(ctx, task.token); err != nil {
		return arrived, err
	}
	return arrived, l.nothing(ctx, c.queue, activity)
}

func (l *lossTest) events(ctx context.Context, c *lostStart) (string, error) {
	response, err := l.frontend.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: l.namespace, Execution: c.execution})
	if err != nil {
		return "", err
	}
	var events []string
	for _, event := range response.GetHistory().GetEvents() {
		text := event.EventType.String()
		switch event.EventType {
		case enumspb.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT:
			text += ":" + event.GetWorkflowTaskTimedOutEventAttributes().GetTimeoutType().String()
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
			attributes := event.GetActivityTaskStartedEventAttributes()
			text += fmt.Sprintf(":%d", attributes.GetAttempt())
			if attributes.GetLastFailure() != nil {
				text += ":" + attributes.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType().String()
			}
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
			text += ":" + event.GetActivityTaskTimedOutEventAttributes().GetFailure().GetTimeoutFailureInfo().GetTimeoutType().String()
		}
		events = append(events, text)
	}
	return strings.Join(events, " "), nil
}

func wantedEvents(kind string) string {
	const task = "WorkflowTaskScheduled WorkflowTaskStarted "
	const end = "WorkflowTaskCompleted WorkflowExecutionCompleted"
	middle := map[string]string{
		"workflow": "WorkflowTaskTimedOut:StartToClose ",
		"retry":    "WorkflowTaskCompleted ActivityTaskScheduled ActivityTaskStarted:2:StartToClose ActivityTaskCompleted ",
		"beat":     "WorkflowTaskCompleted ActivityTaskScheduled ActivityTaskStarted:2:Heartbeat ActivityTaskCompleted ",
		"once":     "WorkflowTaskCompleted ActivityTaskScheduled ActivityTaskStarted:1 ActivityTaskTimedOut:StartToClose ",
	}[kind]
	return "WorkflowExecutionStarted " + task + middle + task + end
}

// wantedStarts is what History answers to the attempts to start a task. A stored task is offered
// again, as the ack level is not saved. A task in a call of History is sent again when the call was
// lost, but only for activities: History does not send a workflow task that has started.
func wantedStarts(c *lostStart) []string {
	starts := []string{"before OK"}
	if c.stored || c.point == historyReply && c.kind != "workflow" {
		starts = append(starts, "after AlreadyExists")
	}
	if c.kind != "once" {
		starts = append(starts, "after OK")
	}
	return starts
}

func storedTasks(ctx context.Context, queue string) (string, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", "temporal", "-d", os.Getenv("DBNAME"), "-v", "queue="+queue)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT (SELECT count(*) FROM tasks WHERE position(convert_to(:'queue','UTF8') IN task_queue_id)>0)
 + (SELECT count(*) FROM tasks_v2 WHERE position(convert_to(:'queue','UTF8') IN task_queue_id)>0);`)
	output, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(output)), err
}

// each runs f for all cases at the same time.
func each(t *testing.T, cases []*lostStart, f func(*lostStart) error) {
	t.Helper()
	failures := make([]error, len(cases))
	var group sync.WaitGroup
	for index, c := range cases {
		group.Add(1)
		go func() {
			defer group.Done()
			failures[index] = f(c)
		}()
	}
	group.Wait()
	if err := errors.Join(failures...); err != nil {
		t.Fatal(err)
	}
}

// TestMatchingStartLoss kills Matching after History has recorded the start of tasks, but before a
// worker got them, and lets VICTIM's successor recover. The workflow redirects all calls to History
// and Matching to the relays.
func TestMatchingStartLoss(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "matching_start_loss" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires disposable Actions database")
	}
	victim, successor := os.Getenv("VICTIM"), os.Getenv("SUCCESSOR")
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	relay := &relays{points: map[string]string{}, held: map[string]chan struct{}{}, calls: map[string][]string{}, crashed: make(chan struct{})}
	for _, port := range []string{"7234", "7235"} {
		stop, err := relay.serve("127.0.0.1:1"+port, "127.0.0.1:"+port)
		check(err)
		defer stop()
	}
	environment, err := serverEnvironment()
	check(err)
	// The authority checks at the start describe Go, and so does a relay.
	impl := map[string]string{"matching": cluster.Go, "worker": cluster.Go, "frontend": cluster.Go, "history": cluster.Go}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: impl, Env: environment, LogDir: os.Getenv("RESULTS")})
	check(err)
	defer servers.Kill()
	original := servers.PIDs()
	check(servers.SwapMatching(ctx, victim))
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	l := &lossTest{frontend: wf.NewWorkflowServiceClient(conn), namespace: "start-loss-" + uuid.NewString(), timeout: lostTimeout}
	_, err = l.frontend.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: l.namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	check(err)

	var cases, stored, waiting, urgent []*lostStart
	for _, kind := range []string{"workflow", "retry", "once", "beat"} {
		for _, isStored := range []bool{true, false} {
			for _, point := range []string{historyReply, pollReply} {
				c := &lostStart{kind: kind, stored: isStored, point: point, driver: fmt.Sprintf("driver-%d", len(cases))}
				c.queue = "loss-" + c.name()
				relay.lock.Lock()
				relay.points[c.queue], relay.held[c.queue] = point, make(chan struct{})
				relay.lock.Unlock()
				cases = append(cases, c)
				switch {
				case isStored:
					stored = append(stored, c)
				case point == pollReply:
					waiting = append(waiting, c)
				default:
					urgent = append(urgent, c)
				}
			}
		}
	}
	setup, stop := context.WithTimeout(ctx, 90*time.Second)
	defer stop()
	// The new namespace takes some time to reach all services.
	for {
		_, err := l.frontend.DescribeTaskQueue(setup, &wf.DescribeTaskQueueRequest{Namespace: l.namespace, TaskQueue: normalQueue("probe"), TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW})
		if err == nil {
			break
		}
		if setup.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	each(t, cases, func(c *lostStart) error {
		if c.kind != "workflow" {
			if err := l.start(setup, c); err != nil {
				return err
			}
			task, err := l.await(setup, c.driver, false)
			if err != nil {
				return err
			}
			c.token = task.token
		}
		if !c.stored {
			return nil
		}
		if err := l.trigger(setup, c); err != nil {
			return err
		}
		return l.ready(setup, c)
	})
	// These workers lose their task.
	lost, dropWorkers := context.WithCancel(ctx)
	defer dropWorkers()
	var workers sync.WaitGroup
	leaked := make(chan string, len(cases))
	poll := func(c *lostStart) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if got, _ := l.poll(lost, c.queue, c.kind != "workflow"); got != nil {
				leaked <- c.name()
			}
		}()
	}
	for _, c := range slices.Concat(waiting, urgent) {
		poll(c)
	}
	each(t, slices.Concat(waiting, urgent), func(c *lostStart) error { return l.ready(setup, c) })
	for _, c := range stored {
		poll(c)
	}
	check(relay.waitHeld(setup, stored))
	each(t, waiting, func(c *lostStart) error { return l.trigger(setup, c) })
	check(relay.waitHeld(setup, waiting))
	// Matching waits for History only one second when it did not store the task.
	each(t, urgent, func(c *lostStart) error { return l.trigger(setup, c) })
	check(relay.waitHeld(setup, urgent))

	previous := servers.PIDs()["matching"]
	relay.lock.Lock()
	relay.crashing = true
	relay.lock.Unlock()
	check(servers.CrashService("matching"))
	crash := time.Now()
	dropWorkers()
	close(relay.crashed)
	workers.Wait()
	close(leaked)
	for name := range leaked {
		t.Errorf("%s: the worker got the task", name)
	}
	for _, c := range cases {
		check(l.recorded(ctx, c))
		rows, err := storedTasks(ctx, c.queue)
		check(err)
		want := "0"
		if c.stored {
			want = "1"
		}
		if rows != want {
			t.Errorf("%s: %s stored tasks after the crash, want %s", c.name(), rows, want)
		}
	}
	check(servers.StartMatchingReplacement(ctx, successor, previous))
	ready := time.Now()
	t.Logf("%s to %s: replaced after %v", victim, successor, ready.Sub(crash))

	recovery, end := context.WithTimeout(ctx, 2*time.Minute)
	defer end()
	var failures []error
	var lock sync.Mutex
	arrivals := map[string]time.Time{}
	each(t, cases, func(c *lostStart) error {
		arrived, err := l.recover(recovery, c)
		lock.Lock()
		defer lock.Unlock()
		arrivals[c.name()] = arrived
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", c.name(), err))
		}
		return nil
	})
	for _, err := range failures {
		t.Error(err)
	}
	relay.lock.Lock()
	defer relay.lock.Unlock()
	for _, problem := range relay.problems {
		t.Error(problem)
	}
	for _, c := range cases {
		name := c.name()
		if margin := c.started.Add(lostTimeout).Sub(ready); margin < 5*time.Second {
			t.Errorf("%s: replacement served only %v before the timeout", name, margin)
		}
		delay := arrivals[name].Sub(c.started)
		if delay < lostTimeout-500*time.Millisecond || delay > lostTimeout+15*time.Second {
			t.Errorf("%s: recovered %v after the lost start", name, delay)
		}
		events, err := l.events(ctx, c)
		check(err)
		if want := wantedEvents(c.kind); events != want {
			t.Errorf("%s: events\n%s\nwant\n%s", name, events, want)
		}
		var starts []string
		for _, call := range relay.calls[c.queue] {
			if fields := strings.Fields(call); strings.HasPrefix(fields[1], "Record") {
				starts = append(starts, fields[0]+" "+fields[2])
			}
		}
		if want := wantedStarts(c); !slices.Equal(starts, want) {
			t.Errorf("%s: History answered %v, want %v", name, starts, want)
		}
		t.Logf("RESULT %s-%s %s recovered=%.1fs calls=%q", victim, successor, name, delay.Seconds(), relay.calls[c.queue])
	}
	for service, pid := range original {
		if service != "matching" && servers.PIDs()[service] != pid {
			t.Errorf("peer changed: %s", service)
		}
	}
}

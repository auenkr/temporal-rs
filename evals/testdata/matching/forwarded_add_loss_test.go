package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	queuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	taskqueue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// addReply is the answer of the child partition to the History call that added the task.
const addReply = "add"

// forwardedAdd is a task that partition 1 gets from History and forwards to the root, where the
// worker polls. The host of one of the partitions is killed on the way.
type forwardedAdd struct {
	*lostStart
	lost        string // root or child
	root, child string // hosts
	held        chan struct{}
	polled      chan pollResult
}

func (c *forwardedAdd) name() string { return "lost-" + c.lost + "-" + c.lostStart.name() }

// timesOut tells whether the start is lost. Otherwise the worker gets the first attempt.
func (c *forwardedAdd) timesOut() bool {
	return c.lost == "root" && c.point != forwardReply
}

// wantedStarts is what History answers. The child offers the task again if it did not hear that the
// root had it. A child that is lost too only does so with a stored task, but History adds an activity
// again. It does not add a workflow task that has started.
func (c *forwardedAdd) wantedStarts() []string {
	starts := []string{"before OK"}
	if c.lost == "root" && c.point != pollReply || c.lost == "child" && (c.stored || c.kind != "workflow") {
		starts = append(starts, "after AlreadyExists")
	}
	if c.timesOut() {
		starts = append(starts, "after OK")
	}
	return starts
}

// addRelay passes calls on to three servers. It sends the tasks that History adds to the root to the
// child instead, as if History had picked that partition, and holds one reply of each case.
type addRelay struct {
	lock     sync.Mutex
	conns    map[string]*grpc.ClientConn // by port
	cases    map[string]*forwardedAdd    // by task queue
	calls    map[string][]string
	arrived  map[string]int // polls at the root
	crashing bool
	crashed  chan struct{}
	problems []string
}

func (r *addRelay) problem(format string, args ...any) {
	r.lock.Lock()
	defer r.lock.Unlock()
	r.problems = append(r.problems, fmt.Sprintf(format, args...))
}

func (r *addRelay) dial(port string) error {
	dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP("127.0.0.3")}}
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:"+port, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(), grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
			return dialer.DialContext(ctx, "tcp", address)
		}),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(rawCodec{}), grpc.MaxCallRecvMsgSize(64<<20), grpc.MaxCallSendMsgSize(64<<20)),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.5, MaxDelay: 500 * time.Millisecond}, MinConnectTimeout: time.Second,
		}))
	r.conns[port] = conn
	return err
}

func (r *addRelay) serve(port string) (func(), error) {
	listener, err := net.Listen("tcp", "127.0.0.1:1"+port)
	if err != nil {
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
			c, point, target, request := r.route(name, port, request)
			incoming, _ := metadata.FromIncomingContext(ctx)
			var header, trailer metadata.MD
			err := r.conns[target].Invoke(metadata.NewOutgoingContext(ctx, incoming.Copy()), method, &request, &reply, grpc.Header(&header), grpc.Trailer(&trailer))
			if c != nil {
				if lost := r.observe(ctx, c, point, target, name, reply, err); lost != nil {
					return lost
				}
			}
			_ = stream.SetHeader(header)
			stream.SetTrailer(trailer)
			if err != nil {
				return err
			}
			return stream.SendMsg(&reply)
		}))
	go func() { _ = server.Serve(listener) }()
	return server.Stop, nil
}

// route finds the case and the reply that a call belongs to, and where the call goes.
func (r *addRelay) route(method, port string, request []byte) (*forwardedAdd, string, string, []byte) {
	parse := func(message proto.Message) {
		if err := proto.Unmarshal(request, message); err != nil {
			r.problem("%s: %v", method, err)
		}
	}
	find := func(queue *queuepb.TaskQueue) *forwardedAdd {
		r.lock.Lock()
		defer r.lock.Unlock()
		return r.cases[baseQueue(queue.GetName())]
	}
	add := func(message proto.Message, queue *queuepb.TaskQueue, forwarded bool) (*forwardedAdd, string, string, []byte) {
		c := find(queue)
		if c == nil {
			return nil, "", port, request
		}
		if forwarded {
			return c, forwardReply, port, request
		}
		if queue.Name == c.queue {
			queue.Name = fmt.Sprintf("/_sys/%s/%d", c.queue, forwardChild)
			changed, err := proto.Marshal(message)
			if err != nil {
				r.problem("%s: %v", method, err)
			}
			request = changed
		}
		return c, addReply, c.child[strings.LastIndex(c.child, ":")+1:], request
	}
	poll := func(c *forwardedAdd) *forwardedAdd {
		if c != nil {
			r.lock.Lock()
			defer r.lock.Unlock()
			r.arrived[c.queue]++
		}
		return c
	}
	switch method {
	case "RecordWorkflowTaskStarted":
		var message history.RecordWorkflowTaskStartedRequest
		parse(&message)
		return find(message.GetPollRequest().GetTaskQueue()), historyReply, port, request
	case "RecordActivityTaskStarted":
		var message history.RecordActivityTaskStartedRequest
		parse(&message)
		return find(message.GetPollRequest().GetTaskQueue()), historyReply, port, request
	case "PollWorkflowTaskQueue":
		var message matching.PollWorkflowTaskQueueRequest
		parse(&message)
		return poll(find(message.GetPollRequest().GetTaskQueue())), pollReply, port, request
	case "PollActivityTaskQueue":
		var message matching.PollActivityTaskQueueRequest
		parse(&message)
		return poll(find(message.GetPollRequest().GetTaskQueue())), pollReply, port, request
	case "AddWorkflowTask":
		var message matching.AddWorkflowTaskRequest
		parse(&message)
		return add(&message, message.TaskQueue, message.ForwardInfo != nil)
	case "AddActivityTask":
		var message matching.AddActivityTaskRequest
		parse(&message)
		return add(&message, message.TaskQueue, message.ForwardInfo != nil)
	}
	return nil, "", port, request
}

// observe returns an error if the reply was lost.
func (r *addRelay) observe(ctx context.Context, c *forwardedAdd, point, target, method string, reply []byte, err error) error {
	delivers := err == nil
	if point == pollReply && delivers {
		var token []byte
		if method == "PollWorkflowTaskQueue" {
			var response matching.PollWorkflowTaskQueueResponse
			_ = proto.Unmarshal(reply, &response)
			token = response.TaskToken
		} else {
			var response matching.PollActivityTaskQueueResponse
			_ = proto.Unmarshal(reply, &response)
			token = response.TaskToken
		}
		delivers = len(token) > 0
	}
	r.lock.Lock()
	if point != pollReply || delivers {
		phase := "before"
		if r.crashing {
			phase = "after"
		}
		if point == forwardReply {
			method = "Forwarded" + method
		}
		r.calls[c.queue] = append(r.calls[c.queue], fmt.Sprintf("%s %s %s %s", phase, method, status.Code(err), target))
	}
	if point != c.point || !delivers || r.crashing {
		r.lock.Unlock()
		return nil
	}
	select {
	case <-c.held:
		r.lock.Unlock()
		r.problem("%s: a second reply to lose before the crash", c.name())
		return nil
	default:
		close(c.held)
	}
	r.lock.Unlock()
	began := time.Now()
	select {
	case <-ctx.Done():
	case <-r.crashed:
		if point == historyReply && c.lost == "child" {
			return nil // Only the child is dead. The root gets the reply late.
		}
		if point == historyReply {
			select {
			case <-ctx.Done():
			case <-time.After(5 * time.Second):
				r.problem("%s: the call to History goes on after the crash", c.name())
			}
		}
	}
	r.lock.Lock()
	early := !r.crashing
	r.lock.Unlock()
	if early {
		r.problem("%s: the caller gave up after %v, before the crash", c.name(), time.Since(began))
	}
	return status.Error(codes.Unavailable, "eval lost this reply")
}

// has tells whether the relay has seen a call that starts with one of the prefixes.
func (r *addRelay) has(c *forwardedAdd, prefix string) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	return slices.ContainsFunc(r.calls[c.queue], func(call string) bool { return strings.HasPrefix(call, prefix) })
}

// TestMatchingForwardedAddLoss has one Matching host for each of two partitions. It kills VICTIM while
// the child forwards tasks to the root, and starts SUCCESSOR in its place. SURVIVOR keeps running.
func TestMatchingForwardedAddLoss(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || !strings.HasPrefix(os.Getenv("DBNAME"), "matching_add_loss_") || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires disposable Actions database")
	}
	victim, successor, survivor := os.Getenv("VICTIM"), os.Getenv("SUCCESSOR"), os.Getenv("SURVIVOR")
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	relay := &addRelay{conns: map[string]*grpc.ClientConn{}, cases: map[string]*forwardedAdd{}, calls: map[string][]string{}, arrived: map[string]int{}, crashed: make(chan struct{})}
	ports := []string{"7234", "7235", "7335"}
	for _, port := range ports {
		check(relay.dial(port))
		defer relay.conns[port].Close()
	}
	for _, port := range ports {
		stop, err := relay.serve(port)
		check(err)
		defer stop()
	}
	environment, err := serverEnvironment()
	check(err)
	impl := map[string]string{"matching": cluster.Go, "worker": cluster.Go, "frontend": cluster.Go, "history": cluster.Go}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: impl, Env: environment, LogDir: os.Getenv("RESULTS")})
	check(err)
	defer servers.Kill()
	original := servers.PIDs()

	dial := func(address string) *grpc.ClientConn {
		t.Helper()
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		check(err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	front := dial(cluster.FrontendAddress)
	connections := map[string]*grpc.ClientConn{primaryMatching: dial(primaryMatching)}
	hosts := map[string]matching.MatchingServiceClient{primaryMatching: matching.NewMatchingServiceClient(connections[primaryMatching])}
	var peer *cluster.Cluster
	defer func() {
		if peer != nil {
			peer.Kill()
		}
	}()
	runs := func(service *cluster.Cluster, impl string) {
		t.Helper()
		pid := service.PIDs()["matching"]
		actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
		check(err)
		expected, err := os.Stat(binaries[impl])
		check(err)
		if !os.SameFile(actual, expected) {
			t.Fatalf("Matching %d is not %s", pid, impl)
		}
	}
	serving := func(ctx context.Context, address string) error {
		for {
			response, err := healthpb.NewHealthClient(connections[address]).Check(ctx, &healthpb.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.MatchingService"})
			if err == nil && response.Status == healthpb.HealthCheckResponse_SERVING {
				return nil
			}
			if ctx.Err() != nil {
				return fmt.Errorf("%s not serving: %w", address, errors.Join(ctx.Err(), err))
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	check(servers.SwapMatching(ctx, survivor))
	peer, err = servers.StartMatchingPeer(victim)
	check(err)
	runs(servers, survivor)
	runs(peer, victim)
	connections[secondMatching] = dial(secondMatching)
	hosts[secondMatching] = matching.NewMatchingServiceClient(connections[secondMatching])
	check(serving(ctx, secondMatching))

	l := &lossTest{
		frontend: wf.NewWorkflowServiceClient(front), namespace: "add-loss-" + uuid.NewString(), timeout: lostTimeout,
		polls: map[string]func(context.Context) (*polled, error){},
	}
	_, err = l.frontend.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: l.namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	check(err)
	setup, stop := context.WithTimeout(ctx, 3*time.Minute)
	defer stop()
	retry := func(what string, f func() error) {
		t.Helper()
		for {
			err := f()
			if err == nil {
				return
			}
			if setup.Err() != nil {
				t.Fatalf("%s: %v", what, err)
			}
			time.Sleep(300 * time.Millisecond)
		}
	}
	retry("membership", func() error {
		response, err := admin.NewAdminServiceClient(front).DescribeCluster(setup, &admin.DescribeClusterRequest{})
		if err != nil {
			return err
		}
		for _, ring := range response.GetMembershipInfo().GetRings() {
			if ring.Role == "matching" && int(ring.MemberCount) == len(hosts) {
				return nil
			}
		}
		return fmt.Errorf("the Frontend sees %v", response.GetMembershipInfo().GetRings())
	})
	check(servers.WaitHistoryMatching(setup, len(hosts)))
	namespaceID := ""
	retry("namespace", func() error {
		response, err := l.frontend.DescribeNamespace(setup, &wf.DescribeNamespaceRequest{Namespace: l.namespace})
		if err != nil {
			return err
		}
		namespaceID = response.NamespaceInfo.Id
		_, err = l.frontend.DescribeTaskQueue(setup, &wf.DescribeTaskQueueRequest{Namespace: l.namespace, TaskQueue: normalQueue("probe"), TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW})
		return err
	})
	// owner asks each host for the owner of a partition. The response has the owner of the given key.
	owner := func(ctx context.Context, queue string, partition int, activity bool) (string, error) {
		if partition != 0 {
			queue = fmt.Sprintf("/_sys/%s/%d", queue, partition)
		}
		kind := enumspb.TASK_QUEUE_TYPE_WORKFLOW
		if activity {
			kind = enumspb.TASK_QUEUE_TYPE_ACTIVITY
		}
		key := fmt.Sprintf("%s:%s:%d", namespaceID, queue, kind)
		found := ""
		for address, host := range hosts {
			response, err := host.ListTaskQueuePartitions(ctx, &matching.ListTaskQueuePartitionsRequest{Namespace: l.namespace, NamespaceId: namespaceID, TaskQueue: normalQueue(key)})
			if err != nil {
				return "", err
			}
			parts := response.WorkflowTaskQueuePartitions
			if len(parts) == 0 || parts[0].Key != key || hosts[parts[0].OwnerHostName] == nil || found != "" && found != parts[0].OwnerHostName {
				return "", fmt.Errorf("%s says %v owns %s, not %q", address, parts, key, found)
			}
			found = parts[0].OwnerHostName
		}
		return found, nil
	}

	var cases, stored, waiting, urgent []*forwardedAdd
	for _, lost := range []string{"root", "child"} {
		root, child, points := secondMatching, primaryMatching, []string{historyReply, forwardReply, pollReply}
		if lost == "child" {
			root, child, points = primaryMatching, secondMatching, []string{historyReply, forwardReply, addReply}
		}
		for _, kind := range []string{"workflow", "retry"} {
			for _, isStored := range []bool{true, false} {
				for _, point := range points {
					if isStored && point == addReply {
						continue // The child answered when it stored the task.
					}
					c := &forwardedAdd{
						lostStart: &lostStart{kind: kind, stored: isStored, point: point, driver: fmt.Sprintf("driver-%d", len(cases))},
						lost:      lost, root: root, child: child, held: make(chan struct{}), polled: make(chan pollResult, 1),
					}
					cases = append(cases, c)
					switch {
					case point == historyReply: // Matching waits one second.
						urgent = append(urgent, c)
					case isStored:
						stored = append(stored, c)
					default:
						waiting = append(waiting, c)
					}
				}
			}
		}
	}
	every := func(cases []*forwardedAdd, f func(*forwardedAdd) error) {
		t.Helper()
		byStart, starts := map[*lostStart]*forwardedAdd{}, []*lostStart{}
		for _, c := range cases {
			byStart[c.lostStart], starts = c, append(starts, c.lostStart)
		}
		each(t, starts, func(start *lostStart) error { return f(byStart[start]) })
	}
	// Choose names whose partitions are on the wanted hosts.
	every(cases, func(c *forwardedAdd) error {
		for attempt := 0; ; attempt++ {
			queue := fmt.Sprintf("add-%s-n%dn", c.name(), attempt)
			root, err := owner(setup, queue, 0, c.kind != "workflow")
			child := ""
			if err == nil {
				child, err = owner(setup, queue, forwardChild, c.kind != "workflow")
			}
			if err == nil && root == c.root && child == c.child {
				c.queue = queue
				return nil
			}
			if setup.Err() != nil {
				return fmt.Errorf("%s: no queue with this placement: %w", c.name(), errors.Join(setup.Err(), err))
			}
			if err != nil {
				time.Sleep(300 * time.Millisecond)
			}
		}
	})
	relay.lock.Lock()
	for _, c := range cases {
		relay.cases[c.queue] = c
	}
	relay.lock.Unlock()
	load := func(ctx context.Context, c *forwardedAdd) error {
		kind := enumspb.TASK_QUEUE_TYPE_ACTIVITY
		if c.kind == "workflow" {
			kind = enumspb.TASK_QUEUE_TYPE_WORKFLOW
		}
		_, err := hosts[c.child].ForceLoadTaskQueuePartition(ctx, &matching.ForceLoadTaskQueuePartitionRequest{
			NamespaceId: namespaceID, TaskQueuePartition: &taskqueue.TaskQueuePartition{
				TaskQueue: c.queue, TaskQueueType: kind, PartitionId: &taskqueue.TaskQueuePartition_NormalPartitionId{NormalPartitionId: forwardChild},
			},
		})
		return err
	}
	// direct polls the root on its host.
	direct := func(ctx context.Context, c *forwardedAdd) (*polled, error) {
		var got polled
		if c.kind == "workflow" {
			response, err := hosts[c.root].PollWorkflowTaskQueue(ctx, &matching.PollWorkflowTaskQueueRequest{
				NamespaceId: namespaceID, PollerId: uuid.NewString(),
				PollRequest: &wf.PollWorkflowTaskQueueRequest{Namespace: l.namespace, TaskQueue: normalQueue(c.queue), Identity: "add-loss"},
			})
			if err != nil {
				return nil, err
			}
			got = polled{response.TaskToken, response.GetWorkflowExecution().GetWorkflowId(), response.Attempt}
		} else {
			response, err := hosts[c.root].PollActivityTaskQueue(ctx, &matching.PollActivityTaskQueueRequest{
				NamespaceId: namespaceID, PollerId: uuid.NewString(),
				PollRequest: &wf.PollActivityTaskQueueRequest{Namespace: l.namespace, TaskQueue: normalQueue(c.queue), Identity: "add-loss"},
			})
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
	poll := func(c *forwardedAdd) {
		go func() {
			task, err := direct(ctx, c)
			c.polled <- pollResult{task, err}
		}()
	}
	every(cases, func(c *forwardedAdd) error {
		if c.kind == "workflow" {
			return nil
		}
		if err := l.start(setup, c.lostStart); err != nil {
			return err
		}
		task, err := l.await(setup, c.driver, false)
		if err != nil {
			return err
		}
		c.token = task.token
		return nil
	})
	every(cases, func(c *forwardedAdd) error { return load(setup, c) })
	time.Sleep(time.Second) // The children start to forward.
	every(cases, func(c *forwardedAdd) error {
		if !c.stored {
			poll(c)
			return nil
		}
		return l.trigger(setup, c.lostStart)
	})
	retry("first calls", func() error {
		for _, c := range cases {
			if c.stored && !relay.has(c, "before Add") {
				return fmt.Errorf("%s: no task from History", c.name())
			}
			relay.lock.Lock()
			arrived := relay.arrived[c.queue]
			relay.lock.Unlock()
			if !c.stored && arrived == 0 {
				return fmt.Errorf("%s: no poll at the root", c.name())
			}
		}
		return nil
	})
	time.Sleep(2 * time.Second) // The root registers the polls, and the children read what they stored.
	for _, c := range cases {
		if c.stored {
			rows, err := storedTasks(ctx, c.queue)
			check(err)
			if rows != "1" {
				t.Errorf("%s: %s stored tasks, want 1", c.name(), rows)
			}
		}
	}
	lose := func(cases []*forwardedAdd) {
		t.Helper()
		every(cases, func(c *forwardedAdd) error {
			if c.stored {
				poll(c)
				return nil
			}
			return l.trigger(setup, c.lostStart)
		})
		for _, c := range cases {
			select {
			case <-c.held:
			case <-time.After(20 * time.Second):
				t.Errorf("%s: no reply to lose", c.name())
			}
		}
	}
	lose(stored)
	lose(waiting)
	lose(urgent)

	relay.lock.Lock()
	relay.crashing = true
	relay.lock.Unlock()
	check(peer.CrashService("matching"))
	crash := time.Now()
	close(relay.crashed)
	got := map[*forwardedAdd]*polled{}
	for _, c := range cases {
		select {
		case result := <-c.polled:
			got[c] = result.task
			if c.timesOut() != (result.task == nil) || c.timesOut() && result.err == nil {
				t.Errorf("%s: the first poll returned %v, %v", c.name(), result.task, result.err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s: the first poll goes on", c.name())
		}
		if err := l.recorded(ctx, c.lostStart); err != nil {
			t.Error(err)
		}
	}
	logs := filepath.Join(os.Getenv("RESULTS"), "peer")
	check(os.Rename(logs, logs+"-victim"))
	peer, err = servers.StartMatchingPeer(successor)
	check(err)
	runs(peer, successor)
	recovery, end := context.WithTimeout(ctx, 90*time.Second)
	defer end()
	check(serving(recovery, secondMatching))
	t.Logf("%s to %s, survivor %s: serves after %v", victim, successor, survivor, time.Since(crash))
	for _, c := range cases {
		l.polls[c.queue] = func(ctx context.Context) (*polled, error) {
			if at, err := owner(ctx, c.queue, 0, c.kind != "workflow"); err != nil || at != c.root {
				return nil, fmt.Errorf("the root is at %s: %v", at, err)
			}
			return direct(ctx, c)
		}
	}
	settled := make(chan struct{})
	var ready time.Time
	go func() {
		defer close(settled)
		for recovery.Err() == nil {
			if !slices.ContainsFunc(cases, func(c *forwardedAdd) bool {
				root, err := owner(recovery, c.queue, 0, c.kind != "workflow")
				if err != nil || root != c.root {
					return true
				}
				child, err := owner(recovery, c.queue, forwardChild, c.kind != "workflow")
				return err != nil || child != c.child
			}) {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		ready = time.Now()
	}()
	// keep completes the attempt that the worker got, after the partitions had time to offer it again.
	keep := func(c *forwardedAdd) error {
		if got[c] == nil || got[c].attempt != 1 {
			return fmt.Errorf("%s: the worker got %v, want attempt 1", c.name(), got[c])
		}
		watch, stop := context.WithCancel(recovery)
		defer stop()
		duplicate := make(chan *polled, 1)
		go func() {
			again, _ := l.await(watch, c.queue, c.kind != "workflow")
			duplicate <- again
		}()
		<-settled
		time.Sleep(10 * time.Second)
		var err error
		if token := got[c].token; c.kind == "workflow" {
			err = l.complete(recovery, token)
		} else {
			_, err = l.frontend.RespondActivityTaskCompleted(recovery, &wf.RespondActivityTaskCompletedRequest{Namespace: l.namespace, TaskToken: token, Identity: "add-loss"})
			if err == nil {
				var task *polled
				if task, err = l.await(recovery, c.driver, false); err == nil {
					err = l.complete(recovery, task.token)
				}
			}
		}
		time.Sleep(3 * time.Second)
		stop()
		if again := <-duplicate; again != nil {
			err = errors.Join(err, fmt.Errorf("a worker also got attempt %d", again.attempt))
		}
		return err
	}
	arrivals, failures := map[*forwardedAdd]time.Time{}, map[*forwardedAdd]error{}
	var lock sync.Mutex
	every(cases, func(c *forwardedAdd) error {
		<-settled
		// A child that is lost comes back with the next poll or task. Do not wait for one.
		err := load(recovery, c)
		arrived := time.Time{}
		if err == nil && c.timesOut() {
			arrived, err = l.recover(recovery, c.lostStart)
		} else if err == nil {
			err = keep(c)
		}
		lock.Lock()
		defer lock.Unlock()
		arrivals[c], failures[c] = arrived, err
		return nil
	})
	t.Logf("%s to %s, survivor %s: owners settled after %v", victim, successor, survivor, ready.Sub(crash))
	relay.lock.Lock()
	defer relay.lock.Unlock()
	for _, problem := range relay.problems {
		t.Error(problem)
	}
	for _, c := range cases {
		name := c.name()
		if err := failures[c]; err != nil {
			t.Errorf("%s: %v", name, err)
		}
		want := wantedEvents(c.kind)
		outcome := "attempt 1"
		if c.timesOut() {
			delay := arrivals[c].Sub(c.started)
			if delay < l.timeout-500*time.Millisecond || delay > l.timeout+15*time.Second {
				t.Errorf("%s: recovered %v after the lost start", name, delay)
			}
			outcome = fmt.Sprintf("attempt 2 after %.1fs", delay.Seconds())
		} else {
			want = strings.NewReplacer("WorkflowTaskTimedOut:StartToClose WorkflowTaskScheduled WorkflowTaskStarted ", "", "Started:2:StartToClose", "Started:1").Replace(want)
		}
		events, err := l.events(ctx, c.lostStart)
		check(err)
		if events != want {
			t.Errorf("%s: events\n%s\nwant\n%s", name, events, want)
		}
		var starts, calls []string
		repeats := 0
		for index, call := range relay.calls[c.queue] {
			if fields := strings.Fields(call); strings.HasPrefix(fields[1], "Record") {
				starts = append(starts, fields[0]+" "+fields[2])
			}
			repeats++
			if index+1 == len(relay.calls[c.queue]) || relay.calls[c.queue][index+1] != call {
				calls = append(calls, fmt.Sprintf("%s x%d", call, repeats))
				repeats = 0
			}
		}
		if want := c.wantedStarts(); !slices.Equal(starts, want) {
			t.Errorf("%s: History answered %v, want %v", name, starts, want)
		}
		rows, err := storedTasks(ctx, c.queue)
		check(err)
		t.Logf("RESULT %s-%s-%s %s %q rows=%s calls=%q", victim, successor, survivor, name, outcome, rows, calls)
	}
	for service, pid := range original {
		if service != "matching" && servers.PIDs()[service] != pid {
			t.Errorf("peer changed: %s", service)
		}
	}
}

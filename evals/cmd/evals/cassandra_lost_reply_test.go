package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	ms "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
)

// Matching tells the others that it is here, where the relay is.
const relayHost = "127.0.0.2"

type relayCodec struct{}

func (relayCodec) Name() string { return "proto" }
func (relayCodec) Marshal(value any) ([]byte, error) {
	return *value.(*[]byte), nil
}
func (relayCodec) Unmarshal(data []byte, value any) error {
	*value.(*[]byte) = slices.Clone(data)
	return nil
}

// matchingRelay passes calls on to Matching. It cuts the connection of the
// caller instead of giving it the first successful reply to an armed request.
type matchingRelay struct {
	lock  sync.Mutex
	conns map[string]net.Conn
	armed map[string]*lostAdd
}

type lostAdd struct {
	replies  int
	cut      time.Time
	repeated chan struct{} // closed after the reply to the second request
}

type relayListener struct {
	net.Listener
	relay *matchingRelay
}

func (l relayListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.relay.lock.Lock()
		l.relay.conns[conn.RemoteAddr().String()] = conn
		l.relay.lock.Unlock()
	}
	return conn, err
}

// addedTask returns the key of a task that History adds, and not those that
// Matching forwards from one partition to another.
func addedTask(method string, request []byte) string {
	switch method {
	case "AddWorkflowTask":
		var add ms.AddWorkflowTaskRequest
		if proto.Unmarshal(request, &add) == nil && add.ForwardInfo == nil {
			return fmt.Sprintf("%s %s %d", method, add.GetExecution().GetWorkflowId(), add.ScheduledEventId)
		}
	case "AddActivityTask":
		var add ms.AddActivityTaskRequest
		if proto.Unmarshal(request, &add) == nil && add.ForwardInfo == nil {
			return fmt.Sprintf("%s %s %d", method, add.GetExecution().GetWorkflowId(), add.ScheduledEventId)
		}
	}
	return ""
}

func (r *matchingRelay) arm(key string) *lostAdd {
	r.lock.Lock()
	defer r.lock.Unlock()
	lost := &lostAdd{repeated: make(chan struct{})}
	r.armed[key] = lost
	return lost
}

// answered notes a reply of Matching, and reports whether it must be lost.
func (r *matchingRelay) answered(key, caller string) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	lost := r.armed[key]
	if lost == nil {
		return false
	}
	lost.replies++
	switch lost.replies {
	case 1:
		lost.cut = time.Now()
		r.conns[caller].Close()
		return true
	case 2:
		close(lost.repeated)
	}
	return false
}

func startMatchingRelay(t *testing.T) *matchingRelay {
	t.Helper()
	r := &matchingRelay{conns: map[string]net.Conn{}, armed: map[string]*lostAdd{}}
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(relayCodec{}), grpc.MaxCallRecvMsgSize(64<<20), grpc.MaxCallSendMsgSize(64<<20)),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.5, MaxDelay: 500 * time.Millisecond}, MinConnectTimeout: time.Second}))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	listener, err := net.Listen("tcp", relayHost+":7235")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.ForceServerCodec(relayCodec{}), grpc.MaxRecvMsgSize(64<<20), grpc.MaxSendMsgSize(64<<20),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: time.Millisecond, PermitWithoutStream: true}),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			method, _ := grpc.MethodFromServerStream(stream)
			ctx := stream.Context()
			var request, reply []byte
			if err := stream.RecvMsg(&request); err != nil {
				return err
			}
			incoming, _ := metadata.FromIncomingContext(ctx)
			var header, trailer metadata.MD
			err := conn.Invoke(metadata.NewOutgoingContext(ctx, incoming.Copy()), method, &request, &reply, grpc.Header(&header), grpc.Trailer(&trailer))
			key := addedTask(method[strings.LastIndex(method, "/")+1:], request)
			if caller, ok := peer.FromContext(ctx); ok && err == nil && key != "" && r.answered(key, caller.Addr.String()) {
				return errors.New("the connection is cut")
			}
			_ = stream.SetHeader(header)
			stream.SetTrailer(trailer)
			if err != nil {
				return err
			}
			return stream.SendMsg(&reply)
		}))
	go func() { _ = server.Serve(relayListener{listener, r}) }()
	t.Cleanup(server.Stop)

	// The membership of Matching needs no more than its bytes.
	members, err := net.Listen("tcp", fmt.Sprint(relayHost, ":", matchingMember))
	require.NoError(t, err)
	t.Cleanup(func() { members.Close() })
	go func() {
		for {
			from, err := members.Accept()
			if err != nil {
				return
			}
			go func() {
				defer from.Close()
				to, err := net.Dial("tcp", fmt.Sprint("127.0.0.1:", matchingMember))
				if err != nil {
					return
				}
				defer to.Close()
				go func() {
					_, _ = io.Copy(to, from)
					to.Close()
				}()
				_, _ = io.Copy(from, to)
			}()
		}
	}()
	return r
}

func lostReplyWorkflow(ctx workflow.Context) error {
	err := workflow.SetUpdateHandler(ctx, "poke", func(workflow.Context) (string, error) { return "poked", nil })
	if err != nil {
		return err
	}
	activities := workflow.WithTaskQueue(startupActivityOptions(ctx), workflow.GetInfo(ctx).TaskQueueName+"-activities")
	for range 2 {
		if err := workflow.ExecuteActivity(activities, "count").Get(ctx, nil); err != nil {
			return err
		}
	}
	workflow.GetSignalChannel(ctx, "finish").Receive(ctx, nil)
	return nil
}

// Matching takes a task and History does not hear of it, because the connection
// between them breaks. History has to add a task again that no worker has yet,
// and the worker must see one task. Go alone leaves the same events.
//
// If a worker has the task already, Go and Rust differ unnoticed: for an
// activity Go adds the task again, which Matching then drops, and Rust does not.
func TestCassandraLostMatchingReply(t *testing.T) {
	history, matching := os.Getenv("HISTORY"), os.Getenv("MATCHING")
	if os.Getenv("GITHUB_ACTIONS") != "true" || history == "" {
		t.Skip("requires disposable Actions services")
	}
	// The context of the test ends before its servers are stopped.
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	t.Cleanup(cancel)
	r := startCombined(t, ctx)
	relay := startMatchingRelay(t)

	plain := r.c.config
	configuration, err := os.ReadFile(plain)
	require.NoError(t, err)
	const address = `broadcastAddress: "{{ default "" (env "TEMPORAL_BROADCAST_ADDRESS") }}"`
	require.Equal(t, 1, strings.Count(string(configuration), address))
	r.c.config = strings.TrimSuffix(plain, ".yaml") + "-matching.yaml"
	require.NoError(t, os.WriteFile(r.c.config, []byte(strings.Replace(string(configuration), address, `broadcastAddress: "`+relayHost+`"`, 1)), 0600))
	r.launch(matching + ":matching")
	r.c.config = plain
	// deploy stops what runs, so nothing may run when it is called.
	running := r.c.peers
	r.c.peers = nil
	cassandraDeployments["callers"] = []string{history + ":history", "go:frontend"}
	deployed := func() {
		defer func() { r.c.peers = append(running, r.c.peers...) }()
		r.deploy("callers")
	}
	deployed()

	sdk, err := client.NewLazyClient(client.Options{HostPort: r.c.address, Namespace: "startup"})
	require.NoError(t, err)
	defer sdk.Close()
	const id = "lost-reply"
	// The events of each task are in the list below.
	lostStart := relay.arm("AddWorkflowTask " + id + " 2")
	lostActivity := relay.arm("AddActivityTask " + id + " 5")
	lostRunning := relay.arm("AddActivityTask " + id + " 11")
	lostUpdate := relay.arm("AddWorkflowTask " + id + " 17")
	row := fmt.Sprintf("| %s | %s |", history, matching)
	repeated := func(name string, lost *lostAdd) {
		t.Helper()
		select {
		case <-lost.repeated:
		case <-time.After(time.Minute):
			t.Fatalf("History did not repeat the task of the %s", name)
		}
		relay.lock.Lock()
		defer relay.lock.Unlock()
		t.Logf("%s: %d requests", name, lost.replies)
		row += fmt.Sprintf(" %d |", lost.replies)
	}
	run, err := sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowTaskTimeout: time.Minute}, lostReplyWorkflow)
	require.NoError(t, err)
	// Nobody polls yet, so that Matching stores both tasks.
	repeated("start", lostStart)
	w := worker.New(sdk, id, worker.Options{DisableEagerActivities: true})
	w.RegisterWorkflow(lostReplyWorkflow)
	require.NoError(t, w.Start())
	defer w.Stop()
	repeated("activity", lostActivity)
	var ran atomic.Int32
	activities := worker.New(sdk, id+"-activities", worker.Options{DisableWorkflowWorker: true})
	activities.RegisterActivityWithOptions(func(ctx context.Context) error {
		ran.Add(1)
		// A second task would arrive while the first one runs.
		select {
		case <-time.After(5 * time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, activity.RegisterOptions{Name: "count"})
	require.NoError(t, activities.Start())
	defer activities.Stop()
	events := func(ctx context.Context) (found []string, err error) {
		iter := sdk.GetWorkflowHistory(ctx, id, run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for iter.HasNext() {
			event, err := iter.Next()
			if err != nil {
				return nil, err
			}
			found = append(found, event.GetEventType().String())
		}
		return found, nil
	}
	want := []string{"WorkflowExecutionStarted",
		"WorkflowTaskScheduled", "WorkflowTaskStarted", "WorkflowTaskCompleted",
		"ActivityTaskScheduled", "ActivityTaskStarted", "ActivityTaskCompleted",
		"WorkflowTaskScheduled", "WorkflowTaskStarted", "WorkflowTaskCompleted",
		"ActivityTaskScheduled", "ActivityTaskStarted", "ActivityTaskCompleted",
		"WorkflowTaskScheduled", "WorkflowTaskStarted", "WorkflowTaskCompleted"}
	require.NoError(t, awaitRestoreFor(ctx, 2*time.Minute, "workflow waits", func(ctx context.Context) error {
		found, err := events(ctx)
		if err == nil && !slices.Equal(want, found) {
			err = fmt.Errorf("still has %v", found)
		}
		return err
	}))
	began := time.Now()
	attempt, done := context.WithTimeout(ctx, 30*time.Second)
	defer done()
	update, err := sdk.UpdateWorkflow(attempt, client.UpdateWorkflowOptions{WorkflowID: id, RunID: run.GetRunID(), UpdateID: "poke", UpdateName: "poke", WaitForStage: client.WorkflowUpdateStageCompleted})
	require.NoError(t, err)
	var answer string
	require.NoError(t, update.Get(attempt, &answer))
	require.Equal(t, "poked", answer)
	updated := time.Since(began)

	repeated("update", lostUpdate)
	relay.lock.Lock()
	whileRunning := lostRunning.replies
	relay.lock.Unlock()
	require.Equal(t, map[string]int{"go": 2, "rust": 1}[history], whileRunning, "requests for the running activity")
	row += fmt.Sprintf(" %d |", whileRunning)
	require.NoError(t, sdk.SignalWorkflow(ctx, id, run.GetRunID(), "finish", nil))
	closing, closed := context.WithTimeout(ctx, time.Minute)
	defer closed()
	require.NoError(t, run.Get(closing, nil))
	want = append(want, "WorkflowTaskScheduled", "WorkflowTaskStarted", "WorkflowTaskCompleted",
		"WorkflowExecutionUpdateAccepted", "WorkflowExecutionUpdateCompleted",
		"WorkflowExecutionSignaled", "WorkflowTaskScheduled", "WorkflowTaskStarted", "WorkflowTaskCompleted", "WorkflowExecutionCompleted")
	found, err := events(ctx)
	require.NoError(t, err)
	require.Equal(t, want, found)
	require.EqualValues(t, 2, ran.Load(), "an activity ran again")
	// Later tasks still arrive.
	r.served(time.Now())
	summarize(t, "| History | Matching | Requests for the start | For the activity | For the update | For the running activity | Update took |", row+fmt.Sprintf(" %.1f s |", updated.Seconds()))
}

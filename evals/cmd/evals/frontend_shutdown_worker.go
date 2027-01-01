package main

import (
	"context"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	sdk "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	sessionpb "go.temporal.io/api/session/v1"
	queue "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func shutdownWorkerPair(ctx context.Context, ns string, goAPI wf.WorkflowServiceClient, restart func(func(int) error) error) error {
	conn, err := grpc.NewClient("passthrough:///"+signalRustAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	apis := []wf.WorkflowServiceClient{goAPI, wf.NewWorkflowServiceClient(conn)}
	address := []string{cluster.FrontendAddress, signalRustAddress}
	var previous []*wf.ShutdownWorkerRequest
	for round := range 2 {
		for _, namespace := range []string{"", "absent-" + uuid.NewString()} {
			want := codes.NotFound
			if namespace == "" {
				want = codes.InvalidArgument
			}
			req := &wf.ShutdownWorkerRequest{Namespace: namespace, StickyTaskQueue: uuid.NewString()}
			_, left := apis[0].ShutdownWorker(ctx, req)
			_, right := apis[1].ShutdownWorker(ctx, req)
			if status.Code(left) != want || !proto.Equal(status.Convert(left).Proto(), status.Convert(right).Proto()) {
				return fmt.Errorf("shutdown namespace %q Go=%v Rust=%v", namespace, left, right)
			}
		}
		for side, api := range apis {
			peer := apis[1-side]
			if err := shutdownPolls(ctx, ns, api, peer, round == 1, 1); err != nil {
				return fmt.Errorf("shutdown round=%d side=%d: %w", round, side, err)
			}
			name := "sdk-stop-" + uuid.NewString()
			if round == 1 {
				name = previous[side].TaskQueue
				if err := shutdownOK(ctx, api, previous[side]); err != nil {
					return err
				}
			}
			stopped, err := sdkStopWorker(ctx, ns, name, address[side])
			if err != nil {
				return err
			}
			if round == 1 && stopped.WorkerInstanceKey == previous[side].WorkerInstanceKey {
				return fmt.Errorf("replacement reused worker key")
			}
			for _, listener := range []wf.WorkflowServiceClient{peer, api} {
				if err := shutdownOK(ctx, listener, stopped); err != nil {
					return err
				}
			}
			previous = append(previous, stopped)
			fmt.Printf("ShutdownWorker verified round=%d side=%d session=%t key=%s queue=%s\n", round, side, round == 1, stopped.WorkerInstanceKey, name)
		}
		if round == 0 {
			if err := restart(func(survivor int) error {
				return shutdownOK(ctx, apis[survivor], previous[1-survivor])
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func shutdownOK(ctx context.Context, api wf.WorkflowServiceClient, req *wf.ShutdownWorkerRequest) error {
	call, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	resp, err := api.ShutdownWorker(call, req)
	if err != nil || !proto.Equal(resp, &wf.ShutdownWorkerResponse{}) {
		return fmt.Errorf("shutdown %s: %v %v", req.WorkerInstanceKey, resp, err)
	}
	return nil
}

// Stop logs RPC errors without returning them. Observe the real SDK request and
// outcome before replaying the exact request through the public clients.
func sdkStopWorker(ctx context.Context, ns, name, addr string) (*wf.ShutdownWorkerRequest, error) {
	type observed struct {
		req *wf.ShutdownWorkerRequest
		err error
	}
	stopped := make(chan observed, 1)
	observe := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoke(ctx, method, req, reply, cc, opts...)
		if r, ok := req.(*wf.ShutdownWorkerRequest); ok && r.TaskQueue == name {
			select {
			case stopped <- observed{proto.CloneOf(r), err}:
			default:
			}
		}
		return err
	}
	opts := client.Options{HostPort: addr, Namespace: ns, Identity: "shutdown-" + uuid.NewString()}
	opts.ConnectionOptions.DialOptions = []grpc.DialOption{grpc.WithChainUnaryInterceptor(observe)}
	c, err := client.DialContext(ctx, opts)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	w := worker.New(c, name, worker.Options{DisableRegistrationAliasing: true})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context, input string) (string, error) {
		return input, nil
	}, workflow.RegisterOptions{Name: "ShutdownEcho"})
	if err := w.Start(); err != nil {
		return nil, err
	}
	call, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	id := uuid.NewString()
	run, err := c.ExecuteWorkflow(call, client.StartWorkflowOptions{ID: id, TaskQueue: name}, "ShutdownEcho", id)
	var result string
	if err == nil {
		err = run.Get(call, &result)
	}
	w.Stop()
	if err != nil || result != id {
		return nil, fmt.Errorf("worker echo %q expected %q: %v", result, id, err)
	}
	select {
	case data := <-stopped:
		r := data.req
		if data.err != nil || r.Namespace != ns || r.Identity != opts.Identity || r.WorkerInstanceKey == "" || r.StickyTaskQueue == "" || r.Reason != "graceful shutdown" {
			return nil, fmt.Errorf("SDK shutdown identity=%q sticky=%q key=%q: %v", r.Identity, r.StickyTaskQueue, r.WorkerInstanceKey, data.err)
		}
		return r, nil
	case <-call.Done():
		return nil, fmt.Errorf("missing SDK shutdown: %w", call.Err())
	}
}

func shutdownPolls(ctx context.Context, ns string, api, peer wf.WorkflowServiceClient, session bool, partitions int) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	key, name := uuid.NewString(), "shutdown-"+uuid.NewString()
	q := &queue.TaskQueue{Name: name}
	beat := &workerpb.WorkerHeartbeat{WorkerInstanceKey: key, WorkerIdentity: key, TaskQueue: name, Status: enums.WORKER_STATUS_RUNNING}
	if session {
		beat.SessionOptions = &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_MultiSession{MultiSession: &sessionpb.MultiSessionOptions{}}}
	}
	if _, err := peer.RecordWorkerHeartbeat(ctx, &wf.RecordWorkerHeartbeatRequest{Namespace: ns, Identity: key, WorkerHeartbeat: []*workerpb.WorkerHeartbeat{beat}}); err != nil {
		return err
	}
	lookup := &wf.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: key}
	info, err := api.DescribeWorker(ctx, lookup)
	if err != nil || info.GetWorkerInfo().GetWorkerHeartbeat().GetWorkerInstanceKey() != key {
		return fmt.Errorf("missing running worker: %v", err)
	}
	poll := func(kind enums.TaskQueueType) error {
		var token []byte
		var err error
		if kind == enums.TASK_QUEUE_TYPE_WORKFLOW {
			var r *wf.PollWorkflowTaskQueueResponse
			r, err = peer.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, Identity: key, WorkerInstanceKey: key, TaskQueue: q})
			token = r.GetTaskToken()
		} else {
			var r *wf.PollActivityTaskQueueResponse
			r, err = peer.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: ns, Identity: key, WorkerInstanceKey: key, TaskQueue: q})
			token = r.GetTaskToken()
		}
		if err != nil || len(token) != 0 {
			return fmt.Errorf("poll %v token length %d: %v", kind, len(token), err)
		}
		return nil
	}
	kinds := []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY}
	polls := kinds
	if partitions == 2 {
		// Let the public clients balance concurrent polls. Require actual
		// registration on both physical partitions before issuing shutdown.
		polls = nil
		for range 16 {
			polls = append(polls, kinds...)
		}
	}
	done := make(chan error, len(polls))
	startPolls := func() {
		for _, kind := range polls {
			go func() { done <- poll(kind) }()
		}
	}
	registered := func(call context.Context, present, aggregate bool) error {
		for _, kind := range kinds {
			if partitions == 2 {
				view, err := readQueueSnapshot(call, api, ns, name, kind)
				if err != nil {
					return err
				}
				for i, local := range view.local {
					if local[key] != present || aggregate && view.pollers[key] != present {
						return fmt.Errorf("%v partition=%d local=%v aggregate=%v expected=%t", kind, i, local, view.pollers, present)
					}
				}
				continue
			}
			desc, err := api.DescribeTaskQueue(call, &wf.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: q, TaskQueueType: kind})
			if err != nil {
				return err
			}
			if present && (len(desc.Pollers) != 1 || desc.Pollers[0].Identity != key) || !present && len(desc.Pollers) != 0 {
				return fmt.Errorf("%v pollers=%v expected present=%t", kind, desc.Pollers, present)
			}
		}
		return nil
	}
	startPolls()
	if err := awaitRestoreFor(ctx, 20*time.Second, "ShutdownWorker polls registered", func(call context.Context) error { return registered(call, true, true) }); err != nil {
		return err
	}
	// Both commands are stubs in pinned Go. Exercise them on a registered
	// instance while real polls are outstanding, before the shutdown call.
	selector := &common.WorkerSelector{Selector: &common.WorkerSelector_WorkerInstanceKey{WorkerInstanceKey: key}}
	for _, listener := range []wf.WorkflowServiceClient{api, peer} {
		_, fetch := listener.FetchWorkerConfig(ctx, &wf.FetchWorkerConfigRequest{Namespace: ns, Identity: key, Selector: selector})
		update := &wf.UpdateWorkerConfigRequest{Namespace: ns, Identity: key, Selector: selector}
		_, missing := listener.UpdateWorkerConfig(ctx, update)
		update.WorkerConfig = &sdk.WorkerConfig{WorkflowCacheSize: 37}
		_, set := listener.UpdateWorkerConfig(ctx, update)
		for _, check := range []struct{ got, want error }{
			{fetch, serviceerror.NewUnimplemented("FetchWorkerConfig command is not enabled.")},
			{missing, serviceerror.NewInvalidArgument("WorkerConfig is not set")},
			{set, serviceerror.NewUnimplemented("UpdateWorkerConfig command is not enabled.")},
		} {
			if check.got == nil || !proto.Equal(status.Convert(check.got).Proto(), serviceerror.ToStatus(check.want).Proto()) {
				return fmt.Errorf("worker config returned %v, expected %v", check.got, check.want)
			}
		}
		after, err := listener.DescribeWorker(ctx, lookup)
		if err != nil || !proto.Equal(info.GetWorkerInfo().GetWorkerHeartbeat(), after.GetWorkerInfo().GetWorkerHeartbeat()) {
			return fmt.Errorf("worker changed after rejected commands: %v", err)
		}
	}
	if err := registered(ctx, true, true); err != nil {
		return err
	}
	select {
	case err := <-done:
		return fmt.Errorf("poll finished before shutdown: %v", err)
	default:
	}
	beat.Status = enums.WORKER_STATUS_SHUTDOWN
	req := &wf.ShutdownWorkerRequest{Namespace: ns, Identity: key, WorkerInstanceKey: key, TaskQueue: name, StickyTaskQueue: uuid.NewString(), Reason: "isolated shutdown", WorkerHeartbeat: beat}
	if session {
		req.TaskQueueTypes = kinds
	}
	for attempt, listener := range []wf.WorkflowServiceClient{api, peer, api} {
		if err := shutdownOK(ctx, listener, req); err != nil {
			return err
		}
		if attempt == 2 {
			continue
		}
		if attempt == 1 {
			startPolls()
		}
		deadline := time.After(10 * time.Second)
		for range polls {
			select {
			case err := <-done:
				if err != nil {
					return err
				}
			case <-deadline:
				return fmt.Errorf("poll not released attempt=%d", attempt)
			}
		}
		if err := registered(ctx, false, false); err != nil {
			return err
		}
		if _, err := peer.DescribeWorker(ctx, lookup); status.Code(err) != codes.NotFound {
			return fmt.Errorf("expected worker eviction: %v", err)
		}
		if partitions == 2 {
			// The enhanced response can cache pollers for five seconds.
			if err := awaitRestoreFor(ctx, 15*time.Second, "ShutdownWorker aggregate cleared", func(call context.Context) error { return registered(call, false, true) }); err != nil {
				return err
			}
		}
	}
	return nil
}

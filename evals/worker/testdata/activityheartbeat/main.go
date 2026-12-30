// The Go SDK counterpart of rust/crates/temporal-workflow/tests/activity_heartbeat.rs:
// what becomes of a heartbeat when the activity ends or the server refuses one.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fake struct {
	workflowservice.UnimplementedWorkflowServiceServer
	name    string
	mu      sync.Mutex
	polled  bool
	retries int
	events  []string
}

func (f *fake) add(event string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, event)
}

func (f *fake) waitFor(event string) {
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		f.mu.Lock()
		found := slices.Contains(f.events, event)
		f.mu.Unlock()
		if found {
			return
		}
		if time.Now().After(deadline) {
			panic("no " + event)
		}
	}
}

func (f *fake) GetSystemInfo(context.Context, *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{}, nil
}

func (f *fake) DescribeNamespace(context.Context, *workflowservice.DescribeNamespaceRequest) (*workflowservice.DescribeNamespaceResponse, error) {
	return &workflowservice.DescribeNamespaceResponse{}, nil
}

func (f *fake) ShutdownWorker(context.Context, *workflowservice.ShutdownWorkerRequest) (*workflowservice.ShutdownWorkerResponse, error) {
	return &workflowservice.ShutdownWorkerResponse{}, nil
}

func (f *fake) PollActivityTaskQueue(ctx context.Context, _ *workflowservice.PollActivityTaskQueueRequest) (*workflowservice.PollActivityTaskQueueResponse, error) {
	f.mu.Lock()
	first := !f.polled
	f.polled = true
	f.mu.Unlock()
	if !first {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	heartbeat := time.Second
	if f.name == "refusal" || f.name == "retry-failure" {
		heartbeat = 5 * time.Second
	} else if strings.HasPrefix(f.name, "stop-") || strings.HasPrefix(f.name, "grace-") {
		heartbeat = 10 * time.Second
	}
	now := timestamppb.Now()
	return &workflowservice.PollActivityTaskQueueResponse{
		TaskToken:                   []byte("token"),
		WorkflowNamespace:           "test",
		WorkflowType:                &commonpb.WorkflowType{Name: "workflow"},
		WorkflowExecution:           &commonpb.WorkflowExecution{WorkflowId: "id", RunId: "run"},
		ActivityType:                &commonpb.ActivityType{Name: "probe"},
		ActivityId:                  "5",
		Attempt:                     1,
		ScheduledTime:               now,
		StartedTime:                 now,
		CurrentAttemptScheduledTime: now,
		ScheduleToCloseTimeout:      durationpb.New(time.Minute),
		StartToCloseTimeout:         durationpb.New(time.Minute),
		HeartbeatTimeout:            durationpb.New(heartbeat),
	}, nil
}

func (f *fake) RecordActivityTaskHeartbeat(ctx context.Context, request *workflowservice.RecordActivityTaskHeartbeatRequest) (*workflowservice.RecordActivityTaskHeartbeatResponse, error) {
	var number int
	if err := converter.GetDefaultDataConverter().FromPayloads(request.Details, &number); err != nil {
		panic(err)
	}
	if f.name == "gone" {
		f.add("refused 1")
		return nil, status.Error(codes.NotFound, "eval")
	}
	if f.name == "refusal" && number == 1 {
		f.add("refused 1")
		return nil, status.Error(codes.FailedPrecondition, "eval")
	}
	if f.name == "retry-failure" && number == 2 {
		f.mu.Lock()
		f.retries++
		attempt := f.retries
		f.mu.Unlock()
		if attempt <= 5 {
			f.add("unavailable 2")
			return nil, status.Error(codes.Unavailable, "eval")
		}
	}
	if f.name == "outage" && number == 1 {
		return nil, status.Error(codes.Unavailable, "eval")
	}
	slow := map[string]int{"first-failure": 1, "first-completion": 1, "silence": 1, "stop-sent": 1, "failure": 2, "completion": 2}[f.name]
	delay := 300 * time.Millisecond
	if f.name == "silence" || f.name == "stop-sent" {
		delay = 5 * time.Second
	}
	if number == slow {
		f.add(fmt.Sprintf("arrived %d", number))
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}
	f.add(fmt.Sprintf("stored %d", number))
	return &workflowservice.RecordActivityTaskHeartbeatResponse{}, nil
}

func (f *fake) RespondActivityTaskCompleted(context.Context, *workflowservice.RespondActivityTaskCompletedRequest) (*workflowservice.RespondActivityTaskCompletedResponse, error) {
	f.add("ended completed")
	return &workflowservice.RespondActivityTaskCompletedResponse{}, nil
}

func (f *fake) RespondActivityTaskFailed(context.Context, *workflowservice.RespondActivityTaskFailedRequest) (*workflowservice.RespondActivityTaskFailedResponse, error) {
	f.add("ended failed")
	return &workflowservice.RespondActivityTaskFailedResponse{}, nil
}

func (f *fake) probe(ctx context.Context) error {
	start := time.Now()
	activity.RecordHeartbeat(ctx, 1)
	if f.name == "silence" || f.name == "outage" {
		// A call may take a second.
		time.Sleep(1500*time.Millisecond - time.Since(start))
		f.add(fmt.Sprintf("canceled %t", ctx.Err() != nil))
		activity.RecordHeartbeat(ctx, 2)
		f.waitFor("stored 2")
		return nil
	}
	if f.name == "grace-held" {
		f.waitFor("stored 1")
		activity.RecordHeartbeat(ctx, 2)
		start = time.Now()
		f.add("held 2")
		f.waitFor("stored 2")
		activity.RecordHeartbeat(ctx, 3)
		f.waitFor("stored 3")
		f.add(fmt.Sprintf("prompt %t", time.Since(start) < 3*time.Second))
		return nil
	}
	if f.name == "gone" || f.name == "grace-expired" || strings.HasPrefix(f.name, "stop-") {
		if f.name == "stop-held" || f.name == "grace-expired" {
			f.waitFor("stored 1")
			activity.RecordHeartbeat(ctx, 2)
			f.add("held 2")
		}
		<-ctx.Done()
		if f.name == "gone" {
			f.add("canceled")
		}
		return ctx.Err()
	}
	if f.name == "refusal" {
		f.waitFor("refused 1")
		start = time.Now()
		activity.RecordHeartbeat(ctx, 2)
		f.waitFor("stored 2")
		f.add(fmt.Sprintf("prompt %t", time.Since(start) < 2*time.Second))
		return nil
	}
	if strings.HasPrefix(f.name, "first-") {
		f.waitFor("arrived 1")
		if f.name == "first-failure" {
			return errors.New("eval")
		}
		return nil
	}
	f.waitFor("stored 1")
	activity.RecordHeartbeat(ctx, 2)
	if f.name == "failure" || f.name == "completion" {
		f.waitFor("arrived 2")
	}
	if strings.HasSuffix(f.name, "failure") {
		return errors.New("eval")
	}
	return nil
}

func main() {
	names := []string{"first-failure", "first-completion", "failure", "completion", "buffered-failure", "retry-failure", "buffered-completion", "refusal", "silence", "outage", "gone", "stop-sent", "grace-held", "grace-expired"}
	for range 20 {
		// The SDK sends what it held back and cancels that at the same time.
		names = append(names, "stop-held")
	}
	for _, name := range names {
		f := &fake{name: name}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			panic(err)
		}
		server := grpc.NewServer()
		workflowservice.RegisterWorkflowServiceServer(server, f)
		go func() { _ = server.Serve(listener) }()
		cli, err := client.Dial(client.Options{HostPort: listener.Addr().String(), Namespace: "test"})
		if err != nil {
			panic(err)
		}
		grace := map[string]time.Duration{"grace-held": 5 * time.Second, "grace-expired": time.Second}[name]
		w := worker.New(cli, "queue", worker.Options{DisableWorkflowWorker: true, WorkerStopTimeout: grace})
		w.RegisterActivityWithOptions(f.probe, activity.RegisterOptions{Name: "probe"})
		if err := w.Start(); err != nil {
			panic(err)
		}
		end := "ended completed"
		if strings.HasSuffix(name, "failure") || strings.HasPrefix(name, "stop-") || name == "gone" || name == "grace-expired" {
			end = "ended failed"
		}
		switch name {
		case "stop-sent":
			f.waitFor("arrived 1")
			w.Stop()
		case "stop-held", "grace-held", "grace-expired":
			f.waitFor("held 2")
			w.Stop()
		}
		f.waitFor(end)
		w.Stop()
		cli.Close()
		server.Stop()
		fmt.Printf("heartbeat %s: %s\n", name, strings.Join(f.events, ", "))
	}
}

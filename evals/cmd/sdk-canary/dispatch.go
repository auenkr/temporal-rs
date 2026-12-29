package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	enum "go.temporal.io/api/enums/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

func appDefaults() bool { return os.Getenv("CANARY_APP_DEFAULTS") == "true" }

// Correlate responses with callbacks without saving task tokens.
func fingerprint(token []byte) string {
	if len(token) == 0 {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(token))
}

func dispatchRecord(row map[string]any) {
	row["pid"] = os.Getpid()
	path := filepath.Join(os.Args[2], "application", "dispatch.jsonl")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		panic(err)
	}
	if err := json.NewEncoder(f).Encode(row); err != nil {
		panic(err)
	}
	if err := f.Close(); err != nil {
		panic(err)
	}
}

func workflowDelivery(task *api.PollWorkflowTaskQueueResponse, path, queue string) {
	if len(task.GetTaskToken()) == 0 {
		return
	}
	dispatchRecord(map[string]any{
		"kind": "workflow", "path": path, "queue": queue, "query": task.GetQuery() != nil,
		"run": task.GetWorkflowExecution().GetRunId(), "token": fingerprint(task.TaskToken),
	})
}

func activityDelivery(task *api.PollActivityTaskQueueResponse, path, source string) {
	if len(task.GetTaskToken()) == 0 {
		return
	}
	dispatchRecord(map[string]any{
		"kind": "activity", "path": path, "source": source, "token": fingerprint(task.TaskToken),
		"run": task.GetWorkflowExecution().GetRunId(), "id": task.GetActivityId(), "attempt": task.GetAttempt(),
	})
}

func traceDispatch(opts *client.Options) {
	intercept := func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
		if err := invoke(ctx, method, req, reply, conn, options...); err != nil {
			return err
		}
		switch r := req.(type) {
		case *api.PollWorkflowTaskQueueRequest:
			queue := r.GetTaskQueue()
			path := "normal"
			if queue.GetKind() == enum.TASK_QUEUE_KIND_STICKY {
				path = "sticky"
			}
			workflowDelivery(reply.(*api.PollWorkflowTaskQueueResponse), path, queue.GetName())
		case *api.PollActivityTaskQueueRequest:
			activityDelivery(reply.(*api.PollActivityTaskQueueResponse), "poll", r.GetTaskQueue().GetName())
		case *api.RespondWorkflowTaskCompletedRequest:
			response := reply.(*api.RespondWorkflowTaskCompletedResponse)
			token := fingerprint(r.GetTaskToken())
			schedules := map[string]bool{}
			for _, cmd := range r.GetCommands() {
				if a := cmd.GetScheduleActivityTaskCommandAttributes(); a != nil {
					schedules[a.GetActivityId()] = a.GetRequestEagerExecution()
				}
			}
			dispatchRecord(map[string]any{
				"kind": "completion", "token": token, "schedules": schedules,
				"sticky": r.GetStickyAttributes().GetWorkerTaskQueue().GetName(),
			})
			workflowDelivery(response.GetWorkflowTask(), "inline", "")
			for _, task := range response.GetActivityTasks() {
				activityDelivery(task, "eager", token)
			}
		}
		return nil
	}
	opts.ConnectionOptions.DialOptions = append(opts.ConnectionOptions.DialOptions, grpc.WithChainUnaryInterceptor(intercept))
}

// Separate completion RPC observations from actual callback executions.
// Retries below the gRPC interceptor are not observable here.
func traceWindowCompletions(opts *client.Options) {
	loss := os.Getenv("CANARY_WINDOW_LOSS") == "true"
	var target string
	var mu sync.Mutex
	if loss || os.Getenv("CANARY_WINDOW_SUBMIT") == "true" {
		opts.ConnectionOptions.DialOptions = append(opts.ConnectionOptions.DialOptions, grpc.WithStatsHandler(windowTransport{}))
	}
	intercept := func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
		err := invoke(ctx, method, req, reply, conn, options...)
		if r, ok := req.(*api.RespondActivityTaskCompletedRequest); ok {
			if loss {
				token := fingerprint(r.GetTaskToken())
				mu.Lock()
				first := target == ""
				if first {
					target = token
				}
				selected := token == target
				mu.Unlock()
				if selected {
					return lostCompletion(ctx, token, first, err)
				}
			}
			dispatchRecord(map[string]any{"kind": "completion", "token": fingerprint(r.GetTaskToken()), "status": status.Code(err).String(), "at": time.Now().UnixNano()})
		}
		return err
	}
	opts.ConnectionOptions.DialOptions = append(opts.ConnectionOptions.DialOptions, grpc.WithChainUnaryInterceptor(intercept))
}

// OutPayload counts actual gRPC payload sends independently of callback
// executions and of the higher-level interceptor's completion statuses.
type windowTransport struct{}

func (windowTransport) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (windowTransport) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (windowTransport) HandleConn(context.Context, stats.ConnStats) {}

func (windowTransport) HandleRPC(_ context.Context, event stats.RPCStats) {
	out, ok := event.(*stats.OutPayload)
	if !ok {
		return
	}
	r, ok := out.Payload.(*api.RespondActivityTaskCompletedRequest)
	if !ok {
		return
	}
	token := fingerprint(r.GetTaskToken())
	dispatchRecord(map[string]any{"kind": "sent", "token": token, "at": time.Now().UnixNano()})
	if os.Getenv("CANARY_WINDOW_LOSS") == "true" {
		return
	}
	dir := filepath.Join(os.Args[2], "live")
	if _, err := os.Stat(filepath.Join(dir, "offline.json")); os.IsNotExist(err) {
		if err := os.WriteFile(filepath.Join(dir, "sent", token), nil, 0600); err != nil {
			panic(err)
		}
	}
}

// Only echo-000 can return before the refill barrier. The application never
// invokes the completion method itself. The SDK owns all subsequent attempts.
func lostCompletion(ctx context.Context, token string, first bool, err error) error {
	dir := filepath.Join(os.Args[2], "live")
	if first && err == nil {
		if e := write(dir, "ack.json", map[string]any{"token": token, "status": "OK", "at": time.Now().UnixNano()}); e != nil {
			return e
		}
		for {
			if _, e := os.Stat(filepath.Join(dir, "drop")); e == nil {
				break
			} else if !os.IsNotExist(e) {
				return e
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
		}
		err = status.Error(codes.Unavailable, "fixture lost committed completion reply")
	}
	dispatchRecord(map[string]any{"kind": "completion", "token": token, "status": status.Code(err).String(), "at": time.Now().UnixNano(), "injected": first})
	if !first && (status.Code(err) == codes.NotFound || err == nil) {
		if e := os.WriteFile(filepath.Join(dir, "retried"), nil, 0600); e != nil {
			return e
		}
	}
	return err
}

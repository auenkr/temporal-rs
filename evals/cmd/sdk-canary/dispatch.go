package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	enum "go.temporal.io/api/enums/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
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
	intercept := func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
		err := invoke(ctx, method, req, reply, conn, options...)
		if r, ok := req.(*api.RespondActivityTaskCompletedRequest); ok {
			dispatchRecord(map[string]any{"kind": "completion", "token": fingerprint(r.GetTaskToken()), "status": status.Code(err).String()})
		}
		return err
	}
	opts.ConnectionOptions.DialOptions = append(opts.ConnectionOptions.DialOptions, grpc.WithChainUnaryInterceptor(intercept))
}

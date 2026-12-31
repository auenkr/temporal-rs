package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/historyservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Transfer an exhausted running cursor, then change runs while the new owner is polling.
func prepareForwardWait(ctx context.Context, env *Env, ns string, continueAsNew bool) (func() error, error) {
	id := uuid.NewString()
	w := resetWorkflow{env: env, id: id, queue: id}
	base, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowTaskTimeout: time.Minute}, "reset")
	if err != nil {
		return nil, err
	}
	old := base.GetRunID()
	var task *workflowservice.PollWorkflowTaskQueueResponse
	boundary := 4
	if continueAsNew {
		// Start the task before saving the cursor so no intermediate signal can wake the poll.
		task, err = w.poll(ctx, old)
		boundary = 3
	} else {
		err = w.completeTask(ctx, old, false)
	}
	if err != nil {
		return nil, err
	}
	type result struct {
		history *historypb.History
		token   []byte
		err     error
	}
	read := func(ctx context.Context, run string, token []byte, filter enumspb.HistoryEventFilterType, wait bool, opts ...grpc.DialOption) result {
		// Each connection has its own trace lock, so concurrent calls need separate encoders.
		ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
		conn, err := historyConn(ctx, opts...)
		if err != nil {
			return result{err: err}
		}
		defer conn.Close()
		reply, err := historyservice.NewHistoryServiceClient(conn).GetWorkflowExecutionHistory(ctx, &historyservice.GetWorkflowExecutionHistoryRequest{
			NamespaceId: ns, Request: &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace, Execution: w.execution(run), MaximumPageSize: 100,
				NextPageToken: token, HistoryEventFilterType: filter, WaitNewEvent: wait,
			},
		})
		h := reply.GetHistory()
		if h == nil {
			h = reply.GetResponse().GetHistory()
		}
		return result{h, reply.GetResponse().GetNextPageToken(), err}
	}
	all, closeOnly := enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT
	initial := read(ctx, "", nil, all, true)
	var cursor tokenspb.HistoryContinuation
	if initial.err != nil || len(initial.history.GetEvents()) != boundary || proto.Unmarshal(initial.token, &cursor) != nil ||
		cursor.RunId != old || !cursor.IsWorkflowRunning || cursor.NextEventId != int64(boundary+1) || len(cursor.PersistenceToken) != 0 {
		return nil, fmt.Errorf("expected exhausted running cursor: %v, %v", &cursor, initial.err)
	}
	return func() error {
		limited, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		sent, done := make(closePollSent, 2), make(chan result, 2)
		var allResult, closeResult result
		for filter, dst := range map[enumspb.HistoryEventFilterType]*result{all: &allResult, closeOnly: &closeResult} {
			go func() {
				*dst = read(limited, "", initial.token, filter, true, grpc.WithStatsHandler(sent))
				done <- *dst
			}()
		}
		for range 2 {
			select {
			case <-sent:
			case early := <-done:
				return fmt.Errorf("poll ended before both sends: %v", early.err)
			case <-limited.Done():
				return limited.Err()
			}
		}
		select {
		case early := <-done:
			return fmt.Errorf("poll ended before run change: %v, %v", early.history, early.err)
		case <-time.After(500 * time.Millisecond):
		}
		start := time.Now()
		var successor string
		if continueAsNew {
			_, err := env.Client.WorkflowService().RespondWorkflowTaskCompleted(limited, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: env.Namespace, TaskToken: task.TaskToken, Identity: "reset",
				Commands: []*commandpb.Command{{
					CommandType: enumspb.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
						ContinueAsNewWorkflowExecutionCommandAttributes: &commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{WorkflowType: task.WorkflowType, TaskQueue: &taskqueuepb.TaskQueue{Name: id}},
					},
				}},
			})
			if err != nil {
				return err
			}
		} else {
			fork, err := w.reset(limited, old, uuid.NewString())
			if err != nil || fork == "" || fork == old {
				return fmt.Errorf("reset while polling: %q, %v", fork, err)
			}
			successor = fork
		}
		<-done
		<-done
		elapsed := time.Since(start)
		if elapsed >= 2*time.Second {
			return fmt.Errorf("poll did not wake before configured expiration: %s", elapsed)
		}
		closed, err := w.history(ctx, old)
		if err != nil || len(closed) != 5 {
			return fmt.Errorf("expected five original events: %v, %v", closed, err)
		}
		if continueAsNew {
			successor = closed[4].GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
			if successor == "" || successor == old || closed[3].GetWorkflowTaskCompletedEventAttributes() == nil {
				return fmt.Errorf("invalid Continue-As-New suffix: %v", closed[3:])
			}
		} else if closed[4].GetWorkflowExecutionTerminatedEventAttributes() == nil {
			return fmt.Errorf("expected terminated original: %v", closed[4])
		}
		for _, check := range []struct {
			filter enumspb.HistoryEventFilterType
			woken  result
			start  int
		}{{all, allResult, boundary}, {closeOnly, closeResult, 4}} {
			for _, got := range []result{check.woken, read(ctx, old, initial.token, check.filter, true), read(ctx, "", initial.token, check.filter, true)} {
				if got.err != nil || len(got.token) != 0 || !proto.Equal(got.history, &historypb.History{Events: closed[check.start:]}) {
					return fmt.Errorf("expected original suffix filter=%v: %v token=%d err=%v", check.filter, got.history, len(got.token), got.err)
				}
			}
		}
		wrong := read(ctx, successor, initial.token, all, true)
		if status.Code(wrong.err) != codes.InvalidArgument || status.Convert(wrong.err).Message() != "RunId in the request does not match the NextPageToken." {
			return fmt.Errorf("successor ID with original wait cursor: %v", wrong.err)
		}
		current, err := w.history(ctx, successor)
		if err != nil {
			return err
		}
		if continueAsNew {
			if len(current) != 2 || current[0].GetWorkflowExecutionStartedEventAttributes().GetContinuedExecutionRunId() != old || current[1].GetWorkflowTaskScheduledEventAttributes() == nil {
				return fmt.Errorf("invalid open successor: %v", current)
			}
		} else if len(current) != 5 || current[3].GetWorkflowTaskFailedEventAttributes() == nil {
			return fmt.Errorf("invalid reset run: %v", current)
		}
		for _, run := range []string{"", successor} {
			fresh := read(ctx, run, nil, all, false)
			if fresh.err != nil || len(fresh.token) != 0 || !proto.Equal(fresh.history, &historypb.History{Events: current}) {
				return fmt.Errorf("fresh successor read: %v, %v", fresh.history, fresh.err)
			}
		}
		if continueAsNew {
			fmt.Printf("forward continue wait all=[4,5] close=[5] replay=ok current=successor wake=%s\n", elapsed)
		} else {
			fmt.Printf("forward reset wait original=terminated replay=ok current=reset wake=%s\n", elapsed)
		}
		return nil
	}, nil
}

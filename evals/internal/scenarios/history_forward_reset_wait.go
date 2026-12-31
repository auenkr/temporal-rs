package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/historyservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Transfer an exhausted running cursor, then reset while the new owner is polling.
func prepareForwardResetWait(ctx context.Context, env *Env, ns string) (func() error, error) {
	id := uuid.NewString()
	w := resetWorkflow{env: env, id: id, queue: id}
	base, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id}, "reset")
	if err != nil {
		return nil, err
	}
	old := base.GetRunID()
	if err := w.completeTask(ctx, old, false); err != nil {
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
	if initial.err != nil || len(initial.history.GetEvents()) != 4 || proto.Unmarshal(initial.token, &cursor) != nil ||
		cursor.RunId != old || !cursor.IsWorkflowRunning || cursor.NextEventId != 5 || len(cursor.PersistenceToken) != 0 {
		return nil, fmt.Errorf("expected exhausted running cursor: %v, %v", &cursor, initial.err)
	}
	return func() error {
		limited, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		sent, done := make(closePollSent, 2), make(chan result, 2)
		for _, filter := range []enumspb.HistoryEventFilterType{all, closeOnly} {
			go func() { done <- read(limited, "", initial.token, filter, true, grpc.WithStatsHandler(sent)) }()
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
			return fmt.Errorf("poll ended before reset: %v, %v", early.history, early.err)
		case <-time.After(500 * time.Millisecond):
		}
		start := time.Now()
		fork, err := w.reset(limited, old, uuid.NewString())
		if err != nil || fork == "" || fork == old {
			return fmt.Errorf("reset while polling: %q, %v", fork, err)
		}
		woken := []result{<-done, <-done}
		elapsed := time.Since(start)
		if elapsed >= 2*time.Second {
			return fmt.Errorf("poll did not wake before configured expiration: %s", elapsed)
		}
		closed, err := w.history(ctx, old)
		if err != nil || len(closed) != 5 || closed[4].GetWorkflowExecutionTerminatedEventAttributes() == nil {
			return fmt.Errorf("expected terminated original: %v, %v", closed, err)
		}
		for _, filter := range []enumspb.HistoryEventFilterType{all, closeOnly} {
			woken = append(woken, read(ctx, old, initial.token, filter, true))
		}
		for _, got := range woken {
			if got.err != nil || len(got.token) != 0 || !proto.Equal(got.history, &historypb.History{Events: closed[4:]}) {
				return fmt.Errorf("expected original close without cursor: %v token=%d err=%v", got.history, len(got.token), got.err)
			}
		}
		wrong := read(ctx, fork, initial.token, all, true)
		if status.Code(wrong.err) != codes.InvalidArgument || status.Convert(wrong.err).Message() != "RunId in the request does not match the NextPageToken." {
			return fmt.Errorf("reset ID with original wait cursor: %v", wrong.err)
		}
		current, err := w.history(ctx, fork)
		fresh := read(ctx, "", nil, all, false)
		if err != nil || len(current) != 5 || current[3].GetWorkflowTaskFailedEventAttributes() == nil || fresh.err != nil || len(fresh.token) != 0 || !proto.Equal(fresh.history, &historypb.History{Events: current}) {
			return fmt.Errorf("fresh current run after reset: %v, %v, %v", fresh.history, fresh.err, err)
		}
		fmt.Printf("forward reset wait original=terminated replay=ok current=reset wake=%s\n", elapsed)
		return nil
	}, nil
}

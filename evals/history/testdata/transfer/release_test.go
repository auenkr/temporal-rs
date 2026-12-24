package history

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// Added to the pinned History package with go test -overlay. Each digit is
// a limiter type. Slots on the same key must still generate separate calls.
func TestReleaseLimiterReference(t *testing.T) {
	var output strings.Builder
	for _, kinds := range []string{"", "1", "11", "111", "11111", "0", "2", "9", "0121", "1112"} {
		task := &tasks.ReleaseLimiterTask{WorkflowKey: definition.NewWorkflowKey("ns", "wf", "run")}
		for i, kind := range kinds {
			task.Limiters = append(task.Limiters, &taskqueuespb.LimiterRef{
				LimiterType: enumsspb.LimiterType(kind - '0'),
				Key:         fmt.Sprintf("key-%d", i%2),
				SlotId:      fmt.Sprintf("slot-%d", i),
			})
		}
		var mu sync.Mutex
		var calls []string
		client := &testConcurrencyServiceClient{
			batch: func(ctx context.Context, req *fcpb.ConcurrencyServiceBatchRequest, _ ...grpc.CallOption) (*fcpb.ConcurrencyServiceBatchResponse, error) {
				if _, ok := ctx.Deadline(); !ok {
					t.Error("missing deadline")
				}
				data, err := proto.Marshal(req)
				if err != nil {
					t.Error(err)
				}
				mu.Lock()
				calls = append(calls, fmt.Sprintf("%x", data))
				mu.Unlock()
				if req.GetKey() == "key-1" {
					return nil, serviceerror.NewUnavailable("release failed")
				}
				return &fcpb.ConcurrencyServiceBatchResponse{}, nil
			},
		}
		executor := &transferQueueActiveTaskExecutor{concurrencyServiceClient: client}
		err := executor.processReleaseLimiterTask(context.Background(), task)
		var terminal queues.MaybeTerminalTaskError
		isTerminal := errors.As(err, &terminal) && terminal.IsTerminalTaskError()
		slices.Sort(calls)
		fmt.Fprintf(&output, "%s\t%s\t%t\t%s\n", kinds, strings.Join(calls, ","), isTerminal, strings.ReplaceAll(fmt.Sprint(err), "\n", "|"))
	}
	if err := os.WriteFile(os.Getenv("LIMITER_REFERENCE"), []byte(output.String()), 0600); err != nil {
		t.Fatal(err)
	}
}

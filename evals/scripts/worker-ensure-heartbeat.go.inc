package reclaimresources

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	ns "go.temporal.io/api/namespace/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

const transportNS = "evals-reclaim-full"
const transportID = "11111111-1111-4111-8111-111111111111"
const transportName = "EnsureNoExecutionsAdvVisibilityActivity"

type heartbeatServer struct {
	ws.UnimplementedWorkflowServiceServer
	tasks  chan *ws.PollActivityTaskQueueResponse
	failed chan *ws.RespondActivityTaskFailedRequest
	mu     sync.Mutex
	events [][]any
	last   *common.Payloads
}

func (s *heartbeatServer) record(fields ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, fields)
}
func (s *heartbeatServer) GetSystemInfo(context.Context, *ws.GetSystemInfoRequest) (*ws.GetSystemInfoResponse, error) {
	return &ws.GetSystemInfoResponse{Capabilities: &ws.GetSystemInfoResponse_Capabilities{}}, nil
}
func (s *heartbeatServer) DescribeNamespace(context.Context, *ws.DescribeNamespaceRequest) (*ws.DescribeNamespaceResponse, error) {
	return &ws.DescribeNamespaceResponse{NamespaceInfo: &ns.NamespaceInfo{Name: transportNS, Id: transportID, State: enums.NAMESPACE_STATE_REGISTERED}}, nil
}
func (s *heartbeatServer) PollActivityTaskQueue(ctx context.Context, r *ws.PollActivityTaskQueueRequest) (*ws.PollActivityTaskQueueResponse, error) {
	if r.Namespace != transportNS || r.GetTaskQueue().GetName() != primitives.DeleteNamespaceActivityTQ {
		return nil, fmt.Errorf("unexpected poll")
	}
	select {
	case task := <-s.tasks:
		return task, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (s *heartbeatServer) RecordActivityTaskHeartbeat(ctx context.Context, r *ws.RecordActivityTaskHeartbeatRequest) (*ws.RecordActivityTaskHeartbeatResponse, error) {
	token := string(r.TaskToken)
	s.record("beat", token, r.Namespace, r.Identity, string(r.GetDetails().GetPayloads()[0].Metadata["encoding"]), string(r.Details.Payloads[0].Data))
	select {
	case <-ctx.Done():
		s.record("aborted", token)
		return nil, ctx.Err()
	case <-time.After(60 * time.Millisecond):
	}
	s.mu.Lock()
	s.last = proto.Clone(r.Details).(*common.Payloads)
	s.events = append(s.events, []any{"ack", token})
	s.mu.Unlock()
	return &ws.RecordActivityTaskHeartbeatResponse{}, nil
}
func (s *heartbeatServer) RespondActivityTaskFailed(ctx context.Context, r *ws.RespondActivityTaskFailedRequest) (*ws.RespondActivityTaskFailedResponse, error) {
	app := r.GetFailure().GetApplicationFailureInfo()
	var count int
	if err := converter.GetDefaultDataConverter().FromPayloads(app.GetDetails(), &count); err != nil {
		return nil, err
	}
	s.record("failed", string(r.TaskToken), r.Namespace, r.Identity, app.GetType(), app.GetNonRetryable(), r.Failure.Message, count)
	s.failed <- r
	return &ws.RespondActivityTaskFailedResponse{}, nil
}

func TestEnsureTransport(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	for _, side := range []string{"go", "rust"} {
		t.Run(side, func(t *testing.T) {
			dir := os.Getenv("RESULTS")
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			s := &heartbeatServer{tasks: make(chan *ws.PollActivityTaskQueueResponse, 1), failed: make(chan *ws.RespondActivityTaskFailedRequest, 8)}
			ws.RegisterWorkflowServiceServer(server, s)
			go server.Serve(listener)
			defer server.Stop()
			defer func() {
				s.mu.Lock()
				defer s.mu.Unlock()
				data, err := json.Marshal(s.events)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(dir, side+".json"), data, 0600))
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			if side == "go" {
				c, err := client.Dial(client.Options{HostPort: listener.Addr().String(), Namespace: transportNS, Identity: "ensure-fixture"})
				require.NoError(t, err)
				defer c.Close()
				reader := &observedSQL{VisibilityManager: ensureManager(t)}
				w := worker.New(c, primitives.DeleteNamespaceActivityTQ, worker.Options{DisableWorkflowWorker: true, BackgroundActivityContext: headers.SetCallerType(context.Background(), headers.CallerTypePreemptable)})
				w.RegisterActivity(NewActivities(reader, log.NewNoopLogger()))
				require.NoError(t, w.Start())
				defer func() {
					w.Stop()
					require.Len(t, reader.calls, 4)
					for _, row := range reader.calls {
						require.Equal(t, int64(6), row[5])
					}
				}()
			} else {
				cmd := exec.CommandContext(ctx, os.Getenv("RUST_PROBE"), "--ignored", "--exact", "visibility::sql::ensure::heartbeat_transport", "--nocapture")
				cmd.Env = append(os.Environ(), "ENSURE_FIXTURE_PORT="+strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
				cmd.Stdout = os.Stdout
				cmd.Stderr = os.Stderr
				require.NoError(t, cmd.Start())
				defer func() {
					require.NoError(t, os.WriteFile(filepath.Join(dir, "stop-rust"), []byte("stop"), 0600))
					require.NoError(t, cmd.Wait())
				}()
			}
			dc := converter.GetDefaultDataConverter()
			for i, attempt := range []int32{7, 8, 8, 9} {
				remaining := 1
				if i == 3 {
					remaining = 9
				}
				input, err := dc.ToPayloads(transportID, transportNS, remaining)
				require.NoError(t, err)
				var previous *common.Payloads
				if i == 1 {
					s.mu.Lock()
					previous = s.last
					s.mu.Unlock()
					require.NotNil(t, previous, "attempt 7 must finish its heartbeat before failure")
				}
				if i == 2 {
					previous, err = dc.ToPayloads(7)
					require.NoError(t, err)
				}
				token := fmt.Sprintf("fixture-%d", i)
				now := timestamppb.Now()
				s.tasks <- &ws.PollActivityTaskQueueResponse{WorkflowNamespace: transportNS, TaskToken: []byte(token), ActivityId: "check",
					WorkflowExecution: &common.WorkflowExecution{WorkflowId: "evals-check", RunId: "33333333-3333-4333-8333-333333333333"},
					WorkflowType:      &common.WorkflowType{Name: "fixture"}, ActivityType: &common.ActivityType{Name: transportName}, Input: input, Attempt: attempt,
					ScheduledTime: now, StartedTime: now, CurrentAttemptScheduledTime: now, StartToCloseTimeout: durationpb.New(20 * time.Second), HeartbeatTimeout: durationpb.New(5 * time.Second), HeartbeatDetails: previous}
				select {
				case failure := <-s.failed:
					require.Equal(t, token, string(failure.TaskToken))
					require.Equal(t, []string{"ExecutionsStillExist", "NoProgress", "ExecutionsStillExist", "NotDeletedExecutionsStillExist"}[i], failure.Failure.GetApplicationFailureInfo().GetType())
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			s.mu.Lock()
			events := append([][]any(nil), s.events...)
			s.mu.Unlock()
			require.Len(t, events, 8)
			for i, kind := range []string{"beat", "ack", "failed", "failed", "beat", "ack", "failed", "failed"} {
				require.Equal(t, kind, events[i][0])
				if kind == "beat" {
					require.Equal(t, "6", events[i][5])
				}
			}
		})
	}
}

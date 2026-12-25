package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func SchedulerCompletion(original string) Scenario {
	return schedulerScenario(original, "scheduler_completion")
}

func seedSchedulerCallbacks(req *schedulerpb.CreateFromMigrationStateRequest) {
	s := req.State
	s.SchedulerState.Info.ActionCount = 6
	s.LastCompletionResult = &schedulerpb.LastCompletionResult{Success: &commonpb.Payload{Data: []byte("seed")}}
	for j := 0; j < 6; j++ {
		at := timestamppb.New(time.Now().Add(time.Duration(j-20) * time.Minute))
		s.InvokerState.BufferedStarts = append(s.InvokerState.BufferedStarts, &schedulespb.BufferedStart{
			RequestId: fmt.Sprintf("request-%d", j), WorkflowId: fmt.Sprintf("target-%d", j), RunId: uuid.NewString(), Attempt: 1, HasCallback: true, ActualTime: at, StartTime: at, OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		})
	}
}

// Construct an exact-run callback reference from the Go-owned root, and read
// both payload state and invoker state independently of each owner's cache.
func schedulerCallbackRows(ctx context.Context, ns, id string) ([]byte, *schedulerpb.InvokerState, *schedulerpb.LastCompletionResult, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", "|", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(r.run_id,'hex'),encode(r.metadata,'hex'),encode(i.data,'hex'),coalesce(encode(l.data,'hex'),'') FROM chasm_node_maps r JOIN chasm_node_maps i USING(shard_id,namespace_id,workflow_id,run_id) JOIN chasm_node_maps l USING(shard_id,namespace_id,workflow_id,run_id) WHERE r.namespace_id=uuid_send(:'ns'::uuid) AND r.workflow_id=:'wid' AND octet_length(r.chasm_path)=0 AND i.chasm_path=convert_to('Invoker','UTF8') AND l.chasm_path=convert_to('LastCompletionResult','UTF8');`)
	out, err := cmd.CombinedOutput()
	fields := strings.Split(strings.TrimSpace(string(out)), "|")
	if err != nil || len(fields) != 4 {
		return nil, nil, nil, fmt.Errorf("scheduler rows: %v %q", err, out)
	}
	rid, err := uuid.Parse(fields[0])
	if err != nil {
		return nil, nil, nil, err
	}
	meta := &persistencepb.ChasmNodeMetadata{}
	inv := &schedulerpb.InvokerState{}
	last := &schedulerpb.LastCompletionResult{}
	for n, m := range []proto.Message{meta, inv, last} {
		data, err := hex.DecodeString(fields[n+1])
		if err != nil {
			return nil, nil, nil, err
		}
		if err := proto.Unmarshal(data, m); err != nil {
			return nil, nil, nil, err
		}
	}
	ref, err := proto.Marshal(&persistencepb.ChasmComponentRef{NamespaceId: ns, BusinessId: id, RunId: rid.String(), ArchetypeId: meta.GetComponentAttributes().GetTypeId(), ExecutionVersionedTransition: meta.LastUpdateVersionedTransition})
	return ref, inv, last, err
}

func checkSchedulerCallbacks(ctx context.Context, env *Env, ns, id, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, describe *schedulerpb.DescribeScheduleRequest, listing bool) error {
	ref, want, last, err := schedulerCallbackRows(ctx, ns, id)
	if err != nil {
		return err
	}
	if len(want.BufferedStarts) != 6 {
		return fmt.Errorf("expected six starts: %v", want)
	}
	statuses := []enumspb.WorkflowExecutionStatus{enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED, enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}
	failures := []*failurepb.Failure{nil, {Message: "failed"}, {FailureInfo: &failurepb.Failure_CanceledFailureInfo{CanceledFailureInfo: &failurepb.CanceledFailureInfo{}}}, {FailureInfo: &failurepb.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{}}}, {FailureInfo: &failurepb.Failure_TerminatedFailureInfo{TerminatedFailureInfo: &failurepb.TerminatedFailureInfo{}}}, nil}
	now := time.Now().Add(-time.Minute)
	for phase, owner := range []string{original, original, cluster.Go} {
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return err
			}
			defer conn.Close()
			h := historyservice.NewHistoryServiceClient(conn)
			if listing {
				if err := verifyScheduleList(ctx, env, id, want, owner); err != nil {
					return err
				}
			}
			send := func(request string, index int) error {
				req := &historyservice.CompleteNexusOperationChasmRequest{Completion: &tokenpb.NexusOperationCompletion{ComponentRef: ref, RequestId: request}, CloseTime: timestamppb.New(now.Add(time.Duration(index) * time.Second))}
				if failures[index] != nil {
					req.Outcome = &historyservice.CompleteNexusOperationChasmRequest_Failure{Failure: failures[index]}
				} else {
					p := &commonpb.Payload{}
					if index == 0 {
						p.Data = []byte("first")
					}
					req.Outcome = &historyservice.CompleteNexusOperationChasmRequest_Success{Success: p}
				}
				if _, err := h.CompleteNexusOperationChasm(ctx, req); err != nil {
					return fmt.Errorf("deliver %s on %s: %w", request, owner, err)
				}
				_, got, payload, err := schedulerCallbackRows(ctx, ns, id)
				if err != nil {
					return err
				}
				if !proto.Equal(got, want) || !proto.Equal(payload, last) {
					return fmt.Errorf("after %s on %s got %v %v want %v %v", request, owner, got, payload, want, last)
				}
				return nil
			}
			if err := send("unknown", 1); err != nil {
				return err
			}
			if phase > 0 {
				if err := send("request-0", 1); err != nil {
					return err
				}
			}
			if phase < 2 {
				for j := phase * 3; j < phase*3+3; j++ {
					b := want.BufferedStarts[0]
					b.Completed = &schedulespb.CompletedResult{Status: statuses[j], CloseTime: timestamppb.New(now.Add(time.Duration(j) * time.Second))}
					want.BufferedStarts = append(want.BufferedStarts[1:], b)
					if failures[j] != nil {
						last.Failure = failures[j]
					} else {
						last = &schedulerpb.LastCompletionResult{}
						if j == 0 {
							last.Success = &commonpb.Payload{Data: []byte("first")}
						}
					}
					if err := send(b.RequestId, j); err != nil {
						return err
					}
					if err := send(b.RequestId, (j+1)%6); err != nil {
						return err
					}
				}
			} else {
				resp, err := c.DescribeSchedule(ctx, describe)
				if err != nil {
					return err
				}
				info := resp.GetFrontendResponse().GetInfo()
				if info.GetActionCount() != 6 || len(info.GetRunningWorkflows()) != 0 || len(info.GetRecentActions()) != 6 {
					return fmt.Errorf("callback handoff info: %v", info)
				}
				for j, a := range info.RecentActions {
					if a.GetStartWorkflowStatus() != statuses[j] || a.GetStartWorkflowResult().GetRunId() != want.BufferedStarts[j].RunId {
						return fmt.Errorf("unexpected action %d %v", j, a)
					}
				}
			}
			if listing {
				if err := verifyScheduleList(ctx, env, id, want, owner); err != nil {
					return err
				}
			}
			fmt.Printf("scheduler callbacks phase %d verified on %s\n", phase, owner)
			return nil
		})
		if err != nil {
			return err
		}
	}
	if original != cluster.Go {
		return env.Cluster.SwapHistory(ctx, original)
	}
	return nil
}

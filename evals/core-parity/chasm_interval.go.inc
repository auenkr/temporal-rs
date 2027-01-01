package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	e "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	s "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (p *methodProbe) intervalCase(original string) crossCase {
	var checks []crossCase
	for n, policy := range []e.ScheduleOverlapPolicy{e.SCHEDULE_OVERLAP_POLICY_SKIP, e.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE, e.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL} {
		checks = append(checks, p.trackedPolicy(policy, n+1, 0))
	}
	return func(ctx context.Context, phase string) error {
		flags := os.O_CREATE | os.O_WRONLY | os.O_APPEND
		if phase == "seed" {
			flags |= os.O_TRUNC
		}
		f, err := os.OpenFile(filepath.Join(os.Getenv("RESULTS"), original+"-interval.jsonl"), flags, 0600)
		if err != nil {
			return err
		}
		old := p.trace
		p.trace = json.NewEncoder(f)
		defer func() { p.trace = old; f.Close() }()
		if phase == "seed" {
			// Leave a full interval to create the three schedules on one UTC boundary.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Until(time.Now().Truncate(5 * time.Second).Add(5 * time.Second))):
			}
			for _, check := range checks {
				if err := check(ctx, "arm"); err != nil {
					return err
				}
			}
		}
		for i, check := range checks {
			if err := check(ctx, phase); err != nil {
				return fmt.Errorf("interval policy %d: %w", i, err)
			}
		}
		return nil
	}
}

// This loopback fixture owns no shards. It submits starts from the eval
// process through the real Go Frontend, including a changed-envelope control.
type intervalRelay struct {
	wf.UnimplementedWorkflowServiceServer
	p *methodProbe
}

func (p *methodProbe) dispatchRelay() (func(), error) {
	l, err := net.Listen("tcp", "127.0.0.1:17239")
	if err != nil {
		return nil, err
	}
	server := grpc.NewServer()
	wf.RegisterWorkflowServiceServer(server, &intervalRelay{p: p})
	go server.Serve(l)
	return server.Stop, nil
}

func (r *intervalRelay) StartWorkflowExecution(ctx context.Context, req *wf.StartWorkflowExecutionRequest) (*wf.StartWorkflowExecutionResponse, error) {
	p := r.p
	pid := p.env.Cluster.PIDs()["history"]
	exe, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil || exe != os.Getenv("RUST_SERVER") || pid == os.Getpid() || req.Namespace != p.env.Namespace || !strings.HasPrefix(req.RequestId, "sched-auto-") || len(req.CompletionCallbacks) != 1 {
		return nil, status.Error(codes.InvalidArgument, "unexpected interval RPC")
	}
	id := req.GetTaskQueue().GetName()
	if _, err := uuid.Parse(id); err != nil || !strings.HasPrefix(req.WorkflowId, id+"-target-") {
		return nil, status.Error(codes.InvalidArgument, "wrong interval target")
	}
	conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	svc := wf.NewWorkflowServiceClient(conn)
	// Read through a separate RPC connection. The relay never reads the
	// History process's memory or the test database.
	raw, action, err := chasm.UnpackNexusCallbackToken(req.CompletionCallbacks[0].GetNexus().GetHeader()["temporal-callback-token"])
	ref := &persistence.ChasmComponentRef{}
	if err != nil || proto.Unmarshal(raw, ref) != nil || ref.BusinessId != id || ref.NamespaceId != p.ns || action != req.RequestId {
		return nil, status.Error(codes.InvalidArgument, "unexpected scheduler reference")
	}
	source, err := historyConn(ctx, grpc.WithDisableRetry())
	if err != nil {
		return nil, err
	}
	defer source.Close()
	desc, err := h.NewHistoryServiceClient(source).DescribeMutableState(ctx, &h.DescribeMutableStateRequest{NamespaceId: p.ns, ArchetypeId: ref.ArchetypeId, Execution: &common.WorkflowExecution{WorkflowId: id, RunId: ref.RunId}})
	if err != nil {
		return nil, err
	}
	snapshot := desc.GetDatabaseMutableState()
	inv := &s.InvokerState{}
	if snapshot.GetExecutionState().GetRunId() != ref.RunId || proto.Unmarshal(snapshot.GetChasmNodes()["Invoker"].GetData().GetData(), inv) != nil {
		return nil, status.Error(codes.InvalidArgument, "source mismatch")
	}
	ready := 0
	for _, b := range inv.BufferedStarts {
		if b.Attempt > 0 && b.RunId == "" && b.Completed == nil && b.WorkflowId == req.WorkflowId && b.RequestId == action && !b.Manual {
			ready++
		}
	}
	if ready != 1 {
		return nil, status.Error(codes.InvalidArgument, "not uniquely ready")
	}
	transitions := snapshot.GetExecutionInfo().GetTransitionHistory()
	if len(transitions) == 0 {
		return nil, status.Error(codes.Internal, "missing source transitions")
	}
	ref.ExecutionVersionedTransition = transitions[len(transitions)-1]
	build := func(ref *persistence.ChasmComponentRef) (*common.Callback, error) {
		data, err := proto.Marshal(ref)
		if err != nil {
			return nil, err
		}
		return chasm.GenerateNexusCallback(data, action, true)
	}
	req.CompletionCallbacks[0], err = build(ref)
	if err != nil {
		return nil, err
	}
	future := proto.Clone(ref).(*persistence.ChasmComponentRef)
	future.ExecutionVersionedTransition.TransitionCount += 1000000
	bad := proto.Clone(req).(*wf.StartWorkflowExecutionRequest)
	bad.CompletionCallbacks[0], err = build(future)
	if err != nil {
		return nil, err
	}
	if _, err := svc.StartWorkflowExecution(ctx, bad); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "scheduler registration mismatch") {
		return nil, status.Errorf(codes.Internal, "future transition accepted or wrong error: %v", err)
	}
	altered := proto.Clone(req).(*wf.StartWorkflowExecutionRequest)
	altered.WorkflowId += "-changed"
	if _, err := svc.StartWorkflowExecution(ctx, altered); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "scheduler registration mismatch") {
		fmt.Printf("RELAY changed %v %v\n", status.Code(err), err)
		return nil, status.Errorf(codes.Internal, "changed target accepted or wrong error: %v", err)
	}
	out, err := svc.StartWorkflowExecution(ctx, req)
	if err != nil {
		fmt.Printf("RELAY genuine %v\n", err)
		return nil, err
	}
	replay, err := svc.StartWorkflowExecution(ctx, req)
	if err != nil || out.RunId == "" || out.RunId != replay.GetRunId() {
		fmt.Printf("RELAY repeat %v\n", err)
		return nil, status.Errorf(codes.Internal, "repeat start %v %v", replay, err)
	}
	fmt.Printf("INTERVAL_RPC sender=%d receiver=%d target=%s run=%s changed=InvalidArgument future=InvalidArgument replay=same\n", os.Getpid(), pid, req.WorkflowId, out.RunId)
	return out, nil
}

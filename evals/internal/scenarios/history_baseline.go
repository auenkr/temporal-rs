package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type historyWindow struct{}

func historyConn(ctx context.Context) (*grpc.ClientConn, error) {
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if trace, ok := ctx.Value(historyWindow{}).(*json.Encoder); ok {
		opts = append(opts, grpc.WithDisableRetry(), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			var p peer.Peer
			ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
			defer cancel()
			err := invoke(ctx, method, req, reply, cc, append(opts, grpc.Peer(&p))...)
			if p.Addr == nil || p.Addr.String() != "127.0.0.1:7234" {
				return fmt.Errorf("%s unexpected History peer %v: %w", method, p.Addr, err)
			}
			if e := trace.Encode(map[string]string{"method": method, "peer": p.Addr.String(), "code": status.Code(err).String(), "message": status.Convert(err).Message()}); e != nil {
				return e
			}
			return err
		}))
	}
	return grpc.NewClient("passthrough:///127.0.0.1:7234", opts...)
}

func historyBaseline(ctx context.Context, env *Env, impl, ns string, run client.WorkflowRun, result string) error {
	dir := filepath.Join(os.Getenv("RESULTS"), "history-baseline", impl)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	proof := func(phase string) error {
		pids, err := json.Marshal(env.Cluster.PIDs())
		if err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, "python3", "scripts/history-baseline.py", phase, impl, string(pids))
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		return cmd.Run()
	}
	if err := proof("before"); err != nil {
		return err
	}
	f, err := os.Create(filepath.Join(dir, "calls.jsonl"))
	if err != nil {
		return err
	}
	defer f.Close()
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(f))
	before, err := inspectRun(ctx, ns, run)
	if err != nil {
		return err
	}
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	h := historyservice.NewHistoryServiceClient(conn)
	execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	state, err := h.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: execution})
	if err != nil || !proto.Equal(state.GetExecution(), execution) || state.GetNextEventId() != before.next || before.next != 6 {
		return fmt.Errorf("%s mutable state disagrees with execution: %v", impl, err)
	}
	desc, err := h.DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{NamespaceId: ns, Execution: execution})
	if err != nil || desc.GetDatabaseMutableState().GetNextEventId() != before.next {
		return fmt.Errorf("%s persisted mutable state mismatch: %v", impl, err)
	}
	if err := checkRemoteMethods(ctx, h, ns, run, desc.GetDatabaseMutableState()); err != nil {
		return fmt.Errorf("%s remote method: %w", impl, err)
	}
	_, err = h.GetMutableState(ctx, &historyservice.GetMutableStateRequest{Execution: execution})
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Namespace not set on request." {
		return fmt.Errorf("%s missing namespace: %v", impl, err)
	}
	health, err := h.DeepHealthCheck(ctx, &historyservice.DeepHealthCheckRequest{})
	if (impl == "go" && (err != nil || health.GetState() == 0)) || (impl == "rust" && status.Code(err) != codes.Unimplemented) {
		return fmt.Errorf("%s unexpected deep health %v: %v", impl, health, err)
	}
	if err := reread(ctx, env.Namespace, ns, run, impl, before, result); err != nil {
		return err
	}
	after, err := inspectRun(ctx, ns, run)
	if err != nil || after.epoch <= before.epoch || after.shard != before.shard || after.next != before.next || after.nodeBytes != before.nodeBytes {
		return fmt.Errorf("%s shard reacquisition failed: %v", impl, err)
	}
	if err := json.NewEncoder(f).Encode(map[string]any{"shard": before.shard, "range_before": before.epoch, "range_after": after.epoch, "next": after.next, "run": run.GetRunID()}); err != nil {
		return err
	}
	return proof("after")
}

func checkRemoteMethods(ctx context.Context, history historyservice.HistoryServiceClient, ns string, run client.WorkflowRun, before *persistencepb.WorkflowMutableState) error {
	ref := &persistencepb.StateMachineRef{Path: []*persistencepb.StateMachineKey{{Type: "nexusoperations.Operation", Id: "1"}}}
	for _, request := range []*historyservice.InvokeStateMachineMethodRequest{
		{NamespaceId: ns, WorkflowId: run.GetID(), RunId: run.GetRunID(), MethodName: "Complete", Ref: ref, Input: []byte{0xff}},
		{NamespaceId: ns, WorkflowId: run.GetID(), RunId: run.GetRunID()},
		{NamespaceId: ns, WorkflowId: run.GetID() + "-missing", MethodName: "missing.method"},
	} {
		result, err := history.InvokeStateMachineMethod(ctx, request)
		want := "executor for remote method " + request.MethodName + ": not registered"
		if result != nil || status.Code(err) != codes.Unknown || status.Convert(err).Message() != want {
			return fmt.Errorf("expected Unknown %q, got %v", want, err)
		}
	}
	after, err := history.DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{
		NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
	})
	if err != nil || !proto.Equal(before, after.GetDatabaseMutableState()) {
		return fmt.Errorf("database mutable state changed after rejected invocations: %v", err)
	}
	return nil
}

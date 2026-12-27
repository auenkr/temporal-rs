package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type promotionJoin struct {
	cell   *restoreCluster
	held   *failoverActivity
	conn   *grpc.ClientConn
	req    *wf.GetWorkflowExecutionHistoryReverseRequest
	want   *wf.GetWorkflowExecutionHistoryReverseResponse
	log    string
	launch time.Time
	race   demotionSample
}

func beginPromotionJoin(ctx context.Context, cells []*restoreCluster, name string, held *failoverActivity) (*promotionJoin, error) {
	cell := cells[0]
	j := &promotionJoin{cell: cell, held: held, req: &wf.GetWorkflowExecutionHistoryReverseRequest{Namespace: name, Execution: held.execution, MaximumPageSize: 100}}
	var err error
	j.want, err = cell.workflow.GetWorkflowExecutionHistoryReverse(ctx, j.req)
	if err != nil || len(j.want.GetHistory().GetEvents()) != 5 || len(j.want.GetNextPageToken()) != 0 {
		return nil, fmt.Errorf("unexpected pre-promotion history %v: %v", j.want, err)
	}
	impl := "go"
	if os.Getenv("RESTORE_RUST_PEERS") == "receiver-reverse" {
		impl = "rust"
	}
	label := "history-" + impl
	j.log = filepath.Join(os.Getenv("RESULTS"), "namespace-logs", cell.name+"-"+label+".log")
	config, err := os.ReadFile(os.Getenv("DYNAMIC_CONFIG"))
	if err != nil {
		return nil, err
	}
	key := []byte("history.startupMembershipJoinDelay:\n  - value: 2s")
	if bytes.Count(config, key) != 1 {
		return nil, fmt.Errorf("missing unique startup delay")
	}
	path := filepath.Join(os.Getenv("RESULTS"), "rejoin.yaml")
	if err := os.WriteFile(path, bytes.Replace(config, key, []byte("history.startupMembershipJoinDelay:\n  - value: 20s"), 1), 0600); err != nil {
		return nil, err
	}
	old := cell.peers[0]
	if err := stopRestoreServer(old); err != nil {
		return nil, err
	}
	cell.peers[0] = nil
	if err := awaitRestore(ctx, "old History departed", j.empty); err != nil {
		return nil, err
	}
	if err := os.Rename(j.log, j.log+".initial"); err != nil {
		return nil, err
	}
	cell.env = append(cell.env, "DYNAMIC_CONFIG_FILE_PATH="+path)
	j.launch = time.Now()
	binary := os.Getenv("GO_SERVER")
	if impl == "rust" {
		binary = os.Getenv("RUST_SERVER")
	}
	peer, err := cell.launch(ctx, binary, label, "history")
	if err != nil {
		return nil, err
	}
	cell.peers[0] = peer
	if _, err := verifiedExecutable(peer.Process.Pid, impl); err != nil {
		return nil, err
	}
	j.conn, err = grpc.NewClient("passthrough:///127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, err
	}
	if err := awaitRestore(ctx, "replacement NOT_SERVING with empty ring", j.joining); err != nil {
		j.conn.Close()
		return nil, err
	}
	fmt.Printf("promotion during join impl=%s pid=%d->%d delay=20s\n", impl, old.Process.Pid, peer.Process.Pid)
	return j, nil
}

func (j *promotionJoin) empty(ctx context.Context) error {
	d, err := admin.NewAdminServiceClient(j.cell.conn).DescribeCluster(ctx, &admin.DescribeClusterRequest{})
	if err != nil {
		return err
	}
	for _, ring := range d.GetMembershipInfo().GetRings() {
		if ring.Role == "history" && ring.MemberCount == 0 && len(ring.Members) == 0 {
			return nil
		}
	}
	return fmt.Errorf("History ring not empty")
}

func (j *promotionJoin) joining(ctx context.Context) error {
	if err := j.empty(ctx); err != nil {
		return err
	}
	h, err := health.NewHealthClient(j.conn).Check(ctx, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.HistoryService"})
	if err != nil || h.GetStatus() != health.HealthCheckResponse_NOT_SERVING {
		return fmt.Errorf("expected NOT_SERVING: %v %v", h, err)
	}
	data, err := os.ReadFile(j.log)
	if err != nil || bytes.Contains(data, []byte("bootstrap hosts fetched")) {
		return fmt.Errorf("replacement already bootstrapped or log unavailable: %v", err)
	}
	return nil
}

func (j *promotionJoin) sample(ctx context.Context, phase string) error {
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	start := time.Now()
	got, err := j.cell.workflow.GetWorkflowExecutionHistoryReverse(call, j.req)
	exact := proto.Equal(got, j.want)
	fmt.Printf("join read phase=%s sinceLaunch=%s duration=%s code=%s exact=%t error=%v\n", phase, start.Sub(j.launch), time.Since(start), status.Code(err), exact, err)
	if phase == "first" && (status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded) {
		return nil
	}
	if err != nil || !exact {
		return fmt.Errorf("%s reverse read mismatch: %v", phase, err)
	}
	return nil
}

func (j *promotionJoin) first(ctx context.Context) error {
	if err := j.sample(ctx, "first"); err != nil {
		return err
	}
	return j.joining(ctx)
}

func (j *promotionJoin) stale(ctx context.Context, old hs.HistoryServiceClient, ns string, rejected func(error, int) bool) error {
	probe := &hs.SignalWorkflowExecutionRequest{NamespaceId: ns, SignalRequest: &wf.SignalWorkflowExecutionRequest{Namespace: j.req.Namespace, WorkflowExecution: &common.WorkflowExecution{WorkflowId: uuid.NewString()}, SignalName: "join-probe", RequestId: uuid.NewString()}}
	if err := awaitRestore(ctx, "former owner observed demotion during join", func(ctx context.Context) error {
		_, err := old.SignalWorkflowExecution(ctx, probe)
		if !rejected(err, 0) {
			return fmt.Errorf("demotion status: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	if j.race.ack.IsZero() {
		_, err := old.RespondActivityTaskCompleted(ctx, &hs.RespondActivityTaskCompletedRequest{NamespaceId: ns, CompleteRequest: &wf.RespondActivityTaskCompletedRequest{Namespace: j.req.Namespace, TaskToken: j.held.first.TaskToken, Identity: "stale-during-join"}})
		if !rejected(err, 0) {
			return fmt.Errorf("stale completion during join: %v", err)
		}
		if err := j.joining(ctx); err != nil {
			return err
		}
		fmt.Printf("stale completion rejected during join code=%s elapsed=%s\n", status.Code(err), time.Since(j.launch))
		return nil
	}
	fmt.Printf("demotion confirmed at %s after update ack\n", time.Since(j.race.ack))
	return j.joining(ctx)
}

func (j *promotionJoin) recoverRead(ctx context.Context, cells []*restoreCluster) error {
	if err := delayedHistoryReady(ctx, cells); err != nil {
		return err
	}
	return j.sample(ctx, "recovery")
}

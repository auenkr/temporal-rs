package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

type forkProbe struct {
	ns         string
	competing  *commonpb.WorkflowExecution
	prior      *historypb.History
	terminated time.Time
}

func (p *forkProbe) terminate(ctx context.Context, name string, run *commonpb.WorkflowExecution) error {
	conn, err := grpc.NewClient("127.0.0.1:8234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = historyservice.NewHistoryServiceClient(conn).TerminateWorkflowExecution(ctx, &historyservice.TerminateWorkflowExecutionRequest{
		NamespaceId:      p.ns,
		TerminateRequest: &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Reason: "replication takeover"},
	})
	p.terminated = time.Now()
	return err
}

// Match Go common.WorkflowIDToHistoryShard for four shards.
func shardOneWorkflow(ns string) string {
	return shardOnePrefixed(ns, "")
}

func shardOnePrefixed(ns, prefix string) string {
	for {
		id := prefix + uuid.NewString()
		if farm.Fingerprint32([]byte(ns+"_"+id))%4 == 0 {
			return id
		}
	}
}

func (p *forkProbe) observe(ctx context.Context, active, standby *restoreCluster, name string, original *commonpb.WorkflowExecution) error {
	ns, competing, prior, terminated := p.ns, p.competing, p.prior, p.terminated
	request := smokeStartRequest(name)
	request.WorkflowId = shardOneWorkflow(ns)
	start, err := active.workflow.StartWorkflowExecution(ctx, request)
	if err != nil {
		return err
	}
	canary := &commonpb.WorkflowExecution{WorkflowId: request.WorkflowId, RunId: start.RunId}
	fmt.Printf("shard 1 original=%s canary=%s\n", original.RunId, canary.RunId)
	var peers []historyservice.HistoryServiceClient
	for _, address := range []string{"127.0.0.1:7234", "127.0.0.1:8234"} {
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		peers = append(peers, historyservice.NewHistoryServiceClient(conn))
	}
	var targets [2]int64
	for {
		converged := true
		var observed [2][3]*historypb.History
		for i, c := range []*restoreCluster{active, standby} {
			attempt, cancel := context.WithTimeout(ctx, 4*time.Second)
			local := metadata.AppendToOutgoingContext(attempt, "xdc-redirection", "false")
			remote := []*restoreCluster{standby, active}[i].name
			statuses, err := peers[i].GetReplicationStatus(local, &historyservice.GetReplicationStatusRequest{RemoteClusters: []string{remote}})
			acked := false
			for _, shard := range statuses.GetShards() {
				if shard.ShardId == 1 {
					ack := shard.RemoteClusters[remote].GetAckedTaskId()
					if targets[i] == 0 {
						targets[i] = shard.MaxReplicationTaskId
					}
					acked = ack >= targets[i]
					fmt.Printf("age=%s owner=%s shard=1 ack=%d target=%d max=%d\n", time.Since(terminated), c.name, ack, targets[i], shard.MaxReplicationTaskId)
				}
			}
			if err != nil || !acked {
				converged = false
			}
			for j, run := range []*commonpb.WorkflowExecution{original, canary, competing} {
				h, err := fullLocalHistory(local, c.workflow, name, run)
				observed[i][j] = h
				events := h.GetEvents()
				fmt.Printf("cell=%s run=%s error=%v history=", c.name, run.RunId, err)
				for _, e := range events {
					fmt.Printf("%d@%d:%s ", e.EventId, e.Version, e.EventType)
					if f := e.GetWorkflowTaskFailedEventAttributes(); f != nil {
						fmt.Printf("cause=%s ", f.Cause)
					}
				}
				fmt.Println()
				if j == 0 && (len(events) != 3 || events[2].Version != 2 || events[2].EventType != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED) {
					converged = false
				}
				if j == 1 && (len(events) != 2 || events[1].Version != 11) {
					converged = false
				}
			}
			cancel()
		}
		for j := range observed[0] {
			if observed[0][j] == nil || !proto.Equal(observed[0][j], observed[1][j]) {
				converged = false
			}
		}
		if converged {
			if proto.Equal(prior, observed[1][2]) {
				return fmt.Errorf("expected higher-version conflict, original branch is still current")
			}
			if err := retainedCompletion(ctx, peers[1], ns, competing, prior, observed[1][2]); err != nil {
				return err
			}
			fmt.Println("shard 1 recovered with termination and canary on both cells")
			return nil
		}
		if time.Since(terminated) > 180*time.Second {
			return fmt.Errorf("shard 1 failed to converge after immediate failback")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

func retainedCompletion(ctx context.Context, client historyservice.HistoryServiceClient, ns string, execution *commonpb.WorkflowExecution, prior, current *historypb.History) error {
	state, err := client.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: execution})
	if err != nil {
		return err
	}
	histories := state.VersionHistories
	if len(histories.GetHistories()) != 2 || len(prior.Events) != 5 || len(current.Events) != 5 ||
		current.Events[3].Version != 11 || current.Events[3].GetWorkflowTaskFailedEventAttributes().GetCause() != enumspb.WORKFLOW_TASK_FAILED_CAUSE_FAILOVER_CLOSE_COMMAND ||
		current.Events[4].EventType != enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED || current.Events[4].Version != 11 ||
		state.NextEventId != 6 || state.WorkflowStatus != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return fmt.Errorf("expected one retained fork and version-11 winner, got %v", histories)
	}
	old := histories.Histories[1-histories.CurrentVersionHistoryIndex]
	if len(old.Items) != 1 || old.Items[0].Version != 2 || old.Items[0].EventId != 5 {
		return fmt.Errorf("lost original completion branch: %v", old.Items)
	}
	var branch persistencepb.HistoryBranch
	if err := proto.Unmarshal(old.BranchToken, &branch); err != nil {
		return err
	}
	tree, err := uuid.Parse(branch.TreeId)
	if err != nil {
		return err
	}
	id, err := uuid.Parse(branch.BranchId)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("SELECT encode(data,'hex') FROM history_node WHERE shard_id=1 AND tree_id=decode('%x','hex') AND branch_id=decode('%x','hex') ORDER BY node_id,txn_id", tree[:], id[:])
	cmd := exec.CommandContext(ctx, "psql", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", "global_standby", "-Atc", query)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	out, err := cmd.Output()
	if err != nil {
		return err
	}
	retained := &historypb.History{}
	for _, encoded := range strings.Fields(string(out)) {
		raw, err := hex.DecodeString(encoded)
		if err != nil {
			return err
		}
		var batch historypb.History
		if err := proto.Unmarshal(raw, &batch); err != nil {
			return err
		}
		retained.Events = append(retained.Events, batch.Events...)
	}
	if !proto.Equal(retained, prior) {
		return fmt.Errorf("retained completion history mismatch: %v", retained)
	}
	fmt.Println("verified retained five-event completion from original branch and winning history on both cells")
	return nil
}

// Replicate through WorkflowTaskStarted on both implementations. Block only
// the reverse Frontend stream before completing directly through History.
func (p *forkProbe) completeDuringPartition(ctx context.Context, previous, target *restoreCluster, name string) error {
	ns, err := target.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	req := smokeStartRequest(name)
	req.WorkflowId = shardOneWorkflow(ns.NamespaceInfo.Id)
	started, err := target.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	poll, cancel := context.WithTimeout(ctx, 65*time.Second)
	defer cancel()
	var task *wf.PollWorkflowTaskQueueResponse
	for {
		task, err = target.workflow.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{
			Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity,
		})
		if err != nil {
			return fmt.Errorf("poll competing task: %w", err)
		}
		if len(task.TaskToken) != 0 {
			break
		}
	}
	if !proto.Equal(task.WorkflowExecution, execution) {
		return fmt.Errorf("wrong competing execution: %v", task.WorkflowExecution)
	}
	read := &wf.GetWorkflowExecutionHistoryRequest{Namespace: name, Execution: execution, MaximumPageSize: 100}
	if err := awaitRestore(ctx, "shared version-2 prefix through task start", func(ctx context.Context) error {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		h, err := previous.workflow.GetWorkflowExecutionHistory(local, read)
		if err != nil {
			return err
		}
		if len(h.History.Events) != 3 || h.History.Events[2].EventType != enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED || h.History.Events[2].Version != 2 {
			return fmt.Errorf("missing start: %v", h.History)
		}
		return nil
	}); err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:8234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := historyservice.NewHistoryServiceClient(conn)
	if err := target.frontend.Process.Signal(syscall.SIGSTOP); err != nil {
		return err
	}
	time.AfterFunc(5*time.Second, func() { _ = target.frontend.Process.Signal(syscall.SIGCONT) })
	_, err = client.RespondWorkflowTaskCompleted(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
		NamespaceId: ns.NamespaceInfo.Id,
		CompleteRequest: &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity,
			Commands: []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
						Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("retained completion")}}},
					},
				},
			}},
		},
	})
	if err != nil {
		return err
	}
	h, err := client.GetWorkflowExecutionHistory(ctx, &historyservice.GetWorkflowExecutionHistoryRequest{NamespaceId: ns.NamespaceInfo.Id, Request: read})
	if err != nil {
		return err
	}
	p.prior = h.GetResponse().GetHistory()
	if p.prior == nil {
		p.prior = h.History
	}
	if len(p.prior.GetEvents()) != 5 || p.prior.Events[4].EventType != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
		return fmt.Errorf("missing original completion: %v", h)
	}
	p.competing = execution
	fmt.Printf("completed competing run %s under partition\n", execution.RunId)
	return nil
}

// A fork can have a separate page for each ancestor even below the page size.
func fullLocalHistory(ctx context.Context, client wf.WorkflowServiceClient, ns string, run *commonpb.WorkflowExecution) (*historypb.History, error) {
	req := &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: run}
	history := &historypb.History{}
	for {
		resp, err := client.GetWorkflowExecutionHistory(ctx, req)
		if err != nil {
			return nil, err
		}
		history.Events = append(history.Events, resp.GetHistory().GetEvents()...)
		if len(resp.NextPageToken) == 0 {
			return history, nil
		}
		req.NextPageToken = resp.NextPageToken
	}
}

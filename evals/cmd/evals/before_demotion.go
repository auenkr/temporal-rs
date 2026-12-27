package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type demotionSample struct {
	ack      time.Time
	accepted bool
	page     *wf.GetWorkflowExecutionHistoryReverseResponse
}

// The direct History clients disable configured retries. The two missing runs
// hash to the live activity's shard and do not consume its token.
func (j *promotionJoin) completeOnce(ctx context.Context, old hs.HistoryServiceClient, ns string, rejected func(error, int) bool, sent, ack time.Time) error {
	j.race.ack = ack
	shard := func(id string) uint32 { return farm.Fingerprint32([]byte(ns+"_"+id))%4 + 1 }
	want := shard(j.req.Execution.WorkflowId)
	probe := func() error {
		id := uuid.NewString()
		for shard(id) != want {
			id = uuid.NewString()
		}
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, err := old.SignalWorkflowExecution(call, &hs.SignalWorkflowExecutionRequest{NamespaceId: ns, SignalRequest: &wf.SignalWorkflowExecutionRequest{Namespace: j.req.Namespace, WorkflowExecution: &common.WorkflowExecution{WorkflowId: id}, SignalName: "owner-probe", RequestId: uuid.NewString()}})
		return err
	}
	before := probe()
	pre := time.Since(ack)
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	start := time.Since(ack)
	_, write := old.RespondActivityTaskCompleted(call, &hs.RespondActivityTaskCompletedRequest{NamespaceId: ns, CompleteRequest: &wf.RespondActivityTaskCompletedRequest{Namespace: j.req.Namespace, TaskToken: j.held.first.TaskToken, Identity: "before-demotion", Result: j.held.beat}})
	end := time.Since(ack)
	cancel()
	after := probe()
	post := time.Since(ack)
	window := status.Code(before) == codes.NotFound && status.Code(after) == codes.NotFound
	fmt.Printf("demotion run=%s shard=%d sent=%s ack=%s pre=%s@%s write=%s@%s..%s post=%s@%s bracketed=%t error=%v\n", j.req.Execution.RunId, want, sent.UTC().Format(time.RFC3339Nano), ack.UTC().Format(time.RFC3339Nano), status.Code(before), pre, status.Code(write), start, end, status.Code(after), post, window, write)
	for _, err := range []error{before, after} {
		if status.Code(err) != codes.NotFound && !rejected(err, 0) {
			return fmt.Errorf("unexpected ownership probe: %v", err)
		}
	}
	if write != nil && !rejected(write, 0) {
		return fmt.Errorf("unexpected completion: %w", write)
	}
	if !window {
		return fmt.Errorf("could not bracket completion before demotion: before=%v after=%v write=%v", before, after, write)
	}
	j.race.accepted = write == nil
	if !j.race.accepted {
		return nil
	}
	// Record the exact accepted result before the returning node can join.
	page, err := old.GetWorkflowExecutionHistoryReverse(ctx, &hs.GetWorkflowExecutionHistoryReverseRequest{NamespaceId: ns, Request: j.req})
	if err != nil {
		return fmt.Errorf("outgoing history after acceptance: %w", err)
	}
	j.race.page = page.GetResponse()
	e := j.race.page.GetHistory().GetEvents()
	if len(e) != 8 || len(j.race.page.GetNextPageToken()) != 0 || e[1].EventId != 7 || e[1].Version != 2 || !proto.Equal(e[1].GetActivityTaskCompletedEventAttributes().GetResult(), j.held.beat) {
		return fmt.Errorf("unexpected accepted page: %v", j.race.page)
	}
	for i, event := range j.want.History.Events {
		if !proto.Equal(e[i+3], event) {
			return fmt.Errorf("original event %d changed", event.EventId)
		}
	}
	return nil
}

func (j *promotionJoin) verifyAccepted(ctx context.Context, cells []*restoreCluster, clients []hs.HistoryServiceClient, ns string) error {
	if err := delayedHistoryReady(ctx, cells); err != nil {
		return err
	}
	persisted := func(ctx context.Context) error {
		for i, client := range clients {
			d, err := client.DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: ns, Execution: j.req.Execution})
			s := d.GetDatabaseMutableState()
			if err != nil || s.GetNextEventId() != 9 || len(s.GetActivityInfos()) != 0 {
				return fmt.Errorf("cell=%d next=%d pending=%d err=%v", i, s.GetNextEventId(), len(s.GetActivityInfos()), err)
			}
		}
		return nil
	}
	if err := awaitRestore(ctx, "accepted completion durable on both cells", persisted); err != nil {
		return err
	}
	j.want = j.race.page
	if err := j.sample(ctx, "recovery"); err != nil {
		return err
	}
	short, cancel := context.WithTimeout(ctx, 14*time.Second)
	defer cancel()
	extra, err := j.cell.workflow.PollActivityTaskQueue(short, j.held.poll)
	if len(extra.GetTaskToken()) != 0 || extra.GetWorkflowExecution() != nil || err != nil && status.Code(err) != codes.DeadlineExceeded || ctx.Err() != nil {
		return fmt.Errorf("unexpected task after completion %v: %v", extra, err)
	}
	if err := persisted(ctx); err != nil {
		return err
	}
	if err := delayedHistoryReads(ctx, cells, j.req.Namespace, j.req.Execution); err != nil {
		return err
	}
	fmt.Println("one version-2 completion, no resubmission, no extra delivery, next=9")
	return nil
}

// Wait for the real standby namespace worker on the initial 1 -> 2 move.
// This is before fixture creation, never between the 2 -> 11 ack and write.
func awaitPromotedWorker(ctx context.Context, name string) error {
	return awaitRestore(ctx, "standby namespace worker started before single workflow poll", func(context.Context) error {
		log, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "namespace-logs", "standby-peers.log"))
		if err != nil {
			return err
		}
		for _, line := range bytes.Split(log, []byte("\n")) {
			if bytes.Contains(line, []byte(`"msg":"Started Worker"`)) && bytes.Contains(line, []byte(`"Namespace":"`+name+`"`)) && bytes.Contains(line, []byte(`"TaskQueue":"temporal-sys-per-ns-tq"`)) {
				return nil
			}
		}
		return fmt.Errorf("waiting for namespace worker %s", name)
	})
}

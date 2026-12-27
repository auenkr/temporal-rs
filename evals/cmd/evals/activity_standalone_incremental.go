package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type incrementalActivity struct {
	barrier string
	query   *wf.DescribeActivityExecutionRequest
	result  *common.Payloads
	rows    map[string]string
}

func incrementalBeats(ctx context.Context, active, standby *restoreCluster, name string, t *wf.PollActivityTaskQueueResponse, held *failoverActivity) error {
	q := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: t.ActivityId, RunId: t.ActivityRunId, IncludeHeartbeatDetails: true}
	run := uuid.MustParse(t.ActivityRunId)
	gap := os.Getenv("FAILBACK_MISSING_BASE") == "true" && strings.HasPrefix(t.ActivityId, "delta-")
	for count := 1; count <= 2; count++ {
		prior, err := standaloneRows(ctx, "global_"+standby.name, run)
		if err != nil {
			return err
		}
		p := &common.Payloads{Payloads: []*common.Payload{{Data: []byte(fmt.Sprintf("checkpoint-%s-%d", run, count))}}}
		if _, err := active.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: t.TaskToken, Details: p, Identity: held.poll.Identity}); err != nil {
			return err
		}
		source, err := active.workflow.DescribeActivityExecution(ctx, q)
		if err != nil || source.GetInfo().GetLastHeartbeatTime() == nil || !proto.Equal(source.GetInfo().GetHeartbeatDetails(), p) || int(source.GetInfo().GetTotalHeartbeatCount()) != count {
			return fmt.Errorf("source heartbeat %d: %v %v", count, source, err)
		}
		if gap && count == 1 {
			if err := awaitRestore(ctx, "withheld intermediate mutation", func(context.Context) error {
				if !standby.activityRelay.missingBase.Load() {
					return fmt.Errorf("waiting for mutation 2")
				}
				return nil
			}); err != nil {
				return err
			}
			rows, err := standaloneRows(ctx, "global_standby", run)
			if err != nil || rows != prior {
				return fmt.Errorf("receiver changed before gap: %v", err)
			}
			continue
		}
		if err := awaitRestore(ctx, "durable incremental heartbeat", func(ctx context.Context) error {
			d, err := standby.workflow.DescribeActivityExecution(ctx, q)
			i := d.GetInfo()
			if err != nil || i.GetRunId() != t.ActivityRunId || i.GetAttempt() != 1 || int(i.GetTotalHeartbeatCount()) != count || !proto.Equal(i.GetHeartbeatDetails(), p) || !proto.Equal(i.GetLastHeartbeatTime(), source.GetInfo().GetLastHeartbeatTime()) {
				return fmt.Errorf("heartbeat %d: %v %v", count, i, err)
			}
			rows, err := standaloneRows(ctx, "global_"+standby.name, run)
			if err != nil || rows == prior {
				return fmt.Errorf("heartbeat rows unchanged: %v", err)
			}
			return nil
		}); err != nil {
			return err
		}
		fmt.Printf("durable heartbeat run=%s count=%d\n", run, count)
		if gap {
			relay := standby.activityRelay
			node := relay.gapMutation.Load().GetStateMutation().GetUpdatedChasmNodes()["LastHeartbeat"]
			if relay.gapSyncs.Load() != 1 || relay.gapVerified.Load() || node.GetMetadata().GetLastUpdateVersionedTransition().GetTransitionCount() != 3 {
				return fmt.Errorf("missing direct gap recovery")
			}
			for _, db := range []string{"global_active", "global_standby"} {
				rows, err := standaloneRows(ctx, db, run)
				if err != nil {
					return err
				}
				if err := checkOutboundRow(rows, "LastHeartbeat", node); err != nil {
					return fmt.Errorf("gap repair %s: %w", db, err)
				}
			}
			fmt.Printf("gap repair durable on both clusters run=%s transition=3\n", run)
		}
		if active.outbound != nil {
			if err := active.outbound.acked(ctx, t, count+1); err != nil {
				return err
			}
		}
	}
	return nil
}

func prepareIncremental(ctx context.Context, active, standby *restoreCluster, name, ns string, held *failoverActivity) (*incrementalActivity, error) {
	id := "delta-" + uuid.NewString()
	start, err := active.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: held.poll.Identity, ActivityType: &common.ActivityType{Name: "incremental"}, TaskQueue: held.poll.TaskQueue, StartToCloseTimeout: durationpb.New(4 * time.Minute), RequestEagerExecution: true})
	t := start.GetEagerActivityTask()
	if err != nil || t.GetActivityId() != id || t.GetActivityRunId() != start.GetRunId() || len(t.GetTaskToken()) == 0 {
		return nil, fmt.Errorf("incremental start: %v", err)
	}
	run, err := uuid.Parse(t.ActivityRunId)
	if err != nil {
		return nil, err
	}
	d := &incrementalActivity{query: &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: t.ActivityRunId, IncludeOutcome: true, IncludeHeartbeatDetails: true}, result: &common.Payloads{Payloads: []*common.Payload{{Data: []byte("closed-" + t.ActivityRunId)}}}, rows: map[string]string{}}
	if err := awaitRestore(ctx, "initial activity durable", func(ctx context.Context) error { _, err := standaloneRows(ctx, "global_standby", run); return err }); err != nil {
		return nil, err
	}
	if err := incrementalBeats(ctx, active, standby, name, t, held); err != nil {
		return nil, err
	}
	if _, err := active.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: t.TaskToken, Identity: held.poll.Identity, Result: d.result}); err != nil {
		return nil, err
	}
	if err := awaitRestore(ctx, "replicated terminal mutation", func(ctx context.Context) error { return d.verify(ctx, standby) }); err != nil {
		return nil, err
	}
	for _, db := range []string{"global_active", "global_standby"} {
		rows, err := standaloneRows(ctx, db, run)
		if err != nil {
			return nil, err
		}
		d.rows[db] = rows
	}
	shard := func(id string) uint32 { return farm.Fingerprint32([]byte(ns+"_"+id)) % 4 }
	for {
		d.barrier = "barrier-" + uuid.NewString()
		if shard(d.barrier) == shard(id) {
			break
		}
	}
	return d, nil
}

func (d *incrementalActivity) verify(ctx context.Context, cell *restoreCluster) error {
	v, err := cell.workflow.DescribeActivityExecution(ctx, d.query)
	i := v.GetInfo()
	if err != nil || i.GetRunId() != d.query.RunId || i.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || i.GetCloseTime() == nil || i.GetTotalHeartbeatCount() != 2 || !proto.Equal(v.GetOutcome().GetResult(), d.result) {
		return fmt.Errorf("incremental terminal: %v %v", v, err)
	}
	for db, prior := range d.rows {
		rows, err := standaloneRows(ctx, db, uuid.MustParse(d.query.RunId))
		if err != nil || rows != prior {
			return fmt.Errorf("replay changed %s rows: %v", db, err)
		}
	}
	fmt.Printf("incremental terminal run=%s cell=%s checked databases=%d\n", d.query.RunId, cell.name, len(d.rows))
	return nil
}

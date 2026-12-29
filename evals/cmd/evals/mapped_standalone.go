package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	rep "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/chasm"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func mappedStandalone() bool {
	return liveMapped() && os.Getenv("MAPPED_STANDALONE") == "true"
}

func standaloneType() uint32 { return chasm.GenerateTypeID("activity.activity") }

func (g *cleanupGate) standaloneRoute(task *rep.ReplicationTask, source, target string, stream int32) {
	sync := task.GetSyncVersionedTransitionTaskAttributes()
	verify := task.GetVerifyVersionedTransitionTaskAttributes()
	ns, id, run, kind := sync.GetNamespaceId(), sync.GetWorkflowId(), sync.GetRunId(), sync.GetArchetypeId()
	if verify != nil {
		ns, id, run, kind = verify.NamespaceId, verify.WorkflowId, verify.RunId, verify.ArchetypeId
	}
	if !strings.HasPrefix(id, "cleanup-") {
		return
	}
	hash := farm.Fingerprint32([]byte(ns + "_" + id))
	vt := task.GetVersionedTransition()
	if fmt.Sprint(hash%4+1) != source || fmt.Sprint(hash%8+1) != target || kind != standaloneType() || vt.GetNamespaceFailoverVersion() != 1 || run == "" {
		g.wrong.Store(true)
	}
	fmt.Printf("mapped delivery source=%s standby=%s task=%d transition=%d verify=%t stream=%d run=%s\n", source, target, task.SourceTaskId, vt.GetTransitionCount(), verify != nil, stream, run)
	if vt.GetTransitionCount() != 2 {
		return
	}
	if sync != nil {
		artifact := sync.GetVersionedTransitionArtifact()
		nodes := artifact.GetSyncWorkflowStateMutationAttributes().GetStateMutation().GetUpdatedChasmNodes()
		if snap := artifact.GetSyncWorkflowStateSnapshotAttributes(); snap != nil {
			nodes = snap.GetState().GetChasmNodes()
		}
		var beat activity.ActivityHeartbeatState
		if proto.Unmarshal(nodes["LastHeartbeat"].GetData().GetData(), &beat) != nil || beat.TotalHeartbeatCount != 1 || !proto.Equal(beat.Details, mappedBeat(run)) {
			g.wrong.Store(true)
		}
	}
	switch {
	case strings.HasPrefix(id, "cleanup-prefix-"):
		g.prefix.CompareAndSwap(0, task.SourceTaskId)
	case strings.HasPrefix(id, "cleanup-target-"):
		if sync != nil {
			g.target.CompareAndSwap(0, task.SourceTaskId)
		}
		if old := g.disconnected.Load(); old > 0 && stream > old && g.target.Load() == task.SourceTaskId {
			if verify == nil {
				g.wrong.Store(true)
			}
			g.replayed.Store(stream)
			fmt.Printf("mapped standalone replay task=%d verify=%t stream=%d\n", task.SourceTaskId, verify != nil, stream)
		}
	case strings.HasPrefix(id, "cleanup-fanin-"):
		g.fanin.CompareAndSwap(0, task.SourceTaskId)
	}
}

func startMappedStandalone(ctx context.Context, r *wf.StartWorkflowExecutionRequest, a, b, c *restoreCluster) (*common.WorkflowExecution, error) {
	start, err := a.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
		Namespace: r.Namespace, ActivityId: r.WorkflowId, RequestId: r.RequestId, Identity: r.Identity,
		ActivityType: &common.ActivityType{Name: "mapped"}, TaskQueue: r.TaskQueue,
		StartToCloseTimeout: durationpb.New(8 * time.Minute), RequestEagerExecution: true,
	})
	t := start.GetEagerActivityTask()
	if err != nil || t.GetActivityId() != r.WorkflowId || t.GetActivityRunId() != start.GetRunId() || t.GetAttempt() != 1 || len(t.GetTaskToken()) == 0 {
		return nil, fmt.Errorf("mapped eager activity: %v", err)
	}
	run := &common.WorkflowExecution{WorkflowId: r.WorkflowId, RunId: start.RunId}
	id := uuid.MustParse(run.RunId)
	// Separate the initial transition from its heartbeat on both peers.
	if err := awaitRestore(ctx, "standalone roots committed", func(ctx context.Context) error {
		for _, peer := range []*restoreCluster{b, c} {
			row, err := (&workerCluster{restoreCluster: peer}).sql(ctx, fmt.Sprintf("SELECT count(*) FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND octet_length(chasm_path)=0", id[:]))
			if err != nil || row != "1" {
				return fmt.Errorf("missing initial root on %s: %v", peer.name, err)
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	_, err = a.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{
		Namespace: r.Namespace, TaskToken: t.TaskToken, Identity: r.Identity, Details: mappedBeat(run.RunId),
	})
	return run, err
}

func checkMappedStandalone(ctx context.Context, name, ns string, run *common.WorkflowExecution, cells ...*restoreCluster) error {
	return checkMappedBeat(ctx, name, ns, run, 1, mappedBeat(run.RunId), cells...)
}

func checkMappedBeat(ctx context.Context, name, ns string, run *common.WorkflowExecution, count int64, details *common.Payloads, cells ...*restoreCluster) error {
	hash := farm.Fingerprint32([]byte(ns + "_" + run.WorkflowId))
	id := uuid.MustParse(run.RunId)
	query := fmt.Sprintf("SELECT shard_id,encode(metadata,'hex'),encode(data,'hex') FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND chasm_path=convert_to('LastHeartbeat','UTF8')", id[:])
	var original *activity.ActivityHeartbeatState
	for i, cell := range cells {
		row, err := (&workerCluster{restoreCluster: cell}).sql(ctx, query)
		fields := strings.Split(row, "|")
		if err != nil || len(fields) != 3 || fields[0] != fmt.Sprint(hash%[]uint32{4, 8, 2}[i]+1) {
			return fmt.Errorf("missing mapped standalone row on %s: %v", cell.name, err)
		}
		var meta pb.ChasmNodeMetadata
		raw, err := hex.DecodeString(fields[1])
		if err != nil || proto.Unmarshal(raw, &meta) != nil || meta.GetLastUpdateVersionedTransition().GetTransitionCount() != count+1 || meta.GetLastUpdateVersionedTransition().GetNamespaceFailoverVersion() != 1 {
			return fmt.Errorf("invalid standalone transition on %s", cell.name)
		}
		beat := &activity.ActivityHeartbeatState{}
		raw, err = hex.DecodeString(fields[2])
		if err != nil || proto.Unmarshal(raw, beat) != nil || beat.TotalHeartbeatCount != count || beat.RecordedTime == nil || !proto.Equal(beat.Details, details) || (original != nil && !proto.Equal(original, beat)) {
			return fmt.Errorf("standalone heartbeat mismatch on %s", cell.name)
		}
		original = beat
		desc, err := cell.workflow.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: run.WorkflowId, RunId: run.RunId, IncludeHeartbeatDetails: true})
		info := desc.GetInfo()
		if err != nil || info.GetRunId() != run.RunId || info.GetTotalHeartbeatCount() != count || !proto.Equal(info.GetHeartbeatDetails(), beat.Details) || !proto.Equal(info.GetLastHeartbeatTime(), beat.RecordedTime) {
			return fmt.Errorf("standalone describe mismatch on %s: %v", cell.name, err)
		}
	}
	fmt.Printf("mapped standalone durable run=%s source=%d standby=%d replica=%d transition=%d\n", run.RunId, hash%4+1, hash%8+1, hash%2+1, count+1)
	return nil
}

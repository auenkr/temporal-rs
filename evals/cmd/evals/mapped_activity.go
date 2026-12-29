package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	rep "go.temporal.io/server/api/replication/v1"
	"google.golang.org/protobuf/proto"
)

func mappedBeat(run string) *common.Payloads {
	return &common.Payloads{Payloads: []*common.Payload{{Data: []byte("resume-" + run)}}}
}

// Activity start and heartbeat can produce distinct tasks. Select the first
// sync containing the actual heartbeat, never the preceding HistoryV2 batch.
func (g *cleanupGate) activityRoute(task *rep.ReplicationTask, source, target string) {
	a := task.GetSyncActivityTaskAttributes()
	if !strings.HasPrefix(a.GetWorkflowId(), "cleanup-") {
		return
	}
	hash := farm.Fingerprint32([]byte(a.NamespaceId + "_" + a.WorkflowId))
	if fmt.Sprint(hash%4+1) != source || fmt.Sprint(hash%8+1) != target || a.ScheduledEventId != 5 || a.Attempt != 1 {
		g.wrong.Store(true)
	}
	if a.Details == nil {
		return
	}
	if !proto.Equal(a.Details, mappedBeat(a.RunId)) || a.LastHeartbeatTime == nil || a.StartedEventId == 0 {
		g.wrong.Store(true)
		return
	}
	switch {
	case strings.HasPrefix(a.WorkflowId, "cleanup-prefix-"):
		g.prefix.CompareAndSwap(0, task.SourceTaskId)
	case strings.HasPrefix(a.WorkflowId, "cleanup-target-"):
		g.target.CompareAndSwap(0, task.SourceTaskId)
	case strings.HasPrefix(a.WorkflowId, "cleanup-fanin-"):
		g.fanin.CompareAndSwap(0, task.SourceTaskId)
	}
	fmt.Printf("mapped delivery source=%s standby=%s task=%d SyncActivity run=%s\n", source, target, task.SourceTaskId, a.RunId)
}

func checkMappedHeartbeat(ctx context.Context, ns string, run *common.WorkflowExecution, cells ...*restoreCluster) error {
	hash := farm.Fingerprint32([]byte(ns + "_" + run.WorkflowId))
	id := uuid.MustParse(run.RunId)
	query := fmt.Sprintf("SELECT shard_id,encode(data,'hex') FROM activity_info_maps WHERE run_id=decode('%x','hex') AND schedule_id=5", id[:])
	var source *pb.ActivityInfo
	for i, cell := range cells {
		expected := hash%[]uint32{4, 8, 2}[i] + 1
		row, err := (&workerCluster{restoreCluster: cell}).sql(ctx, query)
		if err != nil {
			return err
		}
		shard, raw, ok := strings.Cut(row, "|")
		if !ok || shard != fmt.Sprint(expected) {
			return fmt.Errorf("%s missing heartbeat on shard %d for %s", cell.name, expected, run.RunId)
		}
		data, err := hex.DecodeString(raw)
		a := &pb.ActivityInfo{}
		if err != nil || proto.Unmarshal(data, a) != nil || a.ScheduledEventId != 5 || a.StartedEventId == 0 || a.Attempt != 1 || a.LastHeartbeatUpdateTime == nil || !proto.Equal(a.LastHeartbeatDetails, mappedBeat(run.RunId)) {
			return fmt.Errorf("%s heartbeat missing or mismatched for %s", cell.name, run.RunId)
		}
		if source == nil {
			source = a
		} else if !proto.Equal(a.LastHeartbeatUpdateTime, source.LastHeartbeatUpdateTime) || !proto.Equal(a.ScheduledTime, source.ScheduledTime) || a.Stamp != source.Stamp || a.Version != source.Version {
			return fmt.Errorf("%s activity metadata diverged for %s", cell.name, run.RunId)
		}
	}
	fmt.Printf("mapped heartbeat persisted run=%s source=%d standby=%d replica=%d event=5 attempt=1\n", run.RunId, hash%4+1, hash%8+1, hash%2+1)
	return nil
}

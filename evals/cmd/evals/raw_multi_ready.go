package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

// Use one database snapshot, with a distinct stream and task per shard.
// Do not compare positions from different queues, even when IDs coincide.
func (r *rawProcess) sampleAll(ctx context.Context, standby *restoreCluster) ([4]reverseSample, bool, error) {
	var samples [4]reverseSample
	var streams [4]*reverseStream
	for i := range samples {
		streams[i] = r.lane(i + 1).live.Load()
		if streams[i] != nil {
			samples[i].ack = streams[i].ack.Load()
		}
	}
	db := &workerCluster{restoreCluster: standby}
	rows, err := db.sql(ctx, "SELECT encode(data,'hex') FROM shards WHERE shard_id BETWEEN 1 AND 4 ORDER BY shard_id")
	if err != nil {
		return samples, false, err
	}
	lines := strings.Fields(rows)
	if len(lines) != len(samples) {
		return samples, false, fmt.Errorf("expected four standby shard rows, got %d", len(lines))
	}
	for i, row := range lines {
		data, err := hex.DecodeString(row)
		var shard pb.ShardInfo
		if err != nil || proto.Unmarshal(data, &shard) != nil {
			return samples, false, fmt.Errorf("invalid standby shard %d", i+1)
		}
		scopes := shard.QueueStates[3].GetReaderStates()[1<<32|int64(i+1)].GetScopes()
		if len(scopes) != 1 {
			return samples, false, fmt.Errorf("shard %d has %d reverse reader scopes", i+1, len(scopes))
		}
		samples[i].persisted = scopes[0].GetRange().GetInclusiveMin().GetTaskId()
	}
	ready := true
	for i, stream := range streams {
		samples[i].fresh = stream != nil && r.lane(i+1).live.Load() == stream
		ready = ready && samples[i].ready(r.targets[i])
	}
	return samples, ready, nil
}

func (r *rawProcess) waitAll(ctx context.Context, standby *restoreCluster, held bool) error {
	return awaitRestore(ctx, "reverse readiness across four shards", func(call context.Context) error {
		samples, ready, err := r.sampleAll(call, standby)
		if err != nil {
			return err
		}
		if held && (ready || samples[0].ack > r.targets[0] || samples[0].persisted > r.targets[0]) {
			standby.terminal.unsafe.Store(true)
			return fmt.Errorf("shard 1 passed its held task")
		}
		for i, sample := range samples {
			if !sample.fresh || sample.ack <= 0 || sample.ready(r.targets[i]) != (!held || i != 0) {
				return fmt.Errorf("shard %d target=%d sample=%+v held=%t", i+1, r.targets[i], sample, held)
			}
		}
		if ready == held || standby.terminal.unsafe.Load() {
			return fmt.Errorf("unexpected aggregate readiness %t while held=%t", ready, held)
		}
		fmt.Printf("reverse multi pid=%d held=%t targets=%v samples=%+v ready=%t\n", r.cmd.Process.Pid, held, r.targets, samples, ready)
		return nil
	})
}

// Fixture writes are separate from the readiness observation. Start one
// independent workflow per healthy shard while shard 1 is gated.
func (r *rawProcess) seedHealthy(ctx context.Context, standby, active *restoreCluster, name, run string) error {
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	desc, err := standby.workflow.DescribeNamespace(local, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	if err := r.heldTarget(ctx, standby, run); err != nil {
		return err
	}
	r.targets[0] = r.task.Load()
	for i := 1; i < len(r.targets); i++ {
		req := smokeStartRequest(name)
		for {
			req.WorkflowId = "ready-shard-" + uuid.NewString()
			if farm.Fingerprint32([]byte(desc.NamespaceInfo.Id+"_"+req.WorkflowId))%4 == uint32(i) {
				break
			}
		}
		started, err := standby.workflow.StartWorkflowExecution(local, req)
		if err != nil {
			return err
		}
		execution := &commonpb.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
		want, err := fullLocalHistory(local, standby.workflow, name, execution)
		if err != nil || len(want.GetEvents()) != 2 {
			return fmt.Errorf("shard %d start history: %v", i+1, err)
		}
		lane := r.lane(i + 1)
		if err := awaitRestore(local, fmt.Sprintf("healthy reverse shard %d", i+1), func(call context.Context) error {
			observed := lane.run.Load()
			if observed == nil || *observed != started.RunId || lane.task.Load() <= 0 {
				return fmt.Errorf("waiting for run %s on shard %d", started.RunId, i+1)
			}
			got, err := fullLocalHistory(call, active.workflow, name, execution)
			if err != nil || !proto.Equal(got, want) {
				return fmt.Errorf("shard %d replicated history mismatch: %v", i+1, err)
			}
			return nil
		}); err != nil {
			return err
		}
		r.targets[i] = lane.task.Load()
	}
	return r.waitAll(ctx, standby, true)
}

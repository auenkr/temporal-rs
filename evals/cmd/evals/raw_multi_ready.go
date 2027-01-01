package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	server "go.temporal.io/server/common"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

func rawSplitPriority() bool {
	return os.Getenv("RAW_TIERED") == "true" && os.Getenv("RAW_MAPPING") != ""
}

func reverseCounts() (int, int) {
	switch os.Getenv("RAW_MAPPING") {
	case "2to4":
		return 2, 4
	case "4to2":
		return 4, 2
	default:
		return 4, 4
	}
}

type rawPair struct{ source, target int }

// The larger cluster's shard uniquely identifies a stream in either direction.
func rawPairs(reverse bool) [4]rawPair {
	sources, targets := reverseCounts()
	if !reverse {
		sources, targets = targets, sources
	}
	var pairs [4]rawPair
	for source := 1; source <= sources; source++ {
		for _, target := range server.MapShardID(int32(sources), int32(targets), int32(source)) {
			pairs[max(source, int(target))-1] = rawPair{source, int(target)}
		}
	}
	return pairs
}

func (r *rawProcess) allReady(samples [4]reverseSample) bool {
	for i, sample := range samples {
		if !sample.ready(r.targets[i]) {
			return false
		}
	}
	return true
}

// Use one database snapshot, with a distinct stream and task per pair.
// Do not compare positions from different queues, even when IDs coincide.
func (r *rawProcess) sampleAll(ctx context.Context, standby *restoreCluster, held bool) ([4]reverseSample, bool, error) {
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
	sources, _ := reverseCounts()
	if len(lines) != sources {
		return samples, false, fmt.Errorf("expected %d standby shard rows, got %d", sources, len(lines))
	}
	var shards [4]pb.ShardInfo
	for i, row := range lines {
		data, err := hex.DecodeString(row)
		if err != nil || proto.Unmarshal(data, &shards[i]) != nil {
			return samples, false, fmt.Errorf("invalid standby shard %d", i+1)
		}
	}
	for i, pair := range rawPairs(true) {
		reader := shards[pair.source-1].QueueStates[3].GetReaderStates()[1<<32|int64(pair.target)]
		samples[i].persisted, err = reverseNext(reader)
		if err != nil {
			return samples, false, fmt.Errorf("pair %v: %w", pair, err)
		}
	}
	for i, stream := range streams {
		samples[i].fresh = stream != nil && r.lane(i+1).live.Load() == stream
	}
	ready := r.allReady(samples)
	if os.Getenv("RAW_TIERED") == "true" {
		reader := shards[0].QueueStates[3].GetReaderStates()[1<<32|1]
		ids, err := tieredPositions(reader.Scopes)
		if err != nil {
			return samples, false, err
		}
		fmt.Printf("live reverse tiered pid=%d overall/high/low=%v target=%d ready=%t\n", r.cmd.Process.Pid, ids, r.targets[0], ready)
		if held && rawSplitPriority() && samples[0].fresh {
			wire := streams[0].positions.Load()
			target := r.targets[0]
			blocked, free := 0, 1
			if os.Getenv("RAW_HOLD_LOW") == "true" {
				blocked, free = 1, 0
			}
			if ids[blocked+1] > target || (wire != nil && wire[blocked] > target) {
				standby.terminal.unsafe.Store(true)
				return samples, false, fmt.Errorf("priority index %d passed held task %d", blocked, target)
			}
			if wire == nil || wire[free] <= target || ids[free+1] <= target {
				return samples, false, fmt.Errorf("waiting for priority index %d past %d, wire=%v persisted=%v", free, target, wire, ids)
			}
			fmt.Printf("live priority split target=%d wire high/low=%v persisted=%v\n", target, *wire, ids)
		}
		if ready {
			if err := checkScopeCopies(reader, samples[0], r.targets[0]); err != nil {
				return samples, false, err
			}
			fmt.Println("synthetic tiered controls passed: high lag, low lag, missing, ambiguous, catch-up")
		}
	}
	return samples, ready, nil
}

func (r *rawProcess) waitAll(ctx context.Context, standby *restoreCluster, held bool) error {
	return awaitRestore(ctx, "reverse readiness across four shards", func(call context.Context) error {
		samples, ready, err := r.sampleAll(call, standby, held)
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
		if ready {
			for i := range samples {
				missing, stale := samples, samples
				missing[i].persisted = 0
				stale[i].fresh = false
				if r.allReady(missing) || r.allReady(stale) {
					return fmt.Errorf("accepted missing or stale pair %d", i+1)
				}
			}
		}
		fmt.Printf("reverse multi pid=%d pairs=%v held=%t targets=%v samples=%+v ready=%t\n", r.cmd.Process.Pid, rawPairs(true), held, r.targets, samples, ready)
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
	start := 1
	if os.Getenv("RAW_HOLD_LOW") == "true" {
		start = 0
	}
	for i := start; i < len(r.targets); i++ {
		req := smokeStartRequest(name)
		for {
			req.WorkflowId = "ready-shard-" + uuid.NewString()
			if i == 0 {
				req.WorkflowId = "live-high-" + uuid.NewString()
			}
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
			if i != 0 && (observed == nil || *observed != started.RunId || lane.task.Load() <= 0) {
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
		if i != 0 {
			r.targets[i] = lane.task.Load()
		}
	}
	return r.waitAll(ctx, standby, true)
}

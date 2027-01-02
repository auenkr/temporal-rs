package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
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
		samples[0].low = ids[2]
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

// Interleave the separate-shard control after the first blocked-pair probe.
func probeLane(index int) int {
	if index == 1 {
		return 1
	}
	return 0
}

// The retry middle counts as one blocked workflow. Index 1 is the
// separate-pair control. Restore the remaining prefix in two groups.
func lowBlockCount() int {
	n, _ := strconv.Atoi(os.Getenv("RAW_BLOCK_COUNT"))
	return n
}

func lowProbeGate(i int) int {
	if n := lowBlockCount(); n > 0 {
		switch {
		case i == 1 || i >= n:
			return -1
		case i <= n/2:
			return 0
		default:
			return 1
		}
	}
	if i == 0 || i == 14 {
		return i / 14
	}
	return -1
}

// Prepare closed workflows while the source is active. Their ordinary HIGH
// history is withheld, and no LOW import is requested until both swaps finish.
func (r *rawProcess) seedOutageProbes(ctx context.Context, source *restoreCluster) error {
	b := r.bootstrap
	count := 2
	if os.Getenv("RAW_LOW_BACKLOG") == "true" {
		count = 9
	}
	if os.Getenv("RAW_MULTI_BLOCK") == "true" {
		count = max(3, lowBlockCount()) + 24
	}
	r.probes = make([]*rawBootstrap, count)
	if os.Getenv("RAW_CANCEL_WORK") == "true" {
		if err := observeCancelWork(ctx, b.receiver); err != nil {
			return err
		}
	}
	for i := range r.probes {
		if r.probes[i] != nil {
			continue
		}
		req := smokeStartRequest(b.name)
		for {
			req.WorkflowId = fmt.Sprintf("outage-progress-%d-%s", i, uuid.NewString())
			if farm.Fingerprint32([]byte(b.ns+"_"+req.WorkflowId))%4 == uint32(probeLane(i)) {
				break
			}
		}
		start, err := source.workflow.StartWorkflowExecution(ctx, req)
		if err != nil {
			return err
		}
		run := &commonpb.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
		if kind := terminalProbe(i); kind == "continue" || kind == "continued" {
			head, err := finishActivityRoot(ctx, source, b.receiver, b.ns, req, run, true)
			if err != nil {
				return err
			}
			r.probes[i], r.probes[i+1] = head, head.next
			if kind == "continued" {
				r.probes[i], r.probes[i+1] = head.next, head
			}
			continue
		}
		if kind := terminalProbe(i); kind != "" {
			want, err := closeTerminalProbe(ctx, source, req, run, kind)
			if err != nil {
				return err
			}
			r.probes[i] = &rawBootstrap{name: b.name, ns: b.ns, run: run, want: want, receiver: b.receiver}
			continue
		}
		if _, err := source.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{
			Namespace: b.name, WorkflowExecution: run, Reason: "independent LOW " + run.RunId,
		}); err != nil {
			return err
		}
		want, err := fullLocalHistory(ctx, source.workflow, b.name, run)
		if err != nil || len(want.GetEvents()) != 3 || want.Events[2].GetWorkflowExecutionTerminatedEventAttributes() == nil {
			return fmt.Errorf("independent history %d: %v", i, err)
		}
		r.probes[i] = &rawBootstrap{name: b.name, ns: b.ns, run: run, want: want, receiver: b.receiver}
	}
	return nil
}

func (r *rawProcess) checkOutageProbes(ctx context.Context, source *restoreCluster, held bool, blocked int64) error {
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	if held {
		for i, probe := range r.probes {
			if os.Getenv("RAW_LOW_WAVES") == "true" && i > 64 && (i-64)%6 == 0 {
				until := time.Now().Add(4 * time.Second)
				if i == 70 {
					for time.Now().Before(until) && local.Err() == nil {
						visible := false
						for _, p := range r.probes[64:i] {
							got, err := fullLocalHistory(local, p.receiver.workflow, p.name, &commonpb.WorkflowExecution{WorkflowId: p.run.WorkflowId})
							if err == nil && proto.Equal(got, p.want) {
								fmt.Printf("LOW timing firstHealthyMs=%d\n", time.Now().UnixMilli()-r.firstWave)
								visible = true
								break
							}
						}
						if visible {
							break
						}
						time.Sleep(150 * time.Millisecond)
					}
				}
				select {
				case <-local.Done():
					return local.Err()
				case <-time.After(time.Until(until)):
				}
				samples, _, err := r.sampleAll(local, source, false)
				if err != nil {
					return err
				}
				visible := 0
				for _, previous := range r.probes[64:i] {
					got, err := fullLocalHistory(local, previous.receiver.workflow, previous.name, &commonpb.WorkflowExecution{WorkflowId: previous.run.WorkflowId})
					if err == nil && proto.Equal(got, previous.want) {
						visible++
					}
				}
				fmt.Printf("LOW wave sent=%d visible=%d wire=%d durable=%d ceiling=%d\n", i-64, visible, r.maxLow.Load(), samples[0].low, blocked)
				if r.maxLow.Load() > blocked || samples[0].low > blocked || samples[0].low <= 0 || r.recovered.Load() != nil || (i == 82 && visible < 6) {
					return fmt.Errorf("unsafe or stalled LOW wave")
				}
			}
			if err := probe.absent(local); err != nil {
				return err
			}
			if lowBlockCount() == 64 && i >= 64 {
				if i == 64 {
					r.firstWave = time.Now().UnixMilli()
				}
				fmt.Printf("LOW profile generate index=%d run=%s ms=%d\n", i, probe.run.RunId, time.Now().UnixMilli())
			}
			generated, err := adminservice.NewAdminServiceClient(source.conn).GenerateLastHistoryReplicationTasks(local, &adminservice.GenerateLastHistoryReplicationTasksRequest{
				Namespace: probe.name, Execution: probe.run, TargetClusters: []string{probe.receiver.name},
			})
			if err != nil || generated.GetHistoryLength() != int64(len(probe.want.Events)) {
				return fmt.Errorf("generate independent LOW: %v %v", generated, err)
			}
		}
	}
	if held && os.Getenv("RAW_MULTI_BLOCK") == "true" {
		return r.staggerProbes(local, source, blocked)
	}
	started := time.Now()
	return awaitRestore(local, "independent LOW progress", func(call context.Context) error {
		samples, _, err := r.sampleAll(call, source, false)
		if err != nil {
			return err
		}
		if held && (r.maxLow.Load() > blocked || samples[0].persisted > blocked || r.recovered.Load() != nil) {
			source.terminal.unsafe.Store(true)
			return fmt.Errorf("unsafe independent progress blocked=%d low=%d persisted=%d", blocked, r.maxLow.Load(), samples[0].persisted)
		}
		sameVisible := 0
		lastSame := r.task.Load()
		for i, probe := range r.probes {
			lane := probeLane(i)
			var id int64
			if observed, ok := r.probeIDs.Load(probe.run.RunId); ok {
				event := observed.(*rawReport)
				id = event.ID
				if event.Shard != lane+1 || id <= 0 || (lane == 0 && id <= lastSame) {
					return fmt.Errorf("unexpected independent task pair=%d id=%d", event.Shard, id)
				}
				if lane == 0 {
					lastSame = id
				}
			}
			visible := true
			if held || lowBlockCount() == 0 {
				rows, err := probe.rows(call)
				if err != nil {
					return err
				}
				visible = rows != "0|0|0"
			}
			if visible {
				got, err := fullLocalHistory(call, probe.receiver.workflow, probe.name, probe.lookupProbe())
				if err != nil || !proto.Equal(got, probe.want) || id == 0 {
					return fmt.Errorf("independent current history pair=%d id=%d: %v", lane+1, id, err)
				}
				if lane == 0 {
					sameVisible++
				}
			}
			s := samples[lane]
			fmt.Printf("independent LOW outage=%t pair=%d elapsedMs=%d task=%d visible=%t ack=%d persisted=%d fresh=%t\n", held, lane+1, time.Since(started).Milliseconds(), id, visible, s.ack, s.persisted, s.fresh)
			if (!held || lane == 1) && (!visible || !s.ready(id)) {
				return fmt.Errorf("waiting for independent pair %d", lane+1)
			}
		}
		elapsed := time.Since(started)
		fmt.Printf("LOW backlog held=%t visible=%d/%d elapsedMs=%d blocked=%d last=%d persisted=%d other=%d\n", held, sameVisible, len(r.probes)-1, elapsed.Milliseconds(), blocked, lastSame, samples[0].persisted, samples[1].persisted)
		if sameVisible != len(r.probes)-1 {
			return fmt.Errorf("same-shard progress %d/%d", sameVisible, len(r.probes)-1)
		}
		if held && time.Since(started) < 8*time.Second {
			return fmt.Errorf("observing same-shard progress")
		}
		return nil
	})
}

// A late non-current import must not rewrite the earlier current pointer.
func (r *rawProcess) checkEarlyOwner(ctx context.Context, tail *rawBootstrap, capture bool) error {
	id := uuid.MustParse(tail.run.RunId)
	row, err := (&workerCluster{restoreCluster: tail.receiver}).sql(ctx, fmt.Sprintf(`SELECT xmin, ctid FROM current_executions WHERE run_id=decode('%x','hex')`, id[:]))
	if err != nil || row == "" || (!capture && row != r.ownerMark) {
		return fmt.Errorf("successor-first owner changed %q -> %q: %v", r.ownerMark, row, err)
	}
	if capture {
		r.ownerMark = row
	}
	fmt.Printf("LOW successor-first current=%s predecessorHeld=%t owner=%s\n", tail.run.RunId, capture, row)
	return nil
}

func (r *rawProcess) restoreContinuationHistory(ctx context.Context, source *restoreCluster) error {
	tail, head := r.probes[32], r.probes[33]
	proving := os.Getenv("RAW_SWAP_TO_RUST") == "true"
	blocked := head
	if proving {
		blocked = tail
	}
	frame, ok := r.probeIDs.Load(blocked.run.RunId)
	if !ok {
		return fmt.Errorf("missing continuation LOW frame")
	}
	ceiling := frame.(*rawReport).ID
	err := awaitRestoreFor(ctx, 60*time.Second, "LOW predecessor history outage observed", func(call context.Context) error {
		samples, _, err := r.sampleAll(call, source, false)
		if err != nil {
			return err
		}
		low, hits := r.maxLow.Load(), r.missing.Load()
		if low > ceiling || samples[0].low > ceiling || samples[0].low <= 0 || hits > 100 {
			source.terminal.unsafe.Store(true)
		}
		if source.terminal.unsafe.Load() {
			return fmt.Errorf("unsafe predecessor history outage")
		}
		if _, ok := r.probeRead.Load(tail.run.RunId); !ok || hits < 2 {
			return fmt.Errorf("waiting for successor read and predecessor retries, hits=%d", hits)
		}
		if run := r.missRun.Load(); run == nil || *run != head.run.RunId {
			return fmt.Errorf("outage did not affect the expected predecessor")
		}
		if proving {
			if err := head.absent(call); err != nil {
				return err
			}
		} else {
			rows, err := head.rows(call)
			if err != nil || rows != "0|0|0" {
				return fmt.Errorf("predecessor visible during outage %q: %v", rows, err)
			}
			got, err := fullLocalHistory(call, tail.receiver.workflow, tail.name, tail.lookupProbe())
			if err != nil || !proto.Equal(got, tail.want) {
				return fmt.Errorf("missing exact successor during outage: %v", err)
			}
			if err := r.checkEarlyOwner(call, tail, true); err != nil {
				return err
			}
		}
		fmt.Printf("LOW missing predecessor hits=%d proving=%t wire=%d durable=%d ceiling=%d\n", hits, proving, low, samples[0].low, ceiling)
		return nil
	})
	if err != nil {
		return err
	}
	_, err = r.input.Write([]byte{8})
	return err
}

// Release in queue order. A successful read alone is insufficient evidence
// of recovery: require exact local visibility while the next gate stays shut.
func (r *rawProcess) staggerProbes(ctx context.Context, source *restoreCluster, middle int64) error {
	started := time.Now()
	for stage, release := range []byte{4, 6, 7} {
		if stage == 2 && terminalProbe(32) == "continued" {
			if err := r.restoreContinuationHistory(ctx, source); err != nil {
				return err
			}
		}
		stageStart := time.Now()
		err := awaitRestoreFor(ctx, 60*time.Second, fmt.Sprintf("LOW restoration stage %d", stage), func(call context.Context) error {
			samples, _, err := r.sampleAll(call, source, false)
			if err != nil {
				return err
			}
			blocked, last := middle, middle
			visible := 0
			var waiting []string
			var seen, required, maxHits int64
			expected := len(r.probes)
			for i, probe := range r.probes {
				value, ok := r.probeIDs.Load(probe.run.RunId)
				if !ok {
					return fmt.Errorf("waiting for LOW task %d", i)
				}
				event := value.(*rawReport)
				if event.Shard != probeLane(i)+1 || event.ID <= 0 || (i != 1 && event.ID <= last) {
					return fmt.Errorf("wrong LOW task %d on pair %d", event.ID, event.Shard)
				}
				if i != 1 {
					last = event.ID
				}
				if gate := lowProbeGate(i); gate >= 0 {
					// Go may serialize both runs behind the first blocked read.
					// Require every head to hit its gate and both runs to stay
					// absent. reportCatchup requires a final page per run.
					head := i == 0 || r.probes[i-1].next != probe
					// The second pair straddles the gates. Its predecessor
					// can start fetching only after the successor commits.
					if i > 0 && probe.next == r.probes[i-1] && stage < 2 {
						head = false
					}
					if head {
						required++
					}
					if count, ok := r.probeHits.Load(probe.run.RunId); ok {
						if head {
							seen++
						}
						maxHits = max(maxHits, count.(int64))
					}
					if stage <= gate+1 {
						if stage > 0 && len(waiting) == 0 {
							blocked = event.ID
						}
						expected--
						id := uuid.MustParse(probe.run.RunId)
						waiting = append(waiting, fmt.Sprintf("decode('%x','hex')", id[:]))
						continue
					}
				}
				got, err := fullLocalHistory(call, probe.receiver.workflow, probe.name, probe.lookupProbe())
				if err == nil && proto.Equal(got, probe.want) {
					if i == 1 && !samples[1].ready(event.ID) {
						return fmt.Errorf("control pair not covered")
					}
					visible++
				}
			}
			db := &workerCluster{restoreCluster: r.bootstrap.receiver}
			rows, err := db.sql(call, fmt.Sprintf("SELECT (SELECT count(*) FROM executions WHERE run_id IN (%[1]s)), (SELECT count(*) FROM current_executions WHERE run_id IN (%[1]s))", strings.Join(waiting, ",")))
			if err != nil {
				return err
			}
			low := r.maxLow.Load()
			fmt.Printf("LOW stagger stage=%d elapsedMs=%d stageMs=%d visible=%d/%d seen=%d maxHits=%d blocked=%d wireMax=%d durableLOW=%d last=%d other=%d ms=%d\n", stage, time.Since(started).Milliseconds(), time.Since(stageStart).Milliseconds(), visible, expected, seen, maxHits, blocked, low, samples[0].low, last, samples[1].persisted, time.Now().UnixMilli())
			if rows != "0|0" || low > blocked || samples[0].low > blocked || samples[0].low <= 0 || maxHits > 100 {
				source.terminal.unsafe.Store(true)
			}
			if source.terminal.unsafe.Load() {
				return fmt.Errorf("unsafe staggered progress or excess retries")
			}
			if visible != expected || seen != required || time.Since(started) < 8*time.Second {
				return fmt.Errorf("visible=%d/%d blocked reads=%d", visible, expected, seen)
			}
			b := r.bootstrap
			if stage == 0 {
				if r.recovered.Load() != nil {
					return fmt.Errorf("middle restored prematurely")
				}
				return b.verifyFirst(call, true)
			}
			if r.recovered.Load() == nil {
				return fmt.Errorf("waiting for middle retry")
			}
			if stage == 2 && terminalProbe(32) == "continued" {
				if os.Getenv("RAW_SWAP_TO_RUST") == "true" {
					if proof := r.proof.Load(); proof == nil || *proof != r.probes[33].run.RunId {
						return fmt.Errorf("waiting for restored predecessor proof")
					}
				}
				if err := r.checkEarlyOwner(call, r.probes[32], r.ownerMark == ""); err != nil {
					return err
				}
			}
			for _, run := range []*rawBootstrap{b, b.middle, b.next} {
				execution := run.run
				if run == b.next {
					execution = &commonpb.WorkflowExecution{WorkflowId: run.run.WorkflowId}
				}
				got, err := fullLocalHistory(call, b.receiver.workflow, b.name, execution)
				if err != nil || !proto.Equal(got, run.want) {
					return fmt.Errorf("waiting for recovered chain %s: %v", run.run.RunId, err)
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if _, err := r.input.Write([]byte{release}); err != nil {
			return err
		}
		r.released[stage] = time.Now().UnixMilli()
	}
	return nil
}

// All same-pair probes must have returned a nonempty terminal source page.
// Report the last such read in each cohort separately from local visibility.
func (r *rawProcess) reportCatchup() error {
	var last [3]int64
	for i, p := range r.probes {
		if i == 1 {
			continue
		}
		read, ok := r.probeRead.Load(p.run.RunId)
		if !ok {
			return fmt.Errorf("missing final source page for probe %d", i)
		}
		group := lowProbeGate(i) + 1
		last[group] = max(last[group], read.(int64))
	}
	now := time.Now().UnixMilli()
	fmt.Printf("LOW timing healthyReadMs=%d groupOneReadMs=%d groupTwoReadMs=%d finalReleaseToCoverMs=%d middleReleaseToCoverMs=%d\n",
		last[0]-r.firstWave, last[1]-r.released[1], last[2]-r.released[2], now-r.released[2], now-r.released[0])
	return nil
}

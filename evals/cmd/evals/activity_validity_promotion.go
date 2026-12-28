package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	errorpb "go.temporal.io/api/errordetails/v1"
	rep "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	details "go.temporal.io/server/api/errordetails/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func promoteValidity(ctx context.Context, active, standby *restoreCluster, clients []hs.HistoryServiceClient, name, ns, id string) error {
	if _, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &rep.NamespaceReplicationConfig{ActiveClusterName: standby.name}}); err != nil {
		return err
	}
	for _, cell := range []*restoreCluster{active, standby} {
		if err := awaitRestore(ctx, cell.name+" observed promotion while retry held", func(ctx context.Context) error {
			d, err := cell.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
			if err != nil || d.GetNamespaceInfo().GetId() != ns || d.GetFailoverVersion() != 2 || d.GetReplicationConfig().GetActiveClusterName() != standby.name {
				return fmt.Errorf("promotion pending: %v", err)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	shard := func(key string) uint32 { return farm.Fingerprint32([]byte(ns+"_"+key))%4 + 1 }
	missing := uuid.NewString()
	for shard(missing) != shard(id) {
		missing = uuid.NewString()
	}
	probe := &hs.SignalWorkflowExecutionRequest{NamespaceId: ns, SignalRequest: &wf.SignalWorkflowExecutionRequest{
		Namespace: name, WorkflowExecution: &common.WorkflowExecution{WorkflowId: missing}, SignalName: "promotion-probe", RequestId: uuid.NewString(),
	}}
	return awaitRestore(ctx, fmt.Sprintf("retry History ownership shard=%d", shard(id)), func(ctx context.Context) error {
		_, old := clients[0].SignalWorkflowExecution(ctx, probe)
		_, current := clients[1].SignalWorkflowExecution(ctx, probe)
		if old != nil && status.Code(current) == codes.NotFound {
			for _, detail := range status.Convert(old).Details() {
				if d, ok := detail.(*errorpb.NamespaceNotActiveFailure); ok && d.Namespace == name && d.CurrentCluster == active.name && d.ActiveCluster == standby.name {
					return nil
				}
			}
		}
		return fmt.Errorf("ownership pending old=%v new=%v", old, current)
	})
}

func rejectFormerPickup(ctx context.Context, former hs.HistoryServiceClient, req *hs.RecordActivityTaskStartedRequest, run uuid.UUID) error {
	before, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	resp, err := former.RecordActivityTaskStarted(ctx, req)
	fmt.Printf("former owner pickup err=%v\n", err)
	if resp != nil || status.Code(err) != codes.FailedPrecondition || len(status.Convert(err).Details()) != 1 {
		return fmt.Errorf("former owner pickup: %v", err)
	}
	d, ok := status.Convert(err).Details()[0].(*errorpb.NamespaceNotActiveFailure)
	if !ok || d.Namespace != req.PollRequest.Namespace || d.CurrentCluster != "active" || d.ActiveCluster != "standby" {
		return fmt.Errorf("former owner detail: %v", d)
	}
	after, err := standaloneRows(ctx, "global_active", run)
	if err != nil || before != after {
		return fmt.Errorf("former owner pickup changed storage: %v", err)
	}
	return nil
}

func promotedPickup(ctx context.Context, client hs.HistoryServiceClient, req *hs.RecordActivityTaskStartedRequest, run uuid.UUID, beforeReplay func(string) error) error {
	other := proto.Clone(req).(*hs.RecordActivityTaskStartedRequest)
	other.RequestId = uuid.NewString()
	other.PollRequest.Identity = "competing-worker"
	version := func(rows string) (int64, error) {
		// FAILBACK_INCREMENTAL appends executions.db_record_version after the nodes.
		_, last, ok := strings.Cut(strings.TrimSpace(rows), "\n")
		if !ok {
			return 0, fmt.Errorf("missing execution version")
		}
		return strconv.ParseInt(last[strings.LastIndexByte(last, '\n')+1:], 10, 64)
	}
	scheduled, err := standaloneRows(ctx, "global_standby", run)
	if err != nil {
		return err
	}
	base, err := version(scheduled)
	if err != nil {
		return err
	}
	raceClient := client
	var relay *pickupRelay
	var evidence pickupEvidence
	if os.Getenv("VALIDITY_LOST") == "true" {
		relay = &pickupRelay{owner: client, run: run, evidence: make(chan pickupEvidence, 2)}
		var closeRelay func()
		raceClient, closeRelay, err = relay.open()
		if err != nil {
			return err
		}
		defer closeRelay()
	}
	type result struct {
		request *hs.RecordActivityTaskStartedRequest
		reply   *hs.RecordActivityTaskStartedResponse
		err     error
		begin   time.Time
		end     time.Time
	}
	ready := make(chan struct{}, 2)
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, request := range []*hs.RecordActivityTaskStartedRequest{req, other} {
		go func(r *hs.RecordActivityTaskStartedRequest) {
			ready <- struct{}{}
			<-start
			begin := time.Now()
			reply, err := raceClient.RecordActivityTaskStarted(ctx, r)
			results <- result{r, reply, err, begin, time.Now()}
		}(request)
	}
	<-ready
	<-ready
	close(start)
	winner, loser := <-results, <-results
	if status.Code(winner.err) == codes.FailedPrecondition {
		winner, loser = loser, winner
	}
	overlap := winner.begin.Before(loser.end) && loser.begin.Before(winner.end)
	fmt.Printf("pickup race run=%s overlap=%t winner=%s status=%v loser=%s err=%v\n", run, overlap, winner.request.PollRequest.Identity, status.Code(winner.err), loser.request.PollRequest.Identity, loser.err)
	if relay != nil {
		if relay.calls.Load() != 2 || len(relay.evidence) != 1 || winner.reply != nil || status.Code(winner.err) != codes.Unavailable || status.Convert(winner.err).Message() != lostPickupMessage {
			return fmt.Errorf("expected a single suppressed response, calls=%d successes=%d err=%v", relay.calls.Load(), len(relay.evidence), winner.err)
		}
		evidence = <-relay.evidence
		if evidence.id != winner.request.RequestId {
			return fmt.Errorf("lost response request mismatch")
		}
	} else if winner.err != nil {
		return winner.err
	}
	if !overlap || winner.request.RequestId == loser.request.RequestId {
		return fmt.Errorf("expected overlapping requests with one winner: %v", winner.err)
	}
	if err := obsoletePickup(loser.reply, loser.err); err != nil {
		return err
	}
	req, other = winner.request, loser.request
	started := winner.reply
	if relay != nil {
		// Only the oracle sees the suppressed response. Replay uses the original request.
		started = evidence.reply
	}
	if started.GetActivityRunId() != run.String() || started.GetAttempt() != 2 || started.GetStartedTime() == nil {
		return fmt.Errorf("unexpected promoted pickup response")
	}
	before, err := standaloneRows(ctx, "global_standby", run)
	if err != nil {
		return err
	}
	committed, err := version(before)
	fmt.Printf("pickup race execution version=%d to %d\n", base, committed)
	if err != nil || committed != base+1 {
		return fmt.Errorf("expected exactly one persisted start: %v", err)
	}
	if relay != nil && evidence.rows != before {
		return fmt.Errorf("commit read at response loss differs from pre-swap storage")
	}
	if err := beforeReplay(before); err != nil {
		return err
	}
	replay, err := client.RecordActivityTaskStarted(ctx, req)
	fmt.Printf("promoted replay run=%s attempt=%d start=%v err=%v\n", replay.GetActivityRunId(), replay.GetAttempt(), replay.GetStartedTime(), err)
	if err != nil || replay.GetActivityRunId() != run.String() || replay.GetAttempt() != 2 || !proto.Equal(replay.GetStartedTime(), started.GetStartedTime()) {
		return fmt.Errorf("pickup replay mismatch: %v", err)
	}
	// Go can persist a new record version on idempotent replay. Check the
	// actual attempt identity and start time on both sides of that replay.
	replayed, err := standaloneRows(ctx, "global_standby", run)
	if err != nil {
		return err
	}
	if relay != nil {
		tuple, err := attemptTuple(ctx, run)
		v, versionErr := version(replayed)
		fmt.Printf("lost pickup replay committed=%d replayed=%d attemptTupleUnchanged=%t rowsUnchanged=%t\n", committed, v, evidence.attempt == tuple, before == replayed)
		if err != nil || versionErr != nil {
			return fmt.Errorf("winning replay read: %v %v", err, versionErr)
		}
		_, original, _ := strings.Cut(evidence.attempt, "|")
		_, current, _ := strings.Cut(tuple, "|")
		goReplay := (os.Getenv("RESTORE_RUST_PEERS") == "go") == (os.Getenv("VALIDITY_RESTART") == "true")
		fmt.Printf("lost pickup goReplay=%t exactAttemptBytes=%t physicalNoWrite=%t\n", goReplay, original == current, evidence.attempt == tuple && before == replayed)
		if original != current {
			return fmt.Errorf("winning replay changed LastAttempt bytes")
		}
		if goReplay {
			// Pin the Go rewrite separately from the strict Rust no-write check.
			if v != committed+1 || evidence.attempt == tuple {
				return fmt.Errorf("unexpected Go replay write pattern")
			}
		} else if v != committed || evidence.attempt != tuple || before != replayed {
			return fmt.Errorf("Rust replay rewrote persisted start")
		}
		evidence.attempt = tuple
	}
	for _, rows := range []string{before, replayed} {
		var attempt activity.ActivityAttemptState
		for _, row := range strings.Fields(rows) {
			cols := strings.Split(row, "|")
			if len(cols) == 3 && cols[0] == hex.EncodeToString([]byte("LastAttempt")) {
				data, err := hex.DecodeString(cols[2])
				if err != nil || proto.Unmarshal(data, &attempt) != nil {
					return fmt.Errorf("malformed LastAttempt")
				}
			}
		}
		fmt.Printf("persisted count=%d stamp=%d started=%d worker=%s start=%v\n", attempt.Count, attempt.Stamp, attempt.StartedStamp, attempt.LastWorkerIdentity, attempt.StartedTime)
		if attempt.Count != 2 || attempt.Stamp != req.Stamp || attempt.StartedStamp != req.Stamp || attempt.StartRequestId != req.RequestId || attempt.LastWorkerIdentity != req.PollRequest.Identity || !proto.Equal(attempt.StartedTime, started.StartedTime) || !bytes.Equal(attempt.ComponentRef, req.ComponentRef) {
			return fmt.Errorf("persisted retry identity changed")
		}
	}
	duplicate, err := client.RecordActivityTaskStarted(ctx, other)
	fmt.Printf("competing pickup err=%v\n", err)
	if err := obsoletePickup(duplicate, err); err != nil {
		return err
	}
	after, err := standaloneRows(ctx, "global_standby", run)
	if relay != nil {
		tuple, tupleErr := attemptTuple(ctx, run)
		if tupleErr != nil || tuple != evidence.attempt {
			return fmt.Errorf("loser replay rewrote persisted attempt: %v", tupleErr)
		}
	}
	if err != nil || replayed != after {
		return fmt.Errorf("duplicate pickup changed storage: %v", err)
	}
	return nil
}

func obsoletePickup(duplicate *hs.RecordActivityTaskStartedResponse, err error) error {
	if duplicate != nil || status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "invalid transition from Started" || len(status.Convert(err).Details()) != 1 {
		return fmt.Errorf("competing pickup: %v", err)
	}
	if _, ok := status.Convert(err).Details()[0].(*details.ObsoleteMatchingTaskFailure); !ok {
		return fmt.Errorf("missing obsolete task detail")
	}
	return nil
}

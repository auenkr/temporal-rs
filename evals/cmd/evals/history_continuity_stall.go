package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/protobuf/proto"
)

type readerStall struct {
	paused  atomic.Bool
	held    chan int64
	release chan struct{}
}

func (f *continuityFixture) writeSignals(ctx context.Context, active *restoreCluster, first, last int) error {
	for i := first; i <= last; i++ {
		req := &wf.SignalWorkflowExecutionRequest{
			Namespace: f.name, WorkflowExecution: f.runs[0], SignalName: fmt.Sprintf("bounded-%d", i), RequestId: uuid.NewString(),
		}
		for range 2 {
			if _, err := active.workflow.SignalWorkflowExecution(ctx, req); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *continuityFixture) finishStall(ctx context.Context, active, standby *restoreCluster, source, target admin.AdminServiceClient, pair *historyPair) error {
	var held int64
	select {
	case held = <-f.stall.held:
	case <-time.After(30 * time.Second):
		return fmt.Errorf("no replication frame held")
	case <-ctx.Done():
		return ctx.Err()
	}
	run := f.runs[0]
	id, err := uuid.Parse(run.RunId)
	if err != nil {
		return err
	}
	db := &workerCluster{restoreCluster: active}
	var cutoff int64
	failover := os.Getenv("READER_FAILOVER") == "true"
	var expected history.History
	if err := proto.Unmarshal(pair.Source, &expected); err != nil {
		return err
	}
	advance := func(count int) error {
		got, err := fullLocalHistory(ctx, active.workflow, f.name, run)
		if err != nil || len(got.GetEvents()) != count+2 || !proto.Equal(&expected, &history.History{Events: got.Events[:len(expected.Events)]}) {
			return fmt.Errorf("source prefix count=%d events=%d: %v", count, len(got.GetEvents()), err)
		}
		for i, event := range got.Events[2:] {
			if event.EventId != int64(i+3) || event.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != fmt.Sprintf("bounded-%d", i+1) {
				return fmt.Errorf("unexpected signal at index %d", i)
			}
		}
		rows, err := db.sql(ctx, fmt.Sprintf(`SELECT next_event_id, (SELECT max(task_id) FROM replication_tasks WHERE shard_id=1)
FROM executions WHERE run_id=decode('%x','hex')`, id[:]))
		next, last, ok := strings.Cut(rows, "|")
		if err != nil || !ok || next != strconv.Itoa(count+3) {
			return fmt.Errorf("source boundary %q: %v", rows, err)
		}
		if !failover || count < 5 {
			task, err := strconv.ParseInt(last, 10, 64)
			if err != nil || task <= cutoff || task < held {
				return fmt.Errorf("source cutoff %q held=%d previous=%d", last, held, cutoff)
			}
			cutoff = task
		}
		expected.Events = got.Events
		pair.SourceNext = int64(count + 3)
		pair.Source, err = proto.Marshal(got)
		return err
	}
	check := func() error {
		got, err := fullLocalHistory(ctx, standby.workflow, f.name, run)
		if err != nil || !proto.Equal(&expected, got) {
			return fmt.Errorf("standby expected %d events got %d: %v", len(expected.Events), len(got.GetEvents()), err)
		}
		return nil
	}
	if err := check(); err != nil {
		return err
	}
	if err := advance(2); err != nil {
		return err
	}
	var takeover func(*admin.ImportWorkflowExecutionRequest) error
	if failover {
		takeover = func(req *admin.ImportWorkflowExecutionRequest) error {
			return f.promoteDuringImport(ctx, active, standby, target, req)
		}
	} else if os.Getenv("READER_OWNER") == "true" {
		takeover = func(req *admin.ImportWorkflowExecutionRequest) error {
			return f.suffixTakeover(ctx, standby, target, req)
		}
	}
	if err := importWithHooks(ctx, source, target, f.name, run, *pair, func(*admin.ImportWorkflowExecutionRequest) error {
		return f.writeSignals(ctx, active, 3, 4)
	}, takeover); err != nil {
		return fmt.Errorf("stalled suffix import: %w", err)
	}
	if err := check(); err != nil {
		return err
	}
	if err := advance(4); err != nil {
		return err
	}
	_, position, err := pollCheckpoint(ctx)
	if err != nil || position > held || held <= 0 {
		return fmt.Errorf("reader advanced through stall next=%d held=%d: %v", position, held, err)
	}
	fmt.Printf("stalled held=%d next=%d source=6 standby=4\n", held, position)
	close(f.stall.release)
	if !failover {
		if err := f.writeSignals(ctx, active, 5, 5); err != nil {
			return err
		}
		if err := advance(5); err != nil {
			return err
		}
	}
	if err := awaitRestore(ctx, "reader after bounded stall", func(call context.Context) error {
		_, next, err := pollCheckpoint(call)
		if err != nil || next <= cutoff {
			return fmt.Errorf("reader next=%d cutoff=%d: %v", next, cutoff, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := check(); err != nil {
		return err
	}
	if failover {
		if err := f.verifyPromotedWrite(ctx, active, standby); err != nil {
			return err
		}
		count := 5
		if os.Getenv("READER_REVERSE") == "true" {
			if err := f.restartReverse(ctx, active, standby); err != nil {
				return err
			}
			count = 7
		}
		// The final events originate on the new active. The old active's
		// replication task watermark need not advance for a passive write.
		if err := advance(count); err != nil {
			return err
		}
		if err := check(); err != nil {
			return err
		}
		fmt.Println("namespace backfill owner verified old=active new=standby version=2")
	}
	fmt.Printf("bounded stall recovered cutoff=%d signals=%d events=%d\n", cutoff, len(expected.Events)-2, len(expected.Events))
	return nil
}

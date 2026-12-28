package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func nativeCrash(ctx context.Context, active, standby *restoreCluster, name, gate string) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PLUGIN") != "postgres12" || standby.name != "standby" || standby.relayAddress != "" || len(standby.peers) != 2 {
		return fmt.Errorf("requires isolated Actions standby History")
	}
	desc, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	var initial int64
	if err := awaitRestore(ctx, "initial durable reader", func(ctx context.Context) error {
		_, next, err := pollCheckpoint(ctx)
		if err != nil || next <= 0 {
			return fmt.Errorf("initial reader %d: %v", next, err)
		}
		initial = next
		return nil
	}); err != nil {
		return err
	}
	db := &workerCluster{restoreCluster: standby}
	swap := os.Getenv("NATIVE_SOURCE_SWAP")
	if swap == "" {
		if _, err := db.sql(ctx, `CREATE FUNCTION pause_native() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(92107, 4412);
  PERFORM pg_sleep(120);
  RAISE EXCEPTION 'uninterrupted native cut';
END $$;
CREATE TRIGGER pause_native AFTER INSERT ON executions FOR EACH ROW
WHEN (NEW.shard_id=1 AND NEW.workflow_id LIKE 'native-crash-%') EXECUTE FUNCTION pause_native()`); err != nil {
			return err
		}
	}
	if err := os.WriteFile(gate, nil, 0600); err != nil {
		return err
	}
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(desc.NamespaceInfo.Id, "native-crash-")
	req.WorkflowExecutionTimeout = durationpb.New(15 * time.Minute)
	started, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	const lock = "SELECT pid FROM pg_locks WHERE locktype='advisory' AND classid=92107 AND objid=4412 AND granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database())"
	const rows = "SELECT coalesce(string_agg(next_event_id::text, ','), 'absent') FROM executions WHERE shard_id=1 AND workflow_id LIKE 'native-crash-%'"
	var task, held, durable int64
	var digest string
	frames := func(count int) error {
		data, err := os.ReadFile(gate + ".frames")
		if err != nil {
			return err
		}
		fields := strings.Fields(string(data))
		if len(fields) != count*3 {
			return fmt.Errorf("expected %d deliveries, got %d", count, len(fields)/3)
		}
		for index := 0; index < len(fields); index += 3 {
			id, err := strconv.ParseInt(fields[index+1], 10, 64)
			if err != nil || fields[index] != run.RunId || id < initial || (task != 0 && task != id) {
				return fmt.Errorf("unexpected replay %d at task %d", index/3, id)
			}
			if digest != "" && digest != fields[index+2] {
				return fmt.Errorf("changed history attributes on replay %d", index/3)
			}
			digest = fields[index+2]
			task = id
		}
		return nil
	}
	var checkpoints []int64
	var rowsAfterKill []string
	var killedPID int
	var offlineNext int64
	deliveries := 3
	if swap != "" {
		deliveries = 2
		for index, phase := range []string{"original", "replacement"} {
			var epoch, next int64
			if err := awaitRestore(ctx, phase+" source delivered without acknowledgement", func(ctx context.Context) error {
				if err := frames(index + 1); err != nil {
					return err
				}
				data, err := os.ReadFile(gate + ".held")
				if err != nil {
					return err
				}
				held, err = strconv.ParseInt(string(data), 10, 64)
				if err != nil || held <= task {
					return fmt.Errorf("waiting for held ack past %d: %d", task, held)
				}
				visible, err := db.sql(ctx, rows)
				if err != nil || visible != "3" {
					return fmt.Errorf("expected committed execution, got %s: %v", visible, err)
				}
				epoch, next, err = pollCheckpoint(ctx)
				return err
			}); err != nil {
				return err
			}
			if next != initial {
				return fmt.Errorf("advanced checkpoint %d before ack", next)
			}
			checkpoints = append(checkpoints, next)
			proof := map[string]any{"run": run.RunId, "task": task, "digest": digest, "held": held, "epoch": epoch, "next": next}
			if err := streamProof(ctx, phase, active, standby, proof); err != nil {
				return err
			}
			if index == 0 {
				if os.Getenv("NATIVE_SOURCE_LOSS") == "true" {
					cmd := active.peers[0]
					if err := cmd.Process.Kill(); err != nil {
						return err
					}
					_ = cmd.Wait()
					active.peers[0] = nil
					if cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
						return fmt.Errorf("unexpected source exit %v", cmd.ProcessState)
					}
					killedPID = cmd.Process.Pid
					_, offlineNext, err = pollCheckpoint(ctx)
					if err != nil || offlineNext != initial {
						return fmt.Errorf("source offline checkpoint %d expected %d: %v", offlineNext, initial, err)
					}
					fmt.Printf("source SIGKILL pid=%d offline next=%d\n", killedPID, offlineNext)
				} else if err := stopRestoreServer(active.peers[0]); err != nil {
					return err
				}
				active.peers[0] = nil
				if err := os.Remove(gate + ".held"); err != nil {
					return err
				}
				binary := os.Getenv("GO_SERVER")
				if swap == "go" {
					binary = os.Getenv("RUST_SERVER")
				}
				active.peers[0], err = active.launch(ctx, binary, "source-replacement", "history")
				if err != nil {
					return err
				}
			}
		}
		if err := os.Remove(gate); err != nil {
			return err
		}
	}
	for attempt := 1; swap == "" && attempt <= 2; attempt++ {
		if err := awaitRestore(ctx, fmt.Sprintf("native cut %d ready", attempt), func(ctx context.Context) error {
			if err := frames(attempt); err != nil {
				return err
			}
			if attempt == 1 {
				result, err := db.sql(ctx, "SELECT EXISTS ("+lock+")")
				if err != nil || result != "t" {
					return fmt.Errorf("no paused insertion: %v", err)
				}
			} else {
				data, err := os.ReadFile(gate + ".held")
				ack, parseErr := strconv.ParseInt(string(data), 10, 64)
				if err != nil || parseErr != nil || ack <= task {
					return fmt.Errorf("waiting for withheld ack beyond %d, got %d", task, ack)
				}
				held = ack
				fmt.Printf("withheld ack=%d task=%d\n", ack, task)
			}
			return nil
		}); err != nil {
			return err
		}
		cmd := standby.peers[0]
		if err := streamProof(ctx, fmt.Sprintf("cut%d", attempt), active, standby, map[string]any{"run": run.RunId, "task": task, "digest": digest, "held": held}); err != nil {
			return err
		}
		if err := cmd.Process.Kill(); err != nil {
			return err
		}
		_ = cmd.Wait()
		standby.peers[0] = nil
		if cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			return fmt.Errorf("unexpected exit %v", cmd.ProcessState)
		}
		expected := "3"
		if attempt == 1 {
			expected = "absent"
			if _, err := db.sql(ctx, "SELECT pg_terminate_backend(pid) FROM ("+lock+") AS blocked"); err != nil {
				return err
			}
			if _, err := db.sql(ctx, "DROP TRIGGER pause_native ON executions; DROP FUNCTION pause_native()"); err != nil {
				return err
			}
		}
		visible, err := db.sql(ctx, rows)
		if err != nil || visible != expected {
			return fmt.Errorf("cut %d visible=%q expected=%q: %v", attempt, visible, expected, err)
		}
		_, next, err := pollCheckpoint(ctx)
		if err != nil || next != initial {
			return fmt.Errorf("unsafe checkpoint %d expected %d: %v", next, initial, err)
		}
		checkpoints = append(checkpoints, next)
		rowsAfterKill = append(rowsAfterKill, visible)
		fmt.Printf("SIGKILL pid=%d attempt=%d task=%d next=%d visible=%s\n", cmd.Process.Pid, attempt, task, next, visible)
		if attempt == 2 {
			if err := os.Remove(gate); err != nil {
				return err
			}
		}
		binary := cmd.Path
		if os.Getenv("NATIVE_CRASH_SWAP") == "true" {
			switch binary {
			case os.Getenv("GO_SERVER"):
				binary = os.Getenv("RUST_SERVER")
			case os.Getenv("RUST_SERVER"):
				binary = os.Getenv("GO_SERVER")
			default:
				return fmt.Errorf("unexpected receiver binary %q", binary)
			}
		}
		standby.peers[0], err = standby.launch(ctx, binary, fmt.Sprintf("history-restart-%d", attempt), "history")
		if err != nil {
			return err
		}
	}
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	if err := awaitRestore(local, "native replay acknowledged", func(ctx context.Context) error {
		if err := frames(deliveries); err != nil {
			return err
		}
		_, next, err := pollCheckpoint(ctx)
		if err != nil || next <= task {
			return fmt.Errorf("replay checkpoint %d: %v", next, err)
		}
		durable = next
		fmt.Printf("deliveries=%d task=%d durable_next=%d\n", deliveries, task, next)
		return nil
	}); err != nil {
		return err
	}
	before, err := fullLocalHistory(local, active.workflow, name, run)
	if err != nil {
		return err
	}
	recovered, err := fullLocalHistory(local, standby.workflow, name, run)
	if err != nil || len(before.Events) != 2 || !proto.Equal(before, recovered) {
		return fmt.Errorf("replayed history mismatch: %v", err)
	}
	if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Reason: "after native replay"}); err != nil {
		return err
	}
	want, err := fullLocalHistory(local, active.workflow, name, run)
	if err != nil {
		return err
	}
	if err := awaitRestore(local, "one durable execution and identical three-event histories", func(ctx context.Context) error {
		got, err := fullLocalHistory(ctx, standby.workflow, name, run)
		if err != nil || len(want.Events) != 3 || !proto.Equal(want, got) {
			return fmt.Errorf("history mismatch: %v", err)
		}
		visible, err := db.sql(ctx, rows)
		if err != nil || visible != "4" {
			return fmt.Errorf("final next event IDs %q: %v", visible, err)
		}
		return nil
	}); err != nil {
		return err
	}
	trace := map[string]any{"run": run.RunId, "task": task, "digest": digest, "initial": initial, "durable": durable}
	trace["events"], trace["closedEvents"] = len(recovered.Events), len(want.Events)
	trace["checkpoints"], trace["rowsAfterKill"] = checkpoints, rowsAfterKill
	if killedPID != 0 {
		trace["killedPID"], trace["offlineNext"] = killedPID, offlineNext
	}
	return streamProof(ctx, "recovered", active, standby, trace)
}

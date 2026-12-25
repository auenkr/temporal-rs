package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func SchedulerActive(original string) Scenario {
	return schedulerScenario(original, "scheduler_active")
}

// The persisted schedule stays paused. Only its isolated snapshot advances,
// so a production poller can never race this test's deliberately lost reply.
func checkActive(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed *schedulerpb.CreateFromMigrationStateRequest, transport string, acknowledged **schedulespb.BufferedStart) error {
	id, ns := seed.State.SchedulerState.ScheduleId, seed.NamespaceId
	ref, _, _, err := schedulerCallbackRows(ctx, ns, id)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "active-schedule-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	write := func(name string, m proto.Message) error {
		data, err := proto.Marshal(m)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dir, name), data, 0600)
	}
	if err := os.WriteFile(filepath.Join(dir, "ref"), ref, 0600); err != nil {
		return err
	}
	at := time.Now().UTC().Truncate(time.Hour)
	state := proto.Clone(seed.State).(*schedulerpb.SchedulerMigrationState)
	state.SchedulerState.Schedule.State.Paused = false
	state.GeneratorState.LastProcessedTime = timestamppb.New(at.Add(-time.Hour))
	if err := write("state", state); err != nil {
		return err
	}
	invoke := func(args ...string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, os.Getenv("ACTIVE_SCHEDULE"), append([]string{fmt.Sprint(at.Unix())}, args...)...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress)
		data, err := cmd.CombinedOutput()
		if err != nil {
			return nil, fmt.Errorf("active scheduler: %w %s", err, data)
		}
		return data, nil
	}
	var first *workflowservice.StartWorkflowExecutionRequest
	var rid string
	lastOwner := cluster.Go
	if acknowledged != nil {
		lastOwner = original
	}
	for phase, owner := range []string{original, original, lastOwner} {
		err := run(owner, func(_ schedulerpb.SchedulerServiceClient) error {
			target := id + "-target-" + at.Format(time.RFC3339)
			// Frontend can still have a disconnected History channel after
			// membership converges. Only retry the read, never the start.
			ready, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			for {
				desc, probeErr := env.Client.DescribeWorkflowExecution(ready, target, rid)
				var missing *serviceerror.NotFound
				if phase == 0 && errors.As(probeErr, &missing) {
					break
				}
				if probeErr == nil {
					if phase == 0 || desc.GetWorkflowExecutionInfo().GetExecution().GetRunId() != rid {
						return fmt.Errorf("unexpected target before delivery %d: %v", phase, desc)
					}
					break
				}
				var unavailable *serviceerror.Unavailable
				if !errors.As(probeErr, &unavailable) {
					return fmt.Errorf("read target before delivery %d: %w", phase, probeErr)
				}
				select {
				case <-ready.Done():
					return ready.Err()
				case <-time.After(100 * time.Millisecond):
				}
			}
			// Rust sends directly to Frontend. Its stdout is the request
			// observed after the RPC. Only the control uses the Go client.
			var args []string
			if transport == cluster.Rust {
				args = []string{"--lose-reply"}
				if phase == 2 {
					args = []string{"--dispatch"}
				}
			}
			data, err := invoke(args...)
			if err != nil {
				return err
			}
			req := &workflowservice.StartWorkflowExecutionRequest{}
			if err := proto.Unmarshal(data, req); err != nil {
				return err
			}
			if len(req.CompletionCallbacks) != 1 || req.WorkflowId != target || req.RequestId == "" {
				return fmt.Errorf("invalid generated start %v", req)
			}
			ref2, key, err := chasm.UnpackNexusCallbackToken(req.CompletionCallbacks[0].GetNexus().GetHeader()["temporal-callback-token"])
			if err != nil || string(ref2) != string(ref) || key != req.RequestId {
				return fmt.Errorf("callback identity changed: %v %q", err, key)
			}
			if phase == 0 {
				first = proto.Clone(req).(*workflowservice.StartWorkflowExecutionRequest)
			} else if !proto.Equal(first, req) {
				return fmt.Errorf("changed start across restart: %v", req)
			}
			var controlRun string
			if transport == cluster.Go {
				resp, err := env.Client.WorkflowService().StartWorkflowExecution(ctx, req)
				if err != nil {
					return fmt.Errorf("start via %s History phase %d: %w", owner, phase, err)
				}
				controlRun = resp.RunId
			}
			// Discover the run independently, including when the Rust process
			// deliberately exited without recording or returning the run ID.
			desc, err := env.Client.DescribeWorkflowExecution(ctx, target, "")
			if err != nil {
				return fmt.Errorf("read target after delivery %d: %w", phase, err)
			}
			current := desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
			if phase == 0 {
				rid = current
			}
			if rid == "" || current != rid || (transport == cluster.Go && controlRun != rid) {
				return fmt.Errorf("run mismatch: original %q current %q control %q", rid, current, controlRun)
			}
			if err := inspectRegistration(ctx, ns, env.Client.GetWorkflow(ctx, req.WorkflowId, rid), req.RequestId, first.CompletionCallbacks); err != nil {
				return err
			}
			raw, err := os.ReadFile(filepath.Join(dir, "state"))
			if err != nil {
				return err
			}
			snapshot := &schedulerpb.SchedulerMigrationState{}
			if err := proto.Unmarshal(raw, snapshot); err != nil {
				return err
			}
			buffer := snapshot.GetInvokerState().GetBufferedStarts()
			if len(buffer) != 1 || buffer[0].RequestId != req.RequestId || buffer[0].WorkflowId != target {
				return fmt.Errorf("unexpected durable start %v", buffer)
			}
			count := snapshot.GetSchedulerState().GetInfo().GetActionCount()
			if phase < 2 || transport == cluster.Go {
				if count != 0 || buffer[0].RunId != "" || buffer[0].HasCallback || buffer[0].StartTime != nil {
					return fmt.Errorf("recorded a lost reply: %v", snapshot)
				}
			} else if count != 1 || buffer[0].RunId != rid || !buffer[0].HasCallback || buffer[0].StartTime == nil {
				return fmt.Errorf("Rust did not acknowledge the recovered run: %v", snapshot)
			}
			if phase == 2 {
				if transport == cluster.Go {
					result := &schedulespb.BufferedStart{RequestId: req.RequestId, WorkflowId: target, RunId: rid, StartTime: timestamppb.Now()}
					if err := write("result", result); err != nil {
						return err
					}
				}
				for range 2 {
					if transport == cluster.Go {
						if _, err := invoke("result"); err != nil {
							return err
						}
					}
					if data, err := invoke(args...); err != nil || len(data) != 0 {
						return fmt.Errorf("re-emitted acknowledged start: %v %x", err, data)
					}
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, "state"))
	if err != nil {
		return err
	}
	done := &schedulerpb.SchedulerMigrationState{}
	if err := proto.Unmarshal(data, done); err != nil {
		return err
	}
	starts := done.InvokerState.BufferedStarts
	if done.SchedulerState.Info.ActionCount != 1 || len(starts) != 1 || !starts[0].HasCallback || starts[0].RunId != rid {
		return fmt.Errorf("unexpected acknowledged state %v", done)
	}
	if err := singleSchedulerTarget(ctx, ns, id); err != nil {
		return err
	}
	if acknowledged != nil {
		*acknowledged = starts[0]
	}
	fmt.Printf("active scheduler transport=%s history=%s retained one run %s and callback after lost replies, restart and final owner=%s\n", transport, original, rid, lastOwner)
	return nil
}

func singleSchedulerTarget(ctx context.Context, ns, id string) error {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "prefix="+id+"-target")
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader("SELECT count(*) FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND starts_with(workflow_id,:'prefix');")
	out, err := cmd.CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != "1" {
		return fmt.Errorf("target executions %s %v", out, err)
	}
	return nil
}

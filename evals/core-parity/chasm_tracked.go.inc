package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"google.golang.org/protobuf/types/known/durationpb"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	e "go.temporal.io/api/enums/v1"
	schedule "go.temporal.io/api/schedule/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	token "go.temporal.io/server/api/token/v1"
	s "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// One private queue per schedule. A single poll releases exactly one successor.
func (p *methodProbe) trackedCase(original string) crossCase {
	policies := []e.ScheduleOverlapPolicy{e.SCHEDULE_OVERLAP_POLICY_SKIP, e.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE, e.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL}
	var checks []crossCase
	for n, policy := range policies {
		checks = append(checks, p.trackedPolicy(policy, n+1, 3))
	}
	return func(ctx context.Context, phase string) error {
		flags := os.O_CREATE | os.O_APPEND | os.O_WRONLY
		if phase == "seed" {
			flags |= os.O_TRUNC
		}
		f, err := os.OpenFile(filepath.Join(os.Getenv("RESULTS"), original+"-tracked.jsonl"), flags, 0600)
		if err != nil {
			return err
		}
		old := p.trace
		p.trace = json.NewEncoder(f)
		defer func() { p.trace = old; f.Close() }()
		for j, check := range checks {
			if err := check(ctx, phase); err != nil {
				return fmt.Errorf("policy %d: %w", j, err)
			}
		}
		return nil
	}
}

func (p *methodProbe) trackedPolicy(policy e.ScheduleOverlapPolicy, total, hours int) crossCase {
	id, ns := uuid.NewString(), p.env.Namespace
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Duration(hours+48) * time.Hour)
	automatic := hours == 0
	step := time.Hour
	if automatic {
		step = 5 * time.Second
		hours = 3
	}
	at := func(n int) time.Time { return base.Add(time.Duration(n) * step) }
	wid := func(n int) string { return id + "-target-" + at(n).Format(time.RFC3339) }
	patch := &s.PatchScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.PatchScheduleRequest{Namespace: ns, ScheduleId: id, RequestId: uuid.NewString(), Patch: &schedule.SchedulePatch{Pause: "tracked", BackfillRequest: []*schedule.BackfillRequest{{StartTime: timestamppb.New(base), EndTime: timestamppb.New(at(hours - 1)), OverlapPolicy: policy}}}}}
	targets := map[string]string{}
	requests := map[string]string{}
	var run string
	done := 0
	return func(ctx context.Context, phase string) error {
		c := s.NewSchedulerServiceClient(p.conn)
		if phase == "arm" || phase == "seed" && !automatic {
			sch := probeSchedule(id)
			if automatic {
				sch.Policies.OverlapPolicy = policy
				sch.Spec.Interval[0].Interval = durationpb.New(step)
				sch.Spec.EndTime=timestamppb.New(time.Now().UTC().Truncate(step).Add(3*step))
			}
			sch.Action.GetStartWorkflow().TaskQueue.Name = id
			if _, err := c.CreateSchedule(ctx, &s.CreateScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.CreateScheduleRequest{Namespace: ns, ScheduleId: id, RequestId: uuid.NewString(), Schedule: sch}}); err != nil {
				return err
			}
			if automatic {
				_, root, err := schedulerRoot(ctx, p.ns, id, true)
				if err != nil || root.GetInfo().GetCreateTime() == nil {
					return fmt.Errorf("automatic creation %v %v", root, err)
				}
				base = root.Info.CreateTime.AsTime().UTC().Truncate(step).Add(step)
                if !sch.Spec.EndTime.AsTime().Equal(at(2)){return fmt.Errorf("schedule creation crossed tick boundary")}
				return nil
			}
		}
		if automatic && phase == "seed" {
			if err := eventually(ctx, 20*time.Second, func() error {
				_, root, err := schedulerRoot(ctx, p.ns, id, true)
				_, inv, _, readErr := schedulerCallbackRows(ctx, p.ns, id)
				if err != nil || readErr != nil || root.GetInfo().GetActionCount() != 1 || root.GetInfo().GetOverlapSkipped() != int64(3-total) || len(inv.GetBufferedStarts()) != total {
					return fmt.Errorf("automatic ticks %v %v %v %v", root, inv, err, readErr)
				}
				return nil
			}); err != nil {
				return err
			}
		}
        tokenValue:=int64(1)
        if !automatic{
            tokenValue=2
            if _, err := c.PatchSchedule(ctx, patch); err != nil {return err}
        }
		expected := hours
		if hours > 1000 && phase == "seed" {
			expected = 450
		}
		check := func() error {
			count := min(done+1, total)
			err := eventually(ctx, 15*time.Second, func() error {
				rid, root, err := schedulerRoot(ctx, p.ns, id, true)
				if err != nil || rid == "" || run != "" && rid != run || root.GetConflictToken() != tokenValue || root.GetInfo().GetActionCount() != int64(count) || root.GetInfo().GetOverlapSkipped() != int64(expected-total) {
					return fmt.Errorf("root %v %v", root, err)
				}
				_, inv, last, err := schedulerCallbackRows(ctx, p.ns, id)
				if err != nil || len(inv.GetBufferedStarts()) != total {
					return fmt.Errorf("invoker %v %v", inv, err)
				}
				if done > 0 && string(last.GetSuccess().GetData()) != wid(done-1) {
					return fmt.Errorf("last %v", last)
				}
				var previous time.Time
				for i, b := range inv.BufferedStarts {
					j := (i + done) % total
					if b.WorkflowId != wid(j) || b.RequestId == "" || requests[b.WorkflowId] != "" && requests[b.WorkflowId] != b.RequestId || b.OverlapPolicy != policy || b.Manual == automatic || automatic && !strings.HasPrefix(b.RequestId, "sched-auto-") {
						return fmt.Errorf("FIFO %v", inv)
					}
					if j < count {
						if b.RunId == "" || !b.HasCallback || targets[b.WorkflowId] != "" && targets[b.WorkflowId] != b.RunId || (j < done) != (b.Completed != nil) {
							return fmt.Errorf("running %v", inv)
						}
						targets[b.WorkflowId] = b.RunId
						if j < done {
							close := b.Completed.CloseTime.AsTime()
							if !close.After(previous) || b.Completed.Status != e.WORKFLOW_EXECUTION_STATUS_COMPLETED {
								return fmt.Errorf("completion %v", inv)
							}
							previous = close
						}
					} else if b.Attempt != -1 || b.RunId != "" || b.Completed != nil {
						return fmt.Errorf("deferred %v", inv)
					}
					requests[b.WorkflowId] = b.RequestId
				}
				run = rid
				return manualTargets(ctx, p.ns, id, targets)
			})
			if err != nil {
				return err
			}
			d, err := c.DescribeSchedule(ctx, &s.DescribeScheduleRequest{NamespaceId: p.ns, FrontendRequest: &wf.DescribeScheduleRequest{Namespace: ns, ScheduleId: id}})
			info := d.GetFrontendResponse().GetInfo()
			if automatic && (len(info.GetFutureActionTimes())!=0 || d.GetFrontendResponse().GetSchedule().GetState().GetPaused()){return fmt.Errorf("ended interval projection %v",info)}
            if err != nil || info.GetActionCount() != int64(count) || info.GetOverlapSkipped() != int64(expected-total) || info.GetBufferSize() != int64(total-count) || len(info.GetRunningWorkflows()) != count-done || len(info.GetRecentActions()) != count {
				return fmt.Errorf("describe %v %v", info, err)
			}
			if count > done && info.RunningWorkflows[0].RunId != targets[wid(done)] {
				return fmt.Errorf("leader %v", info)
			}
			for j, a := range info.RecentActions {
				status := e.WORKFLOW_EXECUTION_STATUS_RUNNING
				if j < done {
					status = e.WORKFLOW_EXECUTION_STATUS_COMPLETED
				}
				if a.GetStartWorkflowResult().GetWorkflowId() != wid(j) || a.GetStartWorkflowResult().GetRunId() != targets[wid(j)] || a.GetStartWorkflowStatus() != status {
					return fmt.Errorf("recent %v", info)
				}
			}
			return nil
		}
		if err := check(); err != nil {
			return err
		}
		if hours > 1000 {
			raw, err := executionRows(ctx, p.ns, id, "", `SELECT encode(data,'hex') FROM chasm_node_maps WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND convert_from(chasm_path,'UTF8') ~ '^Backfillers#[a-f0-9-]+$';`)
			if err != nil {
				return err
			}
			if phase == "seed" {
				data, err := hex.DecodeString(raw)
				if err != nil {
					return err
				}
				b := &s.BackfillerState{}
				if err := proto.Unmarshal(data, b); err != nil || b.Attempt != 1 || b.TaskStamp != 2 || !b.LastProcessedTime.AsTime().Equal(at(449)) || b.BackfillId == "" || !proto.Equal(b.GetBackfillRequest(), patch.FrontendRequest.Patch.BackfillRequest[0]) {
					return fmt.Errorf("cursor %v %v", b, err)
				}
				fmt.Printf("CURSOR %s run=%s id=%s attempt=1 stamp=2 consumed=450\n", p.owner, run, b.BackfillId)
			} else if raw != "" {
				return fmt.Errorf("unfinished cursor %s", raw)
			}
		}
		limit := map[string]int{"seed": 0, "takeover": 1, "return": total}[phase]
		for done < limit {
			svc := p.env.Client.WorkflowService()
			poll, cancel := context.WithTimeout(ctx, 10*time.Second)
			task, err := svc.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: &tq.TaskQueue{Name: id}, Identity: "tracked"})
			cancel()
			if err != nil || task.GetWorkflowExecution().GetRunId() != targets[wid(done)] {
				return fmt.Errorf("poll %v %v", task, err)
			}
			events := task.GetHistory().GetEvents()
			if len(events) == 0 {
				return fmt.Errorf("empty history")
			}
			last := events[0].GetWorkflowExecutionStartedEventAttributes().GetLastCompletionResult().GetPayloads()
			if done == 0 && len(last) != 0 || done > 0 && (len(last) != 1 || string(last[0].Data) != wid(done-1)) {
				return fmt.Errorf("inherited %v", last)
			}
			result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte(wid(done))}}}
			_, err = svc.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: task.TaskToken, Identity: "tracked", Commands: []*cmd.Command{{CommandType: e.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{Result: result}}}}})
			if err != nil {
				return err
			}
			done++
			if err := check(); err != nil {
				return err
			}
			ref, before, payload, err := schedulerCallbackRows(ctx, p.ns, id)
			if err != nil {
				return err
			}
			_, err = h.NewHistoryServiceClient(p.conn).CompleteNexusOperationChasm(ctx, &h.CompleteNexusOperationChasmRequest{Completion: &token.NexusOperationCompletion{ComponentRef: ref, RequestId: requests[wid(done-1)]}, CloseTime: timestamppb.Now(), Outcome: &h.CompleteNexusOperationChasmRequest_Success{Success: &common.Payload{Data: []byte("duplicate")}}})
			if err != nil {
				return err
			}
			_, after, got, err := schedulerCallbackRows(ctx, p.ns, id)
			if err != nil || !proto.Equal(before, after) || !proto.Equal(payload, got) {
				return fmt.Errorf("duplicate mutated scheduler %v %v", after, err)
			}
		}
		label := "TRACKED"
		unit := "hours"
		if automatic {
			label = "INTERVAL"
			unit = "ticks"
		}
		fmt.Printf("%s %s %s %s=%d retained=%d done=%d run=%s targets=%v\n", label, p.owner, phase, unit, hours, total, done, run, targets)
		return nil
	}
}

func (p *methodProbe) oversizedCase(original string) crossCase {
	check := p.trackedPolicy(e.SCHEDULE_OVERLAP_POLICY_SKIP, 1, 1001)
	return func(ctx context.Context, phase string) error {
		f, err := os.OpenFile(filepath.Join(os.Getenv("RESULTS"), original+"-tracked.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		old := p.trace
		p.trace = json.NewEncoder(f)
		defer func() { p.trace = old; f.Close() }()
		return check(ctx, phase)
	}
}

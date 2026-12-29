package scheduler

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
)

func TestRustScheduleBuffer(t *testing.T) {
	file, err := os.Create(os.Getenv("WORKER_BUFFER"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	out := bufio.NewWriter(file)
	ids := func(starts ...*schedulespb.BufferedStart) string {
		result := "-"
		for _, start := range starts {
			result += start.GetRequestId()
		}
		return result
	}
	// Include an unknown persisted default alongside all known policies.
	for _, policy := range []enumspb.ScheduleOverlapPolicy{0, 1, 2, 3, 4, 5, 6, 999} {
		s := &scheduler{StartScheduleArgs: &schedulespb.StartScheduleArgs{
			Schedule: &schedulepb.Schedule{Policies: &schedulepb.SchedulePolicies{OverlapPolicy: policy}},
		}}
		var visit func([]*schedulespb.BufferedStart, string)
		visit = func(buffer []*schedulespb.BufferedStart, input string) {
			for _, running := range []bool{false, true} {
				action := ProcessBuffer(buffer, running, s.resolveOverlapPolicy)
				fmt.Fprintln(out, int32(policy), input, running, ids(action.OverlappingStarts...),
					ids(action.NonOverlappingStart), ids(action.NewBuffer...), action.NeedCancel,
					action.NeedTerminate, action.OverlapSkipped,
					action.OverlapSkippedByPolicy[enumspb.SCHEDULE_OVERLAP_POLICY_SKIP],
					action.OverlapSkippedByPolicy[enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE])
			}
			if len(buffer) < 4 {
				for p := 0; p <= 6; p++ {
					start := &schedulespb.BufferedStart{
						OverlapPolicy: enumspb.ScheduleOverlapPolicy(p),
						RequestId:     strconv.Itoa(len(buffer) + 1),
					}
					visit(append(buffer, start), input+strconv.Itoa(p))
				}
			}
		}
		visit(nil, "-")
	}
	if err := out.Flush(); err != nil {
		t.Fatal(err)
	}
	writeScheduleDecisions(t)
}

func writeScheduleDecisions(t *testing.T) {
	file, err := os.Create(os.Getenv("WORKER_BUFFER") + ".decisions")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	out := bufio.NewWriter(file)
	for _, base := range []SchedulerWorkflowVersion{0, 3, 13, 14} {
		for recorded := SchedulerWorkflowVersion(0); recorded <= 14; recorded++ {
			for ceiling := -1; ceiling <= 15; ceiling++ {
				for override := -1; override <= 15; override++ {
					version, raw := determineVersionTransition(base, recorded, ceiling, override)
					fmt.Fprintln(out, int(base), int(recorded), ceiling, override, int(version), raw)
				}
			}
		}
	}
	for _, version := range []SchedulerWorkflowVersion{0, 2, 3, 14} {
		for limit := 0; limit <= 5; limit++ {
			s := &scheduler{StartScheduleArgs: &schedulespb.StartScheduleArgs{Info: &schedulepb.ScheduleInfo{}}}
			s.tweakables.Version, s.tweakables.RecentActionCount = version, limit
			for i := 1; i <= 5; i++ {
				result := &schedulepb.ScheduleActionResult{}
				if i != 3 {
					result.StartWorkflowResult = &commonpb.WorkflowExecution{WorkflowId: strconv.Itoa(i)}
				}
				s.recordAction(result, i%2 == 0)
			}
			recent, running := "-", "-"
			for _, result := range s.Info.RecentActions {
				recent += "." + result.GetStartWorkflowResult().GetWorkflowId()
			}
			for _, execution := range s.Info.RunningWorkflows {
				running += execution.WorkflowId
			}
			fmt.Fprintln(out, int(version), limit, s.Info.ActionCount, recent, running)
		}
	}
	if err := out.Flush(); err != nil {
		t.Fatal(err)
	}
}

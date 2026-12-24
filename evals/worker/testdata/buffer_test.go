package scheduler

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"testing"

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
	for policy := enumspb.ScheduleOverlapPolicy(0); policy <= 6; policy++ {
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
}

package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/workflowservice/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/protobuf/proto"
)

func SchedulerPatch(original string) []Scenario {
	return []Scenario{
		schedulerScenario(original, "scheduler_patch"),
		schedulerScenario(original, "scheduler_pending_patch"),
		schedulerScenario(original, "scheduler_pending_update"),
		schedulerScenario(original, "scheduler_pending_resume"),
	}
}
func SchedulerPendingPatch(original string) Scenario {
	return schedulerScenario(original, "scheduler_pending_patch")
}
func SchedulerPendingBudget(original string) Scenario {
	return schedulerScenario(original, "scheduler_pending_budget")
}
func triggerRequest(env *Env, ns, id string, policy enumspb.ScheduleOverlapPolicy) *schedulerpb.PatchScheduleRequest {
	return &schedulerpb.PatchScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.PatchScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: uuid.NewString(), Patch: &schedulepb.SchedulePatch{TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{OverlapPolicy: policy}}}}
}
func sendTrigger(ctx context.Context, c schedulerpb.SchedulerServiceClient, req *schedulerpb.PatchScheduleRequest) error {
	reply, err := c.PatchSchedule(ctx, req)
	if err != nil {
		return err
	}
	if reply.GetFrontendResponse() == nil {
		return fmt.Errorf("missing patch response")
	}
	return nil
}
func verifyTrigger(b *schedulespb.BufferedStart, ns, id string, token int64, policy enumspb.ScheduleOverlapPolicy) error {
	t := b.GetNominalTime().AsTime().UTC()
	ms := t.UnixMilli()
	suffix := uuid.NewSHA1(uuid.Nil, fmt.Appendf(nil, "%q-%q-%d-%d-%d", ns, id, token, ms, ms)).String()
	key := strings.TrimSuffix(strings.TrimPrefix(b.RequestId, "sched-"), "-"+suffix)
	if _, err := uuid.Parse(key); err != nil || b.RequestId != "sched-"+key+"-"+suffix || !b.Manual || b.OverlapPolicy != policy || !proto.Equal(b.ActualTime, b.NominalTime) || !proto.Equal(b.DesiredTime, b.NominalTime) || b.WorkflowId != id+"-target-"+t.Format(time.RFC3339) {
		return fmt.Errorf("invalid live trigger token=%d suffix=%s start=%v", token, suffix, b)
	}
	return nil
}

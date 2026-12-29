package main

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	schedule "go.temporal.io/api/schedule/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflow/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Inspect History's actual CHASM root independently of the visibility API.
func listChasmRoot(t *testing.T, ctx context.Context, nsID, id string) string {
	t.Helper()
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
		"-h", "127.0.0.1", "-p", "5432", "-U", "temporal", "-d", os.Getenv("DBNAME"),
		"-v", "ns="+nsID, "-v", "id="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"), "PGOPTIONS=-c default_transaction_read_only=on")
	cmd.Stdin = strings.NewReader(`SELECT encode(e.run_id,'hex')::uuid
FROM executions e JOIN chasm_node_maps c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.namespace_id=uuid_send(:'ns'::uuid) AND e.workflow_id=:'id'
AND octet_length(c.chasm_path)=0 AND octet_length(c.data)>0;`)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	run, err := uuid.Parse(strings.TrimSpace(string(out)))
	require.NoError(t, err, "expected one CHASM root for %s", id)
	return run.String()
}

func seedListChasm(t *testing.T, ctx context.Context, api ws.WorkflowServiceClient, ns, kind string) map[string]string {
	t.Helper()
	desc, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	nsID := desc.GetNamespaceInfo().GetId()
	require.NotEmpty(t, nsID)
	queue := &tq.TaskQueue{Name: "unpolled-" + uuid.NewString()}
	seeds := map[string]string{}
	for range 3 {
		id := uuid.NewString()
		switch kind {
		case "activity":
			started, err := api.StartActivityExecution(ctx, &ws.StartActivityExecutionRequest{
				Namespace: ns, ActivityId: id, RequestId: uuid.NewString(), Identity: "list-fixture",
				ActivityType: &common.ActivityType{Name: "UnpolledListSeed"}, TaskQueue: queue,
				ScheduleToCloseTimeout: durationpb.New(10 * time.Minute),
			})
			require.NoError(t, err)
			require.True(t, started.GetStarted())
			seeds[id] = listChasmRoot(t, ctx, nsID, id)
			require.Equal(t, started.RunId, seeds[id])
		case "scheduler":
			id = "eval-paused-" + id
			_, err := api.CreateSchedule(ctx, &ws.CreateScheduleRequest{
				Namespace: ns, ScheduleId: id, RequestId: uuid.NewString(),
				Schedule: &schedule.Schedule{
					State: &schedule.ScheduleState{Paused: true},
					Spec:  &schedule.ScheduleSpec{Interval: []*schedule.IntervalSpec{{Interval: durationpb.New(time.Hour)}}},
					Action: &schedule.ScheduleAction{Action: &schedule.ScheduleAction_StartWorkflow{StartWorkflow: &wf.NewWorkflowExecutionInfo{
						WorkflowId: id + "-target", WorkflowType: &common.WorkflowType{Name: "UnstartedListSeed"}, TaskQueue: queue,
					}}},
				},
			})
			require.NoError(t, err)
			seeds[id] = listChasmRoot(t, ctx, nsID, id)
		default:
			t.Fatal("unsupported CHASM fixture")
		}
		t.Logf("persisted CHASM kind=%s id=%s run=%s", kind, id, seeds[id])
	}
	return seeds
}

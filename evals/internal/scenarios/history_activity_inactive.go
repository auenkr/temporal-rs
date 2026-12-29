package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	serverenums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	mutation "go.temporal.io/server/chasm/lib/namespacereplication/gen/namespacereplicationpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/primitives"
	servererror "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// HistoryActivityInactive starts activities while their namespace is active in another cluster.
// There is only one cluster and nothing is replicated: the namespace record names another one.
var HistoryActivityInactive = Scenario{Name: "history_activity_inactive", Once: true, Run: func(ctx context.Context, base *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_history_activity_inactive_"+os.Getenv("HISTORY_IMPL") {
		return errors.New("requires a disposable database")
	}
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	id := uuid.NewString()
	name := "inactive-" + id
	activeIn := func(cluster string, operation serverenums.NamespaceOperation) error {
		row, err := chainSQL(ctx, id, "SELECT notification_version FROM namespace_metadata")
		if err != nil {
			return err
		}
		version, err := strconv.ParseInt(row, 10, 64)
		if err != nil {
			return err
		}
		_, err = mutation.NewNamespaceReplicationServiceClient(conn).TriggerNamespaceMutation(ctx, &mutation.TriggerNamespaceMutationRequest{
			NamespaceId: id, SystemNamespaceId: primitives.SystemNamespaceID, BusinessId: id + ":" + uuid.NewString(),
			Mutation: &mutation.NamespaceMutation{
				IsGlobalNamespace: true, Operation: operation, ExpectedVersion: version,
				NamespaceDetail: &persistence.NamespaceDetail{
					Info:              &persistence.NamespaceInfo{Id: id, Name: name, State: enumspb.NAMESPACE_STATE_REGISTERED},
					Config:            &persistence.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)},
					ReplicationConfig: &persistence.NamespaceReplicationConfig{ActiveClusterName: cluster, Clusters: []string{"active"}},
					ConfigVersion:     version, FailoverVersion: 1,
				},
			},
		})
		return err
	}
	if err := activeIn("active", serverenums.NAMESPACE_OPERATION_CREATE); err != nil {
		return fmt.Errorf("create the namespace: %w", err)
	}
	sdk, err := client.NewClientFromExisting(base.Client, client.Options{Namespace: name})
	if err != nil {
		return err
	}
	defer sdk.Close()
	env := &Env{Cluster: base.Cluster, Client: sdk, Namespace: name}
	queue := "inactive-" + uuid.NewString()
	var run client.WorkflowRun
	// The services learn about the namespace when they refresh their registries.
	if err := eventually(ctx, time.Minute, func() error {
		run, err = sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "inactive", TaskQueue: queue}, "inactive")
		return err
	}); err != nil {
		return fmt.Errorf("start the workflow: %w", err)
	}
	w := pausedWorkflow{resetWorkflow: resetWorkflow{env: env, namespaceID: id, id: run.GetID(), queue: queue}, runID: run.GetRunID()}
	var commands []*commandpb.Command
	for _, activity := range []string{"a", "b"} {
		commands = append(commands, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId: activity, ActivityType: &commonpb.ActivityType{Name: "activity"}, TaskQueue: &taskqueuepb.TaskQueue{Name: queue},
				StartToCloseTimeout: durationpb.New(10 * time.Minute),
			}},
		})
	}
	if err := w.sendCommands(ctx, w.runID, commands...); err != nil {
		return err
	}
	const started, scheduled = 5, 6
	start := func(request string, event int64, stamp int32) error {
		_, err := service.RecordActivityTaskStarted(ctx, &history.RecordActivityTaskStartedRequest{
			NamespaceId: id, WorkflowExecution: w.execution(w.runID), ScheduledEventId: event, RequestId: request, Stamp: stamp,
			PollRequest: &ws.PollActivityTaskQueueRequest{Namespace: name, Identity: request, TaskQueue: &taskqueuepb.TaskQueue{Name: queue}},
		})
		return err
	}
	activities := func() (map[int64]*persistence.ActivityInfo, error) {
		state, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: id, Execution: w.execution(w.runID)})
		return state.GetDatabaseMutableState().GetActivityInfos(), err
	}
	if err := start("first", started, 0); err != nil {
		return fmt.Errorf("start while active: %w", err)
	}
	before, err := activities()
	if err != nil {
		return err
	}
	if len(before) != 2 || before[started].GetRequestId() != "first" || before[scheduled].GetStartedEventId() != common.EmptyEventID {
		return fmt.Errorf("unexpected activities: %v", before)
	}

	if err := activeIn("other", serverenums.NAMESPACE_OPERATION_UPDATE); err != nil {
		return fmt.Errorf("deactivate the namespace: %w", err)
	}
	token, err := tasktoken.NewSerializer().Serialize(tasktoken.NewActivityTaskToken(id, w.id, w.runID, started, "a", "activity", 1, nil, common.EmptyVersion, common.EmptyVersion, nil, 0))
	if err != nil {
		return err
	}
	inactive := serviceerror.NewNamespaceNotActive(name, "active", "other")
	// A heartbeat has always been rejected like this, so it tells when History knows.
	if err := eventually(ctx, time.Minute, func() error {
		_, err := service.RecordActivityTaskHeartbeat(ctx, &history.RecordActivityTaskHeartbeatRequest{
			NamespaceId: id, HeartbeatRequest: &ws.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: token},
		})
		return terminalStatus(err, inactive)
	}); err != nil {
		return fmt.Errorf("heartbeat while inactive: %w", err)
	}
	if before, err = activities(); err != nil {
		return err
	}
	var failures []error
	for _, test := range []struct {
		name, request string
		event         int64
		stamp         int32
		want          error
	}{
		// Matching drops tasks that are obsolete whichever cluster is active.
		{"closed", "second", started - 1, 0, consts.ErrActivityTaskNotFound},
		{"future", "second", scheduled + 1, 0, consts.ErrStaleState},
		{"already started", "second", started, 0, servererror.NewTaskAlreadyStarted("Activity")},
		{"obsolete", "second", scheduled, 1, servererror.NewObsoleteMatchingTask("Activity task rejected; stamp has changed. Id: b,: type: activity, current stamp: 0")},
		{"valid", "second", scheduled, 0, inactive},
		{"replay", "first", started, 0, inactive},
	} {
		err := terminalStatus(start(test.request, test.event, test.stamp), test.want)
		fmt.Printf("inactive %s matches=%t\n", test.name, err == nil)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s while inactive: %w", test.name, err))
		}
	}
	after, err := activities()
	if err != nil {
		return errors.Join(append(failures, err)...)
	}
	for _, event := range []int64{started, scheduled} {
		if !proto.Equal(before[event], after[event]) {
			failures = append(failures, fmt.Errorf("a rejected start changed activity %d: %v, was %v", event, after[event], before[event]))
		}
	}
	if err := errors.Join(failures...); err != nil {
		return err
	}

	if err := activeIn("active", serverenums.NAMESPACE_OPERATION_UPDATE); err != nil {
		return fmt.Errorf("activate the namespace: %w", err)
	}
	for request, event := range map[string]int64{"first": started, "second": scheduled} {
		if err := eventually(ctx, time.Minute, func() error { return start(request, event, 0) }); err != nil {
			return fmt.Errorf("%s request once active again: %w", request, err)
		}
	}
	return nil
}}

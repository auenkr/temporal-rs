package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	queue "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/client"
	serverenums "go.temporal.io/server/api/enums/v1"
	details "go.temporal.io/server/api/errordetails/v1"
	history "go.temporal.io/server/api/history/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func historySync(ctx context.Context, env *Env, h hs.HistoryServiceClient, ns string, shard int32) error {
	check := func(err error, code codes.Code, message string) error {
		if status.Code(err) != code || status.Convert(err).Message() != message {
			return fmt.Errorf("want %v %q, got %v", code, message, err)
		}
		return nil
	}
	for _, tc := range []struct {
		source  string
		id      int32
		stamp   *timestamppb.Timestamp
		message string
	}{
		{"", 0, nil, "Source Cluster not set on request."}, {"peer", 0, nil, "ShardId not set on request."}, {"peer", shard, nil, "Timestamp not set on request."}, {"peer", shard, timestamppb.New(time.Time{}), "Timestamp not set on request."},
		{"peer", -1, timestamppb.Now(), "shard Id cannot be equal or lower than zero"}, {"peer", 5, timestamppb.Now(), "shard Id cannot be larger than max shard count"},
		{"peer", shard, timestamppb.Now(), ""}, {"peer", shard, &timestamppb.Timestamp{}, ""},
	} {
		_, err := h.SyncShardStatus(ctx, &hs.SyncShardStatusRequest{SourceCluster: tc.source, ShardId: tc.id, StatusTime: tc.stamp})
		code := codes.InvalidArgument
		if tc.message == "" {
			code = codes.OK
		}
		if err := check(err, code, tc.message); err != nil {
			return err
		}
	}
	_, localErr := h.SyncShardStatus(ctx, &hs.SyncShardStatusRequest{SourceCluster: "active", ShardId: shard, StatusTime: timestamppb.Now()})
	if err := check(localErr, codes.Internal, "panic: Cannot set current time for current cluster"); err != nil {
		return err
	}
	sync := func(r *hs.SyncActivityRequest, code codes.Code, message string) error {
		_, err := h.SyncActivity(ctx, r)
		return check(err, code, message)
	}
	if os.Getenv("EVALS_SCENARIO") != "history_sync" {
		return sync(&hs.SyncActivityRequest{}, codes.Unavailable, "The cluster has global namespace disabled. The operation is not supported.")
	}
	r := &hs.SyncActivityRequest{NamespaceId: "bad"}
	if err := sync(r, codes.InvalidArgument, "Namespace not set on request."); err != nil {
		return err
	}
	r.NamespaceId = ns
	if err := sync(r, codes.InvalidArgument, "WorkflowId is not set on request."); err != nil {
		return err
	}
	r.WorkflowId = uuid.NewString()
	r.RunId = "bad"
	if err := sync(r, codes.InvalidArgument, "RunId is not valid UUID."); err != nil {
		return err
	}
	r.RunId = uuid.NewString()
	if err := sync(r, codes.OK, ""); err != nil {
		return err
	}
	q := uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: q}, "sync-activity")
	if err != nil {
		return err
	}
	w := pausedWorkflow{resetWorkflow: resetWorkflow{env: env, namespaceID: ns, id: run.GetID(), queue: q}, runID: run.GetRunID()}
	a := &command.ScheduleActivityTaskCommandAttributes{ActivityId: "a", ActivityType: &common.ActivityType{Name: "activity"}, TaskQueue: &queue.TaskQueue{Name: q}, StartToCloseTimeout: durationpb.New(time.Hour), RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Hour), MaximumAttempts: 5}}
	if err := w.sendCommands(ctx, w.runID, &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}}); err != nil {
		return err
	}
	if _, err := w.pollActivity(ctx); err != nil {
		return err
	}
	read := func() (*pb.WorkflowMutableState, error) {
		d, err := h.DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: ns, Execution: w.execution(w.runID)})
		state := d.GetDatabaseMutableState()
		if err != nil || len(state.GetActivityInfos()) != 1 {
			return nil, fmt.Errorf("read pending activity: %v %v", state, err)
		}
		return state, nil
	}
	prior, err := read()
	if err != nil {
		return err
	}
	var ai *pb.ActivityInfo
	for _, ai = range prior.ActivityInfos {
	}
	histories := prior.GetExecutionInfo().GetVersionHistories()
	if histories == nil || histories.CurrentVersionHistoryIndex < 0 || int(histories.CurrentVersionHistoryIndex) >= len(histories.Histories) {
		return fmt.Errorf("missing current history: %v", histories)
	}
	vh := histories.Histories[histories.CurrentVersionHistoryIndex]
	if len(vh.GetItems()) == 0 {
		return fmt.Errorf("empty version history")
	}
	last := vh.Items[len(vh.Items)-1]
	r = &hs.SyncActivityRequest{NamespaceId: ns, WorkflowId: w.id, RunId: w.runID, Version: ai.Version, ScheduledEventId: ai.ScheduledEventId, ScheduledTime: ai.ScheduledTime, FirstScheduledTime: ai.FirstScheduledTime, StartedEventId: ai.StartedEventId, StartVersion: ai.StartVersion, StartedTime: ai.StartedTime, LastHeartbeatTime: timestamppb.Now(), Attempt: ai.Attempt, Stamp: ai.Stamp, Details: &common.Payloads{Payloads: []*common.Payload{{Data: []byte("sync-beat")}}}, VersionHistory: vh, LastWorkerIdentity: "sync-worker"}
	gap := proto.Clone(r).(*hs.SyncActivityRequest)
	gap.ScheduledEventId = last.EventId + 1
	gap.VersionHistory = &history.VersionHistory{Items: []*history.VersionHistoryItem{{EventId: last.EventId + 1, Version: last.Version}}}
	_, err = h.SyncActivity(ctx, gap)
	if e := check(err, codes.Aborted, "Resend missed sync activity events"); e != nil {
		return e
	}
	d := status.Convert(err).Details()
	want := &details.RetryReplicationFailure{NamespaceId: ns, WorkflowId: r.WorkflowId, RunId: r.RunId, StartEventId: last.EventId, StartEventVersion: last.Version}
	if len(d) != 1 {
		return fmt.Errorf("expected one retry detail, got %v", d)
	}
	if got, ok := d[0].(*details.RetryReplicationFailure); !ok || !proto.Equal(want, got) {
		return fmt.Errorf("retry detail %v, want %v", d, want)
	}
	empty := proto.Clone(r).(*hs.SyncActivityRequest)
	empty.VersionHistory = &history.VersionHistory{}
	if err := sync(empty, codes.Internal, "version history is empty."); err != nil {
		return err
	}
	if err := sync(r, codes.OK, ""); err != nil {
		return err
	}
	beat, err := read()
	if err != nil {
		return err
	}
	stored := beat.ActivityInfos[r.ScheduledEventId]
	if beat.NextEventId != prior.NextEventId || !proto.Equal(stored.GetLastHeartbeatDetails(), r.Details) || !proto.Equal(stored.GetLastHeartbeatUpdateTime(), r.LastHeartbeatTime) || stored.GetRetryLastWorkerIdentity() != r.LastWorkerIdentity {
		return fmt.Errorf("heartbeat not persisted: %v", stored)
	}
	stale := proto.Clone(r).(*hs.SyncActivityRequest)
	stale.LastHeartbeatTime = &timestamppb.Timestamp{}
	stale.Details = nil
	const duplicate = "duplicate task, completing it"
	// Equal heartbeats are accepted. Older stamps lose even with a larger attempt.
	if err := sync(r, codes.OK, ""); err != nil {
		return err
	}
	older := proto.Clone(r).(*hs.SyncActivityRequest)
	older.Stamp--
	older.Attempt++
	if err := sync(older, codes.AlreadyExists, duplicate); err != nil {
		return err
	}
	if err := sync(stale, codes.AlreadyExists, duplicate); err != nil {
		return err
	}
	r.Attempt++
	r.StartedEventId = 0
	r.StartedTime = nil
	r.ScheduledTime = timestamppb.New(time.Now().Add(time.Hour))
	r.LastHeartbeatTime = nil
	r.Details = nil
	if err := sync(r, codes.OK, ""); err != nil {
		return err
	}
	if err := sync(stale, codes.AlreadyExists, duplicate); err != nil {
		return err
	}
	after, err := read()
	if err != nil {
		return err
	}
	stored = after.ActivityInfos[r.ScheduledEventId]
	if after.NextEventId != prior.NextEventId || stored.GetAttempt() != r.Attempt || stored.GetStartedEventId() != 0 || stored.GetStartedTime() != nil || !proto.Equal(stored.GetScheduledTime(), r.ScheduledTime) || stored.GetLastHeartbeatDetails() != nil {
		return fmt.Errorf("retry not persisted: %v", stored)
	}
	if err := checkSyncRetry(ctx, r); err != nil {
		return err
	}
	fmt.Printf("SyncActivity persisted heartbeat and retry attempt=%d next=%d, rejected stale delivery and verified resend details\n", r.Attempt, after.NextEventId)
	return nil
}

func checkSyncRetry(ctx context.Context, r *hs.SyncActivityRequest) error {
	rows, err := chainSQL(ctx, r.RunId, timersInQueue)
	if err != nil {
		return err
	}
	count := 0
	// Both shard key generators advance by one tick before truncating.
	wantTime := timestamppb.New(r.ScheduledTime.AsTime().Add(time.Millisecond).Truncate(time.Millisecond))
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		if err != nil {
			return err
		}
		var timer pb.TimerTaskInfo
		if err := proto.Unmarshal(data, &timer); err != nil {
			return err
		}
		if timer.TaskType != serverenums.TASK_TYPE_ACTIVITY_RETRY_TIMER {
			continue
		}
		if timer.NamespaceId != r.NamespaceId || timer.WorkflowId != r.WorkflowId || timer.RunId != r.RunId || timer.EventId != r.ScheduledEventId || timer.Version != r.Version || timer.ScheduleAttempt != r.Attempt || timer.Stamp != r.Stamp || !proto.Equal(timer.VisibilityTime, wantTime) {
			return fmt.Errorf("unexpected persisted retry timer: %v", &timer)
		}
		count++
	}
	if count != 1 {
		return fmt.Errorf("got %d persisted activity retry timers, want one", count)
	}
	return nil
}

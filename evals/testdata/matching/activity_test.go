package matching

import (
	"strconv"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	clockpb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Exercise Go's actual poll response builder and token serializer.
func (g generator) activityPoll(emit func(string, any, any)) {
	engine := matchingEngineImpl{tokenSerializer: tasktoken.NewSerializer()}
	info := &persistencespb.TaskInfo{
		NamespaceId: "ns", WorkflowId: g.text(15), RunId: g.text(12),
		ScheduledEventId: g.Int64N(10000) + 1, Stamp: g.Int32N(100) + 1,
	}
	if g.IntN(2) == 0 {
		info.ComponentRef = []byte("component")
	}
	attrs := &historypb.ActivityTaskScheduledEventAttributes{
		ActivityId:   "activity-" + strconv.Itoa(g.IntN(100)),
		ActivityType: &commonpb.ActivityType{Name: "test"},
		Input:        &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(g.text(16))}}},
	}
	if g.IntN(2) == 0 {
		attrs.ScheduleToCloseTimeout = durationpb.New(15 * time.Second)
	}
	started := &historyservice.RecordActivityTaskStartedResponse{
		Attempt: g.Int32N(10) + 1, Version: g.Int64(), StartVersion: g.Int64(),
		Clock: &clockpb.VectorClock{Clock: g.Int64()}, WorkflowNamespace: "payments",
		ScheduledEvent: &historypb.HistoryEvent{
			EventTime:  timestamppb.New(time.Unix(12345, 0)),
			Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: attrs},
		},
	}
	task := newInternalTaskForSyncMatch(info, nil, 0, nil)
	response := engine.createPollActivityTaskQueueResponse(task, started, metrics.NoopMetricsHandler)
	encode := func(message proto.Message) []byte {
		data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
		if err != nil {
			panic(err)
		}
		return data
	}
	emit("activity_poll", [][]byte{encode(info), encode(started)}, encode(response))
}

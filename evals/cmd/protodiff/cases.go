package main

import (
	"time"

	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	protocolpb "go.temporal.io/api/protocol/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// namedCases are built independently here and in rust/crates/temporal-proto/tests/go_compat.rs.
// Keep the two in step.
func namedCases() map[string]proto.Message {
	eventTime := &timestamppb.Timestamp{Seconds: 1_700_000_000, Nanos: 123_456_789}
	payload := func(data string) *commonpb.Payload {
		return &commonpb.Payload{
			Metadata: map[string][]byte{"encoding": []byte("json/plain"), "messageType": []byte("x")},
			Data:     []byte(data),
		}
	}
	failure := &failurepb.Failure{
		Message: "outer",
		Source:  "GoSDK",
		Cause: &failurepb.Failure{
			Message: "inner",
			FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
				Type:           "Custom",
				NonRetryable:   true,
				Details:        &commonpb.Payloads{Payloads: []*commonpb.Payload{payload(`"detail"`)}},
				NextRetryDelay: durationpb.New(1500 * time.Millisecond),
			}},
		},
		FailureInfo: &failurepb.Failure_CanceledFailureInfo{CanceledFailureInfo: &failurepb.CanceledFailureInfo{}},
	}
	started := &historypb.HistoryEvent{
		EventId:   1,
		EventTime: eventTime,
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		Version:   -24,
		TaskId:    1_048_576,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
				WorkflowType:       &commonpb.WorkflowType{Name: "wf-type"},
				TaskQueue:          &taskqueuepb.TaskQueue{Name: "queue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				Input:              &commonpb.Payloads{Payloads: []*commonpb.Payload{payload(`1`), payload(`"two"`)}},
				WorkflowRunTimeout: durationpb.New(time.Hour),
				Initiator:          enumspb.CONTINUE_AS_NEW_INITIATOR_RETRY,
				ContinuedFailure:   failure,
				Attempt:            2,
				RetryPolicy: &commonpb.RetryPolicy{
					InitialInterval:        durationpb.New(time.Second),
					BackoffCoefficient:     1.5,
					NonRetryableErrorTypes: []string{"a", "b"},
				},
				Memo:             &commonpb.Memo{Fields: map[string]*commonpb.Payload{"k1": payload(`1`), "k2": payload(`2`)}},
				SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{"CustomKeyword": payload(`"v"`)}},
				Header:           &commonpb.Header{Fields: map[string]*commonpb.Payload{}},
				WorkflowId:       "workflow-id",
			},
		},
	}
	timerFired := &historypb.HistoryEvent{
		EventId:   2,
		EventType: enumspb.EVENT_TYPE_TIMER_FIRED,
		Attributes: &historypb.HistoryEvent_TimerFiredEventAttributes{
			TimerFiredEventAttributes: &historypb.TimerFiredEventAttributes{TimerId: "5", StartedEventId: 1},
		},
	}
	body, err := anypb.New(&commonpb.WorkflowExecution{WorkflowId: "wf", RunId: "run"})
	if err != nil {
		panic(err)
	}
	transition := &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 7}

	return map[string]proto.Message{
		"history": &historypb.History{Events: []*historypb.HistoryEvent{started, timerFired}},
		"failure": failure,
		"command": &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_START_TIMER,
			Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
				TimerId:            "5",
				StartToFireTimeout: durationpb.New(time.Minute),
			}},
		},
		"protocol-message": &protocolpb.Message{
			Id:                 "id",
			ProtocolInstanceId: "instance",
			// A set oneof member with a zero value.
			SequencingId: &protocolpb.Message_EventId{EventId: 0},
			Body:         body,
		},
		"shard-info": &persistencespb.ShardInfo{
			ShardId:                3,
			RangeId:                42,
			Owner:                  "127.0.0.1:7234",
			UpdateTime:             eventTime,
			ReplicationDlqAckLevel: map[string]int64{"active": -1, "standby": 9},
			QueueStates: map[int32]*persistencespb.QueueState{
				1: {
					ReaderStates: map[int64]*persistencespb.QueueReaderState{
						0: {Scopes: []*persistencespb.QueueSliceScope{{
							Range: &persistencespb.QueueSliceRange{
								InclusiveMin: &persistencespb.TaskKey{FireTime: &timestamppb.Timestamp{}, TaskId: 1},
								ExclusiveMax: &persistencespb.TaskKey{FireTime: eventTime, TaskId: 100},
							},
							Predicate: &persistencespb.Predicate{
								PredicateType: enumsspb.PREDICATE_TYPE_NOT,
								Attributes: &persistencespb.Predicate_NotPredicateAttributes{NotPredicateAttributes: &persistencespb.NotPredicateAttributes{
									Predicate: &persistencespb.Predicate{
										PredicateType: enumsspb.PREDICATE_TYPE_NAMESPACE_ID,
										Attributes: &persistencespb.Predicate_NamespaceIdPredicateAttributes{NamespaceIdPredicateAttributes: &persistencespb.NamespaceIdPredicateAttributes{
											NamespaceIds:       []string{"ns-1", "ns-2"},
											NamespaceIdIndexes: []uint32{0, 300},
										}},
									},
								}},
							},
						}}},
					},
					NamespaceIdTable: [][]byte{{0, 1, 2, 255}},
				},
			},
		},
		"mutable-state": &persistencespb.WorkflowMutableState{
			ActivityInfos: map[int64]*persistencespb.ActivityInfo{
				5: {
					ScheduledTime:                 &timestamppb.Timestamp{Seconds: -1, Nanos: 500_000_000},
					HeartbeatTimeout:              &durationpb.Duration{Seconds: -1, Nanos: -500_000_000},
					ActivityId:                    "a",
					RetryBackoffCoefficient:       2,
					RetryLastFailure:              failure,
					BuildIdInfo:                   &persistencespb.ActivityInfo_LastIndependentlyAssignedBuildId{LastIndependentlyAssignedBuildId: ""},
					LastHeartbeatDetails:          &commonpb.Payloads{Payloads: []*commonpb.Payload{payload(`3`)}},
					LastUpdateVersionedTransition: transition,
				},
			},
			TimerInfos: map[string]*persistencespb.TimerInfo{
				"5": {StartedEventId: 4, ExpiryTime: eventTime, TimerId: "5"},
			},
			ChasmNodes: map[string]*persistencespb.ChasmNode{
				"": {
					Metadata: &persistencespb.ChasmNodeMetadata{
						InitialVersionedTransition: transition,
						Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{ComponentAttributes: &persistencespb.ChasmComponentAttributes{
							TypeId:   4_000_000_000,
							Detached: true,
						}},
					},
					Data: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{1, 2, 3}},
				},
			},
			SignalRequestedIds: []string{"s1"},
			NextEventId:        6,
			BufferedEvents:     []*historypb.HistoryEvent{timerFired},
		},
		"task-token": &tokenspb.Task{
			NamespaceId:      "ns",
			WorkflowId:       "wf",
			RunId:            "run",
			ScheduledEventId: 5,
			Attempt:          1,
			ActivityId:       "a",
			Clock:            &clockspb.VectorClock{ShardId: 3, Clock: 99, ClusterId: 1},
			StartedTime:      eventTime,
			ComponentRef:     []byte{9},
		},
	}
}

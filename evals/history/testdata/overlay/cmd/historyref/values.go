package main

import (
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Random values.

func (g *generator) chance(percent int) bool { return g.rng.Intn(100) < percent }

func pick[T any](g *generator, values ...T) T { return values[g.rng.Intn(len(values))] }

func (g *generator) id(prefix string) string {
	g.ids++
	return fmt.Sprintf("%s-%d", prefix, g.ids)
}

func (g *generator) duration(seconds ...int) *durationpb.Duration {
	value := pick(g, seconds...)
	if value < 0 {
		return nil
	}
	return durationpb.New(time.Duration(value) * time.Second)
}

func (g *generator) payload() *commonpb.Payload {
	return &commonpb.Payload{
		Metadata: map[string][]byte{"encoding": []byte("json/plain")},
		Data:     []byte(strconvQuote(g.rng.Intn(1000))),
	}
}

func strconvQuote(n int) string { return fmt.Sprintf(`"%d"`, n) }

func (g *generator) payloads() *commonpb.Payloads {
	if g.chance(40) {
		return nil
	}
	result := &commonpb.Payloads{}
	for range g.rng.Intn(3) {
		result.Payloads = append(result.Payloads, g.payload())
	}
	return result
}

func (g *generator) fields(names ...string) map[string]*commonpb.Payload {
	result := make(map[string]*commonpb.Payload)
	for _, name := range names {
		if g.chance(50) {
			result[name] = g.payload()
		}
	}
	return result
}

func (g *generator) header() *commonpb.Header {
	if g.chance(60) {
		return nil
	}
	return &commonpb.Header{Fields: g.fields("a", "b")}
}

func (g *generator) memo() *commonpb.Memo {
	if g.chance(50) {
		return nil
	}
	return &commonpb.Memo{Fields: g.fields("memo-a", "memo-b", "memo-c")}
}

func (g *generator) searchAttributes() *commonpb.SearchAttributes {
	if g.chance(50) {
		return nil
	}
	return &commonpb.SearchAttributes{IndexedFields: g.fields("CustomA", "CustomB", "CustomC")}
}

func (g *generator) retryPolicy() *commonpb.RetryPolicy {
	if g.chance(40) {
		return nil
	}
	return &commonpb.RetryPolicy{
		InitialInterval:        g.duration(1, 5),
		BackoffCoefficient:     pick(g, 1.0, 1.5, 2.0),
		MaximumInterval:        g.duration(10, 100),
		MaximumAttempts:        int32(g.rng.Intn(4)),
		NonRetryableErrorTypes: pick[[]string](g, nil, []string{"fatal"}),
	}
}

func (g *generator) priority() *commonpb.Priority {
	if g.chance(60) {
		return nil
	}
	return &commonpb.Priority{
		PriorityKey:    int32(g.rng.Intn(6)),
		FairnessKey:    pick(g, "", "fair"),
		FairnessWeight: pick[float32](g, 0, 0.5, 3),
	}
}

func (g *generator) links() []*commonpb.Link {
	var result []*commonpb.Link
	for range pick(g, 0, 0, 1, 2) {
		result = append(result, &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{
			WorkflowEvent: &commonpb.Link_WorkflowEvent{
				Namespace:  mainName,
				WorkflowId: g.id("linked"),
				RunId:      "linked-run",
				Reference: &commonpb.Link_WorkflowEvent_EventRef{
					EventRef: &commonpb.Link_WorkflowEvent_EventReference{
						EventId:   1,
						EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
					},
				},
			},
		}})
	}
	return result
}

func (g *generator) failure() *failurepb.Failure {
	result := &failurepb.Failure{Message: "failed", Source: pick(g, "", "GoSDK")}
	switch g.rng.Intn(4) {
	case 0:
		return nil
	case 1:
		result.FailureInfo = &failurepb.Failure_CanceledFailureInfo{
			CanceledFailureInfo: &failurepb.CanceledFailureInfo{Details: g.payloads()},
		}
	default:
		result.StackTrace = pick(g, "", "at main.go:1")
		result.FailureInfo = &failurepb.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
				Type:           pick(g, "transient", "transient", "fatal"),
				NonRetryable:   g.chance(20),
				Details:        g.payloads(),
				NextRetryDelay: g.duration(-1, -1, 7),
			},
		}
	}
	return result
}

func (g *generator) timeoutFailure(kind enumspb.TimeoutType) *failurepb.Failure {
	return &failurepb.Failure{
		Message: "activity timeout",
		Source:  "Server",
		FailureInfo: &failurepb.Failure_TimeoutFailureInfo{
			TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{TimeoutType: kind},
		},
	}
}

func queue(name string) *taskqueuepb.TaskQueue {
	return &taskqueuepb.TaskQueue{Name: name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
}

func execution(workflowID, runID string) *commonpb.WorkflowExecution {
	return &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID}
}

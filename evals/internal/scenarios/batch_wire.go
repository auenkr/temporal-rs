package scenarios

import (
	"context"
	"fmt"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	batchspb "go.temporal.io/server/api/batch/v1"
	"google.golang.org/protobuf/proto"
)

// CheckBatchWire checks the complete handoff, including the activity input
// written by the worker and both stats keys consumed by DescribeBatchOperation.
func CheckBatchWire(ctx context.Context, cli client.Client, job string, successes int64) error {
	return checkBatchWire(ctx, cli, job, successes, nil)
}

func checkBatchWire(ctx context.Context, cli client.Client, job string, successes int64, owner *string) error {
	var identity string
	var workflowTasks, activityTasks int
	var start, activity batchspb.BatchOperationInput
	var memo map[string]int64
	decode := func(values *commonpb.Payloads, encoding string, dst *batchspb.BatchOperationInput) error {
		if len(values.GetPayloads()) != 1 {
			return fmt.Errorf("expected one %s batch argument", encoding)
		}
		payload := values.Payloads[0]
		if got := string(payload.Metadata["encoding"]); got != encoding {
			return fmt.Errorf("batch encoding %q, expected %q", got, encoding)
		}
		return converter.GetDefaultDataConverter().FromPayload(payload, dst)
	}
	iter := cli.GetWorkflowHistory(ctx, job, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			return err
		}
		if owner != nil && (event.GetWorkflowTaskStartedEventAttributes() != nil || event.GetActivityTaskStartedEventAttributes() != nil) {
			var consumer string
			if w := event.GetWorkflowTaskStartedEventAttributes(); w != nil {
				consumer = w.Identity
				workflowTasks++
			} else {
				consumer = event.GetActivityTaskStartedEventAttributes().Identity
				activityTasks++
			}
			if consumer == "" || (identity != "" && consumer != identity) {
				return fmt.Errorf("batch %s inconsistent owners %q and %q", job, identity, consumer)
			}
			identity = consumer
		}
		if attrs := event.GetWorkflowExecutionStartedEventAttributes(); attrs != nil {
			if err := decode(attrs.Input, "json/protobuf", &start); err != nil {
				return err
			}
		}
		if attrs := event.GetActivityTaskScheduledEventAttributes(); attrs != nil {
			if err := decode(attrs.Input, "binary/protobuf", &activity); err != nil {
				return err
			}
		}
		if attrs := event.GetWorkflowPropertiesModifiedEventAttributes(); attrs != nil {
			payload := attrs.GetUpsertedMemo().GetFields()["batch_operation_stats"]
			if string(payload.GetMetadata()["encoding"]) != "json/plain" {
				return fmt.Errorf("invalid batch stats encoding")
			}
			if err := converter.GetDefaultDataConverter().FromPayload(payload, &memo); err != nil {
				return err
			}
		}
	}
	if start.GetRequest().GetJobId() != job || start.NamespaceId == "" || start.NamespaceId != activity.NamespaceId || start.BatchType != activity.BatchType || !proto.Equal(start.Request, activity.Request) {
		return fmt.Errorf("batch workflow/activity request mismatch for %s", job)
	}
	ok, hasSuccess := memo["NumSuccess"]
	failed, hasFailure := memo["NumFailure"]
	if !hasSuccess || !hasFailure || ok != successes || failed != 0 {
		return fmt.Errorf("unexpected batch memo: %v", memo)
	}
	if owner != nil {
		if workflowTasks < 2 || activityTasks != 1 || identity == "" {
			return fmt.Errorf("batch %s owner %q, workflow tasks %d, activity tasks %d", job, identity, workflowTasks, activityTasks)
		}
		*owner = identity
	}
	return nil
}

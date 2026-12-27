package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"

	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"google.golang.org/protobuf/proto"
)

type matchingDelivery struct {
	Key, Data string
	ID        int64
}

func checkDeliveries(ctx context.Context, query *wf.DescribeActivityExecutionRequest, namespace string, count int, first matchingDelivery) (matchingDelivery, error) {
	rows, err := chainSQL(ctx, query.ActivityId, `SELECT coalesce(json_agg(json_build_object(
 'Key',concat_ws(':',store,range_hash,encode(task_queue_id,'hex'),pass,task_id),
 'ID',task_id,'Data',encode(data,'hex'))),'[]'::json) FROM (
 SELECT 'priority' AS store,range_hash,task_queue_id,0 AS pass,task_id,data FROM tasks UNION ALL
 SELECT 'fair',range_hash,task_queue_id,pass,task_id,data FROM tasks_v2
) q WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0;`)
	if err != nil {
		return first, err
	}
	var deliveries []matchingDelivery
	if err := json.Unmarshal([]byte(rows), &deliveries); err != nil || len(deliveries) != count {
		return first, fmt.Errorf("expected %d deliveries, got %d: %v", count, len(deliveries), err)
	}
	found := first.Key == ""
	for _, delivery := range deliveries {
		data, err := hex.DecodeString(delivery.Data)
		var task persistence.AllocatedTaskInfo
		var ref persistence.ChasmComponentRef
		if err != nil || proto.Unmarshal(data, &task) != nil || task.GetTaskId() != delivery.ID || task.GetData().GetStamp() != 1 ||
			proto.Unmarshal(task.GetData().GetComponentRef(), &ref) != nil || ref.GetNamespaceId() != namespace ||
			ref.GetBusinessId() != query.ActivityId || ref.GetRunId() != query.RunId || len(ref.GetComponentPath()) != 0 ||
			ref.GetArchetypeId() != chasm.GenerateTypeID("activity.activity") {
			return first, fmt.Errorf("invalid delivery %s: %v", delivery.Key, &task)
		}
		found = found || delivery == first
		fmt.Printf("lost-ack run=%s matching=%d key=%s\n", query.RunId, count, delivery.Key)
	}
	if !found {
		return first, fmt.Errorf("original Matching delivery changed: %s", first.Key)
	}
	return deliveries[0], nil
}

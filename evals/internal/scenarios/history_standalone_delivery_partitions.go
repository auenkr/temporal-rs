package scenarios

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/tqid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func deliveryPartitions(ctx context.Context, query *wf.DescribeActivityExecutionRequest, conn *grpc.ClientConn) ([]pollProbe, error) {
	rows, err := chainSQL(ctx, query.ActivityId, `SELECT encode(task_queue_id,'hex') FROM (
 SELECT task_queue_id FROM tasks UNION ALL SELECT task_queue_id FROM tasks_v2
) q WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0 ORDER BY 1;`)
	if err != nil {
		return nil, err
	}
	keys := strings.Fields(rows)
	if len(keys) != 2 {
		return nil, fmt.Errorf("expected two durable queue keys: %v", keys)
	}
	var probes []pollProbe
	const activity = byte(enums.TASK_QUEUE_TYPE_ACTIVITY)
	for _, key := range keys {
		raw, err := hex.DecodeString(key)
		if err != nil || len(raw) <= 17 {
			return nil, fmt.Errorf("invalid SQL queue key %q", key)
		}
		namespace := uuid.UUID(raw[:16]).String()
		body := raw[16:]
		end := bytes.IndexByte(body, activity)
		if sub := bytes.IndexByte(body, activity|0x80); sub >= 0 && (end < 0 || sub < end) {
			value, size := binary.Uvarint(body[sub+1:])
			if value == 0 || size != len(body)-sub-1 {
				return nil, fmt.Errorf("invalid subqueue %q", key)
			}
			end = sub
		} else if end != len(body)-1 {
			return nil, fmt.Errorf("invalid activity queue suffix %q", key)
		}
		name := string(body[:end])
		partition, err := tqid.NormalPartitionFromRpcName(name, namespace, enums.TASK_QUEUE_TYPE_ACTIVITY)
		if err != nil || partition.TaskQueue().Name() != query.ActivityId || partition.RpcName() != name {
			return nil, fmt.Errorf("unexpected physical partition %q: %v", name, err)
		}
		if len(probes) > 0 {
			if probes[0].ns != namespace {
				return nil, fmt.Errorf("delivery namespace changed")
			}
			if probes[0].queue.Name == name {
				continue
			}
		}
		probes = append(probes, pollProbe{service: matching.NewMatchingServiceClient(conn), namespace: query.Namespace, ns: namespace,
			queue: &tq.TaskQueue{Name: name, Kind: enums.TASK_QUEUE_KIND_NORMAL}, kind: enums.TASK_QUEUE_TYPE_ACTIVITY})
	}
	fmt.Printf("run=%s durable=2 distinct-partitions=%d\n", query.RunId, len(probes))
	return probes, nil
}

func rejectPartitionDelivery(ctx context.Context, probes []pollProbe, phase string) error {
	for _, probe := range probes {
		pollCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := probe.poll(pollCtx, uuid.NewString(), "duplicate-"+phase+"-"+uuid.NewString())
		cancel()
		if ctx.Err() != nil || (err != nil && status.Code(err) != codes.DeadlineExceeded) {
			return fmt.Errorf("%s partition %s: poll=%v parent=%v", phase, probe.queue.Name, err, ctx.Err())
		}
		fmt.Printf("phase=%s partition=%q poll=%s delivery=false\n", phase, probe.queue.Name, status.Code(err))
	}
	return nil
}

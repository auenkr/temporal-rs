package scenarios

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	queue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ChildIdleReload waits outside the scenario timer. No queue RPC may refresh
// liveness between the original quiet poll and the unloaded-state check.
func (e *Env) ChildIdleReload(ctx context.Context, dir string, start time.Time) error {
	q := e.cleanup
	if q == nil || q.store != "priority" || q.key != q.base || q.task != 1 || !strings.HasSuffix(q.name, "/1") {
		return fmt.Errorf("expected priority task 1 on partition 1")
	}
	ctx, cancel := context.WithTimeout(ctx, 7*time.Minute)
	defer cancel()
	f, err := os.Create(filepath.Join(dir, "child-idle.jsonl"))
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	var lease, ack int64
	sample := func(phase string) error {
		raw, err := chainSQL(ctx, q.key, `BEGIN READ ONLY;
SELECT range_id,encode(data,'hex'),coalesce((
 SELECT string_agg(concat_ws('|','priority',encode(task_queue_id,'hex'),range_hash,0,task_id,encode(data,'hex')), ',')
 FROM tasks WHERE task_queue_id=decode(:'wid','hex')), '')
FROM task_queues WHERE task_queue_id=decode(:'wid','hex');
COMMIT;`)
		if err != nil {
			return err
		}
		fields := strings.SplitN(raw, "|", 3)
		if len(fields) != 3 {
			return fmt.Errorf("missing queue %s at %s", q.name, phase)
		}
		next, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || next <= 0 {
			return fmt.Errorf("bad lease at %s", phase)
		}
		var info persistence.TaskQueueInfo
		data, err := hex.DecodeString(fields[1])
		if err != nil || proto.Unmarshal(data, &info) != nil || info.GetName() != q.name || info.GetNamespaceId() != q.namespace || info.GetTaskType() != enums.TASK_QUEUE_TYPE_WORKFLOW {
			return fmt.Errorf("bad queue metadata at %s", phase)
		}
		present := fields[2] != ""
		if present && sha256.Sum256([]byte(fields[2])) != q.digest {
			return fmt.Errorf("changed or additional task at %s", phase)
		}
		level := info.GetAckLevel()
		fmt.Printf("child idle phase=%s partition=%s lease=%d ack=%d present=%t since_quiet=%v\n", phase, q.name, next, level, present, time.Since(start))
		if err := enc.Encode(map[string]any{
			"phase": phase, "partition": q.name, "run": q.run, "lease": next, "ack": level,
			"present": present, "elapsed_ms": time.Since(start).Milliseconds(),
		}); err != nil {
			return err
		}
		if level < q.task || level < ack || (phase == "retained" && !present) {
			return fmt.Errorf("unexpected retained state at %s", phase)
		}
		if phase == "reloaded" {
			if next <= lease {
				return fmt.Errorf("lease has not advanced from %d", lease)
			}
		} else if lease != 0 && next != lease {
			return fmt.Errorf("unexpected lease change %d to %d at %s", lease, next, phase)
		}
		lease, ack = next, level
		return nil
	}
	if err := sample("retained"); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(start.Add(330 * time.Second))):
	}
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	svc := matching.NewMatchingServiceClient(conn)
	name := strings.TrimSuffix(strings.TrimPrefix(q.name, "/_sys/"), "/1")
	p := &queue.TaskQueuePartition{TaskQueue: name, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW, PartitionId: &queue.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 1}}
	_, err = svc.DescribeTaskQueuePartition(ctx, &matching.DescribeTaskQueuePartitionRequest{
		NamespaceId: q.namespace, TaskQueuePartition: p, OnlyIfLoaded: true,
		Versions: &tq.TaskQueueVersionSelection{Unversioned: true},
	})
	if status.Code(err) != codes.FailedPrecondition {
		return fmt.Errorf("expected unloaded %s after idle: %v", q.name, err)
	}
	if err := sample("unloaded"); err != nil {
		return err
	}
	loaded, err := svc.ForceLoadTaskQueuePartition(ctx, &matching.ForceLoadTaskQueuePartitionRequest{NamespaceId: q.namespace, TaskQueuePartition: p})
	if err != nil || !loaded.GetWasUnloaded() {
		return fmt.Errorf("expected cold partition load: %v %v", loaded, err)
	}
	if err := eventually(ctx, 10*time.Second, func() error { return sample("reloaded") }); err != nil {
		return err
	}
	probe := pollProbe{service: svc, namespace: e.Namespace, ns: q.namespace, kind: enums.TASK_QUEUE_TYPE_WORKFLOW,
		queue: &tq.TaskQueue{Name: q.name, Kind: enums.TASK_QUEUE_KIND_NORMAL}}
	quiet, stop := context.WithTimeout(ctx, 65*time.Second)
	defer stop()
	timer := time.AfterFunc(5*time.Second, stop)
	defer timer.Stop()
	for quiet.Err() == nil {
		if err := probe.poll(quiet, uuid.NewString(), "idle-reload"); err != nil && !(quiet.Err() == context.Canceled && status.Code(err) == codes.Canceled) {
			return err
		}
	}
	if ctx.Err() != nil || quiet.Err() != context.Canceled {
		return fmt.Errorf("interrupted post-reload poll: %v", quiet.Err())
	}
	if err := sample("after-poll"); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(75 * time.Second):
	}
	return sample("after-checkpoint")
}

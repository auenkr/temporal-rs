package scenarios

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/tqid"
	"google.golang.org/protobuf/proto"
)

type childQueueProof struct {
	namespace, run, name, store string
	key, base                   string
	sub                         uint64
	pass, task                  int64
	digest                      [32]byte
}

// Compare immutable task bytes and the complete storage key across SIGKILL.
// Queue lease metadata may advance, so validate its acknowledgement separately.
func readChildQueue(ctx context.Context, id, namespace string) (childQueueProof, error) {
	var proof childQueueProof
	rows, err := chainSQL(ctx, id, `
BEGIN READ ONLY;
SELECT store,encode(task_queue_id,'hex'),range_hash,pass,task_id,encode(data,'hex') FROM (
 SELECT 'priority' AS store,task_queue_id,range_hash,0 AS pass,task_id,data FROM tasks
 UNION ALL SELECT 'fair',task_queue_id,range_hash,pass,task_id,data FROM tasks_v2
) t WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0;
COMMIT;`)
	if err != nil || rows == "" || strings.Contains(rows, "\n") {
		return proof, fmt.Errorf("expected one queued task for %s (bytes=%d): %v", id, len(rows), err)
	}
	f := strings.Split(rows, "|")
	if len(f) != 6 {
		return proof, fmt.Errorf("malformed child task row for %s", id)
	}
	key, err := hex.DecodeString(f[1])
	if err != nil || len(key) <= 17 || uuid.UUID(key[:16]).String() != namespace {
		return proof, fmt.Errorf("wrong namespace key for %s", id)
	}
	end := bytes.IndexFunc(key[16:], func(r rune) bool { return r < 32 || r > 127 })
	if end < 1 || key[16+end]&0x7f != byte(enums.TASK_QUEUE_TYPE_WORKFLOW) {
		return proof, fmt.Errorf("wrong queue type for %s", id)
	}
	name := string(key[16 : 16+end])
	partition, err := tqid.NormalPartitionFromRpcName(name, namespace, enums.TASK_QUEUE_TYPE_WORKFLOW)
	if err != nil || partition.TaskQueue().Name() != id || partition.RpcName() != name {
		return proof, fmt.Errorf("unexpected queue %s for %s", name, id)
	}
	var sub uint64
	if key[16+end]&0x80 != 0 {
		var n int
		sub, n = binary.Uvarint(key[17+end:])
		if n <= 0 || sub == 0 || n != len(key)-17-end {
			return proof, fmt.Errorf("invalid child subqueue for %s", id)
		}
	}
	var task persistence.AllocatedTaskInfo
	data, err := hex.DecodeString(f[5])
	if err != nil || proto.Unmarshal(data, &task) != nil {
		return proof, fmt.Errorf("invalid allocated task for %s", id)
	}
	info := task.GetData()
	level := childLevel{task.GetTaskPass(), task.GetTaskId()}
	if info.GetNamespaceId() != namespace || info.GetWorkflowId() != id || info.GetRunId() == "" || info.GetScheduledEventId() != 2 ||
		level.id <= 0 || strconv.FormatInt(level.id, 10) != f[4] || strconv.FormatInt(level.pass, 10) != f[3] {
		return proof, fmt.Errorf("wrong child task identity for %s on %s", id, name)
	}
	base := append(bytes.Clone(key[:16+end]), byte(enums.TASK_QUEUE_TYPE_WORKFLOW))
	table := "task_queues"
	if f[0] == "fair" {
		table = "task_queues_v2"
	}
	meta, err := chainSQL(ctx, hex.EncodeToString(base), "BEGIN READ ONLY; SELECT encode(data,'hex') FROM "+table+" WHERE task_queue_id=decode(:'wid','hex'); COMMIT;")
	if err != nil {
		return proof, err
	}
	var queue persistence.TaskQueueInfo
	raw, err := hex.DecodeString(meta)
	if err != nil || len(raw) == 0 || proto.Unmarshal(raw, &queue) != nil {
		return proof, fmt.Errorf("invalid %s metadata for %s", table, name)
	}
	proof = childQueueProof{
		namespace: namespace, run: info.GetRunId(), name: name, store: f[0],
		key: f[1], base: hex.EncodeToString(base), sub: sub,
		pass: level.pass, task: level.id, digest: sha256.Sum256([]byte(rows)),
	}
	ack, err := proof.ack(&queue)
	if err != nil {
		return proof, err
	}
	if !ack.less(level) {
		return proof, fmt.Errorf("child task %v already acknowledged at %v", level, ack)
	}
	return proof, nil
}

func (q childQueueProof) ack(queue *persistence.TaskQueueInfo) (childLevel, error) {
	if q.store == "priority" && q.sub == 0 {
		return childLevel{id: queue.GetAckLevel()}, nil
	}
	if q.sub >= uint64(len(queue.Subqueues)) {
		return childLevel{}, fmt.Errorf("missing subqueue %d for %s", q.sub, q.name)
	}
	if q.store == "fair" {
		fair := queue.Subqueues[q.sub].GetFairAckLevel()
		return childLevel{fair.GetTaskPass(), fair.GetTaskId()}, nil
	}
	return childLevel{id: queue.Subqueues[q.sub].GetAckLevel()}, nil
}

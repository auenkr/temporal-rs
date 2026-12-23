package main

import (
	"fmt"
	"strings"
	"time"

	farm "github.com/dgryski/go-farm"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/tqid"
)

func init() { commands["routing"] = generateRouting }

// generateRouting covers everything that decides which host serves a request.
func generateRouting(args []string) {
	c := newCases(args)
	c.farm()
	c.shards()
	for range 20000 {
		c.partition()
	}
	for range 5000 {
		c.numberedPartition()
	}
	for range 10000 {
		c.taskQueueNames()
	}
}

func (c *cases) farm() {
	hash := func(b []byte) {
		c.emit("farm", b, []any{
			farm.Fingerprint32(b),
			// As text, because JSON numbers may lose digits.
			fmt.Sprint(farm.Fingerprint64(b)),
			farm.Hash32(b),
		})
	}
	bytes := func(length int) []byte {
		b := make([]byte, length)
		for i := range b {
			b[i] = byte(c.Uint32())
		}
		return b
	}
	// The algorithm depends on the length.
	for length := range 300 {
		for range 20 {
			hash(bytes(length))
		}
	}
	for a := range 256 {
		hash([]byte{byte(a)})
		for b := range 256 {
			hash([]byte{byte(a), byte(b)})
		}
	}
	// Go's bytes of short keys are signed. All above 127, and mixed with others.
	for length := range 130 {
		for i := range 40 {
			b := bytes(length)
			for at := range b {
				if i < 20 || c.chance(2) {
					b[at] |= 0x80
				} else {
					b[at] &= 0x7f
				}
			}
			hash(b)
		}
	}
	for range 100 {
		hash(bytes(300 + c.IntN(20000)))
	}
	for range 10000 {
		hash([]byte(c.text()))
	}
}

func (c *cases) shards() {
	counts := []int32{1, 2, 3, 4, 7, 16, 100, 512, 1024, 4096, 16384, 1<<31 - 1}
	workflow := func(namespace, id string, count int32) {
		c.emit("workflow_shard", []any{namespace, id, count}, common.WorkflowIDToHistoryShard(namespace, id, count))
	}
	for _, count := range counts {
		workflow("", "", count)
		workflow("a_b", "c", count)
		workflow("a", "b_c", count)
		workflow("", strings.Repeat("long", 5000), count)
	}
	for range 20000 {
		count := pick(c, counts...)
		if c.chance(4) {
			count = 1 + c.Int32N(1<<31-1)
		}
		workflow(c.id(), c.id(), count)
	}
	for range 5000 {
		small := 1 + c.Int32N(64)
		large := small * (1 + c.Int32N(64))
		if c.chance(2) {
			small, large = large, small
		}
		shard := 1 + c.Int32N(small)
		mapped := common.MapShardID(small, large, shard)
		c.emit("map_shard", []any{small, large, shard}, mapped)
		other := pick(c, mapped...)
		if c.chance(2) {
			other = 1 + c.Int32N(large)
		}
		c.emit("verify_shard", []any{small, large, shard, other},
			errorText(common.VerifyShardIDMapping(small, large, shard, other)))
	}
}

func errorText(err error) any {
	if err == nil {
		return nil
	}
	return err.Error()
}

// queueName returns names of partitions, of task queues, and malformed ones.
func (c *cases) queueName() string {
	switch c.IntN(8) {
	case 0, 1:
		return fmt.Sprintf("/_sys/%s/%d", c.id(), c.IntN(300))
	case 2:
		return pick(c, "/_sys/", "/_sys", "/_sys//1", "/_sys//", "/_sys/a", "/_sys/a/", "/_sys/a/0", "/_sys/a/-1",
			"/_sys/a/+2", "/_sys/a/02", "/_sys/a/1_0", "/_sys/a/ 1", "/_sys/a/0x1", "/_sys/a/1.0", "/_sys/a/\u0661",
			"/_sys/a/9223372036854775807", "/_sys/a/9223372036854775808", "/_sys/a/b/3", "/_sys/a//3",
			"/_sys//_sys/a/3", "/_sys//_sys/a/3/4", "/__sys/a/1", "a/_sys/b/1", "/_SYS/a/1", "", "/", " ",
			"temporal-sys-per-ns-tq", "/temporal-sys/worker-commands/x")
	default:
		return c.id()
	}
}

func (c *cases) taskType() enumspb.TaskQueueType {
	return pick(c, enumspb.TASK_QUEUE_TYPE_UNSPECIFIED, enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY,
		enumspb.TASK_QUEUE_TYPE_NEXUS, enumspb.TASK_QUEUE_TYPE_NEXUS, enumspb.TaskQueueType(17))
}

func (c *cases) queueKind() enumspb.TaskQueueKind {
	return pick(c, enumspb.TASK_QUEUE_KIND_UNSPECIFIED, enumspb.TASK_QUEUE_KIND_NORMAL, enumspb.TASK_QUEUE_KIND_STICKY,
		enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS, enumspb.TaskQueueKind(9))
}

func describe(p tqid.Partition) object {
	routing := []any{}
	for _, batch := range []int{0, 1, 2, 3, 8, 100, 1000} {
		key, n := p.RoutingKey(batch)
		routing = append(routing, []any{key, n})
	}
	out := object{
		"namespace":  p.NamespaceId(),
		"name":       p.TaskQueue().Name(),
		"type":       p.TaskType(),
		"kind":       p.Kind(),
		"rpc":        p.RpcName(),
		"root":       p.IsRoot(),
		"child":      p.IsChild(),
		"routing":    routing,
		"gradual":    string(p.GradualChangeKey()),
		"ttl":        int64(p.PersistenceTTL() / time.Second),
		"fairness":   p.SupportsFairness(),
		"versioning": p.SupportsVersioning(),
		"partitions": p.SupportsPartitions(),
		"tags":       []string{p.MetricTag(false), p.MetricTag(true)},
		"id":         0,
	}
	switch p := p.(type) {
	case *tqid.StickyPartition:
		out["sticky"] = p.StickyName()
	case *tqid.NormalPartition:
		out["id"] = p.PartitionId()
		parents := []any{}
		for _, degree := range []int{-1, 0, 1, 2, 3, 20} {
			if parent, err := p.ParentPartition(degree); err != nil {
				parents = append(parents, err.Error())
			} else {
				parents = append(parents, parent.PartitionId())
			}
		}
		out["parents"] = parents
	}
	return out
}

func (c *cases) partition() {
	proto := &taskqueuepb.TaskQueue{Name: c.queueName(), Kind: c.queueKind()}
	if c.chance(3) || (proto.Kind == enumspb.TASK_QUEUE_KIND_STICKY && !c.chance(3)) {
		proto.NormalName = c.queueName()
	}
	namespace, taskType := c.id(), c.taskType()
	in := []any{proto.Name, proto.Kind, proto.NormalName, namespace, taskType}
	out := object{"unchecked": describe(tqid.UnsafePartitionFromProto(proto, namespace, taskType))}
	if p, err := tqid.PartitionFromProto(proto, namespace, taskType); err != nil {
		out["error"] = err.Error()
	} else {
		out["partition"] = describe(p)
	}
	c.emit("partition", in, out)
}

func (c *cases) numberedPartition() {
	id := pick(c, 0, 1, c.Int32N(10), c.Int32N(5000), c.Int32())
	namespace, name, taskType := c.id(), c.id(), c.taskType()
	proto := &taskqueuespb.TaskQueuePartition{
		TaskQueue:     name,
		TaskQueueType: taskType,
		PartitionId:   &taskqueuespb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: id},
	}
	c.emit("numbered_partition", []any{namespace, name, taskType, id},
		describe(tqid.PartitionFromPartitionProto(proto, namespace)))
}

func (c *cases) taskQueueNames() {
	limit := pick(c, 1000, 1000, 40, 0)
	kind, name, normal, fallback, parent := c.queueKind(), c.queueName(), c.queueName(), c.queueName(), c.queueName()
	if c.chance(2) {
		name = ""
	}
	proto := func() *taskqueuepb.TaskQueue {
		return &taskqueuepb.TaskQueue{Name: name, Kind: kind, NormalName: normal}
	}
	result := func(q *taskqueuepb.TaskQueue, err error) any {
		return []any{errorText(err), q.Name, q.Kind, q.NormalName}
	}
	partition, root, user := proto(), proto(), proto()
	partitionErr := tqid.NormalizeAndValidatePartition(partition, fallback, limit)
	rootErr := tqid.NormalizeAndValidate(root, fallback, limit)
	userErr := tqid.NormalizeAndValidateUserDefined(user, fallback, parent, limit)
	_, familyErr := tqid.NewTaskQueueFamily("ns", name)
	c.emit("task_queue_name", object{
		"name": name, "kind": kind, "normal": normal, "default": fallback, "parent": parent, "limit": limit,
	}, object{
		"partition": result(partition, partitionErr),
		"root":      result(root, rootErr),
		"user":      result(user, userErr),
		"validate":  errorText(tqid.Validate(name, limit)),
		"family":    errorText(familyErr),
	})
}

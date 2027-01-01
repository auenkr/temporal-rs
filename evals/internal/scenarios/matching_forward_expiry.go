package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/client"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// Here the persistent child is the replaceable peer. Only the root receives
// worker polls. Both hosts must agree before each new phase.
func (e *Env) forwardExpiry(ctx context.Context, ns, pair string, peer *cluster.Cluster, root, child matching.MatchingServiceClient,
	route func(string, int, enums.TaskQueueType) (string, error), membership func(int32) error) error {
	p := pollProbe{root, e.Namespace, ns, &tq.TaskQueue{Kind: enums.TASK_QUEUE_KIND_NORMAL}, enums.TASK_QUEUE_TYPE_ACTIVITY}
	check := func() error {
		for part, host := range []string{"127.0.0.1:7235", "127.0.0.1:7335"} {
			got, err := route(p.queue.Name, part, p.kind)
			if err != nil || got != host {
				return fmt.Errorf("activity owner %d=%s want=%s: %v", part, got, host, err)
			}
		}
		return nil
	}
	if err := eventually(ctx, 45*time.Second, func() error {
		p.queue.Name = "expiryforward" + strings.ReplaceAll(uuid.NewString(), "-", "")
		return check()
	}); err != nil {
		return err
	}
	from := p
	from.service = child
	from.queue = &tq.TaskQueue{Name: "/_sys/" + p.queue.Name + "/1", Kind: enums.TASK_QUEUE_KIND_NORMAL}
	order := strings.Split(pair, "-")
	replace := func(want cleanupLevel) error {
		pid := peer.PIDs()["matching"]
		if err := peer.StopService("matching"); err != nil {
			return err
		}
		if err := from.forwardAck(ctx, want); err != nil {
			return err
		}
		if err := membership(1); err != nil {
			return err
		}
		if err := e.Cluster.WaitHistoryMatching(ctx, 1); err != nil {
			return err
		}
		if err := peer.ReplaceMatchingPeer(order[0], pid); err != nil {
			return err
		}
		if err := membership(2); err != nil {
			return err
		}
		if err := e.Cluster.WaitHistoryMatching(ctx, 2); err != nil {
			return err
		}
		return eventually(ctx, 45*time.Second, check)
	}
	enqueue := func(mode string, ttl time.Duration) (*expiryActivity, cleanupLevel, error) {
		id := uuid.NewString()
		w := resetWorkflow{env: e, namespaceID: ns, id: id, queue: "expiry-control-" + uuid.NewString()}
		run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: id, TaskQueue: w.queue, WorkflowExecutionTimeout: 3 * time.Minute,
		}, completeWorkflow, id)
		if err != nil {
			return nil, cleanupLevel{}, err
		}
		a := &expiryActivity{w, run, mode, false, mode == "short"}
		if err := a.schedule(ctx, p.queue); err != nil {
			return nil, cleanupLevel{}, err
		}
		var level cleanupLevel
		err = eventually(ctx, 5*time.Second, func() error {
			rows, err := matchingTaskRows(ctx, p.queue.Name)
			if err != nil {
				return err
			}
			found := false
			for _, row := range strings.Fields(rows) {
				fields := strings.Split(row, "|")
				if len(fields) != 4 || fields[0] != from.expiryKey() || fields[3] != "fair" {
					return fmt.Errorf("expected only fair child storage")
				}
				data, err := hex.DecodeString(fields[2])
				var task persistence.AllocatedTaskInfo
				if err != nil || proto.Unmarshal(data, &task) != nil || fmt.Sprint(task.TaskId) != fields[1] || task.TaskPass <= 0 {
					return fmt.Errorf("invalid child allocation")
				}
				info := task.GetData()
				if info.GetWorkflowId() != id {
					continue
				}
				if found || info.GetRunId() != run.GetRunID() || info.NamespaceId != ns || info.ExpiryTime == nil ||
					info.ExpiryTime.AsTime().Sub(info.CreateTime.AsTime()) != ttl {
					return fmt.Errorf("invalid child activity expiry %s", mode)
				}
				found = true
				level = cleanupLevel{task.TaskPass, task.TaskId}
			}
			if !found {
				return fmt.Errorf("missing %s child row", mode)
			}
			return nil
		})
		return a, level, err
	}
	short, expired, err := enqueue("short", expiryShort)
	if err != nil {
		return err
	}
	// Only one activity exists. Its root-side AddActivityTask metric must
	// precede both the handover and the schedule-to-start deadline.
	if err := eventually(ctx, 4*time.Second, func() error {
		// Endpoint names in this harness refer to process ports. The primary
		// (9097) owns the root for this reversed topology.
		families, err := scrapePollMetrics(ctx, "child")
		if err != nil {
			return err
		}
		for _, sample := range families["forwarded_per_tl"].GetMetric() {
			tags := make(map[string]string)
			for _, label := range sample.GetLabel() {
				tags[label.GetName()] = label.GetValue()
			}
			if tags["namespace"] == strings.ReplaceAll(e.Namespace, "-", "_") && tags["taskqueue"] == p.queue.Name &&
				tags["partition"] == "0" && tags["operation"] == "AddActivityTask" && sample.GetCounter().GetValue() > 0 {
				fmt.Printf("forwarded short activity root offers=%g level=%v\n", sample.GetCounter().GetValue(), expired)
				return nil
			}
		}
		return fmt.Errorf("no forwarded root activity offer")
	}); err != nil {
		return err
	}
	if err := replace(cleanupLevel{}); err != nil {
		return err
	}
	if err := short.verify(ctx); err != nil {
		return err
	}
	live, last, err := enqueue("live", 90*time.Second)
	if err != nil || !expired.less(last) {
		return fmt.Errorf("invalid live level %v after %v: %v", last, expired, err)
	}
	if err := waitForGCInterval(ctx); err != nil {
		return err
	}
	if err := p.expiryPoll(ctx, live, 1, false); err != nil {
		return err
	}
	if err := live.verify(ctx); err != nil {
		return err
	}
	// Expiry and live completion can advance the ACK separately. Go checks
	// the deletion interval only on advancement. Give the last ACK its own
	// interval and record what the first deletion actually covered.
	describe := func() (string, error) {
		return chainSQL(ctx, p.queue.Name, `SELECT task_id,pass FROM tasks_v2
 WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0 ORDER BY pass,task_id;`)
	}
	before, err := describe()
	if err != nil {
		return err
	}
	fmt.Printf("forward expiry first cleanup expired=%v live=%v retained=%q\n", expired, last, before)
	tail, terminal, err := enqueue("terminal", 90*time.Second)
	if err != nil || !last.less(terminal) {
		return fmt.Errorf("invalid terminal level %v after %v: %v", terminal, last, err)
	}
	if err := waitForGCInterval(ctx); err != nil {
		return err
	}
	if err := p.expiryPoll(ctx, tail, 1, false); err != nil {
		return err
	}
	if err := tail.verify(ctx); err != nil {
		return err
	}
	empty := func() error {
		rows, err := matchingTaskRows(ctx, p.queue.Name)
		if err != nil || rows != "" {
			left, _ := describe()
			return fmt.Errorf("forward expiry rows remaining=%d levels=%q: %v", len(strings.Fields(rows)), left, err)
		}
		return nil
	}
	if err := eventually(ctx, 8*time.Second, empty); err != nil {
		return err
	}
	if err := replace(terminal); err != nil {
		return err
	}
	if err := from.expiryPoll(ctx, short, 0, false); err != nil {
		return err
	}
	if err := from.forwardAck(ctx, terminal); err != nil {
		return err
	}
	fmt.Printf("forward expiry child=%s->%s expired=%v live=%v ack=%v restart=empty\n", order[1], order[0], expired, last, terminal)
	return empty()
}

func (p pollProbe) forwardAck(ctx context.Context, want cleanupLevel) error {
	row, err := chainSQL(ctx, p.expiryKey(), `SELECT encode(data,'hex') FROM task_queues_v2 WHERE task_queue_id=decode(:'wid','hex');`)
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(row)
	var info persistence.TaskQueueInfo
	if err != nil || proto.Unmarshal(data, &info) != nil || info.Name != p.queue.Name || info.NamespaceId != p.ns ||
		info.TaskType != p.kind || len(info.Subqueues) == 0 {
		return fmt.Errorf("invalid fair child checkpoint")
	}
	ack := info.Subqueues[0].GetFairAckLevel()
	if got := (cleanupLevel{ack.GetTaskPass(), ack.GetTaskId()}); got != want {
		return fmt.Errorf("fair child ack=%v want=%v", got, want)
	}
	return nil
}

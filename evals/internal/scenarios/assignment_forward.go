package scenarios

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	queue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Address the non-root partition directly to exclude random Frontend selection.
type redirectChild struct {
	conn              *grpc.ClientConn
	client            matching.MatchingServiceClient
	namespaceID, name string
	race              *assignmentRace
}

func openRedirectChild(ctx context.Context, e *Env, r *assignmentRace) (*redirectChild, error) {
	ns, err := e.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: e.Namespace})
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &redirectChild{conn: conn, client: matching.NewMatchingServiceClient(conn), namespaceID: ns.GetNamespaceInfo().GetId(), name: "/_sys/" + r.queue + "/1", race: r}, nil
}

// Require propagation to the already loaded child on edits, including tombstones.
func (c *redirectChild) propagated(ctx context.Context, version int64, loaded bool) error {
	limited, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	err := eventually(limited, 18*time.Second, func() error {
		read := func(name string, onlyLoaded bool) (*matching.GetTaskQueueUserDataResponse, error) {
			return c.client.GetTaskQueueUserData(limited, &matching.GetTaskQueueUserDataRequest{NamespaceId: c.namespaceID, TaskQueue: name, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW, LastKnownEphemeralDataVersion: -1, OnlyIfLoaded: onlyLoaded})
		}
		root, err := read(c.race.queue, false)
		if err != nil {
			return err
		}
		child, err := read(c.name, loaded)
		if err != nil {
			return err
		}
		if root.GetUserData().GetVersion() != version || !proto.Equal(root.GetUserData(), child.GetUserData()) {
			return fmt.Errorf("want identical version %d, root=%d child=%d", version, root.GetUserData().GetVersion(), child.GetUserData().GetVersion())
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("propagate to %s: %w", c.name, err)
	}
	fmt.Printf("redirect child=%s version=%d already_loaded=%t matches root\n", c.name, version, loaded)
	return nil
}

// A user-data read would warm this partition and mask a first-poll routing bug.
func (c *redirectChild) coldSibling(ctx context.Context) (*redirectChild, error) {
	part := &queue.TaskQueuePartition{
		TaskQueue: c.race.queue, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW,
		PartitionId: &queue.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 2},
	}
	// Go can preload a read partition during propagation. Evict it through
	// Matching, then prove the poll must initialize a new partition manager.
	unloaded, err := c.client.ForceUnloadTaskQueuePartition(ctx, &matching.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId: c.namespaceID, TaskQueuePartition: part,
	})
	if err != nil {
		return nil, fmt.Errorf("evict partition 2: %w", err)
	}
	fmt.Printf("redirect queue=%s evicted partition 2 previously_loaded=%t\n", c.race.queue, unloaded.WasLoaded)
	if err := c.requireCold(ctx, 2); err != nil {
		return nil, err
	}
	sibling := *c
	sibling.name = "/_sys/" + c.race.queue + "/2"
	return &sibling, nil
}

func (c *redirectChild) requireCold(ctx context.Context, id int32) error {
	part := &queue.TaskQueuePartition{
		TaskQueue: c.race.queue, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW,
		PartitionId: &queue.TaskQueuePartition_NormalPartitionId{NormalPartitionId: id},
	}
	info, err := c.client.DescribeTaskQueuePartition(ctx, &matching.DescribeTaskQueuePartitionRequest{
		NamespaceId: c.namespaceID, TaskQueuePartition: part, OnlyIfLoaded: true,
		Versions: &tq.TaskQueueVersionSelection{Unversioned: true},
	})
	if info != nil || status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "partition was not loaded" {
		return fmt.Errorf("expected cold partition %d before first poll, got %v %v", id, info, err)
	}
	return nil
}

func (c *redirectChild) crashWithRedirect(ctx context.Context, e *Env, next, workflow string) (string, error) {
	before, version, err := c.race.snapshot(ctx)
	if err != nil {
		return "", err
	}
	if version != 5 {
		return "", fmt.Errorf("expected persisted replacement version 5, got %d", version)
	}
	if err := c.rootTask(ctx, workflow); err != nil {
		return "", err
	}
	previous := e.Cluster.PIDs()["matching"]
	if err := e.Cluster.CrashService("matching"); err != nil {
		return "", err
	}
	offline, _, err := c.race.snapshot(ctx)
	if err != nil {
		return "", err
	}
	if offline != before {
		return "", fmt.Errorf("redirect state changed during SIGKILL of Matching %d", previous)
	}
	if err := c.rootTask(ctx, workflow); err != nil {
		return "", err
	}
	if err := e.Cluster.StartMatchingReplacement(ctx, next, previous); err != nil {
		return "", err
	}
	fmt.Printf("redirect SIGKILL queue=%s workflow=%s receiver=%s persisted version=%d\n", c.race.queue, workflow, next, version)
	return before, c.rootTask(ctx, workflow)
}

func (c *redirectChild) checkColdDelivery(ctx context.Context, before string, version int64) error {
	after, v, err := c.race.snapshot(ctx)
	if err != nil {
		return err
	}
	if after != before || v != version {
		return fmt.Errorf("cold delivery changed persisted routing or expected version %d, got %d", version, v)
	}
	fields := strings.SplitN(after, "|", 4)
	if len(fields) != 4 || fields[1] != "Proto3" {
		return fmt.Errorf("unexpected user-data snapshot encoding %v", fields[1])
	}
	raw, err := hex.DecodeString(fields[2])
	if err != nil {
		return err
	}
	data := &persistence.TaskQueueUserData{}
	if err := proto.Unmarshal(raw, data); err != nil {
		return err
	}
	got, err := c.client.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{
		NamespaceId: c.namespaceID, TaskQueue: c.name, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW,
		LastKnownEphemeralDataVersion: -1, OnlyIfLoaded: true,
	})
	if err != nil {
		return err
	}
	if got.GetUserData().GetVersion() != version || !proto.Equal(got.GetUserData().GetData(), data) {
		return fmt.Errorf("cold partition %s differs from persisted version %d", c.name, version)
	}
	fmt.Printf("cold partition %s first poll matched persisted routing version %d\n", c.name, version)
	return nil
}

// Match this workflow, not a completed task awaiting garbage collection.
func (c *redirectChild) rootTask(ctx context.Context, id string) error {
	key := "/_sys/" + c.race.queue + "/" + base64.URLEncoding.EncodeToString([]byte(c.race.winner)) + "#0"
	err := eventually(ctx, 20*time.Second, func() error {
		row, err := chainSQL(ctx, id, `SELECT encode(task_queue_id,'hex') FROM (
 SELECT task_queue_id,data FROM tasks UNION ALL SELECT task_queue_id,data FROM tasks_v2
 ) t WHERE position(convert_to(:'wid','UTF8') IN data)>0;`)
		if err != nil {
			return err
		}
		if strings.Contains(row, "\n") || !strings.Contains(row, fmt.Sprintf("%x", key)) {
			return fmt.Errorf("workflow %s expected one root row %s, got %s", id, key, row)
		}
		return nil
	})
	if err == nil {
		fmt.Printf("redirect workflow=%s persisted source=%s\n", id, key)
	}
	return err
}

func (c *redirectChild) poll(ctx context.Context, namespace, id string) (*wf.PollWorkflowTaskQueueResponse, error) {
	req := &wf.PollWorkflowTaskQueueRequest{Namespace: namespace, TaskQueue: &tq.TaskQueue{Name: c.name, Kind: enums.TASK_QUEUE_KIND_NORMAL}, Identity: "compat-" + id, WorkerVersionCapabilities: &common.WorkerVersionCapabilities{BuildId: id, UseVersioning: true}}
	task, err := c.client.PollWorkflowTaskQueue(ctx, &matching.PollWorkflowTaskQueueRequest{NamespaceId: c.namespaceID, PollerId: uuid.NewString(), PollRequest: req})
	if err != nil {
		return nil, serviceerror.FromStatus(status.Convert(err))
	}
	fmt.Printf("redirect child poll=%s build=%s workflow=%s\n", c.name, id, task.GetWorkflowExecution().GetWorkflowId())
	return &wf.PollWorkflowTaskQueueResponse{TaskToken: task.GetTaskToken(), WorkflowExecution: task.GetWorkflowExecution(), Attempt: task.GetAttempt()}, nil
}

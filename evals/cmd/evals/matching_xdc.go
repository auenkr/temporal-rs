package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	replication "go.temporal.io/api/replication/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	dep "go.temporal.io/server/api/deployment/v1"
	m "go.temporal.io/server/api/matchingservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	r "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type queueReplica struct {
	*workerCluster
	id, queue string
	cassandra *queueCassandra
}

func (c queueReplica) read(ctx context.Context, partition int, kind enums.TaskQueueType, loaded bool) (*p.VersionedTaskQueueUserData, error) {
	q := c.queue
	if partition != 0 {
		q = fmt.Sprintf("/_sys/%s/%d", q, partition)
	}
	res, err := c.matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: c.id, TaskQueue: q, TaskQueueType: kind, OnlyIfLoaded: loaded})
	return res.GetUserData(), err
}

func (c queueReplica) propagation(ctx context.Context, version int64) error {
	_, err := c.matching.CheckTaskQueueUserDataPropagation(ctx, &m.CheckTaskQueueUserDataPropagationRequest{NamespaceId: c.id, TaskQueue: c.queue, Version: version})
	return err
}

// Check every cache against its own database. Local CAS versions need not match across clusters.
func (c queueReplica) verify(ctx context.Context, want *p.TaskQueueUserData, loaded bool) error {
	root, err := c.read(ctx, 0, enums.TASK_QUEUE_TYPE_WORKFLOW, loaded)
	if err != nil || root.GetVersion() < 1 || !proto.Equal(root.GetData(), want) {
		return fmt.Errorf("%s root %v want %v: %v", c.name, root, want, err)
	}
	if err := c.propagation(ctx, root.Version); err != nil {
		return err
	}
	for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
		for i := 0; i < 3; i++ {
			got, err := c.read(ctx, i, kind, loaded)
			if err != nil || !proto.Equal(got, root) {
				return fmt.Errorf("%s %v/%d got %v want %v: %v", c.name, kind, i, got, root, err)
			}
		}
	}
	return c.verifyDisk(ctx, root.Version, want)
}

func (c queueReplica) verifyDisk(ctx context.Context, version int64, want *p.TaskQueueUserData) error {
	if c.cassandra != nil {
		return c.cassandra.verify(ctx, c.id, c.queue, version, want)
	}
	row, err := c.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM task_queue_user_data WHERE namespace_id=decode('%s','hex') AND task_queue_name='%s' AND version=%d", strings.ReplaceAll(c.id, "-", ""), c.queue, version))
	if err != nil {
		return err
	}
	payload, err := hex.DecodeString(row)
	var disk p.TaskQueueUserData
	if err != nil || row == "" || proto.Unmarshal(payload, &disk) != nil || !proto.Equal(&disk, want) {
		return fmt.Errorf("%s queue row version %d mismatch: %v", c.name, version, &disk)
	}
	return nil
}

func (c queueReplica) route(ctx context.Context, rev int64, build string) (*p.TaskQueueUserData, error) {
	config := &deployment.RoutingConfig{RevisionNumber: rev, CurrentDeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: build}, CurrentVersionChangedTime: timestamppb.Now()}
	versions := map[string]*dep.WorkerDeploymentVersionData{build: {RevisionNumber: rev, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT}}
	if build == "green" {
		versions["blue"] = &dep.WorkerDeploymentVersionData{RevisionNumber: rev, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING}
	}
	res, err := c.matching.SyncDeploymentUserData(ctx, &m.SyncDeploymentUserDataRequest{NamespaceId: c.id, TaskQueue: c.queue, TaskQueueTypes: []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW}, DeploymentName: "fleet", UpdateRoutingConfig: config, UpsertVersionsData: versions})
	if err != nil {
		return nil, err
	}
	root, err := c.read(ctx, 0, enums.TASK_QUEUE_TYPE_WORKFLOW, false)
	if err != nil || root.GetVersion() != res.Version || !proto.Equal(root.GetData().GetPerType()[int32(enums.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["fleet"].GetRoutingConfig(), config) {
		return nil, fmt.Errorf("sync %s root %v: %v", build, root, err)
	}
	return root.Data, nil
}

func (c queueReplica) publications(ctx context.Context, expected ...*p.TaskQueueUserData) error {
	rows, err := c.publicationRows(ctx)
	if err != nil {
		return err
	}
	// The previously acknowledged blue publication may still await queue cleanup.
	count := 0
	for _, row := range strings.Fields(rows) {
		payload, err := hex.DecodeString(row)
		var task r.ReplicationTask
		if err != nil || proto.Unmarshal(payload, &task) != nil {
			return fmt.Errorf("invalid replication payload")
		}
		attr := task.GetTaskQueueUserDataAttributes()
		if attr.GetTaskQueueName() != c.queue {
			continue
		}
		if count == 0 && proto.Equal(attr.UserData, expected[len(expected)-1]) {
			continue
		}
		if count >= len(expected) || attr.NamespaceId != c.id || !proto.Equal(attr.UserData, expected[count]) {
			return fmt.Errorf("unexpected publication %d: %v", count, attr)
		}
		count++
	}
	if count != len(expected) {
		return fmt.Errorf("found %d publications, want %d", count, len(expected))
	}
	return nil
}

func matchingXDC(ctx context.Context, active, standby *restoreCluster, name string) error {
	ctx = metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	ns, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	q := "routing-" + uuid.NewString()
	var replicas []queueReplica
	for i, cluster := range []*restoreCluster{active, standby} {
		conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", 7235+1000*i), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		c := queueReplica{workerCluster: &workerCluster{restoreCluster: cluster, matching: m.NewMatchingServiceClient(conn)}, id: ns.NamespaceInfo.Id, queue: q}
		if os.Getenv("MATCHING_XDC_CASSANDRA") == "true" {
			c.cassandra, err = openQueueCassandra(cluster.name)
			if err != nil {
				return err
			}
			defer c.cassandra.session.Close()
		}
		if err := awaitRestore(ctx, cluster.name+" local Matching ready", func(ctx context.Context) error {
			_, err := c.read(ctx, 0, enums.TASK_QUEUE_TYPE_WORKFLOW, false)
			return err
		}); err != nil {
			return err
		}
		replicas = append(replicas, c)
	}
	a, b := replicas[0], replicas[1]
	committed := func(label string) error {
		if a.cassandra != nil {
			return a.cassandra.committed(ctx, b.name, label)
		}
		probe := deadLetterProbe{replicationPair: replicationPair{a.workerCluster, b.workerCluster}}
		return probe.sourceCommitted(ctx, label)
	}
	blue, err := a.route(ctx, 1, "blue")
	if err != nil {
		return err
	}
	for _, c := range replicas {
		if err := awaitRestore(ctx, c.name+" blue on disk and six partitions", func(ctx context.Context) error { return c.verify(ctx, blue, false) }); err != nil {
			return err
		}
	}
	if err := committed("blue"); err != nil {
		return err
	}
	rf3 := os.Getenv("MATCHING_RF3") == "true"
	if os.Getenv("MATCHING_DEST_QUORUM") == "true" {
		green, err := destinationQuorum(ctx, a, b, blue)
		if err != nil {
			return err
		}
		return promoteQueue(ctx, a, b, name, green, false)
	}
	if rf3 {
		if err := changeQueueRing(ctx, "loss"); err != nil {
			return err
		}
	}
	// The dedicated standby Worker is the only namespace queue consumer we stop.
	worker := standby.peers[0]
	standby.peers[0] = nil
	if err := stopRestoreServer(worker); err != nil {
		return err
	}
	prior, err := b.read(ctx, 0, enums.TASK_QUEUE_TYPE_WORKFLOW, true)
	if err != nil {
		return err
	}
	green, err := a.route(ctx, 3, "green")
	if err != nil {
		return err
	}
	if err := a.verify(ctx, green, true); err != nil {
		return err
	}
	// A duplicate followed by an older snapshot must not roll routing back.
	for _, data := range []*p.TaskQueueUserData{green, blue} {
		if _, err := a.matching.ReplicateTaskQueueUserData(ctx, &m.ReplicateTaskQueueUserDataRequest{NamespaceId: a.id, TaskQueue: q, UserData: data}); err != nil {
			return err
		}
	}
	if err := a.publications(ctx, green, green, blue); err != nil {
		return err
	}
	lag, cancel := context.WithTimeout(ctx, time.Second)
	err = b.propagation(lag, prior.Version+1)
	cancel()
	if status.Code(err) != codes.DeadlineExceeded {
		return fmt.Errorf("lagging loaded partitions returned %v", err)
	}
	if err := b.verify(ctx, blue, true); err != nil {
		return err
	}
	fmt.Println("queued green, duplicate green, stale blue with standby still blue and propagation deadline")
	gate := os.Getenv("MATCHING_CHILD_GATE")
	if gate != "" {
		if err := os.WriteFile(gate, []byte("/_sys/"+q+"/2"), 0600); err != nil {
			return err
		}
		defer os.Remove(gate)
	}
	recovery, done := context.WithTimeout(ctx, 150*time.Second)
	defer done()
	wait := make(chan error, 1)
	go func() { wait <- b.propagation(recovery, prior.Version+1) }()
	standby.peers[0], err = standby.launch(ctx, os.Getenv("GO_SERVER"), "worker-recovered", "worker")
	if err != nil {
		return err
	}
	if err := committed("green duplicate and stale blue"); err != nil {
		return err
	}
	if gate != "" {
		if err := b.checkHeldChild(ctx, prior, green); err != nil {
			return err
		}
		select {
		case err := <-wait:
			return fmt.Errorf("propagation returned before child release: %v", err)
		default:
		}
		if err := os.Remove(gate); err != nil {
			return err
		}
	}
	if err := <-wait; err != nil {
		return fmt.Errorf("recovery propagation: %w", err)
	}
	if letters, err := deadLetters(ctx, standby.conn); err != nil || len(letters) != 0 {
		return fmt.Errorf("standby DLQ %v: %v", letters, err)
	}
	if err := b.verify(ctx, green, true); err != nil {
		return err
	}
	fmt.Println("standby propagation recovered on all six loaded partitions and disk")
	return promoteQueue(ctx, a, b, name, green, rf3)
}

func promoteQueue(ctx context.Context, a, b queueReplica, name string, green *p.TaskQueueUserData, restoreReplica bool) error {
	active, standby := a.restoreCluster, b.restoreCluster
	if _, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &replication.NamespaceReplicationConfig{ActiveClusterName: standby.name}}); err != nil {
		return err
	}
	if err := awaitRestore(ctx, "standby owns namespace after recovery", func(ctx context.Context) error {
		state, err := b.describe(ctx, name)
		if err != nil || state.GetFailoverVersion() != 2 || state.GetReplicationConfig().GetActiveClusterName() != standby.name {
			return fmt.Errorf("failover %v: %v", state, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := b.dispatchGreen(ctx, name); err != nil {
		return err
	}
	if !restoreReplica {
		return nil
	}
	if err := changeQueueRing(ctx, "recovery"); err != nil {
		return err
	}
	return verifyReturnedReplica(ctx, a, b, name, green)
}

func (b queueReplica) dispatchGreen(ctx context.Context, name string) error {
	standby, q := b.restoreCluster, b.queue
	req := &wf.StartWorkflowExecutionRequest{Namespace: name, WorkflowId: uuid.NewString(), RequestId: uuid.NewString(), WorkflowType: &common.WorkflowType{Name: "routing"}, TaskQueue: &tq.TaskQueue{Name: q}, WorkflowTaskTimeout: durationpb.New(30 * time.Second)}
	var run *wf.StartWorkflowExecutionResponse
	if err := awaitRestore(ctx, "started on promoted standby", func(ctx context.Context) error {
		var err error
		run, err = standby.workflow.StartWorkflowExecution(ctx, req)
		return err
	}); err != nil {
		return err
	}
	poll, stop := context.WithTimeout(ctx, 45*time.Second)
	defer stop()
	task, err := standby.workflow.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: "green-worker", DeploymentOptions: &deployment.WorkerDeploymentOptions{DeploymentName: "fleet", BuildId: "green", WorkerVersioningMode: enums.WORKER_VERSIONING_MODE_VERSIONED}})
	if err != nil || len(task.GetTaskToken()) == 0 || task.GetWorkflowExecution().GetRunId() != run.RunId || task.GetWorkflowExecution().GetWorkflowId() != req.WorkflowId {
		return fmt.Errorf("green dispatch %v: %v", task.GetWorkflowExecution(), err)
	}
	fmt.Printf("%s Matching delivered recovered green run %s on promoted standby\n", os.Getenv("RESTORE_RUST_PEERS"), run.RunId)
	_, err = standby.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: task.WorkflowExecution, Reason: "dispatch verified"})
	if err == nil && b.cassandra != nil {
		return b.verifyVisibility(ctx, req.WorkflowId, run.RunId)
	}
	return err
}

// Only the standby workflow child /2 is held. An unloaded partition would be
// skipped by propagation, so require every partition to already be resident.
func (c queueReplica) checkHeldChild(ctx context.Context, prior *p.VersionedTaskQueueUserData, green *p.TaskQueueUserData) error {
	var version int64
	check := func(ctx context.Context) error {
		root, err := c.read(ctx, 0, enums.TASK_QUEUE_TYPE_WORKFLOW, true)
		if err != nil || root.GetVersion() <= prior.Version || !proto.Equal(root.GetData(), green) {
			return fmt.Errorf("expected green root after acknowledgment, got %v: %v", root, err)
		}
		for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
			for i := 0; i < 3; i++ {
				want := root
				if kind == enums.TASK_QUEUE_TYPE_WORKFLOW && i == 2 {
					want = prior
				}
				got, err := c.read(ctx, i, kind, true)
				if err != nil || !proto.Equal(got, want) {
					return fmt.Errorf("held child check %v/%d got %v want %v: %v", kind, i, got, want, err)
				}
			}
		}
		version = root.Version
		return c.verifyDisk(ctx, version, green)
	}
	if err := awaitRestore(ctx, "five green caches and green disk, only workflow child 2 blue", check); err != nil {
		return err
	}
	short, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err := c.propagation(short, version)
	if status.Code(err) != codes.DeadlineExceeded {
		return fmt.Errorf("propagation with one lagging child at %d targeting %d: %v", prior.Version, version, err)
	}
	fmt.Printf("child 2 at %d blocked propagation to %d until deadline\n", prior.Version, version)
	return check(ctx)
}

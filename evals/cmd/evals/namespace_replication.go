package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	namespacepb "go.temporal.io/api/namespace/v1"
	op "go.temporal.io/api/operatorservice/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const replicatedQueue = "versioned"

// workerCluster runs its Worker as a process of its own, so that only the consumer of the namespace
// replication queue changes between the stages.
type workerCluster struct {
	*restoreCluster
	worker   *exec.Cmd
	matching matchingservice.MatchingServiceClient
	internal *grpc.ClientConn
}

func startWorkerCluster(ctx context.Context, name string, offset int) (*workerCluster, error) {
	c := &workerCluster{restoreCluster: &restoreCluster{name: name}}
	if err := c.start(ctx, offset); err != nil {
		return c, err
	}
	matching := fmt.Sprintf("127.0.0.1:%d", 7235+offset)
	// The shared starter puts the Worker into one process with History and Matching. The process
	// handles signals only when it has started.
	if err := awaitRestore(ctx, name+" shared process ready", func(ctx context.Context) error {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", matching)
		if err != nil {
			return err
		}
		return conn.Close()
	}); err != nil {
		return c, err
	}
	shared := c.peers
	c.peers = nil
	for _, peer := range shared {
		if err := stopRestoreServer(peer); err != nil {
			return c, err
		}
	}
	peer, err := c.launch(ctx, os.Getenv("GO_SERVER"), "history-matching", "history", "matching")
	if err != nil {
		return c, err
	}
	c.peers = append(c.peers, peer)
	// Go servers ignore this variable.
	c.env = append(c.env, "TEMPORAL_WORKER_NAMESPACE_REPLICATION=true")
	c.internal, err = grpc.NewClient(matching, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return c, err
	}
	c.matching = matchingservice.NewMatchingServiceClient(c.internal)
	return c, nil
}

func (c *workerCluster) stopWorker() error {
	worker := c.worker
	c.worker = nil
	return stopRestoreServer(worker)
}

func (c *workerCluster) shutdown() error {
	if c == nil {
		return nil
	}
	if c.internal != nil {
		c.internal.Close()
	}
	return errors.Join(c.stopWorker(), c.close())
}

func (c *workerCluster) describe(ctx context.Context, name string) (*wf.DescribeNamespaceResponse, error) {
	return c.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
}

// deadLetters reads all messages with a page size of one, to cover the page tokens.
func (c *workerCluster) deadLetters(ctx context.Context) ([]*replicationspb.ReplicationTask, error) {
	admin := adminservice.NewAdminServiceClient(c.conn)
	var tasks []*replicationspb.ReplicationTask
	var token []byte
	for {
		page, err := admin.GetDLQMessages(ctx, &adminservice.GetDLQMessagesRequest{
			Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE, MaximumPageSize: 1, NextPageToken: token,
		})
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, page.ReplicationTasks...)
		if token = page.NextPageToken; len(token) == 0 {
			return tasks, nil
		}
	}
}

func (c *workerCluster) mergeDeadLetters(ctx context.Context, end int64) error {
	admin := adminservice.NewAdminServiceClient(c.conn)
	var token []byte
	for {
		page, err := admin.MergeDLQMessages(ctx, &adminservice.MergeDLQMessagesRequest{
			Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE, InclusiveEndMessageId: end, MaximumPageSize: 1, NextPageToken: token,
		})
		if err != nil {
			return err
		}
		if token = page.NextPageToken; len(token) == 0 {
			return nil
		}
	}
}

type replicationPair struct{ active, standby *workerCluster }

func (p replicationPair) register(ctx context.Context, name, description string) error {
	_, err := p.active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
		Namespace: name, Description: description, OwnerEmail: "owner@example.com", Data: map[string]string{"k1": "v1"},
		IsGlobalNamespace: true, ActiveClusterName: p.active.name,
		Clusters:                         []*replicationpb.ClusterReplicationConfig{{ClusterName: p.active.name}, {ClusterName: p.standby.name}},
		WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
	})
	return err
}

// same waits until both clusters store the same record and returns it without its random parts.
func (p replicationPair) same(ctx context.Context, name, step string, version int64) (*wf.DescribeNamespaceResponse, error) {
	var record *wf.DescribeNamespaceResponse
	err := awaitRestore(ctx, step, func(ctx context.Context) error {
		want, err := p.active.describe(ctx, name)
		if err != nil {
			return err
		}
		got, err := p.standby.describe(ctx, name)
		if err != nil {
			return err
		}
		if want.FailoverVersion != version || !proto.Equal(want, got) {
			return fmt.Errorf("want version %d of %v, got %v", version, want, got)
		}
		record = got
		return nil
	})
	if err != nil {
		return nil, err
	}
	record.NamespaceInfo.Name, record.NamespaceInfo.Id = "", ""
	for _, failover := range record.FailoverHistory {
		failover.FailoverTime = nil
	}
	return record, nil
}

// userData adds a build ID in one cluster and waits for it in the other one.
func (p replicationPair) userData(ctx context.Context, from, to *workerCluster, name, id, build string, sets int) error {
	if err := awaitRestore(ctx, from.name+" stored build "+build, func(ctx context.Context) error {
		_, err := from.workflow.UpdateWorkerBuildIdCompatibility(ctx, &wf.UpdateWorkerBuildIdCompatibilityRequest{
			Namespace: name, TaskQueue: replicatedQueue,
			Operation: &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewBuildIdInNewDefaultSet{AddNewBuildIdInNewDefaultSet: build},
		})
		return err
	}); err != nil {
		return err
	}
	// Ask Matching, because a frontend may forward the request.
	return awaitRestore(ctx, to.name+" received build "+build, func(ctx context.Context) error {
		response, err := to.matching.GetWorkerBuildIdCompatibility(ctx, &matchingservice.GetWorkerBuildIdCompatibilityRequest{
			NamespaceId: id, Request: &wf.GetWorkerBuildIdCompatibilityRequest{Namespace: name, TaskQueue: replicatedQueue},
		})
		if err != nil {
			return err
		}
		found := response.GetResponse().GetMajorVersionSets()
		if len(found) != sets || found[sets-1].BuildIds[0] != build {
			return fmt.Errorf("expected %d sets up to %s, got %v", sets, build, found)
		}
		return nil
	})
}

// stage replaces both Workers and returns the replicated records and the name that ended in the DLQ.
func (p replicationPair) stage(ctx context.Context, label, binary string, letters int) ([]proto.Message, string, error) {
	fmt.Printf("== %s workers\n", label)
	if err := errors.Join(p.active.stopWorker(), p.standby.stopWorker()); err != nil {
		return nil, "", err
	}
	// Tasks written without a consumer must reach the next one.
	name := "replicated-" + uuid.NewString()
	if err := awaitRestore(ctx, "registered without a consumer", func(ctx context.Context) error {
		return p.register(ctx, name, "first")
	}); err != nil {
		return nil, "", err
	}
	if _, err := p.standby.describe(ctx, name); err == nil {
		return nil, "", errors.New("the namespace was replicated without a worker")
	}
	for _, c := range []*workerCluster{p.active, p.standby} {
		var err error
		if c.worker, err = c.launch(ctx, binary, "worker-"+label, "worker"); err != nil {
			return nil, "", err
		}
	}
	var records []proto.Message
	same := func(step string, version int64) error {
		record, err := p.same(ctx, name, label+": "+step, version)
		records = append(records, record)
		return err
	}
	if err := same("caught up with a create", 1); err != nil {
		return nil, "", err
	}
	if _, err := p.active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{
		Namespace:  name,
		UpdateInfo: &namespacepb.UpdateNamespaceInfo{Description: "second", OwnerEmail: "new@example.com", Data: map[string]string{"k2": "v2"}},
		Config:     &namespacepb.NamespaceConfig{WorkflowExecutionRetentionTtl: durationpb.New(96 * time.Hour)},
	}); err != nil {
		return nil, "", fmt.Errorf("update: %w", err)
	}
	if err := same("update", 1); err != nil {
		return nil, "", err
	}

	// A local namespace with the same name but another ID blocks the task for good.
	clash := "clash-" + uuid.NewString()
	if _, err := p.standby.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
		Namespace: clash, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
	}); err != nil {
		return nil, "", fmt.Errorf("local namespace: %w", err)
	}
	local, err := p.standby.describe(ctx, clash)
	if err != nil {
		return nil, "", err
	}
	if err := p.register(ctx, clash, "clash"); err != nil {
		return nil, "", fmt.Errorf("clashing namespace: %w", err)
	}
	if err := awaitRestore(ctx, label+": clash is in the DLQ", func(ctx context.Context) error {
		tasks, err := p.standby.deadLetters(ctx)
		if err != nil {
			return err
		}
		if len(tasks) != letters || tasks[letters-1].GetNamespaceTaskAttributes().GetInfo().GetName() != clash {
			return fmt.Errorf("expected %d messages up to %s, got %v", letters, clash, tasks)
		}
		return nil
	}); err != nil {
		return nil, "", err
	}
	if after, err := p.standby.describe(ctx, clash); err != nil || !proto.Equal(local, after) {
		return nil, "", fmt.Errorf("the clash changed the local namespace: %v, %v", after, err)
	}

	stored, err := p.active.describe(ctx, name)
	if err != nil {
		return nil, "", err
	}
	id := stored.NamespaceInfo.Id
	if err := p.userData(ctx, p.active, p.standby, name, id, "0.1", 1); err != nil {
		return nil, "", err
	}
	for i, target := range []*workerCluster{p.standby, p.active} {
		if _, err := p.active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{
			Namespace: name, ReplicationConfig: &replicationpb.NamespaceReplicationConfig{ActiveClusterName: target.name},
		}); err != nil {
			return nil, "", fmt.Errorf("failover to %s: %w", target.name, err)
		}
		if err := same("failover to "+target.name, []int64{2, 11}[i]); err != nil {
			return nil, "", err
		}
		if target == p.standby {
			// The only traffic from standby to active.
			if err := p.userData(ctx, p.standby, p.active, name, id, "0.2", 2); err != nil {
				return nil, "", err
			}
		}
	}
	return records, clash, nil
}

// merge frees the clashing names and applies the messages of both worker versions through both
// frontend versions. The Workers must be Go, because they run the deletion workflow.
func (p replicationPair) merge(ctx context.Context, clashes []string) error {
	for _, name := range clashes {
		wait, cancel := context.WithTimeout(ctx, time.Minute)
		_, err := p.standby.operator.DeleteNamespace(wait, &op.DeleteNamespaceRequest{Namespace: name})
		cancel()
		if err != nil {
			return fmt.Errorf("delete %s: %w", name, err)
		}
	}
	before, err := p.standby.deadLetters(ctx)
	if err != nil {
		return err
	}
	last := len(clashes) - 1
	if len(before) != len(clashes) {
		return fmt.Errorf("expected %d messages, got %v", len(clashes), before)
	}
	if err := p.standby.mergeDeadLetters(ctx, before[last-1].SourceTaskId); err != nil {
		return fmt.Errorf("merge through Go: %w", err)
	}
	for _, name := range clashes[:last] {
		if _, err := p.same(ctx, name, "Go frontend merged "+name, 1); err != nil {
			return err
		}
	}
	if _, err := p.standby.describe(ctx, clashes[last]); err == nil {
		return errors.New("the merge went past its last message")
	}
	rest, err := p.standby.deadLetters(ctx)
	if err != nil {
		return err
	}
	if err := p.standby.swap(ctx, os.Getenv("RUST_SERVER"), "frontend-rust"); err != nil {
		return err
	}
	candidate, err := p.standby.deadLetters(ctx)
	if err != nil {
		return err
	}
	if len(rest) != 1 || len(candidate) != 1 || !proto.Equal(rest[0], before[last]) || !proto.Equal(rest[0], candidate[0]) {
		return fmt.Errorf("DLQ differs: Go %v, Rust %v", rest, candidate)
	}
	if err := p.standby.mergeDeadLetters(ctx, 0); err != nil {
		return fmt.Errorf("merge through Rust: %w", err)
	}
	if _, err := p.same(ctx, clashes[last], "Rust frontend merged "+clashes[last], 1); err != nil {
		return err
	}
	if err := p.standby.swap(ctx, os.Getenv("GO_SERVER"), "frontend-go-return"); err != nil {
		return err
	}
	if rest, err = p.standby.deadLetters(ctx); err != nil || len(rest) != 0 {
		return fmt.Errorf("messages after the merge: %v, %v", rest, err)
	}
	return nil
}

func namespaceReplication() (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	if err := os.MkdirAll(filepath.Join(os.Getenv("RESULTS"), "namespace-logs"), 0755); err != nil {
		return err
	}
	if err := os.Setenv("RESTORE_RUST_PEERS", "go"); err != nil {
		return err
	}
	var p replicationPair
	defer func() { err = errors.Join(err, p.standby.shutdown(), p.active.shutdown()) }()
	if p.active, err = startWorkerCluster(ctx, "active", 0); err != nil {
		return err
	}
	if p.standby, err = startWorkerCluster(ctx, "standby", 1000); err != nil {
		return err
	}
	for _, pair := range [][2]*workerCluster{{p.active, p.standby}, {p.standby, p.active}} {
		if err := awaitRestore(ctx, pair[0].name+" connected "+pair[1].name, func(ctx context.Context) error {
			_, err := pair[0].operator.AddOrUpdateRemoteCluster(ctx, &op.AddOrUpdateRemoteClusterRequest{
				FrontendAddress: pair[1].address, EnableRemoteClusterConnection: true, EnableReplication: true,
			})
			return err
		}); err != nil {
			return err
		}
	}
	var want []proto.Message
	var clashes []string
	for i, stage := range [][2]string{{"go", "GO_SERVER"}, {"rust", "RUST_SERVER"}, {"go-return", "GO_SERVER"}} {
		records, clash, err := p.stage(ctx, stage[0], os.Getenv(stage[1]), i+1)
		if err != nil {
			return fmt.Errorf("%s workers: %w", stage[0], err)
		}
		clashes = append(clashes, clash)
		if want == nil {
			want = records
		}
		for j := range want {
			if !proto.Equal(want[j], records[j]) {
				return fmt.Errorf("record %d differs: Go %v, %s %v", j, want[j], stage[0], records[j])
			}
		}
		fmt.Printf("%d records are the same as with Go workers\n", len(records))
	}
	return p.merge(ctx, clashes)
}

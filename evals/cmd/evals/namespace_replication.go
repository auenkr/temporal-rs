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

func startWorkerCluster(ctx context.Context, name string, offset int, relay string) (*workerCluster, error) {
	c := &workerCluster{restoreCluster: &restoreCluster{name: name, relayAddress: relay, mysqlFixture: os.Getenv("SQL_PLUGIN") == "mysql8"}}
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
func deadLetters(ctx context.Context, conn *grpc.ClientConn) ([]*replicationspb.ReplicationTask, error) {
	admin := adminservice.NewAdminServiceClient(conn)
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

func mergeDeadLetters(ctx context.Context, conn *grpc.ClientConn, pageSize int32) error {
	admin := adminservice.NewAdminServiceClient(conn)
	var token []byte
	for {
		page, err := admin.MergeDLQMessages(ctx, &adminservice.MergeDLQMessagesRequest{
			Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE, MaximumPageSize: pageSize, NextPageToken: token,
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

// collide registers a local namespace, whose ID blocks the task of a replicated one for good.
func (p replicationPair) collide(ctx context.Context) (string, *wf.DescribeNamespaceResponse, error) {
	name := "clash-" + uuid.NewString()
	if _, err := p.standby.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
		Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
	}); err != nil {
		return "", nil, fmt.Errorf("local namespace: %w", err)
	}
	local, err := p.standby.describe(ctx, name)
	if err != nil {
		return "", nil, err
	}
	if err := p.register(ctx, name, "clash"); err != nil {
		return "", nil, fmt.Errorf("clashing namespace: %w", err)
	}
	return name, local, nil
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

	clash, local, err := p.collide(ctx)
	if err != nil {
		return nil, "", err
	}
	if err := awaitRestore(ctx, label+": clash is in the DLQ", func(ctx context.Context) error {
		tasks, err := deadLetters(ctx, p.standby.conn)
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

func namespaceReplication() (err error) {
	owner := os.Getenv("NAMESPACE_CLEANUP_OWNER")
	if owner != "" && (os.Getenv("NAMESPACE_DLQ_DISPOSABLE") != "1" || os.Getenv("SQL_PLUGIN") != "postgres12" || (owner != "go" && owner != "rust")) {
		return errors.New("cleanup ownership requires disposable PostgreSQL and a go or rust owner")
	}
	if os.Getenv("NAMESPACE_DLQ_DISPOSABLE") == "1" || os.Getenv("SQL_PLUGIN") == "mysql8" {
		port := map[string]string{"mysql8": "33306", "postgres12": "5432"}[os.Getenv("SQL_PLUGIN")]
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("NAMESPACE_DLQ_DISPOSABLE") != "1" || os.Getenv("SQL_HOST") != "127.0.0.1" || port == "" || os.Getenv("SQL_PORT") != port {
			return errors.New("DLQ probe requires the disposable Actions SQL fixture")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	if err := os.MkdirAll(filepath.Join(os.Getenv("RESULTS"), "namespace-logs"), 0755); err != nil {
		return err
	}
	if err := os.Setenv("RESTORE_RUST_PEERS", "go"); err != nil {
		return err
	}
	var p replicationPair
	defer func() { err = errors.Join(err, p.standby.shutdown(), p.active.shutdown()) }()
	if p.active, err = startWorkerCluster(ctx, "active", 0, ""); err != nil {
		return err
	}
	var relay string
	var polls electionPolls
	if os.Getenv("NAMESPACE_ELECTION") == "1" {
		if owner == "" {
			return errors.New("election requires a disposable ownership lane")
		}
		var stop func()
		relay, stop, err = polls.listen(p.active.conn)
		if err != nil {
			return err
		}
		defer stop()
		p.active.address = relay
	}
	if p.standby, err = startWorkerCluster(ctx, "standby", 1000, relay); err != nil {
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
	if relay != "" {
		return p.electWorker(ctx, owner, &polls)
	}
	if owner != "" {
		return p.cleanupOwnership(ctx, owner)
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
	return p.deadLetterTakeover(ctx, clashes)
}

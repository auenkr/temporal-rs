package main

import (
	"context"
	"fmt"
	"time"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	clockspb "go.temporal.io/server/api/clock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/cluster/clustertest"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/hsm"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/workflow"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
)

const (
	clusterID = 1
	shardID   = 1
)

// world is what mutable state needs from the rest of the server.
type world struct {
	config     *configs.Config
	shard      *testShard
	time       *clock.EventTimeSource
	events     eventCache
	namespaces *registry
}

func newWorld() *world {
	w := &world{
		config:     configs.NewConfig(dynamicconfig.NewNoopCollection(), 1),
		time:       clock.NewEventTimeSource(),
		events:     make(eventCache),
		namespaces: &registry{},
	}
	// Runs with CHASM nodes are not ported yet.
	off := dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
	w.config.EnableChasm = off
	w.config.EnableCHASMWorkflowRootOnStart = off
	w.config.EnableCHASMCallbacks = off
	w.config.EnableCHASMSignalBacklinks = off
	w.config.EnableChasmNexusWorkflowOperations = off

	stub := shard.NewStubContext(gomock.NewController(reporter{}), shard.ContextConfigOverrides{
		ShardInfo:        &persistencespb.ShardInfo{ShardId: shardID, RangeId: 1, Owner: "owner"},
		Config:           w.config,
		Registry:         w.namespaces,
		ClusterMetadata:  clustertest.NewMetadataForTest(cluster.NewTestClusterMetadataConfig(true, true)),
		ExecutionManager: executionManager{},
	}, nil)
	stub.SetEventsCacheForTesting(w.events)
	stub.SetLoggers(log.NewNoopLogger())
	stub.SetMetricsHandler(metrics.NoopMetricsHandler)
	machines := hsm.NewRegistry()
	must(workflow.RegisterStateMachine(machines))
	stub.SetStateMachineRegistry(machines)
	w.shard = &testShard{StubContext: stub, time: w.time}
	return w
}

// reporter turns unexpected calls of mocks into panics, which drop the case.
type reporter struct{}

func (reporter) Errorf(format string, args ...any) { panic(fmt.Sprintf(format, args...)) }
func (reporter) Fatalf(format string, args ...any) { panic(fmt.Sprintf(format, args...)) }

// testShard has a clock and task IDs that the Rust side can follow.
type testShard struct {
	*shard.StubContext
	time *clock.EventTimeSource
	next int64
}

func (s *testShard) GetTimeSource() clock.TimeSource { return s.time }

func (s *testShard) GenerateTaskID() (int64, error) {
	id := s.next
	s.next++
	return id, nil
}

func (s *testShard) GenerateTaskIDs(number int) ([]int64, error) {
	ids := make([]int64, number)
	for i := range ids {
		ids[i], _ = s.GenerateTaskID()
	}
	return ids, nil
}

func (s *testShard) NewVectorClock() (*clockspb.VectorClock, error) {
	id, err := s.GenerateTaskID()
	return &clockspb.VectorClock{ClusterId: clusterID, ShardId: shardID, Clock: id}, err
}

func (s *testShard) CurrentVectorClock() *clockspb.VectorClock {
	return &clockspb.VectorClock{ClusterId: clusterID, ShardId: shardID, Clock: s.next}
}

func (s *testShard) AddSpeculativeWorkflowTaskTimeoutTask(*tasks.WorkflowTaskTimeoutTask) error {
	return nil
}

type eventID struct {
	run string
	id  int64
}

// eventCache also stands in for the stored history.
type eventCache map[eventID]*historypb.HistoryEvent

func (c eventCache) GetEvent(
	_ context.Context, _ int32, key events.EventKey, _ int64, _ []byte,
) (*historypb.HistoryEvent, error) {
	event, ok := c[eventID{key.RunID, key.EventID}]
	if !ok {
		return nil, serviceerror.NewNotFound("event not found")
	}
	return proto.Clone(event).(*historypb.HistoryEvent), nil
}

func (c eventCache) PutEvent(key events.EventKey, event *historypb.HistoryEvent) {
	c[eventID{key.RunID, key.EventID}] = proto.Clone(event).(*historypb.HistoryEvent)
}

func (c eventCache) DeleteEvent(key events.EventKey) {
	delete(c, eventID{key.RunID, key.EventID})
}

type executionManager struct {
	persistence.ExecutionManager
}

func (executionManager) GetHistoryBranchUtil() persistence.HistoryBranchUtil { return branches{} }

type branches struct {
	persistence.HistoryBranchUtil
}

func (branches) NewHistoryBranch(
	_, _, runID, _ string,
	_ *string,
	_ []*persistencespb.HistoryBranchRange,
	_, _, _ time.Duration,
) ([]byte, error) {
	return []byte("branch of " + runID), nil
}

type registry struct {
	namespace.Registry
	entries []*namespace.Namespace
}

func (r *registry) GetNamespace(name namespace.Name) (*namespace.Namespace, error) {
	for _, entry := range r.entries {
		if entry.Name() == name {
			return entry, nil
		}
	}
	return nil, serviceerror.NewNamespaceNotFound(name.String())
}

func (r *registry) GetNamespaceByID(id namespace.ID) (*namespace.Namespace, error) {
	for _, entry := range r.entries {
		if entry.ID() == id {
			return entry, nil
		}
	}
	return nil, serviceerror.NewNamespaceNotFound(id.String())
}

func (r *registry) GetNamespaceID(name namespace.Name) (namespace.ID, error) {
	entry, err := r.GetNamespace(name)
	if err != nil {
		return "", err
	}
	return entry.ID(), nil
}

func (r *registry) GetNamespaceName(id namespace.ID) (namespace.Name, error) {
	entry, err := r.GetNamespaceByID(id)
	if err != nil {
		return "", err
	}
	return entry.Name(), nil
}

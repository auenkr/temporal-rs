package main

import (
	"context"
	"math/rand"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	workflowspb "go.temporal.io/server/api/workflow/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/refsource"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	mainName   = "main-namespace"
	mainID     = "main-namespace-id"
	otherName  = "other-namespace"
	otherID    = "other-namespace-id"
	workflowID = "workflow"
	runID      = "run"
)

// generator makes one case.
type generator struct {
	world   *world
	rng     *rand.Rand
	out     testCase
	current string // operation
	ids     int

	details []*persistencespb.NamespaceDetail
	global  bool
	ms      *workflow.MutableStateImpl
	last    *step

	// Of the last written state.
	record  *persistencespb.WorkflowMutableState
	version int64

	// ID of the event that completed the workflow task of this transaction. Commands need it.
	completed int64
	children  map[int64]*historypb.StartChildWorkflowExecutionInitiatedEventAttributes
}

func (g *generator) run() {
	g.setUp()
	g.start()
	if !g.close(historyi.TransactionPolicyActive, true) {
		return
	}
	for range 2 + g.rng.Intn(25) {
		if !g.transaction() {
			return
		}
	}
}

func (g *generator) setUp() {
	w := g.world
	clear(w.events)
	w.shard.next = 100 + int64(g.rng.Intn(1000))
	w.time.Update(time.Unix(1_700_000_000+int64(g.rng.Intn(1_000_000)), int64(g.rng.Intn(1_000_000_000))).UTC())
	g.children = make(map[int64]*historypb.StartChildWorkflowExecutionInitiatedEventAttributes)

	random := pick[float64](g, 0, 0.25, 0.5, 0.99)
	refsource.Reset(random)

	g.global = g.chance(50)
	detail := func(id, name string) *persistencespb.NamespaceDetail {
		d := &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				Id:    id,
				Name:  name,
				State: enumspb.NAMESPACE_STATE_REGISTERED,
			},
			Config: &persistencespb.NamespaceConfig{Retention: g.duration(0, 3600, 86400)},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: "active",
				Clusters:          []string{"active"},
			},
		}
		if g.global {
			d.FailoverVersion = 1
			d.ReplicationConfig.Clusters = []string{"active", "standby"}
		}
		return d
	}
	g.details = []*persistencespb.NamespaceDetail{detail(mainID, mainName), detail(otherID, otherName)}
	g.loadNamespaces()

	g.out.Start = w.time.Now().UnixNano()
	g.out.Random = random
	g.out.WorkflowID = workflowID
	g.out.RunID = runID
	for _, d := range g.details {
		g.out.Namespaces = append(g.out.Namespaces, namespaceDetail{encode(d), g.global})
	}
	g.settings()

	clock := w.shard.next
	g.ms = workflow.NewMutableState(
		w.shard, w.events, log.NewNoopLogger(), w.namespaces.entries[0], workflowID, runID, w.time.Now(),
	)
	g.out.Steps = append(g.out.Steps, &step{Op: "new", Now: w.time.Now().UnixNano(), Clock: clock})
}

func (g *generator) loadNamespaces() {
	g.world.namespaces.entries = nil
	for _, d := range g.details {
		clone := proto.Clone(d).(*persistencespb.NamespaceDetail)
		entry, err := namespace.FromPersistentState(
			clone,
			namespace.NewDefaultReplicationResolverFactory()(clone),
			namespace.WithGlobalFlag(g.global),
		)
		must(err)
		g.world.namespaces.entries = append(g.world.namespaces.entries, entry)
	}
}

// settings chooses the configuration. Everything else has the defaults of the Go server.
func (g *generator) settings() {
	c := g.world.config
	g.out.Settings = make(map[string]int64)
	number := func(name string, values ...int) int {
		value := pick(g, values...)
		g.out.Settings[name] = int64(value)
		return value
	}
	flag := func(name string, percent int) bool {
		value := g.chance(percent)
		g.out.Settings[name] = 0
		if value {
			g.out.Settings[name] = 1
		}
		return value
	}
	c.MutableStateChecksumGenProbability = dynamicconfig.GetIntPropertyFnFilteredByNamespace(number("checksum_generate_probability", 0, 100, 100))
	c.MutableStateChecksumVerifyProbability = dynamicconfig.GetIntPropertyFnFilteredByNamespace(number("checksum_verify_probability", 0, 100, 100))
	c.MutableStateTombstoneCountLimit = dynamicconfig.GetIntPropertyFn(number("tombstone_count_limit", 1, 16))
	c.MaximumBufferedEventsBatch = dynamicconfig.GetIntPropertyFn(number("maximum_buffered_events_batch", 2, 100))
	c.EnableTransitionHistory = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(flag("enable_transition_history", 80))
	c.ReplicationMultipleBatches = dynamicconfig.GetBoolPropertyFn(flag("replication_multiple_batches", 50))
	c.EnableActivityRetryStampIncrement = dynamicconfig.GetBoolPropertyFn(flag("enable_activity_retry_stamp_increment", 50))
	c.EnableWorkflowTaskStampIncrementOnFailure = dynamicconfig.GetBoolPropertyFn(flag("enable_workflow_task_stamp_increment_on_failure", 50))
}

// call runs an operation that returns no value, and records it. The arguments are encoded before
// the call because mutable state keeps references to them.
func (g *generator) call(
	op string, ints []int64, strings []string, messages []proto.Message, run func() (*historypb.HistoryEvent, error),
) (*historypb.HistoryEvent, bool) {
	if g.chance(30) {
		g.world.time.Advance(time.Duration(g.rng.Int63n(3e9)))
	}
	g.current = op
	s := &step{Op: op, Now: g.world.time.Now().UnixNano(), I: ints, S: strings}
	for _, message := range messages {
		s.M = append(s.M, encode(message))
	}
	g.last = s
	event, err := run()
	s.Error = describe(err)
	s.Event = encode(event)
	s.Clock = g.world.shard.next
	if g.ms != nil {
		s.Next = g.ms.GetNextEventID()
		s.Size = int64(g.ms.ApproximateSize())
	}
	g.out.Steps = append(g.out.Steps, s)
	return event, err == nil
}

func (g *generator) start() {
	request := &historyservice.StartWorkflowExecutionRequest{
		NamespaceId: mainID,
		Attempt:     1,
		StartRequest: &workflowservice.StartWorkflowExecutionRequest{
			Namespace:                mainName,
			WorkflowId:               workflowID,
			WorkflowType:             &commonpb.WorkflowType{Name: "type"},
			TaskQueue:                queue("queue"),
			Input:                    g.payloads(),
			WorkflowExecutionTimeout: g.duration(0, 0, 100_000),
			WorkflowRunTimeout:       g.duration(0, 0, 50_000),
			WorkflowTaskTimeout:      g.duration(10, 30),
			Identity:                 "starter",
			RequestId:                "start-request",
			RetryPolicy:              g.retryPolicy(),
			CronSchedule:             pick(g, "", "", "", "0 * * * *"),
			Memo:                     g.memo(),
			SearchAttributes:         g.searchAttributes(),
			Header:                   g.header(),
			Links:                    g.links(),
			Priority:                 g.priority(),
		},
		FirstWorkflowTaskBackoff: g.duration(-1, -1, 0, 60),
	}
	if request.StartRequest.WorkflowExecutionTimeout.AsDuration() > 0 {
		request.WorkflowExecutionExpirationTime = timestamppb.New(
			g.world.time.Now().Add(request.StartRequest.WorkflowExecutionTimeout.AsDuration()))
	}
	if g.chance(30) {
		id, name := mainID, mainName
		if g.chance(30) {
			id, name = otherID, otherName
		}
		request.ParentExecutionInfo = &workflowspb.ParentExecutionInfo{
			NamespaceId:      id,
			Namespace:        name,
			Execution:        execution("parent", "parent-run"),
			InitiatedId:      5,
			InitiatedVersion: 1,
			Clock:            &clockspb.VectorClock{ClusterId: 1, ShardId: 1, Clock: 7},
		}
		request.RootExecutionInfo = &workflowspb.RootExecutionInfo{Execution: execution("root", "root-run")}
	}
	self := execution(workflowID, runID)
	event, ok := g.call("started", nil, nil, []proto.Message{self, request}, func() (*historypb.HistoryEvent, error) {
		return g.ms.AddWorkflowExecutionStartedEvent(self, request)
	})
	if !ok {
		panic(g.last.Error.Message)
	}
	parentClock := request.GetParentExecutionInfo().GetClock()
	g.call("first_task", nil, nil, []proto.Message{parentClock, event}, func() (*historypb.HistoryEvent, error) {
		id, err := g.ms.AddFirstWorkflowTaskScheduled(parentClock, event, false)
		g.last.Result = id
		return nil, err
	})
	if g.last.Error != nil {
		panic(g.last.Error.Message)
	}
	g.call("history_tree", nil, nil, nil, func() (*historypb.HistoryEvent, error) {
		return nil, g.ms.SetHistoryTree(
			request.StartRequest.WorkflowExecutionTimeout, request.StartRequest.WorkflowRunTimeout, runID)
	})
}

// transaction returns false at the end of the case.
func (g *generator) transaction() bool {
	g.world.time.Advance(time.Duration(g.rng.Int63n(int64(pick(g, time.Second, time.Minute, time.Hour)))))
	if g.global && g.chance(20) {
		g.failOver()
	}
	if g.chance(30) && !g.reload() {
		return false
	}
	flush, ok := g.begin()
	if !ok {
		return false
	}
	if flush {
		if !g.close(historyi.TransactionPolicyActive, false) {
			return false
		}
		if flush, ok = g.begin(); !ok || flush {
			return false
		}
	}
	if g.isStandby() {
		return g.closeOrReload(historyi.TransactionPolicyPassive, false)
	}

	wasRunning := g.ms.IsWorkflowExecutionRunning()
	g.completed = 0
	for range 1 + g.rng.Intn(5) {
		g.operation()
		if g.last.Error != nil {
			// Mutable state is not usable after an error.
			return g.reload()
		}
		if !g.ms.IsWorkflowExecutionRunning() {
			break
		}
	}
	snapshot := !g.ms.HasStartedWorkflowTask() && !g.ms.HasBufferedEvents() && g.chance(20)
	return g.closeOrReload(historyi.TransactionPolicyActive, snapshot) && wasRunning
}

func (g *generator) isStandby() bool { return g.details[0].FailoverVersion%10 == 2 }

// failOver moves the namespaces to a new version, which can belong to the other cluster.
func (g *generator) failOver() {
	version := g.details[0].FailoverVersion
	next, cluster := version-version%10+11, "active"
	if !g.isStandby() && g.chance(40) {
		next, cluster = version-version%10+12, "standby"
	}
	for _, d := range g.details {
		d.FailoverVersion = next
		d.ReplicationConfig.ActiveClusterName = cluster
	}
	g.loadNamespaces()
}

func (g *generator) begin() (flush bool, ok bool) {
	messages := []proto.Message{g.details[0], g.details[1]}
	_, ok = g.call("begin", nil, nil, messages, func() (*historypb.HistoryEvent, error) {
		var err error
		flush, err = g.ms.StartTransaction(g.world.namespaces.entries[0])
		if flush {
			g.last.Result = 1
		}
		return nil, err
	})
	return flush, ok
}

func (g *generator) reload() bool {
	messages := []proto.Message{g.details[0], g.record}
	_, ok := g.call("reload", []int64{g.version}, nil, messages, func() (*historypb.HistoryEvent, error) {
		ms, err := workflow.NewMutableStateFromDB(
			g.world.shard, g.world.events, log.NewNoopLogger(), g.world.namespaces.entries[0],
			proto.Clone(g.record).(*persistencespb.WorkflowMutableState), g.version,
		)
		g.ms = ms
		return nil, err
	})
	return ok
}

// closeOrReload returns false if the case cannot go on.
func (g *generator) closeOrReload(policy historyi.TransactionPolicy, snapshot bool) bool {
	return g.close(policy, snapshot) || g.reload()
}

func (g *generator) close(policy historyi.TransactionPolicy, snapshot bool) bool {
	op := "close"
	if snapshot {
		op = "close_snapshot"
	}
	passive := int64(0)
	if policy == historyi.TransactionPolicyPassive {
		passive = 1
	}
	_, ok := g.call(op, []int64{passive}, nil, nil, func() (*historypb.HistoryEvent, error) {
		ctx := context.Background()
		var c *closed
		if snapshot {
			state, batches, err := g.ms.CloseTransactionAsSnapshot(ctx, policy)
			if err != nil {
				return nil, err
			}
			c = fromSnapshot(state)
			g.recordBatches(c, batches)
			g.assignTasks(c, state.Tasks)
		} else {
			mutation, batches, err := g.ms.CloseTransactionAsMutation(ctx, policy)
			if err != nil {
				return nil, err
			}
			c = fromMutation(mutation)
			g.recordBatches(c, batches)
			g.assignTasks(c, mutation.Tasks)
		}
		g.ms.AddHistorySize(c.HistorySize)
		next, version := g.ms.GetUpdateCondition()
		g.record, g.version = g.ms.CloneToProto(), version
		c.Record = encode(g.record)
		c.Expected = []int64{next, version}
		g.last.Closed = c
		return nil, nil
	})
	return ok
}

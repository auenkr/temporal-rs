package matching

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	sqliteplugin "go.temporal.io/server/common/persistence/sql/sqlplugin/sqlite"
	persistencetests "go.temporal.io/server/common/persistence/tests"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/schema/sqlite"
	"go.temporal.io/server/service/matching/counter"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestBacklogInterop lets backlog managers of Go and Rust own the same queue in turn, on the
// database BACKLOG_DB. It is overlaid on the pinned server and never part of it. The Rust side is
// src/backlog/tests/interop.rs, in the test binary BACKLOG_NODE_BINARY.
func TestBacklogInterop(t *testing.T) {
	db := setUpInteropDatabase(t, os.Getenv("BACKLOG_DB"))
	for _, fair := range []bool{false, true} {
		t.Run(map[bool]string{false: "Classic", true: "Fair"}[fair], func(t *testing.T) {
			for name, test := range map[string]func(*interopQueue){
				"CleanHandover":  testCleanHandover,
				"Takeover":       testTakeover,
				"Contention":     testContention,
				"NewerMetadata":  testNewerMetadata,
				"DrainGoTasks":   func(q *interopQueue) { testDraining(q, goOwner, rustOwner) },
				"DrainRustTasks": func(q *interopQueue) { testDraining(q, rustOwner, goOwner) },
			} {
				t.Run(name, func(t *testing.T) { test(newInteropQueue(t, db, fair)) })
			}
		})
	}
}

type interopDatabase struct {
	cfg     *config.SQL
	factory *sql.Factory
}

func setUpInteropDatabase(t *testing.T, name string) interopDatabase {
	var cfg *config.SQL
	switch name {
	case "postgresql":
		// The helpers of the persistence tests have paths relative to their directory.
		t.Chdir("../../common/persistence/tests")
		cfg = persistencetests.NewPostgreSQLConfig(postgresql.PluginName, nil)
		persistencetests.SetupPostgreSQLDatabase(t, cfg)
		t.Cleanup(func() { persistencetests.TearDownPostgreSQLDatabase(t, cfg) })
		persistencetests.SetupPostgreSQLSchema(t, cfg)
	case "mysql":
		t.Chdir("../../common/persistence/tests")
		cfg = persistencetests.NewMySQLConfig()
		persistencetests.SetupMySQLDatabase(t, cfg)
		t.Cleanup(func() { persistencetests.TearDownMySQLDatabase(t, cfg) })
		persistencetests.SetupMySQLSchema(t, cfg)
	case "sqlite":
		cfg = &config.SQL{
			PluginName:   sqliteplugin.PluginName,
			DatabaseName: filepath.Join(t.TempDir(), "backlog.db"),
			ConnectAttributes: map[string]string{
				"cache":        "shared",
				"busy_timeout": "30000",
				"journal_mode": "wal",
				"synchronous":  "normal",
			},
		}
		require.NoError(t, sqlite.SetupSchema(cfg))
	default:
		t.Fatalf("BACKLOG_DB is %q", name)
	}
	factory := sql.NewFactory(*cfg, resolver.NewNoopResolver(), "cluster", log.NewNoopLogger(),
		metrics.NoopMetricsHandler, serialization.NewSerializer())
	t.Cleanup(factory.Close)
	return interopDatabase{cfg, factory}
}

type ownerKind string

const (
	goOwner   ownerKind = "go"
	rustOwner ownerKind = "rust"
)

func randomOwner() ownerKind {
	if os.Getenv("GO_CONTROL") == "true" {
		return goOwner
	}
	return []ownerKind{goOwner, rustOwner}[rand.Intn(2)]
}

type ownerStatus struct {
	Count      int64    `json:"count"`
	RangeID    int64    `json:"range_id"`
	AssignedTo string   `json:"assigned_to"`
	Unloads    []string `json:"unloads"`
	IsDrained  bool     `json:"is_drained"`
}

// interopOwner is a backlog manager with a matcher that only collects tasks.
type interopOwner interface {
	// start waits until it has the lease.
	start() error
	// spool returns an error for each task.
	spool(tasks []*persistencespb.TaskInfo) []error
	// finish completes up to max tasks that are loaded.
	finish(max int) ([]*persistencespb.AllocatedTaskInfo, error)
	assign(workflowID string) error
	status() (ownerStatus, error)
	stop() error
	// kill ends it without a last write.
	kill()
}

// interopQueue is a queue, and what should be in it.
type interopQueue struct {
	*require.Assertions
	t           *testing.T
	db          interopDatabase
	fair        bool
	namespaceID string
	name        string

	mu        sync.Mutex
	nextID    int64
	tasks     map[int64]*interopTask
	delivered map[ownerKind]int
	repeated  int
}

type interopTask struct {
	writer interopOwner
	failure error
	info *persistencespb.TaskInfo
	// written is false if the write failed. The task may exist nevertheless.
	written  bool
	finished bool
	// finishedBy has the owners that delivered the task.
	finishedBy []interopOwner
}

func newInteropQueue(t *testing.T, db interopDatabase, fair bool) *interopQueue {
	q := &interopQueue{
		Assertions:  require.New(t),
		t:           t,
		db:          db,
		fair:        fair,
		namespaceID: uuid.NewString(),
		name:        "queue-" + uuid.NewString(),
		tasks:       make(map[int64]*interopTask),
		delivered:   make(map[ownerKind]int),
	}
	t.Cleanup(func() {
		t.Logf("INTEROP %s: %d tasks, delivered by Go %d, by Rust %d, repeated %d", t.Name(),
			len(q.tasks), q.delivered[goOwner], q.delivered[rustOwner], q.repeated)
	})
	return q
}

func (q *interopQueue) taskManager() persistence.TaskManager {
	newStore := q.db.factory.NewTaskStore
	if q.fair {
		newStore = q.db.factory.NewFairTaskStore
	}
	store, err := newStore()
	q.NoError(err)
	manager := persistence.NewTaskManager(store, serialization.NewSerializer())
	if os.Getenv("SQLITE_PROBE") == "true" {
		return &leaseProbe{manager}
	}
	return manager
}

type leaseProbe struct {
	persistence.TaskManager
}

func (p *leaseProbe) GetTaskQueue(ctx context.Context, req *persistence.GetTaskQueueRequest) (*persistence.GetTaskQueueResponse, error) {
	start := time.Now()
	resp, err := p.TaskManager.GetTaskQueue(ctx, req)
	fmt.Printf("lease %p read %s err=%v\n", p, time.Since(start), err)
	return resp, err
}

func (p *leaseProbe) UpdateTaskQueue(ctx context.Context, req *persistence.UpdateTaskQueueRequest) (*persistence.UpdateTaskQueueResponse, error) {
	start := time.Now()
	resp, err := p.TaskManager.UpdateTaskQueue(ctx, req)
	if err != nil || time.Since(start) > 100*time.Millisecond || req.RangeID != req.PrevRangeID {
		fmt.Printf("lease %p update %d to %d %s err=%v\n", p, req.PrevRangeID, req.RangeID, time.Since(start), err)
	}
	return resp, err
}

func (q *interopQueue) partition() tqid.Partition {
	family, err := tqid.NewTaskQueueFamily(q.namespaceID, q.name)
	q.NoError(err)
	return family.TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW).NormalPartition(0)
}

func (q *interopQueue) newOwner(kind ownerKind, draining bool) interopOwner {
	var owner interopOwner
	if kind == goOwner {
		owner = newGoInteropOwner(q, draining)
	} else {
		owner = newRustInteropOwner(q, draining)
	}
	q.t.Cleanup(owner.kill)
	return owner
}

func (q *interopQueue) start(kind ownerKind) interopOwner {
	owner := q.newOwner(kind, false)
	q.NoError(owner.start(), "%s owner", kind)
	return owner
}

func (q *interopQueue) status(owner interopOwner) ownerStatus {
	status, err := owner.status()
	q.NoError(err)
	return status
}

// spool writes n tasks and returns how many writes succeeded, and an error of the others.
func (q *interopQueue) spool(owner interopOwner, n int) (int, error) {
	infos := make([]*persistencespb.TaskInfo, n)
	q.mu.Lock()
	for i := range infos {
		q.nextID++
		infos[i] = &persistencespb.TaskInfo{
			NamespaceId:      q.namespaceID,
			WorkflowId:       fmt.Sprintf("workflow-%d", q.nextID),
			RunId:            uuid.NewString(),
			ScheduledEventId: q.nextID,
			CreateTime:       timestamppb.Now(),
			ExpiryTime:       timestamppb.New(time.Now().Add(time.Hour)),
			Priority: &commonpb.Priority{
				PriorityKey:    int32(rand.Intn(6)),
				FairnessKey:    fmt.Sprintf("key-%d", rand.Intn(5)),
				FairnessWeight: float32(1 + rand.Intn(3)),
			},
		}
		q.tasks[q.nextID] = &interopTask{info: infos[i], writer: owner}
	}
	q.mu.Unlock()

	written := 0
	var failure error
	for i, err := range owner.spool(infos) {
		if err != nil {
			failure = err
			q.mu.Lock()
			q.tasks[infos[i].ScheduledEventId].failure = err
			q.mu.Unlock()
			continue
		}
		written++
		q.mu.Lock()
		q.tasks[infos[i].ScheduledEventId].written = true
		q.mu.Unlock()
	}
	return written, failure
}

// finish completes tasks and compares them with what was written.
func (q *interopQueue) finish(kind ownerKind, owner interopOwner, max int) (int, error) {
	tasks, err := owner.finish(max)
	if err != nil {
		return 0, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, task := range tasks {
		expected := q.tasks[task.Data.GetScheduledEventId()]
		if expected == nil || !proto.Equal(expected.info, task.Data) {
			q.t.Errorf("%s delivered %v instead of %v", kind, task, expected)
			continue
		}
		q.delivered[kind]++
		if expected.finished {
			q.repeated++
		}
		// The next owner may repeat a task whose ack was not persisted, but no owner repeats its own.
		if slices.Contains(expected.finishedBy, owner) {
			q.t.Errorf("one %s owner delivered %v twice", kind, task)
		}
		expected.finished = true
		expected.finishedBy = append(expected.finishedBy, owner)
	}
	return len(tasks), nil
}

func (q *interopQueue) outstanding() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for _, task := range q.tasks {
		if task.written && !task.finished {
			n++
		}
	}
	return n
}

func (q *interopQueue) finishAtLeast(kind ownerKind, owner interopOwner, n int) {
	for done := 0; done < n; {
		q.eventually("a task", func() bool {
			finished, err := q.finish(kind, owner, n-done)
			q.NoError(err)
			done += finished
			return finished > 0
		})
	}
}

func (q *interopQueue) finishAll(kind ownerKind, owner interopOwner) {
	q.eventually("all tasks", func() bool {
		_, err := q.finish(kind, owner, 1000)
		q.NoError(err)
		return q.outstanding() == 0
	})
}

func (q *interopQueue) eventually(what string, condition func() bool) {
	for deadline := time.Now().Add(30 * time.Second); !condition(); time.Sleep(5 * time.Millisecond) {
		q.True(time.Now().Before(deadline), "timed out waiting for %s, %d outstanding", what, q.outstanding())
	}
}

// checkEmpty finishes with an owner of each kind, which must find nothing.
func (q *interopQueue) checkEmpty() {
	checks := []ownerKind{goOwner, rustOwner}
	if os.Getenv("GO_CONTROL") == "true" {
		checks[1] = goOwner
	}
	for _, kind := range checks {
		owner := q.start(kind)
		time.Sleep(500 * time.Millisecond)
		n, err := q.finish(kind, owner, 1000)
		q.NoError(err)
		q.Zero(n, "%s got tasks that were done", kind)
		q.Zero(q.status(owner).Count)
		q.NoError(owner.stop())
	}
}

// stopEmpty stops an owner once it knows that everything is done.
func (q *interopQueue) stopEmpty(kind ownerKind, owner interopOwner) {
	q.eventually("an empty backlog", func() bool {
		_, err := q.finish(kind, owner, 1000)
		q.NoError(err)
		return q.status(owner).Count == 0
	})
	q.NoError(owner.stop())
}

func testCleanHandover(q *interopQueue) {
	kinds := []ownerKind{goOwner, rustOwner, goOwner, rustOwner, rustOwner, goOwner}
	rangeID := int64(0)
	for i, kind := range kinds {
		owner := q.start(kind)
		status := q.status(owner)
		q.Greater(status.RangeID, rangeID)
		rangeID = status.RangeID
		if q.fair {
			// Tasks are not finished in the order of their levels, so some are not acknowledged.
			q.GreaterOrEqual(status.Count, int64(q.outstanding()))
		} else {
			q.EqualValues(q.outstanding(), status.Count, "count that %s has read", kind)
		}
		n, err := q.spool(owner, 150)
		q.NoError(err)
		q.Equal(150, n)
		if i < len(kinds)-1 {
			q.finishAtLeast(kind, owner, 100)
			q.NoError(owner.stop())
		} else {
			q.finishAll(kind, owner)
			q.stopEmpty(kind, owner)
		}
		q.Empty(q.status(owner).Unloads)
	}
	if !q.fair {
		q.Zero(q.repeated, "the next owner must continue where the last one stopped")
	}
	q.checkEmpty()
}

func testTakeover(q *interopQueue) {
	kinds := []ownerKind{goOwner, rustOwner, rustOwner, goOwner, goOwner, rustOwner}
	var previous interopOwner
	for i, kind := range kinds {
		owner := q.start(kind)
		if previous != nil {
			n, err := q.spool(previous, 5)
			q.Zero(n, "%s wrote without the lease", kinds[i-1])
			q.Error(err)
			q.Contains(q.status(previous).Unloads, unloadCauseConflict.String())
		}
		n, err := q.spool(owner, 150)
		q.NoError(err)
		q.Equal(150, n)
		q.finishAtLeast(kind, owner, 100)
		previous = owner
	}
	last := kinds[len(kinds)-1]
	q.finishAll(last, previous)
	q.stopEmpty(last, previous)
	q.checkEmpty()
}

// testContention replaces the owner again and again under load. The old ones are stopped, killed, or
// go on without knowing.
func testContention(q *interopQueue) {
	type node struct {
		interopOwner
		kind ownerKind
	}
	var mu sync.Mutex
	labels := make(map[interopOwner]string)
	transitions := make(map[interopOwner]string)
	var current *node
	get := func() *node {
		mu.Lock()
		defer mu.Unlock()
		return current
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	refused := 0
	for range 3 {
		wg.Go(func() {
			for ctx.Err() == nil {
				if owner := get(); owner != nil {
					n, _ := q.spool(owner, 10)
					mu.Lock()
					refused += 10 - n
					mu.Unlock()
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
	owners := 0
	for start := time.Now(); time.Since(start) < 20*time.Second; owners++ {
		kind := randomOwner()
		owner := &node{q.newOwner(kind, false), kind}
		labels[owner] = fmt.Sprintf("%d-%s", owners, kind)
		q.t.Logf("owner %d kind=%s start=%s", owners, kind, time.Now())
		if err := owner.start(); err != nil {
			// Nobody else takes the lease at this moment.
			q.NoError(err, "%s owner", kind)
		}
		mu.Lock()
		previous := current
		current = owner
		mu.Unlock()
		wg.Go(func() {
			for ctx.Err() == nil {
				if _, err := q.finish(kind, owner, 20); err != nil {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
		if previous != nil {
			action := rand.Intn(3)
			transitions[previous] = fmt.Sprintf("%s/%s", labels[owner], []string{"stop", "kill", "leave"}[action])
			switch action {
			case 0:
				_ = previous.stop()
			case 1:
				previous.kill()
			}
		}
		time.Sleep(time.Duration(200+rand.Intn(600)) * time.Millisecond)
	}
	cancel()
	wg.Wait()
	q.t.Logf("%d owners, %d writes failed", owners, refused)

	kind := randomOwner()
	// A previous owner may have delivered a task without persisting its ack.
	// outstanding() excludes those repeats, and Count is only an estimate.
	// Wait for every reader to reach the end before checking the next lease.
	last := q.newOwner(kind, true)
	labels[last] = fmt.Sprintf("drain-%s", kind)
	transitions[current] = labels[last]
	q.NoError(last.start())
	q.finishDraining(kind, last)
	q.checkEmpty()
	if os.Getenv("SQLITE_PROBE") == "true" {
		q.retryOutcomes(labels, transitions)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	var written, unique, ambiguous, missing, sameOwner int
	for _, task := range q.tasks {
		if task.written {
			written++
			if !task.finished {
				missing++
			}
		}
		if task.finished {
			unique++
			if !task.written {
				ambiguous++
			}
		}
		for i, owner := range task.finishedBy {
			if slices.Contains(task.finishedBy[:i], owner) {
				sameOwner++
			}
		}
	}
	q.t.Logf("ACCOUNT control=%s attempts=%d accepted=%d refused=%d unique=%d refusedDelivered=%d missing=%d sameOwner=%d go=%d rust=%d repeats=%d", os.Getenv("GO_CONTROL"), len(q.tasks), written, refused, unique, ambiguous, missing, sameOwner, q.delivered[goOwner], q.delivered[rustOwner], q.repeated)
	q.Equal(len(q.tasks), written+refused)
	q.Zero(missing)
	q.Zero(sameOwner)
	q.Equal(written+ambiguous, unique)
	q.Equal(unique+q.repeated, q.delivered[goOwner]+q.delivered[rustOwner])
}

// Repeat the exact protobuf after the original owner and both empty checks.
// Separate accounting keeps explicit caller retries out of original redeliveries.
func (q *interopQueue) retryOutcomes(labels, transitions map[interopOwner]string) {
	var retry []*persistencespb.TaskInfo
	for id, task := range q.tasks {
		if task.failure == nil {
			continue
		}
		var readers []string
		for _, reader := range task.finishedBy {
			readers = append(readers, labels[reader])
		}
		q.t.Logf("WRITE id=%d writer=%s next=%s type=%T error=%q delivered=%t readers=%v", id, labels[task.writer], transitions[task.writer], task.failure, task.failure.Error(), task.finished, readers)
		if strings.Contains(task.failure.Error(), "Too many outstanding appends") || strings.Contains(task.failure.Error(), "range ID was") {
			q.False(task.finished, "definitive rejection delivered ID %d", id)
		}
		retry = append(retry, task.info)
	}
	if len(retry) == 0 {
		return
	}
	kinds := []ownerKind{goOwner}
	if os.Getenv("GO_CONTROL") != "true" {
		kinds = append(kinds, rustOwner)
	}
	for _, kind := range kinds {
		// Keep the queue key and database, with fresh delivery assertions per retry epoch.
		r := &interopQueue{Assertions: q.Assertions, t: q.t, db: q.db, namespaceID: q.namespaceID, name: q.name,
			tasks: make(map[int64]*interopTask), delivered: make(map[ownerKind]int)}
		owner := r.start(kind)
		for _, batch := range slices.Chunk(retry, 10) {
			errs := owner.spool(batch)
			r.Len(errs, len(batch))
			for i, err := range errs {
				r.NoError(err)
				info := batch[i]
				r.tasks[info.ScheduledEventId] = &interopTask{info: info, written: true}
			}
		}
		r.finishAll(kind, owner)
		r.stopEmpty(kind, owner)
		r.Equal(len(retry), r.delivered[kind])
		r.Zero(r.repeated)
		r.checkEmpty()
		q.t.Logf("RETRY writer=%s attempts=%d unique=%d repeats=%d", kind, len(retry), r.delivered[kind], r.repeated)
	}
}

// testNewerMetadata checks that Rust keeps fields of a newer server, and what Go reads after it.
func testNewerMetadata(q *interopQueue) {
	owner := q.start(goOwner)
	_, err := q.spool(owner, 20)
	q.NoError(err)
	q.NoError(owner.stop())

	ctx := context.Background()
	manager := q.taskManager()
	request := &persistence.GetTaskQueueRequest{
		NamespaceID: q.namespaceID,
		TaskQueue:   UnversionedQueueKey(q.partition()).PersistenceName(),
		TaskType:    enumspb.TASK_QUEUE_TYPE_WORKFLOW,
	}
	before, err := manager.GetTaskQueue(ctx, request)
	q.NoError(err)
	unknown := protowire.AppendVarint(protowire.AppendTag(nil, 1000, protowire.VarintType), 7)
	before.TaskQueueInfo.ProtoReflect().SetUnknown(unknown)
	before.TaskQueueInfo.Subqueues[0].ProtoReflect().SetUnknown(unknown)
	_, err = manager.UpdateTaskQueue(ctx, &persistence.UpdateTaskQueueRequest{
		RangeID:       before.RangeID,
		TaskQueueInfo: before.TaskQueueInfo,
		PrevRangeID:   before.RangeID,
	})
	q.NoError(err)

	owner = q.start(rustOwner)
	_, err = q.spool(owner, 20)
	q.NoError(err)
	q.finishAll(rustOwner, owner)
	q.NoError(owner.assign("workflow"))
	q.stopEmpty(rustOwner, owner)

	after, err := manager.GetTaskQueue(ctx, request)
	q.NoError(err)
	q.Equal(before.RangeID+1, after.RangeID)
	info := after.TaskQueueInfo
	q.EqualValues(unknown, info.ProtoReflect().GetUnknown())
	q.EqualValues(unknown, info.Subqueues[0].ProtoReflect().GetUnknown())
	q.Equal("workflow", info.ExclusiveWorkerAssignment.GetWorkflowId())
	q.Equal(before.TaskQueueInfo.Name, info.Name)
	q.Equal(before.TaskQueueInfo.Kind, info.Kind)
	q.Equal(before.TaskQueueInfo.OtherHasTasks, info.OtherHasTasks)
	for i, subqueue := range before.TaskQueueInfo.Subqueues {
		q.Equal(subqueue.Key.Priority, info.Subqueues[i].Key.Priority)
	}

	checks := []ownerKind{goOwner, rustOwner}
	if os.Getenv("GO_CONTROL") == "true" {
		checks[1] = goOwner
	}
	for _, kind := range checks {
		owner = q.start(kind)
		q.Equal("workflow", q.status(owner).AssignedTo)
		q.NoError(owner.assign("workflow"))
		q.Error(owner.assign("other"))
		q.NoError(owner.stop())
	}
}

// testDraining lets one side empty the tables that the other has used, as after a change of
// matching.enableFairness.
func testDraining(q *interopQueue, writer, drainer ownerKind) {
	owner := q.start(writer)
	n, err := q.spool(owner, 250)
	q.NoError(err)
	q.Equal(250, n)
	q.NoError(owner.stop())

	draining := q.newOwner(drainer, true)
	q.NoError(draining.start())
	q.False(q.status(draining).IsDrained)
	q.finishDraining(drainer, draining)
	q.checkEmpty()
	// Only the drainer has delivered tasks, so there was no ack to lose.
	q.Zero(q.repeated, "tasks that were delivered twice while draining")
	q.Equal(250, q.delivered[drainer])
}

func (q *interopQueue) finishDraining(drainer ownerKind, draining interopOwner) {
	q.finishAll(drainer, draining)
	q.eventually("the end of draining", func() bool {
		_, err := q.finish(drainer, draining, 1000)
		q.NoError(err)
		return q.status(draining).IsDrained
	})
	q.stopEmpty(drainer, draining)
}

type goInteropOwner struct {
	manager backlogManager
	cancel  context.CancelFunc

	mu      sync.Mutex
	tasks   []*internalTask
	unloads []string
	drained bool
}

func newGoInteropOwner(q *interopQueue, draining bool) *goInteropOwner {
	o := &goInteropOwner{}
	settings := dynamicconfig.NewMemoryClient()
	// The same as in interop.rs.
	settings.OverrideValue(dynamicconfig.MatchingGetTasksBatchSize.Key(), 100)
	settings.OverrideValue(dynamicconfig.MatchingGetTasksReloadAt.Key(), 40)
	settings.OverrideValue(dynamicconfig.MatchingUpdateAckInterval.Key(), 200*time.Millisecond)
	logger := log.NewNoopLogger()
	partition := q.partition()
	cfg := newTaskQueueConfig(partition.TaskQueue(),
		NewConfig(dynamicconfig.NewCollection(settings, logger)), "nsname")

	host := NewMockphysicalTaskQueueManager(gomock.NewController(q.t))
	host.EXPECT().QueueKey().Return(UnversionedQueueKey(partition)).AnyTimes()
	host.EXPECT().GetFairnessWeightOverrides().Return(fairnessWeightOverrides{}).AnyTimes()
	host.EXPECT().StartScaleManager(gomock.Any(), gomock.Any()).AnyTimes()
	host.EXPECT().SetupDraining().AnyTimes()
	host.EXPECT().FinishedDraining().Do(func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.drained = true
	}).AnyTimes()
	host.EXPECT().UnloadFromPartitionManager(gomock.Any()).Do(func(cause unloadCause) {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.unloads = append(o.unloads, cause.String())
	}).AnyTimes()
	host.EXPECT().AddSpooledTask(gomock.Any()).DoAndReturn(func(task *internalTask) error {
		o.mu.Lock()
		defer o.mu.Unlock()
		if task.setRemoveFunc(func() {
			o.mu.Lock()
			defer o.mu.Unlock()
			o.tasks = slices.DeleteFunc(o.tasks, func(t *internalTask) bool { return t == task })
		}) {
			o.tasks = append(o.tasks, task)
		}
		return nil
	}).AnyTimes()

	ctx, cancel := context.WithCancel(context.Background())
	o.cancel = cancel
	if q.fair {
		o.manager = newFairBacklogManager(ctx, host, cfg, q.taskManager(), logger, logger, nil,
			metrics.NoopMetricsHandler,
			func() counter.Counter { return counter.NewMapCounter(1000) }, draining)
	} else {
		o.manager = newPriBacklogManager(ctx, host, cfg, q.taskManager(), logger, logger, nil,
			metrics.NoopMetricsHandler, draining)
	}
	return o
}

func (o *goInteropOwner) start() error {
	o.manager.Start()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if os.Getenv("SQLITE_PROBE") != "true" {
		return o.manager.WaitUntilInitialized(ctx)
	}
	timer := time.AfterFunc(5*time.Second, func() {
		fmt.Printf("slow Go owner pid=%d\n", os.Getpid())
		locks, _ := os.ReadFile("/proc/locks")
		fmt.Printf("locks %s\n", locks)
		_ = pprof.Lookup("goroutine").WriteTo(os.Stdout, 2)
	})
	defer timer.Stop()
	return o.manager.WaitUntilInitialized(ctx)
}

func (o *goInteropOwner) spool(tasks []*persistencespb.TaskInfo) []error {
	errs := make([]error, len(tasks))
	var wg sync.WaitGroup
	for i, task := range tasks {
		wg.Go(func() { errs[i] = o.manager.SpoolTask(task) })
	}
	wg.Wait()
	return errs
}

func (o *goInteropOwner) finish(max int) ([]*persistencespb.AllocatedTaskInfo, error) {
	o.mu.Lock()
	n := min(max, len(o.tasks))
	tasks := slices.Clone(o.tasks[:n])
	o.tasks = slices.Clone(o.tasks[n:])
	o.mu.Unlock()
	infos := make([]*persistencespb.AllocatedTaskInfo, n)
	for i, task := range tasks {
		infos[i] = task.event.AllocatedTaskInfo
		task.finish(nil)
	}
	return infos, nil
}

func (o *goInteropOwner) assign(workflowID string) error {
	return o.manager.AssignExclusiveWorker(workflowID)
}

func (o *goInteropOwner) status() (ownerStatus, error) {
	db := o.manager.getDB()
	o.mu.Lock()
	defer o.mu.Unlock()
	return ownerStatus{
		Count:      db.getTotalApproximateBacklogCount(),
		RangeID:    db.RangeID(),
		AssignedTo: db.ExclusiveWorkerWorkflowID(),
		Unloads:    slices.Clone(o.unloads),
		IsDrained:  o.drained,
	}, nil
}

func (o *goInteropOwner) stop() error {
	o.manager.Stop()
	o.cancel()
	return nil
}

func (o *goInteropOwner) kill() { o.cancel() }

// rustInteropOwner is a process that answers a JSON object per line with another one.
type rustInteropOwner struct {
	process *exec.Cmd
	mu      sync.Mutex
	conn    net.Conn
	reader  *bufio.Reader
	killed  sync.Once
}

type rustResponse struct {
	ownerStatus
	Error  string   `json:"error"`
	Errors []string `json:"errors"`
	Tasks  []string `json:"tasks"`
}

func newRustInteropOwner(q *interopQueue, draining bool) *rustInteropOwner {
	// Paths of Unix sockets must be short, so not t.TempDir.
	dir, err := os.MkdirTemp("", "backlog")
	q.NoError(err)
	defer func() { _ = os.RemoveAll(dir) }()
	socket := filepath.Join(dir, "socket")
	listener, err := net.Listen("unix", socket)
	q.NoError(err)
	defer func() { _ = listener.Close() }()

	cfg := q.db.cfg
	node, err := json.Marshal(map[string]any{
		"socket": socket,
		"sql": map[string]any{
			"User":              cfg.User,
			"Password":          cfg.Password,
			"PluginName":        cfg.PluginName,
			"DatabaseName":      cfg.DatabaseName,
			"ConnectAddr":       cfg.ConnectAddr,
			"ConnectProtocol":   cfg.ConnectProtocol,
			"ConnectAttributes": cfg.ConnectAttributes,
		},
		"namespace_id": q.namespaceID,
		"task_queue":   q.name,
		"is_fair":      q.fair,
		"is_draining":  draining,
	})
	q.NoError(err)
	o := &rustInteropOwner{}
	o.process = exec.Command(os.Getenv("BACKLOG_NODE_BINARY"),
		"--exact", "backlog::tests::interop::node", "--ignored", "--nocapture")
	o.process.Env = append(os.Environ(), "BACKLOG_NODE="+string(node))
	o.process.Stderr = os.Stderr
	q.NoError(o.process.Start())
	q.NoError(listener.(*net.UnixListener).SetDeadline(time.Now().Add(30 * time.Second)))
	o.conn, err = listener.Accept()
	if err != nil {
		_ = o.process.Process.Kill()
		_ = o.process.Wait()
	}
	q.NoError(err, "the Rust owner did not start")
	o.reader = bufio.NewReader(o.conn)
	return o
}

func (o *rustInteropOwner) call(request map[string]any) (response rustResponse, err error) {
	line, err := json.Marshal(request)
	if err != nil {
		return response, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, err = o.conn.Write(append(line, '\n')); err != nil {
		return response, err
	}
	if line, err = o.reader.ReadBytes('\n'); err != nil {
		return response, err
	}
	if err = json.Unmarshal(line, &response); err == nil && response.Error != "" {
		err = errors.New(response.Error)
	}
	return response, err
}

func (o *rustInteropOwner) start() error {
	_, err := o.call(map[string]any{"op": "start"})
	return err
}

func (o *rustInteropOwner) spool(tasks []*persistencespb.TaskInfo) []error {
	errs := make([]error, len(tasks))
	encoded := make([]string, len(tasks))
	for i, task := range tasks {
		data, err := proto.Marshal(task)
		if err != nil {
			panic(err)
		}
		encoded[i] = base64.StdEncoding.EncodeToString(data)
	}
	response, err := o.call(map[string]any{"op": "spool", "tasks": encoded})
	for i := range errs {
		if err != nil {
			errs[i] = err
		} else if response.Errors[i] != "" {
			errs[i] = errors.New(response.Errors[i])
		}
	}
	return errs
}

func (o *rustInteropOwner) finish(max int) ([]*persistencespb.AllocatedTaskInfo, error) {
	response, err := o.call(map[string]any{"op": "finish", "max": max})
	if err != nil {
		return nil, err
	}
	tasks := make([]*persistencespb.AllocatedTaskInfo, len(response.Tasks))
	for i, encoded := range response.Tasks {
		data, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, err
		}
		tasks[i] = &persistencespb.AllocatedTaskInfo{}
		if err := proto.Unmarshal(data, tasks[i]); err != nil {
			return nil, err
		}
	}
	return tasks, nil
}

func (o *rustInteropOwner) assign(workflowID string) error {
	_, err := o.call(map[string]any{"op": "assign", "workflow_id": workflowID})
	return err
}

func (o *rustInteropOwner) status() (ownerStatus, error) {
	response, err := o.call(map[string]any{"op": "status"})
	return response.ownerStatus, err
}

func (o *rustInteropOwner) stop() error {
	_, err := o.call(map[string]any{"op": "stop"})
	return err
}

func (o *rustInteropOwner) kill() {
	o.killed.Do(func() {
		_ = o.process.Process.Kill()
		if err := o.process.Wait(); err != nil && !strings.Contains(err.Error(), "killed") {
			fmt.Fprintf(os.Stderr, "Rust owner: %v\n", err)
		}
		_ = o.conn.Close()
	})
}

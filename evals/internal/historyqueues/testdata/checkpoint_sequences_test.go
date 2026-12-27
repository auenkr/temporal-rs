package queues

// Built into go/service/history/queues by an overlay (queue-checkpoints.yml), to call queueBase
// without its timers. QUEUE_SEQUENCES is the directory of the sequences.
//
// "generate" runs random steps and writes each one with its results. Rust repeats them in
// rust/crates/temporal-history/src/shard/tests/queues/sequences.rs. "verify" repeats them here, but
// every new owner starts from the state that Rust stored.

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/predicates"
	ctasks "go.temporal.io/server/common/tasks"
	"go.temporal.io/server/common/telemetry"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
)

const (
	sequenceStartMillis = int64(1_750_000_000_000)
	sequenceSteps       = 80
)

// The namespaces of the tests of the Rust shard. Only the first is a UUID, which the compact form
// stores in another way.
var sequenceNamespaces = []string{"07f740a0-f6bb-4157-a30f-22063109b9e6", "active-ns-id", "standby-ns-id"}

type (
	sequenceRow struct {
		key  tasks.Key
		task tasks.Task
	}

	sequenceRig struct {
		t        *testing.T
		ctrl     *gomock.Controller
		category tasks.Category
		window   int64
		options  *Options
		clock    *clock.EventTimeSource

		// What survives an owner.
		rows    []sequenceRow
		durable *persistencespb.QueueState

		// Of the current owner.
		rangeID   int64
		base      *queueBase
		stop      func()
		delivered map[int64]Executable

		submitted     []int64
		pages         int
		failPage      int
		failDelete    bool
		failSave      bool
		failExecution bool
		stats         map[string]int
	}

	sequenceShard struct {
		historyi.ShardContext
		rig *sequenceRig
	}

	sequenceManager struct {
		persistence.ExecutionManager
		rig *sequenceRig
	}

	sequenceScheduler   struct{ rig *sequenceRig }
	sequenceRescheduler struct{}
)

func (s *sequenceShard) GetShardID() int32               { return 1 }
func (s *sequenceShard) GetRangeID() int64               { return s.rig.rangeID }
func (s *sequenceShard) GetTimeSource() clock.TimeSource { return s.rig.clock }
func (s *sequenceShard) GetExecutionManager() persistence.ExecutionManager {
	return &sequenceManager{rig: s.rig}
}

func (s *sequenceShard) GetQueueState(tasks.Category) (*persistencespb.QueueState, bool) {
	return s.rig.durable, s.rig.durable != nil
}

func (s *sequenceShard) SetQueueState(_ tasks.Category, _ int, state *persistencespb.QueueState) error {
	if s.rig.failSave {
		return errors.New("not saved")
	}
	s.rig.durable = proto.Clone(state).(*persistencespb.QueueState)
	return nil
}

// GetHistoryTasks ends pages after an ID that is a multiple of the window, and returns an empty page
// before a page that starts with the ID after, like a store with deleted rows. FakeStore in
// rust/crates/temporal-history/src/shard/tests.rs does the same.
func (s *sequenceShard) GetHistoryTasks(
	_ context.Context,
	request *persistence.GetHistoryTasksRequest,
) (*persistence.GetHistoryTasksResponse, error) {
	r := s.rig
	r.pages++
	if r.pages == r.failPage {
		r.stats["failed pages"]++
		return nil, serviceerror.NewUnavailable("page")
	}
	start := request.InclusiveMinTaskKey
	token, wasEmpty := strings.CutSuffix(string(request.NextPageToken), "!")
	if token != "" {
		start = parseNanosKey(r.t, token)
	}
	response := &persistence.GetHistoryTasksResponse{}
	for _, row := range r.rows {
		if row.key.CompareTo(start) < 0 || row.key.CompareTo(request.ExclusiveMaxTaskKey) >= 0 {
			continue
		}
		if len(response.Tasks) == 0 && !wasEmpty && r.window > 0 && row.key.TaskID%r.window == 1 {
			response.NextPageToken = []byte(formatNanosKey(row.key) + "!")
			r.stats["empty pages"]++
			break
		}
		response.Tasks = append(response.Tasks, row.task)
		full := len(response.Tasks) >= request.BatchSize
		if full || r.window > 0 && row.key.TaskID%r.window == 0 {
			if !full {
				r.stats["partial pages"]++
			}
			response.NextPageToken = []byte(formatNanosKey(row.key.Next()))
			break
		}
	}
	return response, nil
}

func (m *sequenceManager) RangeCompleteHistoryTasks(
	_ context.Context,
	request *persistence.RangeCompleteHistoryTasksRequest,
) error {
	if m.rig.failDelete {
		return serviceerror.NewUnavailable("not deleted")
	}
	deleted := NewRange(request.InclusiveMinTaskKey, request.ExclusiveMaxTaskKey)
	m.rig.rows = slices.DeleteFunc(m.rig.rows, func(row sequenceRow) bool {
		return deleted.ContainsKey(row.key)
	})
	return nil
}

func (s *sequenceScheduler) Start()                             {}
func (s *sequenceScheduler) Stop()                              {}
func (s *sequenceScheduler) Submit(e Executable)                { s.TrySubmit(e) }
func (s *sequenceScheduler) TaskChannelKeyFn() TaskChannelKeyFn { return nil }
func (s *sequenceScheduler) TrySubmit(e Executable) bool {
	s.rig.submitted = append(s.rig.submitted, e.GetTaskID())
	s.rig.delivered[e.GetTaskID()] = e
	return true
}

func (sequenceRescheduler) Add(Executable, time.Time, ThrottleKey) {}
func (sequenceRescheduler) Reschedule(string)                      {}
func (sequenceRescheduler) Len() int                               { return 0 }
func (sequenceRescheduler) Start()                                 {}
func (sequenceRescheduler) Stop()                                  {}

func (r *sequenceRig) Execute(context.Context, Executable) ExecuteResponse {
	var err error
	if r.failExecution {
		err = serviceerror.NewUnavailable("retry")
	}
	return ExecuteResponse{ExecutedAsActive: true, ExecutionErr: err}
}

func formatNanosKey(key tasks.Key) string {
	return fmt.Sprintf("%d:%d", key.FireTime.UnixNano(), key.TaskID)
}

func parseNanosKey(t *testing.T, text string) tasks.Key {
	first, second, _ := strings.Cut(text, ":")
	return tasks.NewKey(time.Unix(0, parseInt(t, first)).UTC(), parseInt(t, second))
}

func formatKey(key tasks.Key) string {
	return fmt.Sprintf("%d:%d", key.FireTime.UnixMilli(), key.TaskID)
}

func parseKey(t *testing.T, text string) tasks.Key {
	first, second, _ := strings.Cut(text, ":")
	return tasks.NewKey(time.UnixMilli(parseInt(t, first)).UTC(), parseInt(t, second))
}

func parseInt(t *testing.T, text string) int64 {
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// Words: category, batch size, pending limit, page window, pending keys, compact.
func newSequenceRig(t *testing.T, ctrl *gomock.Controller, words []string) *sequenceRig {
	number := func(i int) int { return int(parseInt(t, words[i])) }
	options := testQueueOptions
	options.BatchSize = dynamicconfig.GetIntPropertyFn(number(1))
	options.MaxPendingTasksCount = dynamicconfig.GetIntPropertyFn(number(2))
	options.PollBackoffInterval = dynamicconfig.GetDurationPropertyFn(time.Hour)
	options.MaxPredicateSize = dynamicconfig.GetIntPropertyFn(10 * 1024)
	options.PendingTasksCriticalCount = dynamicconfig.GetIntPropertyFn(0)
	options.ReaderStuckCriticalAttempts = dynamicconfig.GetIntPropertyFn(0)
	options.SliceCountCriticalThreshold = dynamicconfig.GetIntPropertyFn(0)
	options.MaxPollRPS = dynamicconfig.GetIntPropertyFn(1_000_000)
	options.MoveGroupTaskCountBase = dynamicconfig.GetIntPropertyFn(500)
	options.ShrinkPredicateMaxPendingKeys = dynamicconfig.GetIntPropertyFn(number(4))
	options.CompactQueueState = dynamicconfig.GetBoolPropertyFn(words[5] == "true")
	r := &sequenceRig{
		t:        t,
		ctrl:     ctrl,
		category: tasks.CategoryTransfer,
		window:   int64(number(3)),
		options:  &options,
		clock:    clock.NewEventTimeSource(),
		stats:    make(map[string]int),
	}
	if words[0] == "timer" {
		r.category = tasks.CategoryTimer
	}
	r.newOwner()
	return r
}

func (r *sequenceRig) newOwner() {
	if r.stop != nil {
		r.stop()
	}
	r.rangeID++
	r.delivered = make(map[int64]Executable)

	registry := namespace.NewMockRegistry(r.ctrl)
	registry.EXPECT().GetNamespaceName(gomock.Any()).Return(namespace.Name("name"), nil).AnyTimes()
	registry.EXPECT().GetNamespaceByID(gomock.Any()).Return(tests.GlobalNamespaceEntry, nil).AnyTimes()
	metadata := cluster.NewMockMetadata(r.ctrl)
	metadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	logger := log.NewNoopLogger()
	handler := metrics.NoopMetricsHandler
	scheduler := &sequenceScheduler{rig: r}
	chasmRegistry := chasm.NewRegistry(logger)
	factory := ExecutableFactoryFn(func(readerID int64, task tasks.Task) Executable {
		return NewExecutable(
			readerID, task, r, scheduler, sequenceRescheduler{}, NewNoopPriorityAssigner(), r.clock,
			registry, metadata, chasmRegistry, GetTaskTypeTagValue, logger, handler, telemetry.NoopTracer,
		)
	})
	limiter := NewReaderPriorityRateLimiter(
		func() float64 { return 1_000_000 },
		int64(r.options.MaxReaderCount()),
	)
	shard := &sequenceShard{rig: r}
	if r.category.Type() == tasks.CategoryTypeScheduled {
		queue := NewScheduledQueue(
			shard, r.category, scheduler, sequenceRescheduler{}, factory, r.options, limiter, logger, handler,
		)
		r.base = queue.queueBase
		r.stop = queue.timerGate.Close
	} else {
		queue := NewImmediateQueue(
			shard, r.category, scheduler, sequenceRescheduler{}, r.options, limiter, GrouperNamespaceID{},
			logger, handler, factory, nil,
		)
		r.base = queue.queueBase
		r.stop = nil
	}
	r.base.checkpointTimer = time.NewTimer(time.Hour)
}

func (r *sequenceRig) scopes() string {
	var out strings.Builder
	fmt.Fprintf(&out, "scopes high=%s", formatKey(r.base.nonReadableScope.Range.InclusiveMin))
	readers := r.base.readerGroup.Readers()
	ids := make([]int64, 0, len(readers))
	for id := range readers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		for _, scope := range readers[id].Scopes() {
			if scope.Range.IsEmpty() {
				continue
			}
			var predicate string
			switch p := scope.Predicate.(type) {
			case *predicates.UniversalImpl[tasks.Task]:
				predicate = "*"
			case *predicates.EmptyImpl[tasks.Task]:
				predicate = "-"
			case *tasks.NamespacePredicate:
				names := make([]string, 0, len(p.NamespaceIDs))
				for name := range p.NamespaceIDs {
					names = append(names, name)
				}
				slices.Sort(names)
				predicate = strings.Join(names, "+")
				r.stats["narrowed scopes"]++
			default:
				r.t.Fatalf("unexpected predicate %T", p)
			}
			fmt.Fprintf(
				&out, " %d=[%s,%s)%s", id,
				formatKey(scope.Range.InclusiveMin), formatKey(scope.Range.ExclusiveMax), predicate,
			)
		}
	}
	return out.String()
}

func (r *sequenceRig) apply(step string) []string {
	r.submitted = nil
	words := strings.Split(step, " ")
	var out []string
	switch words[0] {
	case "clock":
		r.clock.Update(time.UnixMilli(parseInt(r.t, words[1])).UTC())
	case "add":
		data, err := hex.DecodeString(words[1])
		if err != nil {
			r.t.Fatal(err)
		}
		task, err := serialization.NewSerializer().DeserializeTask(
			r.category, &commonpb.DataBlob{Data: data, EncodingType: enumspb.ENCODING_TYPE_PROTO3},
		)
		if err != nil {
			r.t.Fatal(err)
		}
		r.rows = append(r.rows, sequenceRow{key: task.GetKey(), task: task})
		slices.SortFunc(r.rows, func(a, b sequenceRow) int { return a.key.CompareTo(b.key) })
	case "range":
		// What processNewRange gets from the shard.
		r.base.shard = &sequenceWatermark{
			sequenceShard: sequenceShard{rig: r},
			key:           parseKey(r.t, words[1]),
		}
		r.base.processNewRange()
		out = append(out, r.scopes())
	case "read":
		r.pages, r.failPage = 0, int(parseInt(r.t, words[1]))
		r.base.readerGroup.ForEach(func(_ int64, reader Reader) {
			// Ends a wait after an error or because of the pending limit.
			reader.Notify()
			reader.(*ReaderImpl).loadAndSubmitTasks()
		})
		r.failPage = 0
	case "run":
		id := parseInt(r.t, words[1])
		r.failExecution = words[2] == "retry"
		e := r.delivered[id]
		// What a scheduler does.
		err := e.Execute()
		if err != nil {
			err = e.HandleErr(err)
		}
		if err != nil {
			e.Nack(err)
		} else {
			e.Ack()
		}
		state := "pending"
		if e.State() == ctasks.TaskStateAcked {
			state = "acked"
		} else if e.State() != ctasks.TaskStatePending {
			r.t.Fatalf("unexpected state %v", e.State())
		}
		out = append(out, fmt.Sprintf("task %d %s attempt=%d", id, state, e.Attempt()))
	case "checkpoint":
		r.failDelete, r.failSave = words[1] == "undeleted", words[1] == "unsaved"
		before := r.durable
		r.durable = nil
		r.base.checkpoint()
		saved := r.durable != nil
		if !saved {
			r.durable = before
		}
		r.failDelete, r.failSave = false, false
		table := "table"
		for _, row := range r.rows {
			table += fmt.Sprintf(" %d", row.key.TaskID)
		}
		out = append(out, r.scopes(), table, fmt.Sprintf("saved %t", saved))
		if saved {
			data, err := proto.Marshal(r.durable)
			if err != nil {
				r.t.Fatal(err)
			}
			out = append(out, "blob "+hex.EncodeToString(data))
		} else {
			r.stats["failed checkpoints"]++
		}
	case "restart":
		r.newOwner()
		out = append(out, r.scopes())
	default:
		r.t.Fatalf("unknown step %q", step)
	}
	if len(r.submitted) > 0 {
		line := "submitted"
		for _, id := range r.submitted {
			line += fmt.Sprintf(" %d", id)
		}
		out = append(out, line)
	}
	return out
}

type sequenceWatermark struct {
	sequenceShard
	key tasks.Key
}

func (s *sequenceWatermark) GetQueueExclusiveHighReadWatermark(tasks.Category) tasks.Key {
	return s.key
}

type sequenceGenerator struct {
	*sequenceRig
	random *rand.Rand
	out    bytes.Buffer
	nextID int64
	now    int64
	// The number of times each task was delivered and whether an owner finished it.
	finished map[int64]bool
	owners   map[int64]int
	owner    int
}

func (g *sequenceGenerator) step(format string, args ...any) {
	step := fmt.Sprintf(format, args...)
	fmt.Fprintf(&g.out, "> %s\n", step)
	for _, line := range g.apply(step) {
		fmt.Fprintln(&g.out, line)
	}
	if strings.HasPrefix(step, "read") {
		for _, id := range g.submitted {
			if last, ok := g.owners[id]; ok && last != g.owner {
				g.stats["redeliveries"]++
				if g.finished[id] {
					g.stats["redeliveries of finished tasks"]++
				}
			}
			g.owners[id] = g.owner
		}
	}
}

func (g *sequenceGenerator) add() {
	workflow := definition.NewWorkflowKey(
		sequenceNamespaces[g.random.Intn(len(sequenceNamespaces))], "workflow", "run",
	)
	var task tasks.Task
	if g.category.Type() == tasks.CategoryTypeScheduled {
		// The shard never adds timers below the watermark, which is the clock at most.
		fire := time.UnixMilli(g.now + g.random.Int63n(20)).UTC()
		task = &tasks.UserTimerTask{
			WorkflowKey: workflow, VisibilityTimestamp: fire, TaskID: g.nextID, EventID: 5,
		}
	} else {
		task = &tasks.ActivityTask{
			WorkflowKey: workflow, VisibilityTimestamp: time.UnixMilli(g.now).UTC(), TaskID: g.nextID,
			TaskQueue: "queue", ScheduledEventID: 5, Version: 1,
		}
	}
	g.finished[g.nextID] = false
	// IDs have gaps.
	g.nextID += 1 + g.random.Int63n(3)
	blob, err := serialization.NewSerializer().SerializeTask(task)
	if err != nil {
		g.t.Fatal(err)
	}
	g.step("add %s", hex.EncodeToString(blob.Data))
}

func (g *sequenceGenerator) advance(millis int64) {
	g.now += millis
	g.step("clock %d", g.now)
}

func (g *sequenceGenerator) newRange() {
	if g.category.Type() == tasks.CategoryTypeScheduled {
		g.step("range %d:0", g.now)
	} else {
		g.step("range 0:%d", g.nextID)
	}
}

func (g *sequenceGenerator) pending() []int64 {
	var ids []int64
	for id, e := range g.delivered {
		if e.State() == ctasks.TaskStatePending {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func (g *sequenceGenerator) run(id int64, result string) {
	g.step("run %d %s", id, result)
	if result == "ok" {
		g.finished[id] = true
	} else {
		g.stats["retries"]++
	}
}

func (g *sequenceGenerator) checkpoint(result string) {
	g.step("checkpoint %s", result)
	// Go's reader forgets where it was if a checkpoint removes the slice it reads. A new range, which
	// comes at the next poll at the latest, lets it find the next one.
	g.newRange()
}

func (g *sequenceGenerator) randomStep() {
	switch n := g.random.Intn(100); {
	case n < 25:
		for range 1 + g.random.Intn(4) {
			g.add()
		}
	case n < 38:
		if g.random.Intn(8) == 0 {
			// The next range starts a new slice.
			g.advance((6 * time.Minute).Milliseconds())
		} else {
			g.advance(1 + g.random.Int63n(15))
		}
		g.newRange()
	case n < 60:
		fail := 0
		if g.random.Intn(4) == 0 {
			fail = 1 + g.random.Intn(3)
		}
		g.step("read %d", fail)
	case n < 82:
		if ids := g.pending(); len(ids) > 0 {
			result := "ok"
			if g.random.Intn(4) == 0 {
				result = "retry"
			}
			g.run(ids[g.random.Intn(len(ids))], result)
		}
	case n < 94:
		g.checkpoint([]string{"ok", "ok", "ok", "undeleted", "unsaved"}[g.random.Intn(5)])
	default:
		g.step("restart")
		g.owner++
		g.stats["restarts"]++
	}
}

// The last owner finishes everything.
func (g *sequenceGenerator) drain() {
	g.advance(1000)
	g.newRange()
	for range 1000 {
		g.step("read 0")
		for _, id := range g.pending() {
			g.run(id, "ok")
		}
		g.checkpoint("ok")
		if len(g.rows) == 0 {
			break
		}
	}
	if len(g.rows) != 0 {
		g.t.Fatalf("%d tasks are left in the table", len(g.rows))
	}
	for id, finished := range g.finished {
		if !finished {
			g.t.Fatalf("task %d was deleted but never finished", id)
		}
	}
}

// Use the queue's real retry policies for the bounds, then replay fixed
// in-range delays so the ordering check never depends on a random draw.
func TestCloseCheckpointWindow(t *testing.T) {
	config := dynamicconfig.NewNoopCollection()
	interval := dynamicconfig.TransferProcessorUpdateAckInterval.Get(config)()
	jitter := dynamicconfig.TransferProcessorUpdateAckIntervalJitterCoefficient.Get(config)()
	if interval != 30*time.Second || jitter != 0.15 {
		t.Fatalf("transfer checkpoint defaults changed: %v %v", interval, jitter)
	}
	checkpoint := createCheckpointRetryPolicy()
	for i, ms := range []time.Duration{100, 200, 400, 800, 1600, 3200, 5000, 5000} {
		base := ms * time.Millisecond
		if got := checkpoint.ComputeNextDelay(0, i+1, nil); got < base*4/5 || got >= base {
			t.Fatalf("checkpoint retry %d: %v", i+1, got)
		}
	}
	dependency := common.CreateDependencyTaskNotCompletedReschedulePolicy()
	closeTask := &tasks.CloseExecutionTask{TaskID: 1}
	var replay strings.Builder
	for _, at := range []time.Duration{30 * time.Second, 34 * time.Second} {
		var elapsed time.Duration
		for attempt := 2; attempt <= 6; attempt++ {
			base := 3 * time.Second
			for n := 1; n < attempt; n++ {
				base = base * 3 / 2
			}
			if got := dependency.ComputeNextDelay(0, attempt, nil); got < base*4/5 || got >= base {
				t.Fatalf("dependency attempt %d: %v", attempt, got)
			}
			elapsed += base * 9 / 10
			high := int64(1)
			if elapsed >= at {
				high = 2
			}
			state := &persistencespb.QueueState{ExclusiveReaderHighWatermark: ToPersistenceTaskKey(tasks.NewImmediateKey(high))}
			acked := IsTaskAcked(closeTask, state)
			fmt.Fprintf(&replay, "%d %d %d %t\n", attempt, elapsed, high, acked)
			if acked {
				break
			}
		}
		if (elapsed <= 45*time.Second) != (at == 30*time.Second) {
			t.Fatalf("checkpoint %v, first eligible retry %v", at, elapsed)
		}
	}
	if err := os.WriteFile(os.Getenv("CLOSE_REPLAY"), []byte(replay.String()), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointSequences(t *testing.T) {
	dir := os.Getenv("QUEUE_SEQUENCES")
	if dir == "" {
		t.Skip("requires queue-checkpoints.yml")
	}
	count := int(parseInt(t, os.Getenv("QUEUE_SEQUENCE_COUNT")))
	switch mode := os.Getenv("QUEUE_SEQUENCE_MODE"); mode {
	case "generate":
		generateSequences(t, dir, count)
	case "verify":
		verifySequences(t, dir, count)
	default:
		t.Fatalf("unknown mode %q", mode)
	}
}

func generateSequences(t *testing.T, dir string, count int) {
	stats := make(map[string]int)
	for seed := range count {
		random := rand.New(rand.NewSource(int64(seed)))
		category := []string{"transfer", "timer"}[seed%2]
		start := fmt.Sprintf(
			"%s %d %d %d %d %t", category, 1+random.Intn(5), 3+random.Intn(10),
			[]int{0, 2, 3, 5}[random.Intn(4)], random.Intn(4), random.Intn(2) == 0,
		)
		g := &sequenceGenerator{
			sequenceRig: newSequenceRig(t, gomock.NewController(t), strings.Split(start, " ")),
			random:      random,
			nextID:      1,
			now:         sequenceStartMillis,
			finished:    make(map[int64]bool),
			owners:      make(map[int64]int),
		}
		fmt.Fprintf(&g.out, "> start %s\n", start)
		g.advance(0)
		for range sequenceSteps {
			g.randomStep()
		}
		g.drain()
		g.close()
		if err := os.WriteFile(sequencePath(dir, seed, "go"), g.out.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		for name, n := range g.stats {
			stats[name] += n
		}
	}
	for _, name := range []string{
		"restarts", "redeliveries", "redeliveries of finished tasks", "retries", "failed pages",
		"empty pages", "partial pages", "failed checkpoints", "narrowed scopes",
	} {
		t.Logf("%s: %d", name, stats[name])
		if stats[name] < count/10 {
			t.Errorf("the sequences do not cover %s", name)
		}
	}
}

func (r *sequenceRig) close() {
	if r.stop != nil {
		r.stop()
		r.stop = nil
	}
}

func sequencePath(dir string, seed int, extension string) string {
	return filepath.Join(dir, fmt.Sprintf("%04d.%s", seed, extension))
}

func verifySequences(t *testing.T, dir string, count int) {
	restarts := 0
	for seed := range count {
		data, err := os.ReadFile(sequencePath(dir, seed, "rust"))
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
		start, ok := strings.CutPrefix(lines[0], "> start ")
		if !ok {
			t.Fatalf("sequence %d starts with %q", seed, lines[0])
		}
		r := newSequenceRig(t, gomock.NewController(t), strings.Split(start, " "))
		for i := 1; i < len(lines); {
			step := strings.TrimPrefix(lines[i], "> ")
			var want []string
			var stored *persistencespb.QueueState
			for i++; i < len(lines) && !strings.HasPrefix(lines[i], "> "); i++ {
				blob, ok := strings.CutPrefix(lines[i], "blob ")
				if !ok {
					want = append(want, lines[i])
					continue
				}
				data, err := hex.DecodeString(blob)
				if err != nil {
					t.Fatal(err)
				}
				stored = &persistencespb.QueueState{}
				if err := proto.Unmarshal(data, stored); err != nil {
					t.Fatal(err)
				}
			}
			if step == "restart" {
				restarts++
			}
			got := slices.DeleteFunc(r.apply(step), func(line string) bool {
				return strings.HasPrefix(line, "blob ")
			})
			if !slices.Equal(got, want) {
				t.Fatalf("sequence %d, line %d, %s: Go has %q, Rust has %q", seed, i, step, got, want)
			}
			if stored != nil {
				r.durable = stored
			}
		}
		r.close()
	}
	t.Logf("%d sequences match, with %d restarts from the state that Rust stored", count, restarts)
}

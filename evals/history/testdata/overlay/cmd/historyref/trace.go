package main

import (
	"cmp"
	"maps"
	"slices"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/protobuf/proto"
)

// testCase is one line of the output. Messages are encoded protobuf, null if absent.
type testCase struct {
	Seed       int64
	Start      int64 // ns
	Random     float64
	Settings   map[string]int64
	Namespaces []namespaceDetail // the first is the one of the run
	WorkflowID string
	RunID      string
	Steps      []*step
}

type namespaceDetail struct {
	Detail []byte
	Global bool
}

// step is a call of mutable state, with everything that can be observed right after it.
type step struct {
	Op  string
	Now int64
	I   []int64
	S   []string
	M   [][]byte

	Error  *failure
	Event  []byte
	Result int64

	Next   int64
	Size   int64
	Clock  int64
	Closed *closed
}

type failure struct {
	Code    int
	Message string
}

// closed is what a transaction writes.
type closed struct {
	Info      []byte
	State     []byte
	Next      int64
	Condition int64
	Version   int64
	Checksum  []byte

	Activities map[int64][]byte
	Timers     map[string][]byte
	Children   map[int64][]byte
	Cancels    map[int64][]byte
	Signals    map[int64][]byte
	Requested  []string

	DeletedActivities []int64
	DeletedTimers     []string
	DeletedChildren   []int64
	DeletedCancels    []int64
	DeletedSignals    []int64
	DeletedRequested  []string

	Buffered      [][]byte
	ClearBuffered bool

	Tasks        []task
	DeletedTasks []taskKey
	Batches      []batch

	HistorySize int64  // of the batches
	Record      []byte // the whole state after the write
	Expected    []int64
}

type task struct {
	Category int
	Blob     []byte // before the shard assigns an ID
	ID       int64  // assigned by the shard
	Sec      int64
	Nanos    int64
}

type taskKey struct {
	Category int
	ID       int64
	Sec      int64
	Nanos    int64
}

type batch struct {
	NamespaceID string
	WorkflowID  string
	RunID       string
	Token       []byte
	Previous    int64
	Transaction int64
	Events      [][]byte
}

func encode(message proto.Message) []byte {
	if message == nil || !message.ProtoReflect().IsValid() {
		return nil
	}
	data, err := proto.Marshal(message)
	must(err)
	if data == nil {
		data = []byte{}
	}
	return data
}

func encodeAll[M proto.Message](messages []M) [][]byte {
	result := make([][]byte, 0, len(messages))
	for _, message := range messages {
		result = append(result, encode(message))
	}
	return result
}

func encodeMap[K comparable, M proto.Message](messages map[K]M) map[K][]byte {
	result := make(map[K][]byte, len(messages))
	for key, message := range messages {
		result[key] = encode(message)
	}
	return result
}

func sortedKeys[K cmp.Ordered, V any](m map[K]V) []K {
	return slices.Sorted(maps.Keys(m))
}

func describe(err error) *failure {
	if err == nil {
		return nil
	}
	status := serviceerror.ToStatus(err)
	return &failure{Code: int(status.Code()), Message: status.Message()}
}

func categories[V any](m map[tasks.Category]V) []tasks.Category {
	return slices.SortedFunc(maps.Keys(m), func(a, b tasks.Category) int {
		return cmp.Compare(a.ID(), b.ID())
	})
}

func fromMutation(m *persistence.WorkflowMutation) *closed {
	c := &closed{
		Info:      encode(m.ExecutionInfo),
		State:     encode(m.ExecutionState),
		Next:      m.NextEventID,
		Condition: m.Condition,
		Version:   m.DBRecordVersion,
		Checksum:  encode(m.Checksum),

		Activities: encodeMap(m.UpsertActivityInfos),
		Timers:     encodeMap(m.UpsertTimerInfos),
		Children:   encodeMap(m.UpsertChildExecutionInfos),
		Cancels:    encodeMap(m.UpsertRequestCancelInfos),
		Signals:    encodeMap(m.UpsertSignalInfos),
		Requested:  sortedKeys(m.UpsertSignalRequestedIDs),

		DeletedActivities: sortedKeys(m.DeleteActivityInfos),
		DeletedTimers:     sortedKeys(m.DeleteTimerInfos),
		DeletedChildren:   sortedKeys(m.DeleteChildExecutionInfos),
		DeletedCancels:    sortedKeys(m.DeleteRequestCancelInfos),
		DeletedSignals:    sortedKeys(m.DeleteSignalInfos),
		DeletedRequested:  sortedKeys(m.DeleteSignalRequestedIDs),

		Buffered:      encodeAll(m.NewBufferedEvents),
		ClearBuffered: m.ClearBufferedEvents,
	}
	for _, category := range categories(m.BestEffortDeleteTasks) {
		for _, key := range m.BestEffortDeleteTasks[category] {
			c.DeletedTasks = append(c.DeletedTasks, taskKey{
				Category: category.ID(),
				ID:       key.TaskID,
				Sec:      key.FireTime.Unix(),
				Nanos:    int64(key.FireTime.Nanosecond()),
			})
		}
	}
	return c
}

func fromSnapshot(m *persistence.WorkflowSnapshot) *closed {
	return &closed{
		Info:      encode(m.ExecutionInfo),
		State:     encode(m.ExecutionState),
		Next:      m.NextEventID,
		Condition: m.Condition,
		Version:   m.DBRecordVersion,
		Checksum:  encode(m.Checksum),

		Activities: encodeMap(m.ActivityInfos),
		Timers:     encodeMap(m.TimerInfos),
		Children:   encodeMap(m.ChildExecutionInfos),
		Cancels:    encodeMap(m.RequestCancelInfos),
		Signals:    encodeMap(m.SignalInfos),
		Requested:  sortedKeys(m.SignalRequestedIDs),
	}
}

var serializer = serialization.NewSerializer()

// assignTasks records the tasks and gives them keys, like the shard before a write.
func (g *generator) assignTasks(c *closed, created map[tasks.Category][]tasks.Task) {
	for _, category := range categories(created) {
		for _, t := range created[category] {
			blob, err := serializer.SerializeTask(t)
			must(err)
			id, _ := g.world.shard.GenerateTaskID()
			t.SetTaskID(id)
			if category.Type() == tasks.CategoryTypeImmediate {
				t.SetVisibilityTime(g.world.time.Now())
			}
			time := t.GetVisibilityTime()
			c.Tasks = append(c.Tasks, task{
				Category: category.ID(),
				Blob:     blob.Data,
				ID:       id,
				Sec:      time.Unix(),
				Nanos:    int64(time.Nanosecond()),
			})
		}
	}
}

func (g *generator) recordBatches(c *closed, batches []*persistence.WorkflowEvents) {
	for _, b := range batches {
		c.Batches = append(c.Batches, batch{
			NamespaceID: b.NamespaceID,
			WorkflowID:  b.WorkflowID,
			RunID:       b.RunID,
			Token:       b.BranchToken,
			Previous:    b.PrevTxnID,
			Transaction: b.TxnID,
			Events:      encodeAll(b.Events),
		})
		c.HistorySize += int64(proto.Size(&historypb.History{Events: b.Events}))
		for _, event := range b.Events {
			g.world.events[eventID{b.RunID, event.EventId}] = proto.Clone(event).(*historypb.HistoryEvent)
		}
	}
}

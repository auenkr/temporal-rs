package historyqueues

import (
	_ "embed"
	"fmt"
	"strings"
	"testing"

	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/tasks"
)

//go:embed ack.txt
var ackCases string

type checkpointTask struct {
	tasks.Task
	id int64
}

func (t checkpointTask) GetKey() tasks.Key { return tasks.NewImmediateKey(t.id) }

func TestCheckpointAcknowledgements(t *testing.T) {
	reader := func(min, max int64) *pb.QueueReaderState {
		return &pb.QueueReaderState{Scopes: []*pb.QueueSliceScope{{
			Range:     queues.ToPersistenceRange(queues.NewRange(tasks.NewImmediateKey(min), tasks.NewImmediateKey(max))),
			Predicate: queues.ToPersistenceUniversalPredicate(nil),
		}}}
	}
	state := &pb.QueueState{
		ReaderStates:                 map[int64]*pb.QueueReaderState{0: reader(2, 4), 7: reader(6, 7)},
		ExclusiveReaderHighWatermark: queues.ToPersistenceTaskKey(tasks.NewImmediateKey(9)),
	}
	for _, line := range strings.Split(strings.TrimSpace(ackCases), "\n") {
		var id int64
		var want bool
		if _, err := fmt.Sscan(line, &id, &want); err != nil {
			t.Fatal(err)
		}
		if got := queues.IsTaskAcked(checkpointTask{id: id}, state); got != want {
			t.Errorf("task %d got %t, want %t", id, got, want)
		}
	}
}

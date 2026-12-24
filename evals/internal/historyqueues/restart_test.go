package historyqueues

import (
	"os"
	"path/filepath"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/tasks"
)

func TestRestartRows(t *testing.T) {
	dir := os.Getenv("QUEUE_ROWS")
	if dir == "" {
		t.Skip("requires queue-checkpoints.yml")
	}
	owner := os.Getenv("QUEUE_OWNER")
	read := func(name string) *commonpb.DataBlob {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return &commonpb.DataBlob{Data: data, EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	}
	write := func(name string, blob *commonpb.DataBlob, err error) {
		if err != nil {
			t.Fatal(err)
		}
		if blob.EncodingType != enumspb.ENCODING_TYPE_PROTO3 {
			t.Fatal("expected Proto3")
		}
		if err := os.WriteFile(filepath.Join(dir, name), blob.Data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	codec := serialization.NewSerializer()
	shard, err := codec.ShardInfoFromBlob(read("shard.pb"))
	if err != nil {
		t.Fatal(err)
	}
	if shard.Owner != owner || shard.ShardId != 1 {
		t.Fatalf("unexpected shard %d owner %q", shard.ShardId, shard.Owner)
	}
	state := shard.QueueStates[tasks.CategoryIDTransfer]
	if state == nil {
		t.Fatal("no transfer queue state")
	}
	for _, name := range []string{"first.pb", "second.pb"} {
		task, err := codec.DeserializeTask(tasks.CategoryTransfer, read(name))
		if err != nil {
			t.Fatal(err)
		}
		want := name == "first.pb" || owner != "initial"
		if got := queues.IsTaskAcked(task, state); got != want {
			t.Fatalf("%s task %d acked=%v, want %v", owner, task.GetTaskID(), got, want)
		}
		t.Logf("%s range %d task %d acked=%v", owner, shard.RangeId, task.GetTaskID(), want)
		blob, err := codec.SerializeTask(task)
		write(name, blob, err)
	}
	shard.QueueStates[tasks.CategoryIDTransfer] = queues.ToPersistenceQueueState(queues.FromPersistenceQueueState(state), owner != "initial")
	blob, err := codec.ShardInfoToBlob(shard)
	write("shard.pb", blob, err)
}

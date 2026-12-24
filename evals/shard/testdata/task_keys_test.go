// Overlay onto the pinned Go shard package to exercise its private taskKeyManager.
package shard

import (
	"encoding/json"
	"math/rand"
	"os"
	"testing"
	"time"

	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
)

func TestRustShardTaskKeys(t *testing.T) {
	out, err := os.Create(os.Getenv("SHARD_VECTORS"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	encoder := json.NewEncoder(out)
	config := tests.NewDynamicConfig()
	config.RangeSizeBits = 20
	config.TimerProcessorMaxTimeShift = func() time.Duration { return time.Second }
	clock := clock.NewEventTimeSource()
	manager := newTaskKeyManager(tasks.NewDefaultTaskCategoryRegistry(), clock, config, log.NewNoopLogger(), nil)
	manager.setRangeID(7)
	rng := rand.New(rand.NewSource(57))
	now := time.Unix(1_750_000_000, 0)
	for i := range 10_000 {
		now = now.Add(time.Duration(rng.Int63n(200_000_000) - 50_000_000))
		clock.Update(now)
		requested := now.Add(time.Duration(rng.Int63n(4_000_000_000) - 2_000_000_000))
		category := tasks.CategoryTransfer
		timer := int64(i % 2)
		if timer == 1 {
			category = tasks.CategoryTimer
		}
		task := tasks.NewFakeTask(tests.WorkflowKey, category, requested)
		complete, err := manager.setAndTrackTaskKeys(map[tasks.Category][]tasks.Task{category: {task}})
		if err != nil {
			t.Fatal(err)
		}
		watermark := func() int64 {
			key := manager.getExclusiveReaderHighWatermark(category)
			if timer == 1 {
				return key.FireTime.UnixNano()
			}
			return key.TaskID
		}
		pending := watermark()
		complete(nil)
		row := []int64{now.UnixNano(), requested.UnixNano(), timer, task.GetTaskID(), task.GetVisibilityTime().UnixNano(), pending, watermark()}
		if err := encoder.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
}

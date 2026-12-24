package matching

import (
	"math"
	"time"

	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Overlaid on the pinned matching package by reference/generate.sh.
func (g generator) statsSplit(emit func(string, any, any)) {
	pct := []float32{0, 100, 50, g.Float32() * 100}[g.IntN(4)]
	input := &taskqueuepb.TaskQueueStats{
		ApproximateBacklogCount: g.Int64N(101),
		ApproximateBacklogAge:   durationpb.New(3 * time.Second),
		TasksAddRate:            g.Float32() * 100,
		TasksDispatchRate:       g.Float32() * 100,
		RateLimitingActive:      true,
	}
	fields := func(s *taskqueuepb.TaskQueueStats) []any {
		return []any{s.ApproximateBacklogCount, s.ApproximateBacklogAge.Seconds,
			math.Float32bits(s.TasksAddRate), math.Float32bits(s.TasksDispatchRate), s.RateLimitingActive}
	}
	current, ramp := splitTaskQueueStatsByRampPercentage(input, pct)
	emit("stats_split", []any{math.Float32bits(pct), fields(input)}, []any{fields(current), fields(ramp)})
}

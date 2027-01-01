package scenarios

import (
	"context"
	"fmt"
	"maps"
	"time"

	"go.temporal.io/sdk/client"
)

// Pinned Go counter.DefaultCounterParams.MapLimit. The 101st distinct
// write is assigned by the exact map, then triggers sketch migration.
const counterLimit = 100

type counterEviction struct {
	load     bool
	cold     bool
	victim   string
	overload bool
	late     *lateOverload
	lastHot  int64
	departed map[string]int64
	retained string
	evicted  string
}

func (b *reconnectBatch) initialCount() int {
	if b.fair != nil && b.fair.eviction != nil {
		return counterLimit + 1
	}
	return batchTasks
}

func (b *reconnectBatch) refillCount() int {
	if b.fair != nil && b.fair.eviction != nil {
		if b.fair.eviction.cold {
			if b.fair.eviction.late != nil {
				return 2 + hotExtra
			}
			return 4 + hotExtra
		}
		return 4 // leave a single last receipt after concurrent waves
	}
	return refillTasks
}

func (e *counterEviction) key(index int) string {
	if index < counterLimit {
		if e.victim == "tie-036" {
			index = (index + 37) % counterLimit
		}
		return fmt.Sprintf("tie-%03d", index)
	}
	if e.late != nil && index >= probeEnd-2 {
		switch index {
		case lateStart:
			return e.evicted
		case lateStart + 1:
			return "fresh"
		}
		return "promoted"
	}
	if e.victim != "" && index >= probeEnd {
		return "promoted"
	}
	if e.load {
		return []string{"promoted", "amber", "blue", "cyan", "amber"}[index-counterLimit]
	}
	if e.cold && index >= counterLimit+3 {
		if index < counterLimit+3+hotExtra {
			return "promoted"
		}
		index -= hotExtra
	}
	return []string{"promoted", e.retained, "promoted", e.evicted, "fresh"}[index-counterLimit]
}

// Ensure all tied keys were allocated before promotion, and serialize the
// four probe writes. SDK submission order alone cannot establish either.
func (b *reconnectBatch) waitForEvictionWrite(ctx context.Context, id string) error {
	return eventually(ctx, 10*time.Second, func() error {
		count, err := chainSQL(ctx, b.queue, `SELECT count(*) FROM tasks_v2 WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0;`)
		if err != nil {
			return err
		}
		if count != fmt.Sprint(len(b.runs)) {
			return fmt.Errorf("waiting for fair write %s: rows=%s want=%d", dispatchKey(id), count, len(b.runs))
		}
		return nil
	})
}

func (e *counterEviction) verify(phase string, entries int, got, allocated map[string]int64, ack cleanupLevel) error {
	if e.load {
		if entries != counterLimit || len(got) != counterLimit || ack != (cleanupLevel{}) {
			return fmt.Errorf("%s invalid sketch checkpoint %d/%d ack=%v", phase, entries, len(got), ack)
		}
		for i, key := range []string{"amber", "blue", "cyan"} {
			target := int64(32768 * (1000 >> i))
			if got[key] < target*95/100 || got[key] > target*105/100 {
				return fmt.Errorf("%s weighted sketch %s pass=%d target=%d", phase, key, got[key], target)
			}
		}
		if phase == "departed" {
			e.departed = maps.Clone(got)
		} else if !maps.Equal(got, e.departed) {
			return fmt.Errorf("%s changed the persisted sketch counters", phase)
		}
		return nil
	}
	if entries != counterLimit || len(got) != counterLimit || len(allocated) != counterLimit+1 || got["promoted"] != 2000 || ack != (cleanupLevel{}) {
		return fmt.Errorf("%s invalid top keys: entries=%d distinct=%d allocated=%d promoted=%d ack=%v", phase, entries, len(got), len(allocated), got["promoted"], ack)
	}
	for key, pass := range got {
		if pass <= 0 || allocated[key] != pass {
			return fmt.Errorf("%s unknown or stale counter %s=%d", phase, key, pass)
		}
	}
	if phase == "departed" {
		e.departed = maps.Clone(got)
		// Any of the 100 minima is a valid victim. Probe the actual omitted
		// key against one other key of the same weight and previous pass.
		for i := range counterLimit {
			key := e.key(i)
			if got[key] == 0 {
				e.evicted = key
			} else if e.retained == "" {
				e.retained = key
			}
		}
	} else if !maps.Equal(got, e.departed) {
		return fmt.Errorf("%s changed the persisted counter set", phase)
	}
	if e.victim != "" && e.evicted != e.victim {
		return fmt.Errorf("%s evicted %s instead of unique minimum %s", phase, e.evicted, e.victim)
	}
	fmt.Printf("eviction phase=%s retained=%s evicted=%s promoted=%d\n", phase, e.retained, e.evicted, got["promoted"])
	return nil
}

func (f *fairCleanup) checkEvictionPasses(order []client.WorkflowRun, pending map[string]client.WorkflowRun) error {
	for i, run := range order[:counterLimit+1] {
		key, level := f.keys[run.GetID()], f.levels[run.GetID()]
		if e := f.eviction; e.victim != "" && i < counterLimit && (key == e.victim) != (e.key(i) == e.victim) {
			return fmt.Errorf("unexpected victim allocation at %d: %s", i, key)
		}
		if i < counterLimit && (key == "promoted" || level.pass != int64(1000/f.weight(key))) || i == counterLimit && (key != "promoted" || level.pass != 2000) {
			return fmt.Errorf("unexpected initial counter %s level=%v index=%d", key, level, i)
		}
	}
	if len(order) == counterLimit+1 {
		return nil
	}
	// Twenty completed tied rows give a pass floor of 1000. The retained
	// keys advance by their stride. The evicted key starts at the floor.
	if f.eviction.cold {
		return f.checkColdPasses(order[counterLimit+1:], pending)
	}
	var passes [4]int64
	for i, run := range order[counterLimit+1:] {
		id := run.GetID()
		if pending[id] == nil || f.keys[id] != f.eviction.key(counterLimit+1+i) {
			return fmt.Errorf("unexpected eviction probe %d key=%q", i, f.keys[id])
		}
		passes[i] = f.levels[id].pass
	}
	if f.eviction.load {
		for i, key := range []string{"amber", "blue", "cyan"} {
			if passes[i] != f.restored[key]+(1000>>i) {
				return fmt.Errorf("restored sketch %s pass=%d previous=%d", key, passes[i], f.restored[key])
			}
		}
		// The third refill drives the replacement's counter. Observe the
		// resulting pass with one more real workflow on the same key.
		delta := passes[3] - passes[0] - 1000
		const target = 32768 * 1000
		if delta < target*95/100 || delta > target*105/100 {
			return fmt.Errorf("replacement sketch growth outside pass budget: %d", delta)
		}
		fmt.Printf("sketch SQL restored=%v post_load=%d\n", passes[:3], passes[3])
		return nil
	}
	if passes[0] != 2000 || passes[1] != 4000 || passes[2] != 1000 {
		return fmt.Errorf("unexpected retained, promoted and evicted passes %v", passes)
	}
	// The missing key overflowed the map without displacing a tied minimum.
	// Go hybrid.go seeds the sketch from the retained heap. A fresh key's
	// minimum can only be 0 or a seeded pass (1000, 2000, 4000), plus stride.
	switch passes[3] {
	case 1000, 2000, 3000, 5000:
	default:
		return fmt.Errorf("impossible fresh sketch pass %d", passes[3])
	}
	fmt.Printf("eviction passes retained=%d promoted=%d evicted=%d fresh=%d\n", passes[0], passes[1], passes[2], passes[3])
	return nil
}

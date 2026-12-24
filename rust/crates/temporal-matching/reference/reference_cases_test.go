package matching

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/number"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/service/matching/simplelimiter"
)

// TestReferenceCases writes inputs and the results of this package for tests/reference.rs, which
// checks that the Rust port gives the same ones. It is overlaid on the pinned server and never
// part of it. Floats are passed as their bits, because JSON has no NaN.
func TestReferenceCases(t *testing.T) {
	seed, err := strconv.ParseUint(os.Getenv("REFERENCE_SEED"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Create(os.Getenv("REFERENCE_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	encoder := json.NewEncoder(file)
	emit := func(kind string, in, out any) {
		if err := encoder.Encode(map[string]any{"kind": kind, "in": in, "out": out}); err != nil {
			t.Fatal(err)
		}
	}
	g := generator{rand.New(rand.NewPCG(seed, 0))}

	for range 10_000 {
		g.queueName(emit)
		id := g.text(12)
		emit("build_id_hash", id, hashBuildId(id))
		g.ramp(emit)
		g.compact8(emit)
		g.weight(emit)
		level := fairLevel{pass: g.int64(), id: g.int64()}
		next := level.inc()
		emit("next_level", []int64{level.pass, level.id}, []int64{next.pass, next.id})
	}
	for range 2_000 {
		g.limiter(emit)
		g.bits(emit)
		g.statsSplit(emit)
		g.activityPoll(emit)
	}
}

type generator struct{ *rand.Rand }

type emitter = func(kind string, in, out any)

func (g generator) text(maxLen int) string {
	alphabet := []rune("abcXYZ019-_.:/|#=~ \u00e9\u00ff\u65e5\U0001f600")
	out := make([]rune, g.IntN(maxLen+1))
	for i := range out {
		out[i] = alphabet[g.IntN(len(alphabet))]
	}
	return string(out)
}

// int64 returns numbers of all magnitudes, and often ones next to a limit.
func (g generator) int64() int64 {
	switch g.IntN(8) {
	case 0:
		return math.MaxInt64 - g.Int64N(3)
	case 1:
		return math.MinInt64 + g.Int64N(3)
	case 2:
		return g.Int64N(5) - 2
	default:
		return int64(g.Uint64()) >> g.IntN(64)
	}
}

func (g generator) queueName(emit emitter) {
	name, version, buildID := "q"+g.text(10), g.text(10), g.text(10)
	partition := g.IntN(3) * g.IntN(1000)
	p := tqid.UnsafeTaskQueueFamily("ns", name).
		TaskQueue(enumspb.TASK_QUEUE_TYPE_ACTIVITY).NormalPartition(partition)
	form := g.IntN(4)
	var key *PhysicalTaskQueueKey
	switch form {
	case 0:
		key = UnversionedQueueKey(p)
	case 1:
		key = VersionSetQueueKey(p, version)
	case 2:
		key = BuildIdQueueKey(p, buildID)
	default:
		key = DeploymentQueueKey(p, &deploymentpb.Deployment{SeriesName: version, BuildId: buildID})
	}
	emit("queue_name", []any{name, partition, form, version, buildID},
		[]any{key.PersistenceName(), key.IsVersioned(), key.Version().MetricsTagValue()})
}

func (g generator) ramp(emit emitter) {
	// An empty run ID gets a random result.
	runID := "r" + g.text(40)
	if g.IntN(2) == 0 {
		// Short keys take another path through the hash.
		runID = string([]rune("\u00e9x\u00ff")[g.IntN(3):])
	}
	var percentages []uint32
	var rules []*persistencespb.AssignmentRule
	for i := range 1 + g.IntN(4) {
		percentage := g.Float32() * 100
		percentages = append(percentages, math.Float32bits(percentage))
		rules = append(rules, &persistencespb.AssignmentRule{Rule: &taskqueuepb.BuildIdAssignmentRule{
			TargetBuildId: strconv.Itoa(i),
			Ramp: &taskqueuepb.BuildIdAssignmentRule_PercentageRamp{
				PercentageRamp: &taskqueuepb.RampByPercentage{RampPercentage: percentage},
			},
		}})
	}
	emit("ramp", []any{runID, percentages}, FindAssignmentBuildId(rules, runID))
}

func (g generator) compact8(emit emitter) {
	value, previous := g.int64(), uint8(g.UintN(256))
	if g.IntN(2) == 0 {
		// Close to the previous value, where the hysteresis matters.
		decoded := number.DecodeCompact8(previous)
		value = decoded + g.Int64N(decoded/4+64) - decoded/8 - 32
	}
	emit("compact8", []any{value, previous}, []int64{
		int64(number.EncodeCompact8(value)),
		int64(number.UpdateCompact8(value, previous)),
		number.DecodeCompact8(previous),
	})
}

func (g generator) float32() float32 {
	switch g.IntN(8) {
	case 0:
		return float32(math.NaN())
	case 1:
		return float32(math.Inf(1 - 2*g.IntN(2)))
	case 2:
		return 0
	case 3:
		return -g.Float32()
	default:
		return float32(math.Pow(10, g.Float64()*24-12))
	}
}

func (g generator) weight(emit emitter) {
	weight := g.float32()
	effective := getEffectiveWeight(nil, &commonpb.Priority{FairnessWeight: weight})
	out := any(math.Float32bits(effective))
	if effective != effective {
		out = "NaN"
	}
	// The stride as in fairTaskWriter.pickPasses.
	emit("weight", math.Float32bits(weight), []any{out, max(1, int64(strideFactor/effective))})
}

func (g generator) limiter(emit emitter) {
	rate := float64(g.float32())
	burst := time.Duration(g.Int64N(int64(2 * time.Minute)))
	by := g.float32()
	params := simplelimiter.MakeParams(rate, burst)
	divided := params.DivideInterval(by)
	out := []int64{
		int64(params.Interval), int64(params.Burst), int64(divided.Interval), int64(divided.Burst),
	}
	extreme := g.IntN(4) == 0
	now := int64(1_800_000_000_000_000_000)
	var ready simplelimiter.Ready
	var steps [][]int64
	for range 20 {
		used := int64(g.IntN(5) - 1)
		if extreme {
			now, used = g.int64(), g.int64()
		} else {
			now += g.Int64N(int64(time.Second))
		}
		step := []int64{int64(g.IntN(4)), now, used}
		steps = append(steps, step)
		p := params
		if step[0]&1 == 1 {
			p = divided
		}
		if step[0]&2 == 2 {
			ready = ready.Clip(p, now, used)
		} else {
			ready = ready.Consume(p, now, used)
		}
		out = append(out, int64(ready), int64(ready.Delay(now)), int64(ready.Available(p, now)))
	}
	emit("limiter", []any{math.Float64bits(rate), int64(burst), math.Float32bits(by), steps}, out)
}

func (g generator) bits(emit emitter) {
	var set bitSet
	var steps [][]int32
	out := [][]uint64{}
	for range 20 {
		bit, clear := g.Int32N(200), g.Int32N(2)
		steps = append(steps, []int32{bit, clear})
		if clear == 1 {
			set = set.clear(bit)
		} else {
			set = set.set(bit)
		}
		out = append(out, append([]uint64{uint64(set.len())}, set...))
	}
	emit("bits", steps, out)
}

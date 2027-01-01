package scenarios

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"go.temporal.io/sdk/client"
)

// Real hot writes before the two probes, while the restored map is exact.
const hotExtra = 32

const (
	probeEnd    = counterLimit + 1 + hotExtra + 4
	streamWaves = 24 // hot additions after receipts 24, 28, ..., 116
)

func (b *reconnectBatch) streaming() bool {
	return b.fair != nil && b.fair.eviction != nil && b.fair.eviction.victim != ""
}

func (b *reconnectBatch) hotPerWave() int {
	if b.fair.eviction.overload {
		return batchPollers + 1
	}
	return 1
}

// fairSnapshot has matched every pending ID to a distinct persisted row.
// Completed rows awaiting deletion are excluded from this backlog count.
func (b *reconnectBatch) checkStreamWrite(step, backlog int) error {
	f := b.fair
	width := b.hotPerWave()
	added := step * width
	base := probeEnd
	if f.eviction.late != nil && step <= lateWave {
		base -= 2
	}
	base += b.liveCount()
	if len(b.runs) != base+added || backlog != base-refillAfter+added-step*batchPollers {
		return fmt.Errorf("hot wave %d submitted=%d backlog=%d", step, len(b.runs), backlog)
	}
	if step == 1 {
		f.eviction.lastHot = f.levels[b.runs[base-1].GetID()].id
	}
	// History may enqueue this wave in a different order than submission.
	levels := make([]cleanupLevel, 0, width)
	for _, run := range b.runs[len(b.runs)-width:] {
		if f.keys[run.GetID()] != "promoted" {
			return fmt.Errorf("unexpected non-hot addition at step %d", step)
		}
		levels = append(levels, f.levels[run.GetID()])
	}
	sort.Slice(levels, func(i, j int) bool { return levels[i].id < levels[j].id })
	for i, level := range levels {
		if level.pass != int64(2000*(hotExtra+2+added-width+i+1)) || level.id <= f.eviction.lastHot {
			return fmt.Errorf("hot replenishment %d unexpected level %v", step, level)
		}
		f.eviction.lastHot = level.id
	}
	fmt.Printf("hot replenishment step=%d added=%d receipts=%d backlog=%d last=%v\n", step, added, step*batchPollers, backlog, levels[width-1])
	return nil
}

func (f *fairCleanup) checkColdPasses(refill []client.WorkflowRun, pending map[string]client.WorkflowRun) error {
	wantCount := hotExtra + 4
	if f.eviction.late != nil {
		wantCount -= 2
	}
	if len(refill) != wantCount {
		return fmt.Errorf("cold refill size %d", len(refill))
	}
	for i, run := range refill {
		id := run.GetID()
		pass := f.levels[id].pass
		want := int64(2000 * (i + 1)) // retained, then promoted 4000..68000
		switch i {
		case hotExtra + 2:
			want = 1000 // actual omitted key triggers migration
		case hotExtra + 3:
			// Fresh sketch lookup may collide with a seeded counter.
			stride := int64(1000 / f.weight("fresh"))
			switch pass {
			case 1000, 1000 + stride, 2000 + stride, 2000*(hotExtra+2) + stride:
				want = pass
			default:
				return fmt.Errorf("invalid cold sketch pass %d", pass)
			}
		}
		if pending[id] == nil || f.keys[id] != f.eviction.key(counterLimit+1+i) || pass != want {
			return fmt.Errorf("cold refill %d key=%q pass=%d want=%d", i, f.keys[id], pass, want)
		}
	}
	return nil
}

type coldPositions struct {
	inserted int
	hot      int
	pos      [2]int
	left     [2]int
	delayMS  [2]int64
}

func (p *coldPositions) record(b *reconnectBatch, id string, remaining int) {
	n := len(b.runs)
	if n == b.initialCount() {
		return
	}
	if b.fair.keys[id] == "promoted" {
		p.hot++
	}
	start := probeEnd - 2
	late := b.fair.eviction.late
	if late != nil {
		start = lateStart
		if n < start+2 {
			return
		}
		p.inserted = lateReceipts
	}
	for i := range p.pos {
		// The evicted key also has an original task. Match the refill ID.
		if id == b.runs[start+i].GetID() {
			p.pos[i] = n - remaining
			if late != nil {
				p.delayMS[i] = time.Since(late.inserted[i]).Milliseconds()
				fmt.Printf("late receipt probe=%d delay_receipts=%d delay_ms=%d\n", i, p.pos[i]-p.inserted, p.delayMS[i])
			}
			added := n - probeEnd - b.liveCount()
			p.left[i] = hotExtra + 2 + added - p.hot
			fmt.Printf("cold receipt probe=%d key=%s pass=%d position=%d hot_remaining=%d replenished=%d\n", i, b.fair.keys[id], b.fair.levels[id].pass, p.pos[i], p.left[i], added)
		}
	}
}

func (p coldPositions) compare(pair string, extra int) error {
	trial := os.Getenv("MATCHING_RECONNECT_TRIAL")
	path := filepath.Join(os.Getenv("RESULTS"), "cold-control-"+trial+".txt")
	control := p.pos
	controlMS := p.delayMS
	if pair == "go-go" {
		if err := os.WriteFile(path, []byte(fmt.Sprintln(p.pos[0], p.pos[1], p.delayMS[0], p.delayMS[1])), 0644); err != nil {
			return err
		}
	} else {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if _, err := fmt.Sscan(string(data), &control[0], &control[1], &controlMS[0], &controlMS[1]); err != nil {
			return err
		}
	}
	if p.inserted != 0 {
		fmt.Printf("late delay pair=%s trial=%s ms=%v go_ms=%v\n", pair, trial, p.delayMS, controlMS)
	}
	fmt.Printf("cold delivery pair=%s trial=%s evicted_fresh=%v go_control=%v hot=%d\n", pair, trial, p.pos, control, p.hot)
	// Receipt 116 precedes the final replenishment. Require at least one
	// earlier replenishment as well when streaming.
	for i, pos := range p.pos {
		if p.inserted != 0 && (pos <= p.inserted || control[i] <= p.inserted || pos-p.inserted > control[i]-p.inserted+2*batchPollers) {
			return fmt.Errorf("late probe %d delay=%d Go=%d", i, pos-p.inserted, control[i]-p.inserted)
		}
		if p.hot != hotExtra+2+extra || pos <= refillAfter || extra > 0 && pos <= refillAfter+batchPollers || p.left[i] < hotExtra/2 || pos > 116 || pos > control[i]+2*batchPollers {
			return fmt.Errorf("cold delivery outside bound: %v control=%v hot=%d", p.pos, control, p.hot)
		}
	}
	return nil
}

package scenarios

import (
	"fmt"
	"os"
	"path/filepath"

	"go.temporal.io/sdk/client"
)

// Real hot writes before the two probes, while the restored map is exact.
const hotExtra = 32

const (
	probeEnd    = counterLimit + 1 + hotExtra + 4
	streamWaves = 24 // one additional hot workflow after receipts 24, 28, ..., 116
)

func (b *reconnectBatch) streaming() bool {
	return b.fair != nil && b.fair.eviction != nil && b.fair.eviction.victim != ""
}

func (b *reconnectBatch) checkStreamWrite(step int) error {
	f := b.fair
	id := b.runs[probeEnd+step-1].GetID()
	level := f.levels[id]
	if f.keys[id] != "promoted" || level.pass != int64(2000*(hotExtra+2+step)) || level.id <= f.levels[b.runs[probeEnd+step-2].GetID()].id {
		return fmt.Errorf("hot replenishment %d unexpected level %v", step, level)
	}
	fmt.Printf("hot replenishment step=%d level=%v\n", step, level)
	return nil
}

func (f *fairCleanup) checkColdPasses(refill []client.WorkflowRun, pending map[string]client.WorkflowRun) error {
	if len(refill) != hotExtra+4 {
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
			switch pass {
			case 1000, 2000, 3000, 2000*(hotExtra+2) + 1000:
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
	hot  int
	pos  [2]int
	left [2]int
}

func (p *coldPositions) record(b *reconnectBatch, id string, remaining int) {
	n := len(b.runs)
	if n == b.initialCount() {
		return
	}
	if b.fair.keys[id] == "promoted" {
		p.hot++
	}
	for i := range p.pos {
		// The evicted key also has an original task. Match the refill ID.
		if id == b.runs[probeEnd-2+i].GetID() {
			p.pos[i] = n - remaining
			p.left[i] = hotExtra + 2 + (n - probeEnd) - p.hot
			fmt.Printf("cold receipt probe=%d key=%s pass=%d position=%d hot_remaining=%d replenished=%d\n", i, b.fair.keys[id], b.fair.levels[id].pass, p.pos[i], p.left[i], n-probeEnd)
		}
	}
}

func (p coldPositions) compare(pair string, extra int) error {
	trial := os.Getenv("MATCHING_RECONNECT_TRIAL")
	path := filepath.Join(os.Getenv("RESULTS"), "cold-control-"+trial+".txt")
	control := p.pos
	if pair == "go-go" {
		if err := os.WriteFile(path, []byte(fmt.Sprint(p.pos[0], " ", p.pos[1])), 0644); err != nil {
			return err
		}
	} else {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if _, err := fmt.Sscan(string(data), &control[0], &control[1]); err != nil {
			return err
		}
	}
	fmt.Printf("cold delivery pair=%s trial=%s evicted_fresh=%v go_control=%v hot=%d\n", pair, trial, p.pos, control, p.hot)
	// Receipt 116 precedes the final replenishment. Require at least one
	// earlier replenishment as well when streaming.
	for i, pos := range p.pos {
		if p.hot != hotExtra+2+extra || pos <= refillAfter || extra > 0 && pos <= refillAfter+batchPollers || p.left[i] < hotExtra/2 || pos > 116 || pos > control[i]+2*batchPollers {
			return fmt.Errorf("cold delivery outside bound: %v control=%v hot=%d", p.pos, control, p.hot)
		}
	}
	return nil
}

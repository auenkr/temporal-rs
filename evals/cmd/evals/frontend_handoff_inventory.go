package main

import (
	"context"
	"errors"
	"fmt"
	"maps"

	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

// The isolated producer supplies the complete start receipts and the lifetime
// allocation history. Neither fact can be inferred from DescribeWorker.
type handoffInventory struct {
	complete    bool
	allocations map[string]int
	receipts    map[string]map[string]string
	requests    map[string]*wf.ShutdownWorkerRequest
}

var (
	errAmbiguousKey = errors.New("unknown or reused worker generation")
	errInventory    = errors.New("incomplete handoff inventory")
)

func (i handoffInventory) record(g *drainGroup, expected int) error {
	i.allocations[g.key]++
	if i.allocations[g.key] != 1 {
		return errAmbiguousKey
	}
	if len(g.runs) != expected || expected == 0 {
		return errInventory
	}
	runs := make(map[string]string, expected)
	for id, ex := range g.runs {
		runs[id] = ex.GetWorkflowId()
	}
	i.receipts[g.key] = runs
	i.requests[g.key] = proto.CloneOf(g.req)
	return i.check(g)
}

func (i handoffInventory) check(g *drainGroup) error {
	if !i.complete {
		return errInventory
	}
	if g.key == "" || i.allocations[g.key] != 1 {
		return errAmbiguousKey
	}
	r := g.req
	if r == nil || !proto.Equal(i.requests[g.key], r) || r.WorkerInstanceKey != g.key || r.StickyTaskQueue != g.key ||
		r.WorkerHeartbeat.GetWorkerInstanceKey() != g.key || r.TaskQueue != g.q.GetName() || r.Identity != g.identity {
		return errAmbiguousKey
	}
	want := i.receipts[g.key]
	if len(want) == 0 || len(want) != len(g.runs) {
		return errInventory
	}
	for id, workflow := range want {
		ex := g.runs[id]
		if id == "" || workflow == "" || ex.GetRunId() != id || ex.GetWorkflowId() != workflow {
			return errInventory
		}
	}
	return nil
}

// A single explicit submission. Never infer a generation from the display
// identity, and never trust the retry payload independently of the inventory.
func (p handoffProbe) replay(ctx context.Context, g *drainGroup, saved []byte, closed bool, send func(*wf.ShutdownWorkerRequest) error) error {
	if err := p.inventory.check(g); err != nil {
		return err
	}
	var req wf.ShutdownWorkerRequest
	if err := proto.Unmarshal(saved, &req); err != nil {
		return err
	}
	if !proto.Equal(&req, p.inventory.requests[g.key]) {
		return errAmbiguousKey
	}
	s, err := p.read(ctx, g, closed)
	if err != nil {
		return err
	}
	if s.registered {
		return errAmbiguousKey
	}
	return send(&req)
}

func (p handoffProbe) refuseUnsafe(ctx context.Context, old *drainGroup, saved []byte) error {
	sends := 0
	reject := func(probe handoffProbe, g *drainGroup, want error) error {
		if _, err := probe.read(ctx, g, false); !errors.Is(err, want) {
			return fmt.Errorf("unsafe readiness expected %v, got %v", want, err)
		}
		err := probe.replay(ctx, g, saved, false, func(*wf.ShutdownWorkerRequest) error {
			sends++
			return nil
		})
		if !errors.Is(err, want) || sends != 0 {
			return fmt.Errorf("unsafe replay expected %v, sends=%d err=%v", want, sends, err)
		}
		return nil
	}
	unknown := p
	unknown.inventory.complete = false
	if err := reject(unknown, old, errInventory); err != nil {
		return err
	}
	for _, n := range []int{0, 2} {
		ambiguous := p
		ambiguous.inventory.allocations = maps.Clone(p.inventory.allocations)
		ambiguous.inventory.allocations[old.key] = n
		if err := reject(ambiguous, old, errAmbiguousKey); err != nil {
			return err
		}
	}
	partial := *old
	partial.runs = maps.Clone(old.runs)
	for id, ex := range old.runs {
		delete(partial.runs, id)
		if err := reject(p, &partial, errInventory); err != nil {
			return err
		}
		partial.runs[id] = proto.CloneOf(ex)
		partial.runs[id].WorkflowId += "-wrong"
		if err := reject(p, &partial, errInventory); err != nil {
			return err
		}
		break
	}
	wrong := proto.CloneOf(old.req)
	wrong.StickyTaskQueue += "-other"
	wire, err := proto.Marshal(wrong)
	if err != nil {
		return err
	}
	err = p.replay(ctx, old, wire, false, func(*wf.ShutdownWorkerRequest) error {
		sends++
		return nil
	})
	if !errors.Is(err, errAmbiguousKey) || sends != 0 {
		return fmt.Errorf("mismatched request sends=%d err=%v", sends, err)
	}
	fmt.Printf("Handoff refused unknown inventory, missing run, wrong workflow, unknown and reused key, changed sticky name sends=%d\n", sends)
	return nil
}

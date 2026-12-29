package main

import (
	"bytes"
	"fmt"

	history "go.temporal.io/api/history/v1"
	"google.golang.org/protobuf/proto"
)

// Only the two witnessed interrupted transactions may be superseded.
// The ordinary validator still checks every selected event against the SDK.
func splitPair(prior, current, stale, following, witness node, step int) bool {
	if current.First != int64(329+4*(step-1)) || stale.First != current.First ||
		current.Branch != stale.Branch || current.Shard != stale.Shard ||
		stale.Tx != witness.Tx || !bytes.Equal(stale.Data, witness.Data) ||
		current.Tx <= stale.Tx || stale.Tx <= prior.Tx || current.Prev != prior.Tx ||
		stale.Prev != prior.Tx || following.Prev != current.Tx {
		return false
	}
	var a, b history.History
	if proto.Unmarshal(stale.Data, &a) != nil || proto.Unmarshal(current.Data, &b) != nil ||
		len(a.Events) != 2 || len(b.Events) != 2 {
		return false
	}
	signal := a.Events[0].GetWorkflowExecutionSignaledEventAttributes()
	return a.Events[0].EventId == current.First && a.Events[1].EventId == current.First+1 &&
		!proto.Equal(&a, &b) &&
		a.Events[1].GetWorkflowTaskScheduledEventAttributes() != nil &&
		signal.GetSignalName() == fmt.Sprintf("append-%d", step) &&
		proto.Equal(signal, b.Events[0].GetWorkflowExecutionSignaledEventAttributes())
}

func verifySplit(dir string, s *snapshot) error {
	var result []string
	if err := read(dir, "canary-01.result", &result); err != nil {
		return err
	}
	rows := s.Nodes[result[1]]
	var selected []node
	step := 0
	for i, n := range rows {
		if i == 0 || n.First != rows[i-1].First {
			selected = append(selected, n)
			continue
		}
		step++
		if step > 2 || i < 2 || i+1 >= len(rows) {
			return fmt.Errorf("unexpected duplicate node %d", n.First)
		}
		var witness node
		for _, stage := range []string{"inflight", "stopped"} {
			var proof node
			if err := read(dir, fmt.Sprintf("live/canary-%02d-%s-node.json", step, stage), &proof); err != nil {
				return err
			}
			if !splitPair(rows[i-2], rows[i-1], n, rows[i+1], proof, step) {
				return fmt.Errorf("invalid %s node %d prior=%d winner=%d/%d stale=%d/%d following prev=%d witness=%d", stage, n.First,
					rows[i-2].Tx, rows[i-1].Tx, rows[i-1].Prev, n.Tx, n.Prev, rows[i+1].Prev, proof.Tx)
			}
			witness = proof
		}
		for _, field := range []string{"transaction", "payload", "successor"} {
			bad, following := witness, rows[i+1]
			switch field {
			case "transaction":
				bad.Tx++
			case "payload":
				bad.Data = nil
			case "successor":
				following.Prev = n.Tx
			}
			if splitPair(rows[i-2], rows[i-1], n, following, bad, step) {
				return fmt.Errorf("accepted invalid %s", field)
			}
		}
		fmt.Printf("node %d superseded tx=%d selected tx=%d next.prev=%d\n", n.First, n.Tx, rows[i-1].Tx, rows[i+1].Prev)
	}
	if step != 2 {
		return fmt.Errorf("expected two superseded transactions, got %d", step)
	}
	s.Nodes[result[1]] = selected
	fmt.Println("6 split transaction rejection controls passed")
	return nil
}

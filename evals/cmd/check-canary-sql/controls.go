package main

import (
	"encoding/json"
	"fmt"
	"strings"

	enum "go.temporal.io/api/enums/v1"
)

// Corrupt independent in-memory copies only. Require the intended rejection.
func controls(l *ledger, s *snapshot) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	id := s.Executions[0].ID
	cases := []struct {
		name, prefix string
		change       func(*snapshot)
	}{
		{"missing execution", "row counts", func(b *snapshot) { b.Executions = b.Executions[1:] }},
		{"duplicate execution", "execution ", func(b *snapshot) { b.Executions[1] = b.Executions[0] }},
		{"wrong next event", "execution ", func(b *snapshot) { b.Executions[0].Next++ }},
		{"bad state", "execution ", func(b *snapshot) { b.Executions[0].State = nil }},
		{"missing current", "row counts", func(b *snapshot) { b.Current = b.Current[1:] }},
		{"stale predecessor", "current ", func(b *snapshot) {
			for id, r := range l.Runs {
				if r.Status == enum.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW {
					for i, c := range b.Current {
						if c.Workflow == r.Workflow {
							b.Current[i].ID = id
							return
						}
					}
				}
			}
		}},
		{"missing history", "history length ", func(b *snapshot) { delete(b.Nodes, id) }},
		{"wrong branch", "history batch ", func(b *snapshot) { b.Nodes[id][0].Branch = "wrong" }},
		{"history gap", "history batch ", func(b *snapshot) { b.Nodes[id][0].First++ }},
		{"wrong history payload", "history event ", func(b *snapshot) {
			// A decodable History with event ID 1 but no event attributes.
			b.Nodes[id][0].Data = []byte{10, 2, 8, 1}
		}},
		{"missing visibility", "row counts", func(b *snapshot) { b.Visibility = b.Visibility[1:] }},
		{"duplicate visibility", "visibility ", func(b *snapshot) { b.Visibility[1] = b.Visibility[0] }},
		{"open visibility", "visibility ", func(b *snapshot) { b.Visibility[0].Closed = false }},
		{"wrong status", "visibility ", func(b *snapshot) { b.Visibility[0].Status = 0 }},
		{"wrong namespace", "execution ", func(b *snapshot) { b.Namespace = "wrong" }},
	}
	for _, tc := range cases {
		var bad snapshot
		if err := json.Unmarshal(raw, &bad); err != nil {
			return err
		}
		tc.change(&bad)
		if err := validate(l, &bad); err == nil || !strings.HasPrefix(err.Error(), tc.prefix) {
			return fmt.Errorf("control %s got %v", tc.name, err)
		}
		fmt.Println("rejected", tc.name)
	}
	fmt.Printf("%d SQL rejection controls passed\n", len(cases))
	return nil
}

package main

import (
	"encoding/json"
	"fmt"

	api "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/encoding/protojson"
)

// validate already bound the ordered nodes to every SDK iterator event.
func verifyPageBatches(dir string, s *snapshot) error {
	var result []string
	if err := read(dir, "canary-01.result", &result); err != nil {
		return err
	}
	nodes := s.Nodes[result[1]]
	for _, size := range []int{3, 17} {
		var pages [][2]json.RawMessage
		if err := read(dir, fmt.Sprintf("history-pages/%d.json", size), &pages); err != nil {
			return err
		}
		offset, total, largest := 0, 0, 0
		for i, pair := range pages {
			var reply api.GetWorkflowExecutionHistoryResponse
			if err := protojson.Unmarshal(pair[1], &reply); err != nil {
				return err
			}
			events := reply.GetHistory().GetEvents()
			if offset == len(nodes) && len(events) == 0 && i == len(pages)-1 {
				break
			}
			if offset >= len(nodes) || len(events) == 0 || events[0].EventId != nodes[offset].First {
				return fmt.Errorf("page %d starts outside expected node", i+1)
			}
			offset = min(offset+size, len(nodes))
			total += len(events)
			largest = max(largest, len(events))
			if offset < len(nodes) && nodes[offset].First != int64(total+1) {
				return fmt.Errorf("page %d ends outside expected node", i+1)
			}
		}
		if offset != len(nodes) || largest <= size {
			return fmt.Errorf("incomplete batch coverage for size %d", size)
		}
		fmt.Printf("requested=%d nodes=%d events=%d pages=%d largest_page_events=%d\n", size, len(nodes), total, len(pages), largest)
	}
	return nil
}

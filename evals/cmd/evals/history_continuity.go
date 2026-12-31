package main

import (
	"encoding/json"
	"fmt"
	"io"

	history "go.temporal.io/api/history/v1"
	"google.golang.org/protobuf/proto"
)

// Source and Destination are serialized History messages from local reads of
// the same explicit run. An omitted destination needs affirmative NotFound.
type historyPair struct {
	NamespaceID, WorkflowID, RunID string
	SourceNext                     int64
	Source, Destination            []byte
	DestinationNotFound            bool
}

type continuityResult struct {
	NamespaceID, WorkflowID, RunID string
	Missing, Different             [][2]int64
}

func extendRange(ranges [][2]int64, id int64) [][2]int64 {
	if n := len(ranges); n > 0 && ranges[n-1][1]+1 == id {
		ranges[n-1][1] = id
		return ranges
	}
	return append(ranges, [2]int64{id, id})
}

func compareHistoryPair(pair historyPair) (continuityResult, error) {
	result := continuityResult{NamespaceID: pair.NamespaceID, WorkflowID: pair.WorkflowID, RunID: pair.RunID}
	var source, destination history.History
	if pair.NamespaceID == "" || pair.WorkflowID == "" || pair.RunID == "" ||
		proto.Unmarshal(pair.Source, &source) != nil || len(source.Events) == 0 || int64(len(source.Events))+1 != pair.SourceNext {
		return result, fmt.Errorf("missing identity or incomplete source history")
	}
	if pair.DestinationNotFound != (len(pair.Destination) == 0) || proto.Unmarshal(pair.Destination, &destination) != nil ||
		(!pair.DestinationNotFound && len(destination.Events) == 0) {
		return result, fmt.Errorf("missing or invalid destination evidence")
	}
	for i, event := range source.Events {
		if event.GetEventId() != int64(i)+1 {
			return result, fmt.Errorf("source history gap at %d", i+1)
		}
	}
	var previous int64
	for _, event := range destination.Events {
		if event.GetEventId() <= previous || event.GetEventId() >= pair.SourceNext {
			return result, fmt.Errorf("duplicate, reordered or unexpected destination event %d", event.GetEventId())
		}
		previous = event.EventId
	}
	j := 0
	for _, event := range source.Events {
		if j == len(destination.Events) || destination.Events[j].EventId != event.EventId {
			result.Missing = extendRange(result.Missing, event.EventId)
			continue
		}
		if !proto.Equal(event, destination.Events[j]) {
			result.Different = extendRange(result.Different, event.EventId)
		}
		j++
	}
	return result, nil
}

func historyContinuity(in io.Reader, out io.Writer) error {
	var pairs []historyPair
	decoder := json.NewDecoder(in)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&pairs); err != nil || len(pairs) == 0 || decoder.Decode(new(any)) != io.EOF {
		return fmt.Errorf("expected a nonempty array of known runs")
	}
	var results []continuityResult
	seen := make(map[[3]string]bool)
	gaps := 0
	for _, pair := range pairs {
		key := [3]string{pair.NamespaceID, pair.WorkflowID, pair.RunID}
		if seen[key] {
			return fmt.Errorf("duplicate known run %q", pair.RunID)
		}
		seen[key] = true
		result, err := compareHistoryPair(pair)
		if err != nil {
			return fmt.Errorf("run %q: %w", pair.RunID, err)
		}
		if len(result.Missing)+len(result.Different) != 0 {
			gaps++
		}
		results = append(results, result)
	}
	if err := json.NewEncoder(out).Encode(results); err != nil {
		return err
	}
	if gaps != 0 {
		return fmt.Errorf("history continuity failed for %d known runs", gaps)
	}
	return nil
}

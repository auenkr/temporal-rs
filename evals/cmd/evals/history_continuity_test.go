package main

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"

	history "go.temporal.io/api/history/v1"
	"google.golang.org/protobuf/proto"
)

func TestHistoryContinuity(t *testing.T) {
	encode := func(ids ...int64) []byte {
		h := &history.History{}
		for _, id := range ids {
			version := int64(1)
			if id < 0 {
				id, version = -id, 2
			}
			h.Events = append(h.Events, &history.HistoryEvent{EventId: id, Version: version})
		}
		data, err := proto.Marshal(h)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	pair := historyPair{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", SourceNext: 8, Source: encode(1, 2, 3, 4, 5, 6, 7)}
	pair.Destination = pair.Source
	raw, err := json.Marshal([]historyPair{pair})
	var report bytes.Buffer
	if err != nil || historyContinuity(bytes.NewReader(raw), &report) != nil {
		t.Fatalf("matching histories: %s %v", report.String(), err)
	}
	pair.Destination = encode(2, -5, -6)
	got, err := compareHistoryPair(pair)
	if err != nil || !slices.Equal(got.Missing, [][2]int64{{1, 1}, {3, 4}, {7, 7}}) || !slices.Equal(got.Different, [][2]int64{{5, 6}}) {
		t.Fatalf("ranges: %+v %v", got, err)
	}
	for _, bad := range [][]byte{nil, encode(2, 2), encode(2, 1), encode(8)} {
		pair.Destination = bad
		if _, err := compareHistoryPair(pair); err == nil {
			t.Fatalf("invalid destination accepted: %x", bad)
		}
	}
	pair.Destination = pair.Source
	pair.SourceNext++
	if _, err := compareHistoryPair(pair); err == nil {
		t.Fatal("truncated source accepted")
	}
}

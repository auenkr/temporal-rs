package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"strings"
	"testing"

	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestReaderReadiness(t *testing.T) {
	scope := func(id int64) *pb.QueueSliceScope {
		return &pb.QueueSliceScope{
			Range: &pb.QueueSliceRange{
				InclusiveMin: &pb.TaskKey{TaskId: id, FireTime: &timestamppb.Timestamp{}},
				ExclusiveMax: &pb.TaskKey{TaskId: math.MaxInt64, FireTime: &timestamppb.Timestamp{}},
			},
			Predicate: &pb.Predicate{PredicateType: enums.PREDICATE_TYPE_UNIVERSAL},
		}
	}
	readers := map[int64]*pb.QueueReaderState{
		2<<32 | 1: {Scopes: []*pb.QueueSliceScope{scope(10)}},
		3<<32 | 2: {Scopes: []*pb.QueueSliceScope{scope(100)}},
	}
	info := &pb.ShardInfo{ShardId: 1, RangeId: 2, QueueStates: map[int32]*pb.QueueState{3: {ReaderStates: readers}}}
	input := readerSnapshot{SourceShards: 1, DestinationShards: 2, DestinationCluster: 2, RequiredNext: []int64{10}}
	check := func(want string) {
		t.Helper()
		data, err := proto.Marshal(info)
		if err != nil {
			t.Fatal(err)
		}
		input.Rows = []readerRow{{Shard: 1, Range: 2, Hex: hex.EncodeToString(data)}}
		raw, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		var output bytes.Buffer
		err = readerReadiness(bytes.NewReader(raw), &output)
		if want == "caught-up" || want == "behind" {
			checkStampCommand(t, raw, output.Bytes(), want == "caught-up")
		}
		var got []readerResult
		if (err == nil) != (want == "caught-up") || json.Unmarshal(output.Bytes(), &got) != nil || len(got) != 2 ||
			got[0].Status != "caught-up" || got[1].Status != want || got[1].Reader != 2<<32|2 {
			t.Fatalf("want %s, got %s: %v", want, output.String(), err)
		}
	}
	check("missing-reader")
	second := &pb.QueueReaderState{Scopes: []*pb.QueueSliceScope{scope(9), scope(11), scope(9)}}
	readers[2<<32|2] = second
	check("behind")
	second.Scopes[0] = scope(10)
	check("invalid-reader")
	second.Scopes[2] = scope(10)
	check("caught-up")
	second.PredicateGroups = []*pb.QueueSlicePredicateGroup{{}}
	check("invalid-reader")
	input.Rows = nil
	if rows, err := classifyReaders(input); err != nil || len(rows) != 2 || rows[0].Status != "missing-shard" {
		t.Fatalf("absent shard: %v %v", rows, err)
	}
	input.RequiredNext = nil
	if _, err := classifyReaders(input); err == nil {
		t.Fatal("missing cutoff accepted")
	}
}

func checkStampCommand(t *testing.T, snapshot, expected []byte, caughtUp bool) {
	t.Helper()
	for _, tc := range []struct {
		source, destination, diagnostic string
		ready                           bool
	}{
		{"enabled", "global", "destination History " + retryStampKey + ": enabled", true},
		{"missing", "enabled", "source History " + retryStampKey + ": unknown", false},
		{"enabled", "absent", "destination History " + retryStampKey + ": unsafe", false},
		{"disabled", "missing", "source History " + retryStampKey + ": unsafe", false},
	} {
		var out, diag bytes.Buffer
		args := []string{"--retry-stamps", "testdata/stamps/" + tc.source + ".yaml", "testdata/stamps/" + tc.destination + ".yaml"}
		err := readerReadinessCommand(args, bytes.NewReader(snapshot), &out, &diag)
		if (err == nil) != (caughtUp && tc.ready) || !bytes.Equal(out.Bytes(), expected) || !strings.Contains(diag.String(), tc.diagnostic) {
			t.Fatalf("%v: %s %s %v", args, out.String(), diag.String(), err)
		}
	}
}

func TestReaderRetryStamps(t *testing.T) {
	for name, expected := range map[string]bool{"absent": false, "disabled": false, "enabled": true, "global": true} {
		data, err := os.ReadFile("testdata/stamps/" + name + ".yaml")
		if err != nil {
			t.Fatal(err)
		}
		loaded := dynamicconfig.LoadYamlFile(data)
		client := dynamicconfig.StaticClient{}
		for key, values := range loaded.Map {
			client[key] = values
		}
		collection := dynamicconfig.NewCollection(client, log.NewNoopLogger())
		got := dynamicconfig.EnableActivityRetryStampIncrement.Get(collection)()
		status := retryStampStatus(data)
		if loaded.Err() != nil || got != expected || (status == "enabled") != got || (!got && !strings.HasPrefix(status, "unsafe")) {
			t.Fatalf("%s: Go=%v status=%s error=%v", name, got, status, loaded.Err())
		}
	}
	for _, raw := range []string{
		"", "[", "{}\n---\n{}",
		retryStampKey + ": [{value: 'true'}]",
		retryStampKey + ": [{value: true, constraints: {namespace: ns}}]",
		retryStampKey + ": [{value: true}, {value: false}]",
		retryStampKey + ": [{value: true}]\n" + strings.ToLower(retryStampKey) + ": [{value: false}]",
	} {
		if status := retryStampStatus([]byte(raw)); !strings.HasPrefix(status, "unknown") {
			t.Fatalf("ambiguous config %q: %s", raw, status)
		}
	}
}

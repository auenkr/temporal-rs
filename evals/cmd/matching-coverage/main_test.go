package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	matching "go.temporal.io/server/api/matchingservice/v1"
)

func TestLegacyUnloadIsDistinct(t *testing.T) {
	methods := descriptor()
	const legacy = "ForceUnloadTaskQueue"
	const partition = "ForceUnloadTaskQueuePartition"
	if !methods[legacy] || !methods[partition] {
		t.Fatal("check the pinned descriptor")
	}
	var rows strings.Builder
	for method := range methods {
		rows.WriteString("force\tevals\t/" + matching.MatchingService_ServiceDesc.ServiceName + "/" + method + "\tOK\n")
	}
	load := func(data string) trace {
		t.Helper()
		path := filepath.Join(t.TempDir(), "calls.tsv")
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		calls := trace{}
		if err := read(path, "same-run", calls, methods); err != nil {
			t.Fatal(err)
		}
		return calls
	}
	full := load(rows.String())
	duplicate := load(strings.ReplaceAll(rows.String(), "/"+legacy+"\t", "/"+partition+"\t"))
	if gaps := missing(methods, full, full); len(gaps) != 0 {
		t.Fatal(gaps)
	}
	for _, pair := range [][2]trace{{full, duplicate}, {duplicate, full}, {duplicate, duplicate}} {
		if gaps := missing(methods, pair[0], pair[1]); !slices.Equal(gaps, []string{legacy}) {
			t.Fatalf("duplicate partition unload masked missing legacy RPC: %v", gaps)
		}
	}
	other := load(strings.ReplaceAll(rows.String(), "/"+legacy+"\tOK", "/"+legacy+"\tUnavailable"))
	if gaps := missing(methods, full, other); !slices.Equal(gaps, []string{legacy}) {
		t.Fatalf("unpaired status masked missing pair: %v", gaps)
	}
}

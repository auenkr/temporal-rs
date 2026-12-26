// Command matching-coverage compares paired client traces to the pinned gRPC service.
package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"

	matching "go.temporal.io/server/api/matchingservice/v1"
)

type sample struct{ run, window, caller, method, status string }
type trace map[sample]bool

func descriptor() map[string]bool {
	methods := make(map[string]bool)
	for _, m := range matching.MatchingService_ServiceDesc.Methods {
		methods[m.MethodName] = true
	}
	return methods
}

func read(path, run string, calls trace, methods map[string]bool) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	prefix := "/" + matching.MatchingService_ServiceDesc.ServiceName + "/"
	s := bufio.NewScanner(f)
	for s.Scan() {
		fields := strings.Split(s.Text(), "\t")
		if len(fields) != 4 || fields[0] == "" || fields[1] == "" || fields[3] == "" {
			return fmt.Errorf("malformed trace in %s", path)
		}
		name, ok := strings.CutPrefix(fields[2], prefix)
		if !ok || !methods[name] {
			return fmt.Errorf("unknown RPC in %s", path)
		}
		calls[sample{run, fields[0], fields[1], name, fields[3]}] = true
	}
	return s.Err()
}

func missing(methods map[string]bool, a, b trace) []string {
	seen := make(map[string]bool)
	for call := range a {
		if b[call] {
			seen[call.method] = true
		}
	}
	var gaps []string
	for name := range methods {
		if !seen[name] {
			gaps = append(gaps, name)
		}
	}
	slices.Sort(gaps)
	return gaps
}

func main() {
	methods := descriptor()
	if len(methods) == 0 || len(matching.MatchingService_ServiceDesc.Streams) != 0 {
		log.Fatal("expected a nonempty unary Matching descriptor")
	}
	goCalls, rustCalls := trace{}, trace{}
	for _, dir := range os.Args[1:] {
		for side, calls := range map[string]trace{"go": goCalls, "rust": rustCalls} {
			if err := read(filepath.Join(dir, side+".tsv"), dir, calls, methods); err != nil {
				log.Fatal(err)
			}
		}
	}
	failed := false
	for _, check := range []struct {
		label string
		a, b  trace
	}{{"Go", goCalls, goCalls}, {"Rust", rustCalls, rustCalls}, {"Paired", goCalls, rustCalls}} {
		gaps := missing(methods, check.a, check.b)
		fmt.Printf("%s %d/%d missing %v\n", check.label, len(methods)-len(gaps), len(methods), gaps)
		failed = failed || len(gaps) > 0
	}
	if failed {
		os.Exit(1)
	}
}

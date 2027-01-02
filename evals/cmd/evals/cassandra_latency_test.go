package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/log"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/cassandra"
	"go.temporal.io/server/common/persistence/serialization"
)

// Compares the time of single calls, one after another, of the Rust stores
// before and after they kept statements, and of Go's. Half of the rounds add
// a millisecond to each direction, like a network between servers.
func TestCassandraLatency(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("RUST_LATENCY") == "" {
		t.Skip("requires disposable Actions services")
	}
	const count, rounds = 300, 4
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cassandraTestShard(t, ctx, cassandraTestSession(t, 9042), 81)
	near := startCQLProxy(t, "127.0.0.1:9042")
	far := startCQLProxy(t, "127.0.0.1:9042")
	far.delay = time.Millisecond

	rust := func(binary string) func(port, round int) map[string][]time.Duration {
		return func(port, round int) map[string][]time.Duration {
			cmd := exec.CommandContext(ctx, binary, strconv.Itoa(port), strconv.Itoa(round), strconv.Itoa(count))
			cmd.Stderr = os.Stderr
			out, err := cmd.Output()
			require.NoError(t, err)
			result := map[string][]time.Duration{}
			for line := range strings.Lines(string(out)) {
				name, list, _ := strings.Cut(strings.TrimSpace(line), " ")
				for micros := range strings.SplitSeq(list, ",") {
					value, err := strconv.Atoi(micros)
					require.NoError(t, err)
					result[name] = append(result[name], time.Duration(value)*time.Microsecond)
				}
			}
			return result
		}
	}
	variants := []struct {
		name string
		run  func(port, round int) map[string][]time.Duration
	}{
		{"before", rust(os.Getenv("RUST_LATENCY_BEFORE"))},
		{"after", rust(os.Getenv("RUST_LATENCY"))},
		{"go", func(port, round int) map[string][]time.Duration { return goLatency(t, ctx, port, round, count) }},
	}
	networks := []struct {
		name string
		port int
	}{{"local", near.port}, {"2ms", far.port}}
	all := map[string][]time.Duration{}
	round := 0
	for turn := range rounds {
		for _, network := range networks {
			for i := range variants {
				// Each variant goes first, second and last.
				v := variants[(i+turn)%len(variants)]
				round++
				for name, times := range v.run(network.port, round) {
					require.Len(t, times, count)
					key := network.name + " " + name + " " + v.name
					all[key] = append(all[key], times...)
				}
			}
		}
	}
	var table strings.Builder
	table.WriteString("| Network | Call | Version | p50 ms | p95 ms | p99 ms |\n| --- | --- | --- | --- | --- | --- |\n")
	at := func(key string, q float64) time.Duration {
		times := all[key]
		slices.Sort(times)
		return times[int(q*float64(len(times)-1))]
	}
	for _, network := range networks {
		for _, call := range []string{"create", "read", "append", "assert"} {
			for _, v := range variants {
				key := network.name + " " + call + " " + v.name
				fmt.Fprintf(&table, "| %s | %s | %s |", network.name, call, v.name)
				for _, q := range []float64{0.5, 0.95, 0.99} {
					fmt.Fprintf(&table, " %.2f |", float64(at(key, q).Microseconds())/1000)
				}
				table.WriteString("\n")
			}
			if network.name == "2ms" {
				// Every call saves at least one round trip of 2 ms.
				before, after := at(network.name+" "+call+" before", 0.5), at(network.name+" "+call+" after", 0.5)
				require.Less(t, after, before-1500*time.Microsecond, call)
			}
		}
	}
	t.Log("\n" + table.String())
	if path := os.Getenv("GITHUB_STEP_SUMMARY"); path != "" {
		require.NoError(t, os.WriteFile(path, []byte(table.String()), 0600))
	}
}

func goLatency(t *testing.T, ctx context.Context, port, round, count int) map[string][]time.Duration {
	t.Helper()
	const ns = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	ser := serialization.NewSerializer()
	session := cassandraTestSession(t, port)
	store := cassandra.NewExecutionStore(session, ser, log.NewNoopLogger())
	shards := cassandra.NewShardStore("alpha", session, log.NewNoopLogger())
	result := map[string][]time.Duration{}
	for index := range count + 20 {
		timed := func(name string, call func() error) {
			t.Helper()
			started := time.Now()
			require.NoError(t, call())
			if index >= 20 {
				result[name] = append(result[name], time.Since(started))
			}
		}
		var id gocql.UUID
		id[7], id[14], id[15] = byte(round), byte(index>>8), byte(index)
		run, workflow := id.String(), "latency-"+id.String()
		info := &pb.WorkflowExecutionInfo{NamespaceId: ns, WorkflowId: workflow}
		infoBlob, err := ser.WorkflowExecutionInfoToBlob(info)
		require.NoError(t, err)
		state := &pb.WorkflowExecutionState{RunId: run, State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}
		stateBlob, err := ser.WorkflowExecutionStateToBlob(state)
		require.NoError(t, err)
		timed("create", func() error {
			_, err := store.CreateWorkflowExecution(ctx, &p.InternalCreateWorkflowExecutionRequest{ShardID: 81, RangeID: 7, Mode: p.CreateWorkflowModeBrandNew, ArchetypeID: chasm.WorkflowArchetypeID, CheckRunAlreadyExists: true,
				NewWorkflowSnapshot: p.InternalWorkflowSnapshot{NamespaceID: ns, WorkflowID: workflow, RunID: run, ExecutionInfo: info, ExecutionInfoBlob: infoBlob, ExecutionState: state, ExecutionStateBlob: stateBlob, DBRecordVersion: 1, NextEventID: 1, Checksum: &commonpb.DataBlob{}}})
			return err
		})
		timed("read", func() error {
			_, err := store.GetWorkflowExecution(ctx, &p.GetWorkflowExecutionRequest{ShardID: 81, NamespaceID: ns, WorkflowID: workflow, RunID: run, ArchetypeID: chasm.WorkflowArchetypeID})
			return err
		})
		timed("append", func() error {
			return store.AppendHistoryNodes(ctx, &p.InternalAppendHistoryNodesRequest{ShardID: 81, BranchInfo: &pb.HistoryBranch{TreeId: run, BranchId: run},
				Node: p.InternalHistoryNode{NodeID: 1, TransactionID: 1, Events: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: make([]byte, 512)}}})
		})
		timed("assert", func() error {
			return shards.AssertShardOwnership(ctx, &p.AssertShardOwnershipRequest{ShardID: 81, RangeID: 7})
		})
	}
	return result
}

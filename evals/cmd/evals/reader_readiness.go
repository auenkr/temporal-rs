package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"strings"

	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	server "go.temporal.io/server/common"
	"google.golang.org/protobuf/proto"
)

// Cutoffs are exclusive source task boundaries, indexed by source shard - 1.
// They must be supplied independently of the reader under examination.
type readerSnapshot struct {
	SourceShards       int32
	DestinationShards  int32
	DestinationCluster int32
	RequiredNext       []int64
	Rows               []readerRow
}

type readerRow struct {
	Shard int32
	Range int64
	Hex   string
}

type readerResult struct {
	Source, Target       int32
	Reader, RequiredNext int64
	Next                 int64
	Status               string
}

func durableNext(reader *pb.QueueReaderState) (int64, error) {
	scopes := reader.GetScopes()
	if len(reader.GetPredicateGroups()) != 0 || (len(scopes) != 1 && len(scopes) != 3) {
		return 0, fmt.Errorf("unsupported scope layout")
	}
	for _, scope := range scopes {
		lo, hi := scope.GetRange().GetInclusiveMin(), scope.GetRange().GetExclusiveMax()
		if lo == nil || lo.TaskId < 0 || lo.TaskId >= hi.GetTaskId() || hi.GetTaskId() != math.MaxInt64 ||
			scope.GetPredicate().GetPredicateType() != enums.PREDICATE_TYPE_UNIVERSAL {
			return 0, fmt.Errorf("invalid immediate scope")
		}
		for _, key := range []*pb.TaskKey{lo, hi} {
			if t := key.GetFireTime(); t == nil || t.Seconds != 0 || t.Nanos != 0 {
				return 0, fmt.Errorf("invalid immediate time")
			}
		}
	}
	if len(scopes) == 3 {
		positions, err := tieredPositions(scopes)
		return positions[0], err
	}
	return scopes[0].Range.InclusiveMin.TaskId, nil
}

func classifyReaders(snapshot readerSnapshot) ([]readerResult, error) {
	n, m := snapshot.SourceShards, snapshot.DestinationShards
	if n < 1 || m < 1 || n > 65536 || m > 65536 || (n%m != 0 && m%n != 0) ||
		snapshot.DestinationCluster <= 0 || len(snapshot.RequiredNext) != int(n) {
		return nil, fmt.Errorf("invalid reader topology or cutoff count")
	}
	shards := make(map[int32]*pb.ShardInfo)
	for _, row := range snapshot.Rows {
		if _, exists := shards[row.Shard]; exists || row.Shard < 1 || row.Shard > n {
			return nil, fmt.Errorf("duplicate or unexpected shard %d", row.Shard)
		}
		data, err := hex.DecodeString(row.Hex)
		var info pb.ShardInfo
		if err != nil || proto.Unmarshal(data, &info) != nil || info.ShardId != row.Shard || row.Range <= 0 || info.RangeId != row.Range {
			return nil, fmt.Errorf("invalid durable shard %d", row.Shard)
		}
		shards[row.Shard] = &info
	}
	var results []readerResult
	for source := int32(1); source <= n; source++ {
		required := snapshot.RequiredNext[source-1]
		if required <= 0 {
			return nil, fmt.Errorf("missing positive cutoff for shard %d", source)
		}
		info := shards[source]
		for _, target := range server.MapShardID(n, m, source) {
			id := int64(snapshot.DestinationCluster)<<32 | int64(target)
			result := readerResult{Source: source, Target: target, Reader: id, RequiredNext: required}
			reader, found := info.GetQueueStates()[3].GetReaderStates()[id]
			switch {
			case info == nil:
				result.Status = "missing-shard"
			case !found:
				result.Status = "missing-reader"
			default:
				next, err := durableNext(reader)
				result.Next = next
				switch {
				case err != nil:
					result.Status = "invalid-reader"
				case next < required:
					result.Status = "behind"
				default:
					result.Status = "caught-up"
				}
			}
			results = append(results, result)
		}
	}
	return results, nil
}

func readerReadiness(in io.Reader, out io.Writer) error {
	var snapshot readerSnapshot
	decoder := json.NewDecoder(in)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&snapshot); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return fmt.Errorf("expected one snapshot")
	}
	results, err := classifyReaders(snapshot)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(out).Encode(results); err != nil {
		return err
	}
	for _, result := range results {
		if result.Status != "caught-up" {
			return fmt.Errorf("destination reader readiness incomplete")
		}
	}
	return nil
}

// The paired Actions fixture reads all four shard rows in one PostgreSQL
// snapshot. The CLI above never connects to a service or database.
func fixtureReaders(ctx context.Context, want string, owners ...*restoreCluster) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PLUGIN") != "postgres12" {
		return fmt.Errorf("reader fixture requires isolated Actions PostgreSQL")
	}
	var caughtUp []byte
	err := awaitRestore(ctx, "reader readiness "+want, func(call context.Context) error {
		const query = "BEGIN READ ONLY; SELECT json_agg(json_build_object('Shard',shard_id,'Range',range_id,'Hex',encode(data,'hex')) ORDER BY shard_id) FROM shards; COMMIT;"
		cmd := exec.CommandContext(call, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", os.Getenv("SQL_USER"), "-d", "global_active", "-c", query)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		data, err := cmd.Output()
		if err != nil {
			return err
		}
		snapshot := readerSnapshot{SourceShards: 4, DestinationShards: 4, DestinationCluster: 2, RequiredNext: []int64{1, 1, 1, 1}}
		if err := json.Unmarshal(data, &snapshot.Rows); err != nil {
			return err
		}
		results, err := classifyReaders(snapshot)
		if err != nil {
			return err
		}
		for _, result := range results {
			if result.Status != want {
				return fmt.Errorf("expected %s, got %+v", want, results)
			}
		}
		fmt.Printf("durable readers %+v\n", results)
		if want == "caught-up" {
			caughtUp, err = json.Marshal(snapshot)
			if err != nil {
				return err
			}
			// Recheck the same bytes against a later cutoff for only shard 4.
			snapshot.RequiredNext[3] = results[3].Next + 1
			raw, err := json.Marshal(snapshot)
			if err != nil {
				return err
			}
			var output strings.Builder
			if readerReadiness(strings.NewReader(string(raw)), &output) == nil || strings.Count(output.String(), "behind") != 1 || strings.Count(output.String(), "caught-up") != 3 {
				return fmt.Errorf("lag check failed: %s", output.String())
			}
			fmt.Printf("later cutoff %s", output.String())
		}
		return nil
	})
	if err != nil || want != "caught-up" || os.Getenv("READER_QUEUED_SWAP") != "true" {
		return err
	}
	// Check once outside the reader wait. An unsafe export is not reader lag.
	args := []string{"--retry-stamps"}
	for _, owner := range owners {
		var path string
		for _, entry := range owner.env {
			if value, ok := strings.CutPrefix(entry, "DYNAMIC_CONFIG_FILE_PATH="); ok {
				path = value // Last assignment wins, including per-cluster overrides.
			}
		}
		args = append(args, path)
	}
	if err := readerReadinessCommand(args, bytes.NewReader(caughtUp), os.Stdout, os.Stderr); err != nil {
		return fmt.Errorf("before activity handoff: %w", err)
	}
	fmt.Println("retry stamp exports accepted before activity handoff")
	return nil
}

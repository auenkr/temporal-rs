package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/client"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
)

const nodeURL = "http://127.0.0.1:19200"

type nodeWrite struct {
	Key     string                 `json:"key"`
	Request client.BulkableRequest `json:"request"`
}

func capturedWrite(t *testing.T, language, index string, row int, version int64) nodeWrite {
	t.Helper()
	data, err := os.ReadFile(os.Getenv("NODE_RESULTS") + "/" + language + ".jsonl")
	require.NoError(t, err)
	var write nodeWrite
	decoder := json.NewDecoder(bytes.NewReader(bytes.Split(data, []byte("\n"))[row]))
	decoder.UseNumber()
	require.NoError(t, decoder.Decode(&write))
	write.Request.Index = index
	write.Request.Version = version
	if write.Request.Doc != nil {
		write.Key = GetVisibilityTaskKey(-7, version)
		write.Request.Doc["VisibilityTaskKey"] = write.Key
	}
	return write
}

func sendNodeBatch(t *testing.T, language string, batch []nodeWrite) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	if language == "rust" {
		data, err := json.Marshal(batch)
		require.NoError(t, err)
		cmd := exec.CommandContext(ctx, os.Getenv("RUST_NODE_EVAL"))
		cmd.Stdin = bytes.NewReader(data)
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, string(output))
		return strings.Fields(string(output))
	}
	base, err := url.Parse(nodeURL)
	require.NoError(t, err)
	logger := log.NewNoopLogger()
	c, err := client.NewClient(&esconfig.Config{URL: *base, Version: "v8"}, &http.Client{Timeout: 10 * time.Second}, logger)
	require.NoError(t, err)
	p := NewProcessor(&esconfig.ProcessorConfig{
		IndexerConcurrency:       dynamicconfig.GetIntPropertyFn(1),
		ESProcessorNumOfWorkers:  dynamicconfig.GetIntPropertyFn(1),
		ESProcessorBulkActions:   dynamicconfig.GetIntPropertyFn(len(batch)),
		ESProcessorBulkSize:      dynamicconfig.GetIntPropertyFn(-1),
		ESProcessorFlushInterval: dynamicconfig.GetDurationPropertyFn(0),
	}, c, logger, metrics.NoopMetricsHandler)
	p.Start()
	defer p.Stop()
	var waiters []interface {
		Get(context.Context) (bool, error)
	}
	for _, write := range batch {
		waiters = append(waiters, p.Add(&write.Request, write.Key))
	}
	var result []string
	for _, waiter := range waiters {
		ok, err := waiter.Get(ctx)
		require.NoError(t, err)
		if ok {
			result = append(result, "ACK")
		} else {
			result = append(result, "NACK")
		}
	}
	return result
}

type nodeRead struct {
	Found   bool           `json:"found"`
	Version int64          `json:"_version"`
	Source  map[string]any `json:"_source"`
}

func readNode(t *testing.T, index, id string) nodeRead {
	t.Helper()
	c := http.Client{Timeout: 10 * time.Second}
	resp, err := c.Get(nodeURL + "/" + index + "/_doc/" + url.PathEscape(id))
	require.NoError(t, err)
	defer resp.Body.Close()
	var read nodeRead
	dec := json.NewDecoder(resp.Body)
	dec.UseNumber()
	require.NoError(t, dec.Decode(&read))
	if read.Found {
		require.Equal(t, 200, resp.StatusCode)
	} else {
		require.Equal(t, 404, resp.StatusCode)
	}
	return read
}

func TestVisibilityNode(t *testing.T) {
	const first int64 = 9007199254740993
	out, err := os.Create(os.Getenv("NODE_RESULTS") + "/node.jsonl")
	require.NoError(t, err)
	defer out.Close()
	var baseline []nodeRead
	for _, mode := range []string{"go", "rust", "go_rust", "rust_go"} {
		index := "temporal_visibility_v1_eval_" + mode
		var trace []nodeRead
		var current nodeRead
		for i, step := range []struct {
			name    string
			row     int
			offset  int64
			changes bool
		}{
			{"index", 1, 0, true},
			{"upsert", 2, 2, true},
			{"stale-index", 1, 1, false},
			{"equal-version", 1, 2, false},
			{"mixed-close", 3, 4, true},
			{"stale-delete", 4, 3, false},
			{"delete", 4, 5, true},
			{"stale-recreate", 1, 4, false},
			{"recreate", 1, 6, true},
			{"delete-again", 4, 7, true},
		} {
			languages := strings.Split(mode, "_")
			language := languages[i%len(languages)]
			write := capturedWrite(t, language, index, step.row, first+step.offset)
			batch := []nodeWrite{write}
			want := []string{"ACK"}
			if step.name == "mixed-close" {
				bad := capturedWrite(t, language, index, 3, first+100)
				bad.Request.ID = "bad~run"
				bad.Request.Doc["WorkflowId"] = "bad"
				bad.Request.Doc["HistoryLength"] = "invalid-long"
				batch = append(batch, bad)
				want = append(want, "NACK")
			}
			acks := sendNodeBatch(t, language, batch)
			require.Equal(t, want, acks, "%s %s", mode, step.name)
			if step.changes {
				current = nodeRead{}
				if write.Request.Doc != nil {
					current = nodeRead{true, write.Request.Version, write.Request.Doc}
				}
			}
			actual := readNode(t, index, write.Request.ID)
			require.Equal(t, current, actual, "%s %s", mode, step.name)
			if len(batch) > 1 {
				require.False(t, readNode(t, index, "bad~run").Found)
			}
			trace = append(trace, actual)
			require.NoError(t, json.NewEncoder(out).Encode(map[string]any{"mode": mode, "writer": language, "operation": step.name, "acks": acks, "read": actual}))
			t.Logf("%s %s %s %v found=%t version=%d", mode, language, step.name, acks, actual.Found, actual.Version)
		}
		if baseline == nil {
			baseline = trace
		} else {
			require.Equal(t, baseline, trace, fmt.Sprintf("readback %s", mode))
		}
	}
}

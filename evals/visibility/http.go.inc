package elasticsearch

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/client"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
)

type bulkWire struct {
	Method, URI, ContentType, Encoding, Vary string
	AuthOK, FinalNewline                     bool
	Lines                                    []any
}

func captureBulk(r *http.Request) (bulkWire, error) {
	user, pass, ok := r.BasicAuth()
	trace := bulkWire{Method: r.Method, URI: r.URL.RequestURI(), ContentType: r.Header.Get("Content-Type"),
		Encoding: r.Header.Get("Content-Encoding"), Vary: r.Header.Get("Vary"), AuthOK: ok && user == "fixture" && pass == "local"}
	var reader io.Reader = r.Body
	if trace.Encoding == "gzip" {
		z, err := gzip.NewReader(reader)
		if err != nil {
			return trace, err
		}
		defer z.Close()
		reader = z
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		return trace, err
	}
	trace.FinalNewline = bytes.HasSuffix(data, []byte("\n"))
	for _, line := range bytes.Split(bytes.TrimSuffix(data, []byte("\n")), []byte("\n")) {
		var value any
		decoder := json.NewDecoder(bytes.NewReader(line))
		decoder.UseNumber()
		if err := decoder.Decode(&value); err != nil {
			return trace, err
		}
		trace.Lines = append(trace.Lines, value)
	}
	return trace, nil
}

func runBulkHTTP(t *testing.T, scenario string, compressed, rust bool) ([]bulkWire, string) {
	t.Helper()
	var mu sync.Mutex
	var calls []bulkWire
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wire, err := captureBulk(r)
		if err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		calls = append(calls, wire)
		n := len(calls)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			switch scenario {
			case "timeout":
				select {
				case <-r.Context().Done():
					return
				case <-time.After(2 * time.Second):
					t.Error("client did not time out")
					return
				}
			case "unavailable":
				w.WriteHeader(503)
				fmt.Fprint(w, `{"status":503}`)
				return
			case "malformed":
				fmt.Fprint(w, "{")
				return
			}
		}
		var dst io.Writer = w
		if compressed {
			w.Header().Set("Content-Encoding", "gzip")
			z := gzip.NewWriter(w)
			defer z.Close()
			dst = z
		}
		switch scenario {
		case "mixed":
			fmt.Fprint(dst, `{"errors":true,"items":[{"delete":{"_id":"b~2","status":429,"error":{"type":"busy"}}},{"index":{"_id":"a~1","status":201}}]}`)
		case "missing":
			fmt.Fprint(dst, `{"items":[{"delete":{"_id":"b~2","status":404}}]}`)
		default:
			fmt.Fprint(dst, `{"items":[{"index":{"_id":"a~1","status":409}},{"delete":{"_id":"b~2","status":200}}]}`)
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	var result strings.Builder
	if rust {
		cmd := exec.CommandContext(ctx, os.Getenv("RUST_HTTP_EVAL"), server.URL, strconv.FormatBool(compressed))
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, string(output))
		result.Write(output)
	} else {
		base, err := url.Parse(server.URL)
		require.NoError(t, err)
		httpClient := server.Client()
		httpClient.Timeout = 250 * time.Millisecond
		logger := log.NewNoopLogger()
		c, err := client.NewClient(&esconfig.Config{URL: *base, DisableGzip: !compressed, Username: "fixture", Password: "local"}, httpClient, logger)
		require.NoError(t, err)
		p := NewProcessor(&esconfig.ProcessorConfig{
			IndexerConcurrency:       dynamicconfig.GetIntPropertyFn(1),
			ESProcessorNumOfWorkers:  dynamicconfig.GetIntPropertyFn(1),
			ESProcessorBulkActions:   dynamicconfig.GetIntPropertyFn(2),
			ESProcessorBulkSize:      dynamicconfig.GetIntPropertyFn(-1),
			ESProcessorFlushInterval: dynamicconfig.GetDurationPropertyFn(0),
		}, c, logger, metrics.NoopMetricsHandler)
		p.Start()
		defer p.Stop()
		a := p.Add(&client.BulkableRequest{Index: testIndex, ID: "a~1", Version: 9007199254740993,
			Doc: map[string]any{"VisibilityTaskKey": "3~7", "Title": "猫<&>\nnext"}}, "3~7")
		b := p.Add(&client.BulkableRequest{Index: testIndex, ID: "b~2", RequestType: client.BulkableRequestTypeDelete}, "b~2")
		for _, waiter := range []interface {
			Get(context.Context) (bool, error)
		}{a, b} {
			ack, err := waiter.Get(ctx)
			require.NoError(t, err)
			if ack {
				result.WriteString("ACK\n")
			} else {
				result.WriteString("NACK\n")
			}
		}
	}
	mu.Lock()
	defer mu.Unlock()
	return append([]bulkWire(nil), calls...), result.String()
}

func TestVisibilityHTTP(t *testing.T) {
	for _, tc := range []struct {
		name   string
		gzip   bool
		calls  int
		result string
	}{
		{"mixed", true, 1, "ACK\nNACK\n"},
		{"missing", false, 1, "NACK\nACK\n"},
		{"unavailable", true, 2, "ACK\nACK\n"},
		{"malformed", false, 2, "ACK\nACK\n"},
		{"timeout", false, 2, "ACK\nACK\n"},
	} {
		want, acks := runBulkHTTP(t, tc.name, tc.gzip, false)
		require.Len(t, want, tc.calls)
		require.Equal(t, tc.result, acks)
		for _, call := range want {
			require.True(t, call.AuthOK && call.FinalNewline)
			require.Len(t, call.Lines, 3)
			require.Equal(t, want[0], call)
		}
		got, actual := runBulkHTTP(t, tc.name, tc.gzip, true)
		require.Equal(t, want, got, tc.name)
		require.Equal(t, acks, actual, tc.name)
		t.Logf("%s matched %d calls, %q", tc.name, len(got), actual)
	}
}

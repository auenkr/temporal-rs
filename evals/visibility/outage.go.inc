package elasticsearch

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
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

// Fails every bulk with the first document. An outage (503 or no answer) ends with the second one.
type outage struct {
	sync.Mutex
	status int
	bulks  []string
}

func (o *outage) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if !strings.HasSuffix(r.URL.Path, "/_bulk") {
		return
	}
	var ids []string
	var items []map[string]any
	for lines := bufio.NewScanner(r.Body); lines.Scan(); {
		var header map[string]struct {
			ID string `json:"_id"`
		}
		if err := json.Unmarshal(lines.Bytes(), &header); err != nil {
			panic(err)
		}
		ids = append(ids, header["delete"].ID)
		items = append(items, map[string]any{"delete": map[string]any{"_id": header["delete"].ID, "status": 200}})
	}
	bulk := strings.Join(ids, ",")
	o.Lock()
	if len(o.bulks) == 0 || o.bulks[len(o.bulks)-1] != bulk {
		o.bulks = append(o.bulks, bulk)
	}
	o.Unlock()
	refused := o.status == 400 || o.status == 413
	if bulk == "first" || refused && strings.HasPrefix(bulk, "first") {
		if o.status == 0 {
			panic(http.ErrAbortHandler)
		}
		w.WriteHeader(o.status)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
}

func TestVisibilityOutage(t *testing.T) {
	const kept, blocked, dropped = "NACK ACK: first | first,second", "NACK NACK: first | first,second", "NACK ACK: first | second"
	for name, test := range map[string]struct {
		status    int
		go_, rust string
	}{
		"disconnect": {0, kept, kept},
		"503":        {503, kept, kept},
		// Deliberate difference: a bulk that the store will never take blocks the worker of Go.
		"400": {400, blocked, dropped},
		"413": {413, blocked, dropped},
	} {
		for language, want := range map[string]string{"go": test.go_, "rust": test.rust} {
			t.Run(name+"/"+language, func(t *testing.T) {
				t.Parallel()
				fixture := &outage{status: test.status}
				server := httptest.NewServer(fixture)
				defer server.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
				defer cancel()
				var answers string
				if language == "rust" {
					command := exec.CommandContext(ctx, os.Getenv("RUST_OUTAGE_EVAL"), server.URL)
					command.Stderr = os.Stderr
					out, err := command.Output()
					require.NoError(t, err)
					answers = strings.TrimSpace(string(out))
				} else {
					answers = goOutage(t, ctx, server.URL)
				}
				fixture.Lock()
				defer fixture.Unlock()
				got := answers + ": " + strings.Join(fixture.bulks, " | ")
				t.Log("outage", name, language, got)
				require.Equal(t, want, got)
			})
		}
	}
}

func goOutage(t *testing.T, ctx context.Context, address string) string {
	target, err := url.Parse(address)
	require.NoError(t, err)
	logger := log.NewNoopLogger()
	c, err := client.NewClient(&esconfig.Config{URL: *target, DisableGzip: true}, &http.Client{}, logger)
	require.NoError(t, err)
	p := NewProcessor(&esconfig.ProcessorConfig{
		IndexerConcurrency:       dynamicconfig.GetIntPropertyFn(1),
		ESProcessorNumOfWorkers:  dynamicconfig.GetIntPropertyFn(1),
		ESProcessorBulkActions:   dynamicconfig.GetIntPropertyFn(1),
		ESProcessorBulkSize:      dynamicconfig.GetIntPropertyFn(-1),
		ESProcessorFlushInterval: dynamicconfig.GetDurationPropertyFn(0),
	}, c, logger, metrics.NoopMetricsHandler)
	p.Start()
	var answers []string
	for _, id := range []string{"first", "second"} {
		ok, err := p.Add(&client.BulkableRequest{RequestType: client.BulkableRequestTypeDelete, ID: id, Index: testIndex, Version: 7}, id).Get(ctx)
		require.NoError(t, err)
		if ok {
			answers = append(answers, "ACK")
		} else {
			answers = append(answers, "NACK")
		}
	}
	return strings.Join(answers, " ")
}

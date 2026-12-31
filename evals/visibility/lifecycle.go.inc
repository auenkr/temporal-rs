package elasticsearch

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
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

type fixtureTransport struct {
	calls   chan string
	release chan struct{}
	failed  bool
}

func (f *fixtureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	var ids []string
	var items []map[string]any
	failed := false
	scanner := bufio.NewScanner(r.Body)
	for scanner.Scan() {
		var header map[string]struct {
			ID string `json:"_id"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &header); err != nil {
			return nil, err
		}
		id := header["delete"].ID
		ids = append(ids, id)
		status := 200
		if id == "retry" && !f.failed {
			status, failed, f.failed = 429, true, true
		}
		items = append(items, map[string]any{"delete": map[string]any{"_id": id, "status": status}})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	f.calls <- strings.Join(ids, ",")
	if len(ids) == 1 && ids[0] == "late" {
		<-f.release
	}
	body, err := json.Marshal(map[string]any{"items": items, "errors": failed})
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(string(body))), Request: r}, nil
}

func TestVisibilityLifecycle(t *testing.T) {
	out, err := os.Create(os.Getenv("LIFECYCLE_OUTPUT"))
	require.NoError(t, err)
	defer out.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	tr := &fixtureTransport{calls: make(chan string, 16), release: make(chan struct{})}
	logger := log.NewNoopLogger()
	c, err := client.NewClient(&esconfig.Config{URL: url.URL{Scheme: "http", Host: "fixture.invalid"}, DisableGzip: true}, &http.Client{Transport: tr}, logger)
	require.NoError(t, err)
	newProcessor := func(interval time.Duration, size int) *processorImpl {
		p := NewProcessor(&esconfig.ProcessorConfig{
			IndexerConcurrency:       dynamicconfig.GetIntPropertyFn(1),
			ESProcessorNumOfWorkers:  dynamicconfig.GetIntPropertyFn(1),
			ESProcessorBulkActions:   dynamicconfig.GetIntPropertyFn(2),
			ESProcessorBulkSize:      dynamicconfig.GetIntPropertyFn(size),
			ESProcessorFlushInterval: dynamicconfig.GetDurationPropertyFn(interval),
		}, c, logger, metrics.NoopMetricsHandler)
		p.Start()
		p.Start()
		return p
	}
	call := func(reason, expected string) {
		select {
		case ids := <-tr.calls:
			require.Equal(t, expected, ids)
			fmt.Fprintln(out, reason, ids)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	request := func(id string) *client.BulkableRequest {
		return &client.BulkableRequest{RequestType: client.BulkableRequestTypeDelete, ID: id, Index: testIndex, Version: 7}
	}
	p := newProcessor(time.Second, -1)
	a := p.Add(request("ok"), "ok")
	b := p.Add(request("retry"), "retry")
	call("actions", "ok,retry")
	for _, task := range []struct {
		id  string
		ack interface {
			Get(context.Context) (bool, error)
		}
	}{{"ok", a}, {"retry", b}} {
		ok, err := task.ack.Get(ctx)
		require.NoError(t, err)
		if !ok {
			fmt.Fprintln(out, "resubmit", task.id)
			again := p.Add(request(task.id), task.id)
			call("interval", task.id)
			ok, err = again.Get(ctx)
			require.NoError(t, err)
			require.True(t, ok)
		}
	}
	p.Stop()
	p = newProcessor(0, 1)
	size := p.Add(request("size"), "size")
	call("bytes", "size")
	ok, err := size.Get(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	p.Stop()
	p = newProcessor(0, -1)
	drain := p.Add(request("drain"), "drain")
	p.Stop()
	call("stop", "drain")
	ok, err = drain.Get(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	p.Stop()
	p.Start()
	store := VisibilityStore{processor: p, processorAckTimeout: dynamicconfig.GetDurationPropertyFn(time.Second)}
	err = store.AddBulkRequestAndWait(ctx, request("rejected"), "rejected")
	require.ErrorContains(t, err, errVisibilityShutdown.Error())
	fmt.Fprintln(out, "rejected", err)
	p = newProcessor(0, -1)
	late := p.Add(request("late"), "late")
	p.Stop()
	call("stop-timeout", "late")
	require.False(t, late.Ready())
	close(tr.release)
	ok, err = late.Get(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	fmt.Fprintln(out, "late ACK")
	require.Empty(t, tr.calls)
}

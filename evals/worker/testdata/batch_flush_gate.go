// Overlaid into the pinned Go Frontend. Fails one page fetch of a batch while its latest
// checkpoint is still in the Worker (buffered) or on its way to History (inflight). Or keeps the
// batch waiting for the page until its Worker stops (stop), or until the server gives up on the
// attempt because the next heartbeat gets no answer (timeout).
package frontend

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
)

type flushGate struct {
	sync.Mutex
	firstBeat time.Time
	fetching  bool
	arrived   chan struct{}
	failed    chan struct{}
}

var batchFlush = flushGate{arrived: make(chan struct{}), failed: make(chan struct{})}

func flushDir(namespace string) string {
	dir := os.Getenv("BATCH_FLUSH_DIR")
	if dir == "" || namespace != os.Getenv("TEMPORAL_WORKER_BATCH_NAMESPACE") {
		return ""
	}
	return dir
}

// batchFlushList holds a continuation of the batch until a heartbeat is held, then refuses it.
func batchFlushList(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) error {
	dir := flushDir(request.GetNamespace())
	if dir == "" || len(request.GetNextPageToken()) == 0 || !strings.Contains(request.GetQuery(), ") AND (ExecutionStatus='Running'") {
		return nil
	}
	g := &batchFlush
	g.Lock()
	// After three seconds at least one tick is buffered behind the first heartbeat.
	ready := !g.fetching && !g.firstBeat.IsZero() && time.Since(g.firstBeat) > 3*time.Second
	g.fetching = g.fetching || ready
	g.Unlock()
	if !ready {
		return nil
	}
	mode := os.Getenv("BATCH_FLUSH_MODE")
	if mode == "stop" || mode == "timeout" {
		if err := os.WriteFile(filepath.Join(dir, "list-held"), nil, 0600); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}
	if mode == "inflight" {
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), os.WriteFile(filepath.Join(dir, "list-expired"), nil, 0600))
		case <-g.arrived:
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "list-refused"), nil, 0600); err != nil {
		return err
	}
	close(g.failed)
	return serviceerror.NewFailedPrecondition("eval page fetch")
}

// batchFlushBeat records the first heartbeat after the page fetch began. In flight, it holds that
// heartbeat until half a second after the refusal, then lets it go on to History.
func batchFlushBeat(ctx context.Context, request *workflowservice.RecordActivityTaskHeartbeatRequest) error {
	dir := flushDir(request.GetNamespace())
	if dir == "" || !strings.HasPrefix(request.GetIdentity(), "temporal-system@") || len(request.GetDetails().GetPayloads()) != 1 {
		return nil
	}
	data := request.GetDetails().GetPayloads()[0].GetData()
	var progress struct{ TotalEstimate, CurrentPage int }
	if json.Unmarshal(data, &progress) != nil || progress.TotalEstimate == 0 {
		return nil
	}
	g := &batchFlush
	g.Lock()
	if g.firstBeat.IsZero() {
		g.firstBeat = time.Now()
	}
	hold := g.fetching
	if hold {
		select {
		case <-g.arrived:
			hold = false
		default:
			if err := os.WriteFile(filepath.Join(dir, "held"), data, 0600); err != nil {
				g.Unlock()
				return err
			}
			close(g.arrived)
		}
	}
	g.Unlock()
	if !hold {
		return nil
	}
	name := "forwarded"
	switch os.Getenv("BATCH_FLUSH_MODE") {
	case "stop":
		if ctx.Err() != nil {
			name = "abandoned"
		}
	case "timeout":
		<-ctx.Done()
		name = "abandoned"
	case "inflight":
		select {
		case <-ctx.Done():
			name = "abandoned"
		case <-g.failed:
			select {
			case <-ctx.Done():
				name = "abandoned"
			case <-time.After(500 * time.Millisecond):
			}
		}
	}
	return errors.Join(ctx.Err(), os.WriteFile(filepath.Join(dir, name), nil, 0600))
}

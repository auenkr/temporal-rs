// Overlaid into the pinned Go Frontend. Fails one page fetch of a batch while its latest
// checkpoint is still in the Worker (buffered) or on its way to History (inflight). Or keeps the
// batch waiting for the page until its Worker stops (stop), or until the server gives up on the
// attempt because the next heartbeat gets no answer (timeout, alive). With a stop timeout the Worker
// stops (grace) or crashes (gracekill) during that fetch, or gets the page once the checkpoint
// arrived (drain). Or only the second heartbeat reaches History too late (late). Or holds a page
// fetch once until the Frontend crashes (refetch, loss, losscrash). Or does that with the count at
// the start of the batch (recount, countloss, countcrash).
package frontend

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

type flushGate struct {
	sync.Mutex
	firstBeat time.Time
	pages     int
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

// batchHeartbeatTimeout is what a batch input can have, but not what a request can ask for.
func batchHeartbeatTimeout() *durationpb.Duration {
	timeout, err := time.ParseDuration(os.Getenv("BATCH_HEARTBEAT_TIMEOUT"))
	if err != nil {
		return nil
	}
	return durationpb.New(timeout)
}

func holdsCount(mode string) bool {
	return mode == "recount" || mode == "countloss" || mode == "countcrash"
}

// batchFlushCount holds the first count of the batch until this Frontend crashes, and reports the
// others.
func batchFlushCount(ctx context.Context, request *workflowservice.CountWorkflowExecutionsRequest) error {
	dir := flushDir(request.GetNamespace())
	if dir == "" || !holdsCount(os.Getenv("BATCH_FLUSH_MODE")) || !strings.Contains(request.GetQuery(), ") AND (ExecutionStatus='Running'") {
		return nil
	}
	held, err := os.OpenFile(filepath.Join(dir, "count-held"), os.O_CREATE|os.O_EXCL, 0600)
	if errors.Is(err, os.ErrExist) {
		fmt.Printf("batch-count %s\n", request.GetNamespace())
		return nil
	}
	if err != nil {
		return err
	}
	if err := held.Close(); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

// batchFlushList holds a continuation of the batch until a heartbeat is held, then refuses it.
func batchFlushList(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) error {
	dir := flushDir(request.GetNamespace())
	if dir == "" || len(request.GetNextPageToken()) == 0 || !strings.Contains(request.GetQuery(), ") AND (ExecutionStatus='Running'") {
		return nil
	}
	mode := os.Getenv("BATCH_FLUSH_MODE")
	if mode == "late" || mode == "outage" || holdsCount(mode) {
		return nil
	}
	crash := mode == "refetch" || mode == "loss" || mode == "losscrash"
	if crash {
		// The Frontend that comes after the crash holds nothing.
		if _, err := os.Stat(filepath.Join(dir, "list-held")); err == nil {
			return nil
		}
	}
	// By then at least one tick is buffered behind the first heartbeat.
	buffered := 3 * time.Second
	if timeout := batchHeartbeatTimeout(); timeout != nil {
		buffered = timeout.AsDuration() * 3 / 10
	}
	g := &batchFlush
	g.Lock()
	g.pages++
	ready := !g.fetching && !g.firstBeat.IsZero() && time.Since(g.firstBeat) > buffered
	if mode == "refetch" {
		ready = !g.fetching && g.pages == 2
	}
	g.fetching = g.fetching || ready
	g.Unlock()
	if !ready {
		return nil
	}
	if mode != "buffered" && mode != "inflight" {
		if err := os.WriteFile(filepath.Join(dir, "list-held"), nil, 0600); err != nil {
			return err
		}
		if mode == "drain" {
			select {
			case <-ctx.Done():
				return errors.Join(ctx.Err(), os.WriteFile(filepath.Join(dir, "list-expired"), nil, 0600))
			case <-g.arrived:
				return nil
			}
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
	mode := os.Getenv("BATCH_FLUSH_MODE")
	g := &batchFlush
	g.Lock()
	hold := g.fetching || mode == "late" && !g.firstBeat.IsZero()
	if mode == "loss" {
		_, err := os.Stat(filepath.Join(dir, "list-held"))
		hold = err == nil
	}
	if g.firstBeat.IsZero() {
		g.firstBeat = time.Now()
		if err := os.WriteFile(filepath.Join(dir, "first"), data, 0600); err != nil {
			g.Unlock()
			return err
		}
	}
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
	switch mode {
	case "late":
		// The first one came at 2.5 seconds and this one at 10.5. The attempt times out in between.
		select {
		case <-ctx.Done():
			name = "abandoned"
		case <-time.After(3500 * time.Millisecond):
		}
	case "stop":
		if ctx.Err() != nil {
			name = "abandoned"
		}
	case "timeout", "alive":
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

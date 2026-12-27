package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	commonnexus "go.temporal.io/server/common/nexus"
)

type deliveredOperation struct {
	at      time.Time
	path    string
	headers http.Header
	body    []byte
}

type deliveryReceiver struct {
	retryDue     time.Time
	restartAfter time.Time
	server       *httptest.Server
	received     chan deliveredOperation
}

func deliveryAttempts(state enumspb.NexusOperationExecutionStatus) int32 {
	if state == enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED {
		return 2
	}
	return 1
}

func (d *deliveryReceiver) callbacks(state enumspb.NexusOperationExecutionStatus) []*commonpb.Callback {
	return []*commonpb.Callback{{Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: d.server.URL + "/" + state.String()}}}}
}

func newDeliveryReceiver() (*deliveryReceiver, error) {
	d := &deliveryReceiver{received: make(chan deliveredOperation, 16)}
	var success atomic.Int32
	d.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		select {
		case d.received <- deliveredOperation{time.Now(), r.URL.Path, r.Header.Clone(), body}:
		default:
			w.WriteHeader(500)
			return
		}
		if r.URL.Path == "/"+enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED.String() && success.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	d.server.Listener.Close()
	var err error
	d.server.Listener, err = net.Listen("tcp", "127.0.0.1:18988")
	if err != nil {
		return nil, err
	}
	d.server.Start()
	return d, nil
}

func (d *deliveryReceiver) verify(ctx context.Context, cases map[enumspb.NexusOperationExecutionStatus]*historyservice.CompleteNexusOperationChasmRequest) error {
	seen := map[enumspb.NexusOperationExecutionStatus]int32{}
	deadline := time.NewTimer(45 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return fmt.Errorf("timed out waiting for standalone deliveries: %v", seen)
		case delivery := <-d.received:
			var state enumspb.NexusOperationExecutionStatus
			for k := range cases {
				if delivery.path == "/"+k.String() {
					state = k
				}
			}
			req, ok := cases[state]
			if !ok {
				return fmt.Errorf("unexpected callback path %q", delivery.path)
			}
			_, id, run, err := commonnexus.CompletionTarget(req.Completion)
			if err != nil {
				return err
			}
			h := delivery.headers
			if !strings.Contains(h.Get("Nexus-Link"), "/nexus-operations/"+id+"/"+run+"/details") || !strings.Contains(h.Get("Nexus-Link"), "temporal.api.common.v1.Link.NexusOperation") {
				return fmt.Errorf("bad standalone link %q", h.Get("Nexus-Link"))
			}
			if _, err = http.ParseTime(h.Get("Nexus-Operation-Start-Time")); err != nil {
				return err
			}
			if _, err = time.Parse(time.RFC3339Nano, h.Get("Nexus-Operation-Close-Time")); err != nil {
				return err
			}
			want := "succeeded"
			if failure := req.GetFailure(); failure != nil {
				want = "failed"
				if failure.GetCanceledFailureInfo() != nil {
					want = "canceled"
				}
				var wire struct {
					Message  string
					Metadata map[string]string
				}
				if json.Unmarshal(delivery.body, &wire) != nil || wire.Message != failure.Message || wire.Metadata["type"] != "temporal.api.failure.v1.Failure" {
					return fmt.Errorf("bad failure body %s", delivery.body)
				}
			} else if string(delivery.body) != string(req.GetSuccess().Data) {
				return fmt.Errorf("bad result %s", delivery.body)
			}
			if h.Get("Nexus-Operation-State") != want {
				return fmt.Errorf("wrong callback state %s for %v", h.Get("Nexus-Operation-State"), state)
			}
			seen[state]++
			if seen[state] == 2 && !d.restartAfter.IsZero() && delivery.at.Before(d.restartAfter) {
				return fmt.Errorf("retry before History restart at %s", delivery.at)
			}
			if !d.retryDue.IsZero() {
				if seen[state] == 1 && !delivery.at.Before(d.retryDue) || seen[state] == 2 && delivery.at.Before(d.retryDue) {
					return fmt.Errorf("attempt %d at %s violates retry deadline %s", seen[state], delivery.at, d.retryDue)
				}
				fmt.Printf("callback attempt=%d received=%s due=%s\n", seen[state], delivery.at.UTC(), d.retryDue)
			}
			fmt.Printf("standalone delivery %s attempt %d\n", state, seen[state])
			if seen[state] > deliveryAttempts(state) {
				return fmt.Errorf("extra delivery %v", state)
			}
			done := true
			for k := range cases {
				if seen[k] != deliveryAttempts(k) {
					done = false
				}
			}
			if done {
				// Let the selected History owner persist the HTTP response before stopping it.
				select {
				case <-ctx.Done():
					return ctx.Err()
				case extra := <-d.received:
					return fmt.Errorf("extra delivery %s", extra.path)
				case <-time.After(2 * time.Second):
					return nil
				}
			}
		}
	}
}

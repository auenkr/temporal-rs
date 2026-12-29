package scenarios

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	enums "go.temporal.io/api/enums/v1"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

const gateAddress = "127.0.0.1:17443"

type lostAck struct {
	*automaticCallback
	url, original string
	count         atomic.Int32
	results       chan int
	disconnected  chan struct{}
	terminal      *callbackpb.CallbackState
}

// Forward exactly one POST per native invocation. Withhold the first response
// until the original socket is gone. Never manufacture or retry a completion.
func (a *lostAck) gate(ctx context.Context) (*httptest.Server, error) {
	cfg, err := cluster.NexusClientTLS()
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(os.Getenv("RUNNER_TEMP"), "nexus-history-tls")
	leaf, err := tls.LoadX509KeyPair(filepath.Join(dir, "trusted.pem"), filepath.Join(dir, "trusted.key"))
	if err != nil {
		return nil, err
	}
	a.url = strings.Replace(a.op.receiver.callback, callbackFrontend(), "https://"+gateAddress, 1)
	a.results = make(chan int, 4)
	a.disconnected = make(chan struct{})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := a.count.Add(1)
		body, err := io.ReadAll(io.LimitReader(r.Body, 65536))
		if err != nil || n > 2 || r.TLS == nil || r.Method != http.MethodPost ||
			"https://"+r.Host+r.RequestURI != a.url || r.Header.Get("Temporal-Callback-Token") != a.op.token ||
			r.Header.Get("Nexus-Operation-State") != "succeeded" || r.Header.Get("Nexus-Operation-Token") != "async-token" ||
			!bytes.Equal(body, a.op.want.GetSuccess().GetData()) {
			http.Error(w, "invalid test envelope", 400)
			return
		}
		req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, a.op.receiver.callback, bytes.NewReader(body))
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		req.Header = r.Header.Clone()
		req.Header.Del("Connection")
		transport := &http.Transport{TLSClientConfig: cfg.Clone(), DisableKeepAlives: true}
		defer transport.CloseIdleConnections()
		resp, err := transport.RoundTrip(req)
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(io.LimitReader(resp.Body, 65536))
		if err != nil || len(data) == 65536 || resp.TLS == nil || len(resp.TLS.VerifiedChains) == 0 {
			panic(http.ErrAbortHandler)
		}
		a.results <- resp.StatusCode
		if n == 1 {
			select {
			case <-r.Context().Done():
				close(a.disconnected)
			case <-ctx.Done():
			}
			panic(http.ErrAbortHandler)
		}
		for key, values := range resp.Header {
			w.Header()[key] = values
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(data)
	}))
	server.Listener.Close()
	server.Listener, err = net.Listen("tcp", gateAddress)
	if err != nil {
		return nil, err
	}
	server.TLS = &tls.Config{Certificates: []tls.Certificate{leaf}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	return server, nil
}

func (a *lostAck) expect(ctx context.Context, status int) error {
	select {
	case got := <-a.results:
		if got != status {
			return fmt.Errorf("target HTTP %d, want %d", got, status)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(50 * time.Second):
		return fmt.Errorf("waiting for target HTTP %d, received %d requests", status, a.count.Load())
	}
}

func (a *lostAck) ledger(suffix string) error {
	raw, err := os.ReadFile(a.log)
	if err != nil || string(raw) != a.prefix+suffix {
		return fmt.Errorf("unexpected native sender ledger %q: %v", raw, err)
	}
	return nil
}

func (a *lostAck) runProbe(ctx context.Context, env *Env, next string) error {
	s := a.history
	a.original = s.impl
	server, err := a.gate(ctx)
	if err != nil {
		return err
	}
	defer server.Close()
	defer server.CloseClientConnections()
	if err := a.startWorkflow(ctx, a.url); err != nil {
		return err
	}
	if err := a.expect(ctx, 200); err != nil {
		return err
	}
	row, err := a.op.key.read(ctx)
	if err != nil || row.Version != 4 || row.transition.TransitionCount != 3 {
		return fmt.Errorf("missing target commit before kill: %v", err)
	}
	a.op.snapshot = row
	if err := a.op.verify(ctx, env); err != nil {
		return err
	}
	pending, err := a.readSender(ctx, a.url)
	if err != nil || pending.GetStatus() != callbackpb.CALLBACK_STATUS_SCHEDULED || pending.Attempt != 0 ||
		pending.LastAttemptCompleteTime != nil || pending.LastAttemptFailure != nil || pending.NextAttemptScheduleTime != nil {
		return fmt.Errorf("unexpected pre-kill sender status=%v attempt=%d: %v", pending.GetStatus(), pending.GetAttempt(), err)
	}
	if err := s.check(ctx); err != nil {
		return err
	}
	if err := a.ledger(""); err != nil {
		return err
	}
	select {
	case <-a.disconnected:
		return fmt.Errorf("sender disconnected before kill")
	default:
	}
	pid := s.cmd.Process.Pid
	if err := s.cmd.Process.Kill(); err != nil {
		return err
	}
	cmd := s.cmd
	s.cmd = nil
	if cmd.Wait() == nil || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		return fmt.Errorf("sender did not die by SIGKILL")
	}
	select {
	case <-a.disconnected:
	case <-time.After(5 * time.Second):
		return fmt.Errorf("held sender connection still open")
	}
	stopped, err := a.readSender(ctx, a.url)
	if err != nil || !proto.Equal(pending, stopped) || a.count.Load() != 1 {
		return fmt.Errorf("sender changed during SIGKILL: %v", err)
	}
	if err := a.ledger(""); err != nil {
		return err
	}
	if err := a.op.unchanged(ctx); err != nil {
		return err
	}
	fmt.Printf("Lost ACK committed sender=%s pid=%d signal=SIGKILL scheduled=0 observed=0 target=200 db=4 transition=3\n", a.original, pid)
	if err := s.launch(ctx, next); err != nil {
		return err
	}
	if s.cmd.Process.Pid == pid {
		return fmt.Errorf("missing sender replacement")
	}
	if err := a.expect(ctx, 400); err != nil {
		return err
	}
	if err := a.op.unchanged(ctx); err != nil {
		return err
	}
	fmt.Printf("Lost ACK duplicate sender=%s->%s pid=%d target=400 sql=unchanged\n", a.original, next, s.cmd.Process.Pid)
	return eventually(ctx, 20*time.Second, func() error {
		state, err := a.readSender(ctx, a.url)
		if err != nil {
			return err
		}
		if state.RequestId != pending.RequestId || state.Status != callbackpb.CALLBACK_STATUS_FAILED ||
			state.Attempt != 1 || state.LastAttemptFailure == nil || state.LastAttemptCompleteTime == nil ||
			state.NextAttemptScheduleTime != nil {
			return fmt.Errorf("sender terminal SQL status=%v attempt=%d", state.Status, state.Attempt)
		}
		desc, err := a.sender.DescribeWorkflowExecution(ctx, a.workflow, a.run)
		if err != nil || len(desc.Callbacks) != 1 {
			return fmt.Errorf("sender terminal Describe: %v", err)
		}
		cb := desc.Callbacks[0]
		if cb.State != enums.CALLBACK_STATE_FAILED || cb.Attempt != 1 {
			return fmt.Errorf("sender terminal Describe status=%v attempt=%d", cb.State, cb.Attempt)
		}
		if err := compareSenderState(state, cb); err != nil {
			return err
		}
		a.terminal = state
		return a.ledger("400 retryHeaders=0\n")
	})
}

func (a *lostAck) coldCheck(ctx context.Context, env *Env, from, to string) error {
	if err := a.history.check(ctx); err != nil {
		return err
	}
	state, err := a.readSender(ctx, a.url)
	if err != nil || !proto.Equal(a.terminal, state) || a.count.Load() != 2 {
		return fmt.Errorf("sender changed after duplicate: %v", err)
	}
	if err := a.ledger("400 retryHeaders=0\n"); err != nil {
		return err
	}
	if err := a.op.verify(ctx, env); err != nil {
		return err
	}
	if err := a.op.unchanged(ctx); err != nil {
		return err
	}
	r := a.op.receiver
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.invalid != "" || r.tlsCalls != 1 || len(r.hits) != 1 || r.hits[externalPath+"capture"] != 1 {
		return fmt.Errorf("unexpected operation starts after lost acknowledgment")
	}
	fmt.Printf("Lost ACK sender=%s->%s state=Failed attempt=1 requests=2 target=%s->%s db=3->4 transition=2->3 cold=equal\n", a.original, a.history.impl, from, to)
	return nil
}

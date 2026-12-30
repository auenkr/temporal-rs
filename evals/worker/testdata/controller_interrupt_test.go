package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	e "go.temporal.io/api/enums/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/proto"
)

// Run the Go worker out of process so both directions lose the activity with SIGKILL.
func TestControllerProcess(t *testing.T) {
	identity := os.Getenv("SWITCH_WORKER")
	ns := os.Getenv("PROVISION_NAMESPACE")
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.True(t, os.Getenv("CONTROLLER_INTERRUPT") == "1" || lostResize() && resizeMode())
	require.Equal(t, "temporal_provision_eval", os.Getenv("DBNAME"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.True(t, strings.HasPrefix(identity, "go-switch-"))
	require.True(t, strings.HasPrefix(ns, "evals-deployment-"))
	_, err := uuid.Parse(strings.TrimPrefix(ns, "evals-deployment-"))
	require.NoError(t, err)
	cli, err := client.DialContext(t.Context(), client.Options{HostPort: "127.0.0.1:7233", Namespace: ns, DataConverter: sdk.PreferProtoDataConverter})
	require.NoError(t, err)
	defer cli.Close()
	s := controllerSwitch{t: t, cli: cli}
	s.runGo(identity)
	defer s.stop()
	<-t.Context().Done()
}

type delivery struct {
	Identity string `json:"identity"`
	Run      string `json:"run"`
	Note     string `json:"note"`
}

func socketName() string { return filepath.Join(os.Getenv("RESULTS"), "provider.sock") }

func callProvider(identity, run string, raw []byte) error {
	msg := delivery{}
	if err := json.Unmarshal(raw, &msg); err != nil {
		return err
	}
	msg.Identity = identity
	msg.Run = run
	c, err := net.DialTimeout("unix", socketName(), time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	if err = c.SetDeadline(time.Now().Add(25 * time.Second)); err != nil {
		return err
	}
	if err = json.NewEncoder(c).Encode(msg); err != nil {
		return err
	}
	var ack [1]byte
	if _, err = io.ReadFull(c, ack[:]); err != nil {
		return err
	}
	if ack[0] != 1 {
		return os.ErrInvalid
	}
	return nil
}

// Provider-side idempotency is explicit. Every delivery attempts a new exclusive
// effect record keyed by the desired change, independently of workflow run ID.
type fixtureProvider struct{ listener *net.UnixListener }

func openProvider(t *testing.T) *fixtureProvider {
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketName(), Net: "unix"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	return &fixtureProvider{l}
}

func (s *controllerSwitch) accept(step string, duplicate bool) (net.Conn, string) {
	t := s.t
	l := s.provider.listener
	require.NoError(t, l.SetDeadline(time.Now().Add(55*time.Second)))
	c, err := l.AcceptUnix()
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.SetDeadline(time.Now().Add(15*time.Second)))
	var msg delivery
	require.NoError(t, json.NewDecoder(c).Decode(&msg))
	require.Equal(t, s.identity, msg.Identity)
	require.Equal(t, "scaling-"+step, msg.Note)
	_, err = uuid.Parse(msg.Run)
	require.NoError(t, err)
	path := filepath.Join(os.Getenv("RESULTS"), msg.Note+".effect")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if duplicate {
		require.ErrorIs(t, err, os.ErrExist)
		prior, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, s.run, string(prior))
		require.NotEqual(t, s.run, msg.Run)
	} else {
		require.NoError(t, err)
		require.Equal(t, s.run, msg.Run)
		_, err = f.WriteString(msg.Run)
		require.NoError(t, err)
		require.NoError(t, f.Sync())
		require.NoError(t, f.Close())
	}
	t.Logf("provider delivery %+v duplicate=%t", msg, duplicate)
	return c, msg.Run
}

func (s *controllerSwitch) interrupt(ctx context.Context, step string, req *ws.UpdateWorkerDeploymentVersionComputeConfigRequest) {
	t := s.t
	before := s.query()
	old := s.identity
	done := make(chan error, 1)
	go func() {
		_, err := s.cli.WorkflowService().UpdateWorkerDeploymentVersionComputeConfig(ctx, req)
		done <- err
	}()
	first, _ := s.accept(step, false)
	s.stop()
	s.stop = func() {}
	var b [1]byte
	_, err := first.Read(b[:])
	require.True(t, errors.Is(err, io.EOF), "missing disconnect after kill: %v", err)
	s.start(map[string]string{"add": "rust-switch-retry-add", "patch": "go-switch-retry-patch"}[step])
	second, retry := s.accept(step, true)
	require.Equal(t, before.Spec, s.query().Spec)
	_, err = second.Write([]byte{1})
	require.NoError(t, err)
	require.NoError(t, <-done)
	hist := s.history(s.run)
	data, err := proto.Marshal(hist)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "lost-"+step+".pb"), data, 0600))
	var scheduled int64
	var started, expired, failed int
	var final string
	for _, ev := range hist.Events {
		require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
		require.Nil(t, ev.GetActivityTaskFailedEventAttributes())
		require.Nil(t, ev.GetSignalExternalWorkflowExecutionInitiatedEventAttributes())
		if a := ev.GetWorkflowTaskCompletedEventAttributes(); a != nil {
			final = a.Identity
		}
		if a := ev.GetActivityTaskScheduledEventAttributes(); a.GetActivityType().GetName() == "InvokeWorkersToRegisterTaskQueues" {
			require.Zero(t, scheduled)
			scheduled = ev.EventId
			require.EqualValues(t, 1, a.RetryPolicy.GetMaximumAttempts())
			require.Equal(t, 30*time.Second, a.StartToCloseTimeout.AsDuration())
		}
		if a := ev.GetActivityTaskStartedEventAttributes(); a != nil && a.ScheduledEventId == scheduled {
			require.Equal(t, old, a.Identity)
			require.EqualValues(t, 1, a.Attempt)
			started++
		}
		if a := ev.GetActivityTaskTimedOutEventAttributes(); a != nil {
			require.Equal(t, scheduled, a.ScheduledEventId)
			require.Equal(t, e.TIMEOUT_TYPE_START_TO_CLOSE, a.Failure.GetTimeoutFailureInfo().GetTimeoutType())
			expired++
		}
		if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil {
			require.NotEqual(t, scheduled, a.ScheduledEventId)
		}
		if a := ev.GetWorkflowExecutionUpdateCompletedEventAttributes(); a != nil {
			require.NotNil(t, a.Outcome.GetFailure())
			failed++
		}
	}
	require.Equal(t, s.identity, final)
	require.Equal(t, 1, started)
	require.Equal(t, 1, expired)
	require.Equal(t, 1, failed)
	can := hist.Events[len(hist.Events)-1].GetWorkflowExecutionContinuedAsNewEventAttributes()
	require.Equal(t, retry, can.GetNewExecutionRunId())
	var carried wci.WorkerControllerInstanceWorkflowArgs
	require.NoError(t, sdk.PreferProtoDataConverter.FromPayloads(can.Input, &carried))
	require.Equal(t, before.Spec, carried.State.Spec)
	require.Equal(t, before.ValidationStatus, carried.State.ValidationStatus)
	s.replay(hist, data, old)
	s.run = retry
	t.Logf("verified interrupted %s to %s step=%s timeout=1 deliveries=2 effects=1", old, s.identity, step)
}

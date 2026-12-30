package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	e "go.temporal.io/api/enums/v1"
	h "go.temporal.io/api/history/v1"
	instance "go.temporal.io/auto-scaled-workers/wci/workflow"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/proto"
)

const switchQueue = "eval-controller-switch"

func switchWorkflow() func(workflow.Context, *wci.WorkerControllerInstanceWorkflowArgs) error {
	interval := 6 * time.Hour
	if timerMode() {
		interval = time.Minute
	}
	return func(ctx workflow.Context, args *wci.WorkerControllerInstanceWorkflowArgs) error {
		return instance.Workflow(ctx, func() instance.WorkerControllerInstanceWorkflowVersion { return instance.CancelTimersOnDeleteVersion }, func() bool { return true }, func() int { return 100 }, func() time.Duration { return interval }, args, &instance.Activities{})
	}
}

// No provider or remote clients. Validate the local task assignments and return their receipt.
func assignments(spec wci.WorkerControllerInstanceSpec) (map[string][]e.TaskQueueType, error) {
	result := map[string][]e.TaskQueueType{}
	for name, g := range spec.ScalingGroupSpecs {
		if resizeMode() {
			if name != "primary" || g.Compute.ProviderType != "test-worker-set" || g.Compute.NexusEndpoint != "" || g.Compute.Config != nil || g.Scaling == nil || g.Scaling.ScalingAlgorithm != "rate-based" || len(g.RegionIds) > 0 || len(g.TaskTypes) != 1 || g.TaskTypes[0] != e.TASK_QUEUE_TYPE_WORKFLOW {
				return nil, os.ErrPermission
			}
			if g.Scaling.Config != nil {
				if _, err := boundConfig(g.Scaling.Config); err != nil {
					return nil, err
				}
			}
		} else if g.Compute.ProviderType != "test-invoke" || g.Compute.NexusEndpoint != "" || g.Scaling == nil || g.Scaling.ScalingAlgorithm != "no-sync" || len(g.RegionIds) > 0 {
			return nil, os.ErrPermission
		}
		result[name] = g.TaskTypes
	}
	if len(result) == 0 {
		return nil, os.ErrInvalid
	}
	return result, nil
}

type controllerSwitch struct {
	t                 *testing.T
	ctx               context.Context
	cli               client.Client
	env               []string
	stop              func()
	identity, run, id string
	provider          *fixtureProvider
}

func (s *controllerSwitch) start(identity string) {
	s.identity = identity
	if strings.HasPrefix(identity, "rust-") || s.provider != nil || lostResize() {
		cmd := exec.CommandContext(s.ctx, os.Getenv("PROVISION_WORKER"))
		if strings.HasPrefix(identity, "go-") {
			cmd = exec.CommandContext(s.ctx, os.Args[0], "-test.run=^TestControllerProcess$", "-test.v")
		}
		cmd.Env = append(s.env, "SWITCH_WORKER="+identity)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		require.NoError(s.t, cmd.Start())
		s.stop = func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }
		return
	}
	s.runGo(identity)
}
func (s *controllerSwitch) runGo(identity string) {
	w := worker.New(s.cli, switchQueue, worker.Options{Identity: identity, DisableRegistrationAliasing: true})
	if timerMode() {
		registerPoll(w)
	}
	w.RegisterWorkflowWithOptions(switchWorkflow(), workflow.RegisterOptions{Name: wci.WorkerControllerInstanceWorkflowType})
	w.RegisterActivityWithOptions(func(ctx context.Context, r *instance.ValidateSpecRequest) error {
		_, err := assignments(*r.Spec)
		return err
	}, activity.RegisterOptions{Name: "ValidateSpec"})
	w.RegisterActivityWithOptions(func(ctx context.Context, r *instance.InvokeWorkersToRegisterTaskQueuesRequest) (any, error) {
		receipt, err := assignments(r.WorkerControllerInstanceSpec)
		if err != nil {
			return nil, err
		}
		if g, ok := r.WorkerControllerInstanceSpec.ScalingGroupSpecs["secondary"]; ok && err == nil && os.Getenv("CONTROLLER_INTERRUPT") == "1" {
			err = callProvider(identity, activity.GetInfo(ctx).WorkflowExecution.RunID, g.Compute.Config.GetData())
		}
		if timerMode() {
			scaling := map[string]wci.ScalingAlgorithmStatus{}
			for name := range receipt {
				if prior := r.ScalingStatus[name]; prior != nil {
					scaling[name] = prior
				}
			}
			if resizeMode() && scaling["primary"] == nil {
				scaling["primary"] = wci.ScalingAlgorithmStatus{"worker_count": 1, "polls": 0}
			}
			if boundsMode() {
				if p := r.WorkerControllerInstanceSpec.ScalingGroupSpecs["primary"].Scaling.Config; p != nil {
					scaling["primary"], err = registerBound(ctx, p, scaling["primary"])
				}
			}
			return map[string]any{"assignments": receipt, "scaling_status": scaling}, err
		}
		return receipt, err
	}, activity.RegisterOptions{Name: "InvokeWorkersToRegisterTaskQueues"})
	require.NoError(s.t, w.Start())
	s.stop = w.Stop
}

func (s *controllerSwitch) query() wci.QueryDescribeWorkerControllerInstanceResponse {
	r, err := s.cli.QueryWorkflow(s.ctx, s.id, "", wci.QueryDescribeWorkerControllerInstance)
	require.NoError(s.t, err)
	var q wci.QueryDescribeWorkerControllerInstanceResponse
	require.NoError(s.t, r.Get(&q))
	require.NotNil(s.t, q.Spec)
	require.NotNil(s.t, q.ValidationStatus)
	return q
}

func (s *controllerSwitch) history(run string) *h.History {
	it := s.cli.GetWorkflowHistory(s.ctx, s.id, run, false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	hist := &h.History{}
	for it.HasNext() {
		ev, err := it.Next()
		require.NoError(s.t, err)
		hist.Events = append(hist.Events, ev)
	}
	return hist
}

func (s *controllerSwitch) advance(next string) {
	t := s.t
	var rid string
	ready := func() bool {
		d, err := s.cli.DescribeWorkflowExecution(s.ctx, s.id, "")
		require.NoError(t, err)
		rid = d.WorkflowExecutionInfo.Execution.RunId
		if rid == s.run {
			return false
		}
		for _, ev := range s.history(rid).Events {
			if a := ev.GetWorkflowTaskCompletedEventAttributes(); a != nil {
				return a.Identity == s.identity
			}
		}
		return false
	}
	for deadline := time.Now().Add(30 * time.Second); !ready(); {
		require.True(t, time.Now().Before(deadline), "waiting for continued workflow task by %s", s.identity)
		time.Sleep(200 * time.Millisecond)
	}
	hist := s.history(s.run)
	data, err := proto.Marshal(hist)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), next+".pb"), data, 0600))
	var actions []string
	var updates, checks, timers int
	var resizeID, pullID int64
	var retried, stale int
	recovering := recoveryMode() && strings.HasSuffix(s.identity, "-recovery")
	var last string
	for _, ev := range hist.Events {
		require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
		if a := ev.GetActivityTaskFailedEventAttributes(); a != nil {
			require.True(t, driftResize())
			require.NotZero(t, resizeID)
			require.Equal(t, resizeID, a.ScheduledEventId)
			require.Equal(t, s.identity, a.Identity)
			require.Equal(t, "StaleResize", a.Failure.GetApplicationFailureInfo().GetType())
			require.Equal(t, "observed capacity changed", a.Failure.Message)
			stale++
		}
		if a := ev.GetWorkflowExecutionStartedEventAttributes(); a != nil {
			require.Equal(t, switchQueue, a.TaskQueue.Name)
		}
		if ev.GetTimerStartedEventAttributes() != nil {
			timers++
		}
		if a := ev.GetWorkflowTaskCompletedEventAttributes(); a != nil {
			last = a.Identity
		}
		if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
			actions = append(actions, a.ActivityType.Name)
			if a.ActivityType.Name == "PullStats" {
				pullID = ev.EventId
			}
			if a.ActivityType.Name == "UpdateWorkerSetSize" {
				resizeID = ev.EventId
			}
		}
		if a := ev.GetActivityTaskStartedEventAttributes(); lostResize() && a != nil && a.ScheduledEventId == resizeID {
			if recovering {
				require.EqualValues(t, 1, a.Attempt)
				require.Nil(t, a.LastFailure)
				require.Equal(t, s.identity, a.Identity)
				continue
			}
			require.EqualValues(t, 2, a.Attempt)
			require.Equal(t, s.identity, a.Identity)
			require.Equal(t, e.TIMEOUT_TYPE_START_TO_CLOSE, a.LastFailure.GetTimeoutFailureInfo().GetTimeoutType())
			retried++
		}
		if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil {
			expected := s.identity
			if a.ScheduledEventId == pullID {
				expected = resizeOrigin(expected)
			}
			require.Equal(t, expected, a.Identity)
			checks++
		}
		if a := ev.GetWorkflowExecutionUpdateCompletedEventAttributes(); a != nil {
			require.NotNil(t, a.Outcome.GetSuccess())
			updates++
		}
	}
	require.Equal(t, s.identity, last)
	require.Equal(t, 1, updates)
	if pollingBounds() && strings.Contains(s.identity,"-poll-"){
        want:=[]string{"PullStats"}
        if strings.HasSuffix(s.identity,"-up") || strings.HasSuffix(s.identity,"-down"){want=append(want,"UpdateWorkerSetSize")}
        want=append(want,"ValidateSpec","InvokeWorkersToRegisterTaskQueues")
        require.Equal(t,want,actions)
        require.Equal(t,len(want),checks)
        require.Equal(t,3,timers)
    }else if recovering {
        require.Equal(t, 7, checks)
		require.Equal(t, 6, timers)
		require.Equal(t, []string{"PullStats", "ValidateSpec", "PullStats", "PullStats", "UpdateWorkerSetSize", "ValidateSpec", "InvokeWorkersToRegisterTaskQueues"}, actions)
	} else if timerMode() && (resizeOrigin(s.identity) == "go-switch-add" || resizeOrigin(s.identity) == downWorker()) {
		if lostResize() {
			require.Equal(t, 1, retried)
		}
		if driftResize() {
			require.Equal(t, 1, stale)
		}
		require.Equal(t, len(timerCalls())+2, checks+stale)
		require.Equal(t, 4, timers)
		require.Equal(t, append(timerCalls(), "ValidateSpec", "InvokeWorkersToRegisterTaskQueues"), actions)
	} else {
		require.Equal(t, 2, checks)
		require.Equal(t, 2, timers)
		require.Equal(t, []string{"ValidateSpec", "InvokeWorkersToRegisterTaskQueues"}, actions)
	}
	require.Equal(t, rid, hist.Events[len(hist.Events)-1].GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId())
	before := s.query()
	old := s.identity
	fire := timerMode() && (next == "go-switch-add" || next == downWorker())
	var prior wci.WorkerControllerInstanceLocalState
	if fire {
		prior = s.dump()
		require.True(t, prior.NextPollTime.AsTime().After(time.Now()))
	}
	s.stop()
	s.stop = func() {}
	if fire {
		s.waitFired(rid)
	}
	s.start(next)
	after := s.query()
	require.Equal(t, before, after)
	if fire {
		if lostResize() {
			s.interruptResize(rid)
		}
		s.verifyTimers(rid, prior)
	}
	desc, err := s.cli.DescribeWorkflowExecution(s.ctx, s.id, "")
	require.NoError(t, err)
	require.Equal(t, rid, desc.WorkflowExecutionInfo.Execution.RunId)
	t.Logf("verified switch %s to %s on run %s after %s active=%s", old, next, rid, s.run, s.identity)
	s.replay(hist, data, old)
	s.run = rid
}
func (s *controllerSwitch) replay(hist *h.History, data []byte, old string) {
	t := s.t
	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: sdk.PreferProtoDataConverter})
	require.NoError(t, err)
	replayer.RegisterWorkflowWithOptions(switchWorkflow(), workflow.RegisterOptions{Name: wci.WorkerControllerInstanceWorkflowType})
	goErr := replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist)
	cmd := exec.CommandContext(s.ctx, os.Getenv("PROVISION_WORKER"))
	cmd.Env = append(s.env, "SWITCH_WORKER=replay", "SWITCH_RUN="+s.run)
	cmd.Stdin = bytes.NewReader(data)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	rustErr := cmd.Run()
	if goErr != nil || rustErr != nil {
		t.Errorf("closed run %s replay errors Go %v Rust %v", s.run, goErr, rustErr)
	} else {
		t.Logf("verified dual replay %s %s", old, s.run)
	}
}

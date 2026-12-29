package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	instance "go.temporal.io/auto-scaled-workers/wci/workflow"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	algo "go.temporal.io/auto-scaled-workers/wci/workflow/scaling_algorithm"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func resizeMode() bool     { return os.Getenv("CONTROLLER_RESIZE") == "1" }
func observedPath() string { return filepath.Join(os.Getenv("RESULTS"), "capacity") }

func registerResize(w worker.Worker) {
	w.RegisterActivityWithOptions(func(ctx context.Context, r *instance.UpdateWorkerSetSizeActivityRequest) error {
		info := activity.GetInfo(ctx)
		if info.Attempt != 1 || r.ComputeConfig == nil || r.ComputeConfig.ProviderType != "test-worker-set" || r.ComputeConfig.NexusEndpoint != "" || r.ComputeConfig.Config != nil || r.UpdatedSize < 1 || r.UpdatedSize > 4 {
			return os.ErrPermission
		}
		prior, err := os.ReadFile(observedPath())
		if err != nil {
			return err
		}
		path := filepath.Join(os.Getenv("RESULTS"), info.WorkflowExecution.RunID+".resize")
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		defer f.Close()
		if _, err = fmt.Fprintf(f, "%s->%d", prior, r.UpdatedSize); err != nil {
			return err
		}
		return os.WriteFile(observedPath(), []byte(fmt.Sprint(r.UpdatedSize)), 0600)
	}, activity.RegisterOptions{Name: "UpdateWorkerSetSize"})
}

func verifyResize(t *testing.T, ctx context.Context, cli client.Client, env []string, ns, nsID string) {
	require.NoError(t, os.WriteFile(observedPath(), []byte("1"), 0600))
	s := controllerSwitch{t: t, ctx: ctx, cli: cli, env: env, id: "temporal-sys-worker-controller-instance:eval-rust-created:created"}
	s.start("rust-switch-create")
	defer func() { s.stop() }()
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: s.id, TaskQueue: switchQueue}, wci.WorkerControllerInstanceWorkflowType,
		&wci.WorkerControllerInstanceWorkflowArgs{NamespaceName: ns, NamespaceId: nsID, DeploymentName: "eval-rust-created", BuildId: "created"})
	require.NoError(t, err)
	s.run = run.GetRunID()
	for i, next := range []string{"go-switch-add", "rust-switch-patch", "go-switch-final"} {
		group := map[string]any{"spec": map[string]any{"task_types": []int{1}, "compute": map[string]any{"provider_type": "test-worker-set"}, "scaling": map[string]any{"scaling_algorithm": "rate-based"}}}
		req := map[string]any{"identity": "resize-fixture", "upsert_scaling_groups": map[string]any{"primary": group}}
		u, err := cli.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: s.id, RunID: s.run, UpdateName: "update-worker-controller-instance", WaitForStage: client.WorkflowUpdateStageCompleted, Args: []any{req}})
		require.NoError(t, err)
		require.NoError(t, u.Get(ctx, nil))
		s.advance(next)
		state := s.dump()
		want := []int{3, 2, 2}[i]
		require.EqualValues(t, want, state.ScalingStatus["primary"]["worker_count"])
		observed, err := os.ReadFile(observedPath())
		require.NoError(t, err)
		require.Equal(t, fmt.Sprint(want), string(observed))
		desc, err := cli.DescribeWorkflowExecution(ctx, s.id, "")
		require.NoError(t, err)
		require.Equal(t, run.GetRunID(), desc.WorkflowExecutionInfo.FirstRunId)
		t.Logf("persisted desired=%d observed=%s worker=%s", want, observed, next)
	}
}

func (s *controllerSwitch) verifyResizeEffect(run string, prior, after wci.WorkerControllerInstanceLocalState) {
	t := s.t
	from, to := 1, 3
	if s.identity == "rust-switch-patch" {
		from, to = 3, 2
	}
	require.EqualValues(t, from, prior.ScalingStatus["primary"]["worker_count"])
	require.EqualValues(t, to, after.ScalingStatus["primary"]["worker_count"])
	require.EqualValues(t, 2, after.ScalingStatus["primary"]["ewma_per_consumer_capacity"])
	if from == 3 {
		require.Equal(t, prior.ScalingStatus["primary"]["last_scale_up_time_ms"], after.ScalingStatus["primary"]["last_scale_up_time_ms"])
		require.Positive(t, after.ScalingStatus["primary"]["last_scale_down_time_ms"])
		require.Zero(t, after.ScalingStatus["primary"]["ewma_arrival_rate"])
	}
	receipt, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), run+".resize"))
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%d->%d", from, to), string(receipt))
	t.Logf("verified resize worker=%s run=%s observed=%s", s.identity, run, receipt)
}

func rateDecision(ctx context.Context, prior wci.ScalingAlgorithmStatus, metrics wci.QueueTypeScalingMetrics) (*algo.MetricsPollResponse, error) {
	a, err := algo.NewScalingAlgorithmRateBased(ctx)
	if err != nil {
		return nil, err
	}
	config := wci.ScalingAlgorithmConfig{"min_count": int64(1), "initial_count": int64(1), "max_count": int64(4), "max_scale_up_step": int64(2), "metrics_poll_interval_ms": int64(80000), "ewma_alpha": float64(1)}
	if err = a.ValidateConfig(ctx, config); err != nil {
		return nil, err
	}
	return a.ProcessMetricsPoll(ctx, config, prior, algo.ScalingMetricsSnapshot{Workflow: &metrics})
}

func resizePoll(ctx context.Context, r *instance.PullStatsActivityRequest) (*instance.PullStatsActivityResponse, error) {
	prior := r.ScalingStatus["primary"]
	polls, _ := prior["polls"].(float64)
	metrics := wci.QueueTypeScalingMetrics{}
	if polls == 0 {
		metrics = wci.QueueTypeScalingMetrics{LastArrivalRate: 100, LastProcessingRate: 2, LastBacklogCount: 1000}
	}
	resp, err := rateDecision(ctx, prior, metrics)
	if err != nil {
		return nil, err
	}
	resp.Status["polls"] = polls + 1
	for i := range resp.Actions {
		resp.Actions[i].ScalingGroupKey = "primary"
	}
	return &instance.PullStatsActivityResponse{Actions: resp.Actions, UpdatedScalingStatus: map[string]wci.ScalingAlgorithmStatus{"primary": resp.Status}, NextPollSeconds: uint32(resp.NextPoll.Seconds())}, nil
}

func TestResizeBounds(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	var rows []map[string]any
	for _, v := range [][6]int64{
		{1, 0, 0, 0, 0, 1}, {1, 100, 2, 1000, 0, 3}, {3, 100, 6, 1000, 0, 4}, {4, 100, 8, 1000, 0, 4},
		{4, 0, 0, 0, 0, 3}, {2, 0, 0, 0, 0, 1}, {1, 2, 0, 0, 0, 2}, {1, 0, 0, 1, 0, 2},
		{1, 100, 2, 1000, 1, 1}, {4, 0, 0, 0, 2, 4}, {4, 0, 0, 0, 3, 4},
	} {
		prior := wci.ScalingAlgorithmStatus{"worker_count": v[0]}
		if v[4] > 0 {
			prior[[]string{"", "last_scale_up_time_ms", "last_scale_down_time_ms", "last_no_sync_match_time_ms"}[v[4]]] = time.Now().UnixMilli()
		}
		resp, err := rateDecision(t.Context(), prior, wci.QueueTypeScalingMetrics{LastArrivalRate: float32(v[1]), LastProcessingRate: float32(v[2]), LastBacklogCount: v[3]})
		require.NoError(t, err)
		require.EqualValues(t, v[5], resp.Status["worker_count"], "%v", v)
		if v[0] == v[5] {
			require.Empty(t, resp.Actions)
		} else {
			require.Len(t, resp.Actions, 1)
			require.Equal(t, algo.ActionTypeUpdateWorkerSetSize, resp.Actions[0].Action)
			require.EqualValues(t, v[5], *resp.Actions[0].Count)
		}
		rows = append(rows, map[string]any{"current": v[0], "arrival": v[1], "dispatch": v[2], "backlog": v[3], "blocked": v[4], "planned": resp.Status["worker_count"]})
	}
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "resize-bounds.json"), data, 0600))
}

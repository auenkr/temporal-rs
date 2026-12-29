package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	instance "go.temporal.io/auto-scaled-workers/wci/workflow"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	algo "go.temporal.io/auto-scaled-workers/wci/workflow/scaling_algorithm"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"
)

func actionMode() bool { return os.Getenv("CONTROLLER_ACTIONS") == "1" }

func decision(ctx context.Context, backlog int64, prior wci.ScalingAlgorithmStatus, secondary bool) (*algo.MetricsPollResponse, error) {
	a, err := algo.NewScalingAlgorithmNoSync(ctx)
	if err != nil {
		return nil, err
	}
	config := wci.ScalingAlgorithmConfig{"scale_up_backlog_threshold": int64(2), "scale_up_cooloff_ms": int64(5000), "max_worker_lifetime_ms": int64(600000), "metrics_poll_interval_ms": int64(80000)}
	if err = a.ValidateConfig(ctx, config); err != nil {
		return nil, err
	}
	q := &wci.QueueTypeScalingMetrics{LastBacklogCount: backlog}
	metrics := algo.ScalingMetricsSnapshot{Workflow: q}
	if secondary {
		metrics = algo.ScalingMetricsSnapshot{Activity: q}
	}
	return a.ProcessMetricsPoll(ctx, config, prior, metrics)
}

func TestControllerBounds(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	var vectors []map[string]any
	for _, v := range [][3]int64{{0, 610000, 0}, {1, 60000, 0}, {2, 60000, 0}, {3, 60000, 1}, {1000000, 60000, 1}, {1000000, 0, 0}, {1, 610000, 1}, {3, -10000, 0}} {
		last := time.Now().UnixMilli() - v[1]
		resp, err := decision(t.Context(), v[0], wci.ScalingAlgorithmStatus{"last_scale_up_time_ms": last}, false)
		require.NoError(t, err)
		require.Len(t, resp.Actions, int(v[2]))
		require.Equal(t, 80*time.Second, *resp.NextPoll)
		if len(resp.Actions) > 0 {
			require.Equal(t, algo.ActionTypeInvokeWorker, resp.Actions[0].Action)
			require.Nil(t, resp.Actions[0].Count)
		} else {
			require.EqualValues(t, last, resp.Status["last_scale_up_time_ms"])
		}
		vectors = append(vectors, map[string]any{"backlog": v[0], "elapsed": v[1], "invocations": len(resp.Actions)})
	}
	b, err := json.Marshal(vectors)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "bounds.json"), b, 0600))
}

func registerInvoke(w worker.Worker) {
	w.RegisterActivityWithOptions(func(ctx context.Context, r *instance.InvokeWorkerActivityRequest) error {
		info := activity.GetInfo(ctx)
		if r.ComputeConfig == nil || r.ComputeConfig.ProviderType != "test-invoke" || r.ComputeConfig.NexusEndpoint != "" || info.Attempt != 1 {
			return os.ErrPermission
		}
		var p struct {
			Note string `json:"note"`
		}
		if err := json.Unmarshal(r.ComputeConfig.Config.GetData(), &p); err != nil {
			return err
		}
		if p.Note != "eval-local" && p.Note != "scaling-add" {
			return os.ErrInvalid
		}
		f, err := os.OpenFile(filepath.Join(os.Getenv("RESULTS"), p.Note+".invoke"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = f.WriteString(info.WorkflowExecution.RunID)
		return err
	}, activity.RegisterOptions{Name: "InvokeWorker"})
}

func (s *controllerSwitch) checkEffect(run string, prior, after wci.WorkerControllerInstanceLocalState) {
	t := s.t
	note, group := "eval-local", "primary"
	if len(prior.Spec.ScalingGroupSpecs) == 2 {
		note, group = "scaling-add", "secondary"
		require.Equal(t, prior.ScalingStatus["primary"]["last_scale_up_time_ms"], after.ScalingStatus["primary"]["last_scale_up_time_ms"])
	}
	b, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), note+".invoke"))
	require.NoError(t, err)
	require.Equal(t, run, string(b))
	require.Positive(t, after.ScalingStatus[group]["last_scale_up_time_ms"])
	t.Logf("verified bounded invocation worker=%s group=%s note=%s run=%s", s.identity, group, note, run)
}

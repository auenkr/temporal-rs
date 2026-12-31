package main

import (
	"context"
	"encoding/json"
	"fmt"

	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	e "go.temporal.io/api/enums/v1"
	instance "go.temporal.io/auto-scaled-workers/wci/workflow"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	algo "go.temporal.io/auto-scaled-workers/wci/workflow/scaling_algorithm"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/proto"
)

func boundsMode() bool { return os.Getenv("RESIZE_BOUNDS") == "1" }
func boundPayload(minimum, maximum int64) *common.Payload {
	p, err := sdk.PreferProtoDataConverter.ToPayload(map[string]int64{"min_count": minimum, "max_count": maximum, "initial_count": minimum})
	if err != nil {
		panic(err)
	}
	return p
}
func boundConfig(p *common.Payload) (wci.ScalingAlgorithmConfig, error) {
	if !boundsMode() {
		return nil, os.ErrPermission
	}
	var cfg map[string]int64
	if err := sdk.PreferProtoDataConverter.FromPayload(p, &cfg); err != nil {
		return nil, err
	}
	min, max := cfg["min_count"], cfg["max_count"]
	if len(cfg) != 3 || cfg["initial_count"] != min || !(min == 3 && max == 4 || min == 1 && (max == 2 || max == 4)) {
		return nil, os.ErrPermission
	}
	return wci.ScalingAlgorithmConfig{"min_count": min, "initial_count": min, "max_count": max}, nil
}
func registerBound(ctx context.Context, p *common.Payload, prior wci.ScalingAlgorithmStatus) (wci.ScalingAlgorithmStatus, error) {
	cfg, err := boundConfig(p)
	if err != nil {
		return nil, err
	}
	a, err := algo.NewScalingAlgorithmRateBased(ctx)
	if err != nil {
		return nil, err
	}
	if err = a.ValidateConfig(ctx, cfg); err != nil {
		return nil, err
	}
	result, err := a.TaskQueueRegistrationActions(ctx, cfg, prior)
	if err != nil {
		return nil, err
	}
	if len(result.Actions) != 1 || result.Actions[0].Action != algo.ActionTypeUpdateWorkerSetSize || result.Actions[0].Count == nil {
		return nil, os.ErrInvalid
	}
	count := *result.Actions[0].Count
	if count < 1 || count > 4 {
		return nil, os.ErrInvalid
	}
	observed, err := os.ReadFile(observedPath())
	if err != nil {
		return nil, err
	}
	path := filepath.Join(os.Getenv("RESULTS"), activity.GetInfo(ctx).WorkflowExecution.RunID+".bound")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if _, err = fmt.Fprintf(f, "%s->%d", observed, count); err != nil {
		return nil, err
	}
	if err = os.WriteFile(observedPath(), []byte(fmt.Sprint(count)), 0600); err != nil {
		return nil, err
	}
	result.Status["polls"] = prior["polls"]
	return result.Status, nil
}

func pollingBounds() bool { return os.Getenv("BOUNDS_POLL") == "1" }
func recoveryMode() bool  { return os.Getenv("RESIZE_RECOVERY") == "1" }
func driftResize() bool   { return os.Getenv("RESIZE_DRIFT") == "1" }
func goControl() bool     { return driftResize() && os.Getenv("RESIZE_PEERS") == "go" }
func downWorker() string {
	if goControl() {
		return "go-switch-patch"
	}
	return "rust-switch-patch"
}
func lostResize() bool { return os.Getenv("RESIZE_INTERRUPT") == "1" }
func resizeOrigin(identity string) string {
	switch identity {
	case "rust-switch-retry-up", "go-switch-retry-up":
		return "go-switch-add"
	case "go-switch-retry-down":
		return downWorker()
	}
	return identity
}

func resizeMode() bool     { return os.Getenv("CONTROLLER_RESIZE") == "1" }
func observedPath() string { return filepath.Join(os.Getenv("RESULTS"), "capacity") }

func registerResize(w worker.Worker) {
	w.RegisterActivityWithOptions(func(ctx context.Context, r *instance.UpdateWorkerSetSizeActivityRequest) error {
		info := activity.GetInfo(ctx)
		if (info.Attempt != 1 && !(lostResize() && info.Attempt == 2)) || r.ComputeConfig == nil || r.ComputeConfig.ProviderType != "test-worker-set" || r.ComputeConfig.NexusEndpoint != "" || r.ComputeConfig.Config != nil || r.UpdatedSize < 1 || r.UpdatedSize > 4 {
			return os.ErrPermission
		}
		prior, err := os.ReadFile(observedPath())
		if err != nil {
			return err
		}
		path := filepath.Join(os.Getenv("RESULTS"), info.WorkflowExecution.RunID+".resize")
		if info.Attempt == 2 {
			return reconcileResize(path, prior, r.UpdatedSize, info.ActivityID)
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		defer f.Close()
		if _, err = fmt.Fprintf(f, "%s->%d", prior, r.UpdatedSize); err != nil {
			return err
		}
		if err = os.WriteFile(observedPath(), []byte(fmt.Sprint(r.UpdatedSize)), 0600); err != nil || !lostResize() || os.Getenv("SWITCH_WORKER") == "go-switch-recovery" {
			return err
		}
		if err = f.Sync(); err != nil {
			return err
		}
		if err = os.WriteFile(path+".pending", []byte(info.ActivityID), 0600); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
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
	if pollingBounds() {
		s.boundsCycles(run.GetRunID())
		return
	}
	workers := []string{"go-switch-add", downWorker(), "go-switch-final"}
	if recoveryMode() {
		workers[2] = "rust-switch-recovery"
		if goControl() {
			workers[2] = "go-switch-recovery"
		}
		workers = append(workers, "go-switch-final")
	}
	if boundsMode() {
		prefix := "rust-switch-"
		if goControl() {
			prefix = "go-switch-"
		}
		workers = append(workers[:2], prefix+"minimum", prefix+"maximum", prefix+"widen", "go-switch-final")
	}
	for i, next := range workers {
		group := map[string]any{"spec": map[string]any{"task_types": []int{1}, "compute": map[string]any{"provider_type": "test-worker-set"}, "scaling": map[string]any{"scaling_algorithm": "rate-based"}}}
		var payload *common.Payload
		var previous time.Time
		owner, runID := s.identity, s.run
		if i >= 3 && boundsMode() {
			b := [][2]int64{{3, 4}, {1, 2}, {1, 4}}[i-3]
			payload = boundPayload(b[0], b[1])
			group["update_mask"] = []string{"scaler.details"}
			group["spec"].(map[string]any)["scaling"].(map[string]any)["config"] = payload
			previous = s.dump().ValidationStatus.LastValidationTime
			if i > 3 {
				require.NoError(t, os.WriteFile(observedPath(), []byte("4"), 0600))
			}
		}
		req := map[string]any{"identity": "resize-fixture", "upsert_scaling_groups": map[string]any{"primary": group}}
		u, err := cli.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: s.id, RunID: s.run, UpdateName: "update-worker-controller-instance", WaitForStage: client.WorkflowUpdateStageCompleted, Args: []any{req}})
		require.NoError(t, err)
		require.NoError(t, u.Get(ctx, nil))
		if os.Getenv("RESIZE_ORDER") == "1" {
			s.orderProbe(group)
			return
		}
		s.advance(next)
		state := s.dump()
		want := []int{3, 2, 2, 4, 2, 2}[i]
		if payload != nil {
			want = []int{3, 2, 2}[i-3]
			require.Equal(t, payload.Data, state.Spec.ScalingGroupSpecs["primary"].Scaling.Config.GetData())
			require.Equal(t, "success", string(state.ValidationStatus.Status))
			require.True(t, state.ValidationStatus.LastValidationTime.After(previous))
			require.EqualValues(t, 2, state.ScalingStatus["primary"]["polls"])
			effect, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), runID+".bound"))
			require.NoError(t, err)
			require.Equal(t, []string{"1->3", "4->2", "4->2"}[i-3], string(effect))
			t.Logf("verified bounds step=%d owner=%s desired=%d effect=%s validation=success polls=2", i-2, owner, want, effect)
		}
		require.EqualValues(t, want, state.ScalingStatus["primary"]["worker_count"])
		observed, err := os.ReadFile(observedPath())
		require.NoError(t, err)
		expected := want
		if driftResize() && payload == nil {
			expected = []int{4, 1, 1, 4}[i]
		}
		require.Equal(t, fmt.Sprint(expected), string(observed))
		desc, err := cli.DescribeWorkflowExecution(ctx, s.id, "")
		require.NoError(t, err)
		require.Equal(t, run.GetRunID(), desc.WorkflowExecutionInfo.FirstRunId)
		t.Logf("persisted desired=%d observed=%s worker=%s", want, observed, s.identity)
		if recoveryMode() && i == 2 {
			s.observeRecovery()
		}
	}
}

func (s *controllerSwitch) verifyResizeEffect(run string, prior, after wci.WorkerControllerInstanceLocalState) {
	t := s.t
	from, to := 1, 3
	if resizeOrigin(s.identity) == downWorker() {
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
	if driftResize() && from == 3 {
		from = 4
	}
	require.Equal(t, fmt.Sprintf("%d->%d", from, to), string(receipt))
	t.Logf("verified resize worker=%s run=%s observed=%s", s.identity, run, receipt)
}

func rateDecision(ctx context.Context, prior wci.ScalingAlgorithmStatus, metrics wci.QueueTypeScalingMetrics, overrides ...wci.ScalingAlgorithmConfig) (*algo.MetricsPollResponse, error) {
	a, err := algo.NewScalingAlgorithmRateBased(ctx)
	if err != nil {
		return nil, err
	}
	config := wci.ScalingAlgorithmConfig{"min_count": int64(1), "initial_count": int64(1), "max_count": int64(4), "max_scale_up_step": int64(2), "metrics_poll_interval_ms": int64(80000), "ewma_alpha": float64(1)}
	for _, cfg := range overrides {
		for k, v := range cfg {
			config[k] = v
		}
	}
	if err = a.ValidateConfig(ctx, config); err != nil {
		return nil, err
	}
	return a.ProcessMetricsPoll(ctx, config, prior, algo.ScalingMetricsSnapshot{Workflow: &metrics})
}

func resizePoll(ctx context.Context, r *instance.PullStatsActivityRequest) (*instance.PullStatsActivityResponse, error) {
	prior := r.ScalingStatus["primary"]
	polls, _ := prior["polls"].(float64)
	metrics := wci.QueueTypeScalingMetrics{}
	if recoveryMode() && polls >= 2 {
		metrics = wci.QueueTypeScalingMetrics{LastArrivalRate: 2, LastProcessingRate: 2}
	}
	if polls == 0 || recoveryMode() && polls >= 4 {
		metrics = wci.QueueTypeScalingMetrics{LastArrivalRate: 100, LastProcessingRate: 2, LastBacklogCount: 1000}
	}
	var cfg wci.ScalingAlgorithmConfig
	if pollingBounds() {
		var err error
		cfg, err = boundConfig(r.Spec.ScalingGroupSpecs["primary"].Scaling.Config)
		if err != nil {
			return nil, err
		}
		metrics = wci.QueueTypeScalingMetrics{}
		if polls == 1 || polls == 2 {
			metrics = wci.QueueTypeScalingMetrics{LastArrivalRate: 100, LastProcessingRate: 4, LastBacklogCount: 1000}
		}
	}
	resp, err := rateDecision(ctx, prior, metrics, cfg)
	if err != nil {
		return nil, err
	}
	if pollingBounds() {
		interval := 30 * time.Second
		resp.NextPoll = &interval
	}
	resp.Status["polls"] = polls + 1
	for i := range resp.Actions {
		resp.Actions[i].ScalingGroupKey = "primary"
	}
	if lostResize() {
		// Keep the second stats deadline before the fresh one-minute validation timer.
		interval := 40 * time.Second
		if recoveryMode() && polls >= 2 {
			interval = 30 * time.Second
		}
		resp.NextPoll = &interval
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

func reconcileResize(path string, observed []byte, size int32, id string) error {
	receipt, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	first, err := os.ReadFile(path + ".pending")
	if err != nil {
		return err
	}
	if !strings.HasSuffix(string(receipt), "->"+fmt.Sprint(size)) || string(first) != id {
		return os.ErrInvalid
	}
	if string(observed) != fmt.Sprint(size) {
		f, err := os.OpenFile(path+".stale", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		defer f.Close()
		if _, err = f.WriteString(id); err != nil {
			return err
		}
		return temporal.NewNonRetryableApplicationError("observed capacity changed", "StaleResize", nil)
	}
	f, err := os.OpenFile(path+".reconciled", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(id)
	return err
}

func (s *controllerSwitch) interruptResize(run string) {
	t := s.t
	origin := s.identity
	to := 3
	replacement := "rust-switch-retry-up"
	if goControl() {
		replacement = "go-switch-retry-up"
	}
	if origin == downWorker() {
		to = 2
		replacement = "go-switch-retry-down"
	}
	path := filepath.Join(os.Getenv("RESULTS"), run+".resize")
	var id string
	for deadline := time.Now().Add(25 * time.Second); ; {
		b, err := os.ReadFile(path + ".pending")
		if err == nil && len(b) > 0 {
			id = string(b)
			break
		}
		require.True(t, time.Now().Before(deadline), "awaiting applied resize on %s", origin)
		time.Sleep(100 * time.Millisecond)
	}
	// Prove the server still has the first attempt in flight after application.
	desc, err := s.cli.DescribeWorkflowExecution(s.ctx, s.id, run)
	require.NoError(t, err)
	require.Len(t, desc.PendingActivities, 1)
	pending := desc.PendingActivities[0]
	require.Equal(t, id, pending.ActivityId)
	require.Equal(t, "UpdateWorkerSetSize", pending.ActivityType.Name)
	require.EqualValues(t, 1, pending.Attempt)
	require.Equal(t, e.PENDING_ACTIVITY_STATE_STARTED, pending.State)
	require.Equal(t, origin, pending.LastWorkerIdentity)
	before := s.dump()
	require.EqualValues(t, to, before.ScalingStatus["primary"]["worker_count"])
	observed, err := os.ReadFile(observedPath())
	require.NoError(t, err)
	require.Equal(t, fmt.Sprint(to), string(observed))
	s.stop()
	s.stop = func() {}
	expected := to
	marker := ".reconciled"
	if driftResize() {
		expected = map[int]int{3: 4, 2: 1}[to]
		require.True(t, expected >= 1 && expected <= 4)
		require.NoError(t, os.WriteFile(observedPath(), []byte(fmt.Sprint(expected)), 0600))
		marker = ".stale"
	}
	files := []string{observedPath(), path}
	stats := make([]os.FileInfo, len(files))
	for i, file := range files {
		stats[i], err = os.Stat(file)
		require.NoError(t, err)
	}
	s.start(replacement)
	for deadline := time.Now().Add(155 * time.Second); ; {
		b, err := os.ReadFile(path + marker)
		if err == nil && len(b) > 0 {
			require.Equal(t, id, string(b))
			break
		}
		require.True(t, time.Now().Before(deadline), "awaiting attempt two on %s", replacement)
		time.Sleep(time.Second)
	}
	for i, file := range files {
		current, err := os.Stat(file)
		require.NoError(t, err)
		require.True(t, os.SameFile(stats[i], current))
		require.Equal(t, stats[i].ModTime(), current.ModTime())
	}
	after := s.dump()
	require.Equal(t, before.ScalingStatus, after.ScalingStatus)
	if driftResize() {
		_, statErr := os.Stat(path + ".reconciled")
		require.True(t, os.IsNotExist(statErr))
		readback, err := os.ReadFile(observedPath())
		require.NoError(t, err)
		require.Equal(t, fmt.Sprint(expected), string(readback))
		t.Logf("verified stale rejection %s to %s run=%s activity=%s desired=%d observed=%d stale_writes=0", origin, replacement, run, id, to, expected)
		return
	}
	t.Logf("verified reconciliation %s to %s run=%s activity=%s observed=%d writes=1", origin, replacement, run, id, to)
}

func (s *controllerSwitch) observeRecovery() {
	t := s.t
	initial := s.dump()
	original, err := os.Stat(observedPath())
	require.NoError(t, err)
	path := filepath.Join(os.Getenv("RESULTS"), s.run+".resize")
	for poll := 3; poll <= 5; poll++ {
		deadline := time.Now().Add(65 * time.Second)
		for {
			require.True(t, time.Now().Before(deadline), "waiting for poll %d", poll)
			state := s.dump()
			if state.ScalingStatus["primary"]["polls"] != float64(poll) {
				time.Sleep(time.Second)
				continue
			}
			require.Equal(t, initial.Spec, state.Spec)
			require.Equal(t, initial.ConflictToken, state.ConflictToken)
			require.Equal(t, "success", string(state.ValidationStatus.Status))
			if poll >= 4 {
				require.True(t, state.ValidationStatus.LastValidationTime.After(initial.ValidationStatus.LastValidationTime))
			}
			desired, observed, writes := 2, "1", 0
			if poll == 5 {
				receipt, err := os.ReadFile(path)
				if os.IsNotExist(err) || len(receipt) == 0 {
					time.Sleep(time.Second)
					continue
				}
				require.NoError(t, err)
				require.Equal(t, "1->4", string(receipt))
				desired, observed, writes = 4, "4", 1
			} else {
				_, err := os.Stat(path)
				require.True(t, os.IsNotExist(err))
				info, err := os.Stat(observedPath())
				require.NoError(t, err)
				require.True(t, os.SameFile(original, info))
				require.Equal(t, original.ModTime(), info.ModTime())
			}
			require.EqualValues(t, desired, state.ScalingStatus["primary"]["worker_count"])
			capacity, err := os.ReadFile(observedPath())
			require.NoError(t, err)
			require.Equal(t, observed, string(capacity))
			t.Logf("verified recovery poll=%d desired=%d observed=%s validation=success writes=%d", poll, desired, observed, writes)
			break
		}
	}
}

func (s *controllerSwitch) boundsCycles(first string) {
	t := s.t
	prefix := "rust-switch-"
	if os.Getenv("RESIZE_PEERS") == "go" {
		prefix = "go-switch-"
	}
	for i, next := range []string{prefix + "configure", prefix + "poll-floor", prefix + "poll-ceiling", prefix + "poll-up", prefix + "poll-down", "go-switch-final"} {
		scaling := map[string]any{"scaling_algorithm": "rate-based"}
		group := map[string]any{"spec": map[string]any{"task_types": []int{1}, "compute": map[string]any{"provider_type": "test-worker-set"}, "scaling": scaling}}
		var payload *common.Payload
		if i > 0 {
			b := [][2]int64{{3, 4}, {1, 2}, {1, 4}, {1, 4}, {1, 4}}[i-1]
			payload = boundPayload(b[0], b[1])
			scaling["config"] = payload
			group["update_mask"] = []string{"scaler.details"}
		}
		old := s.run
		req := map[string]any{"identity": "poll-fixture", "upsert_scaling_groups": map[string]any{"primary": group}}
		u, err := s.cli.UpdateWorkflow(s.ctx, client.UpdateWorkflowOptions{WorkflowID: s.id, RunID: old, UpdateName: "update-worker-controller-instance", WaitForStage: client.WorkflowUpdateStageCompleted, Args: []any{req}})
		require.NoError(t, err)
		require.NoError(t, u.Get(s.ctx, nil))
		s.advance(next)
		before := s.dump()
		require.Equal(t, "success", string(before.ValidationStatus.Status))
		if i == 0 {
			continue
		}
		require.Equal(t, payload.Data, before.Spec.ScalingGroupSpecs["primary"].Scaling.Config.GetData())
		registration, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), old+".bound"))
		require.NoError(t, err)
		require.Equal(t, []string{"1->3", "3->2", "2->2", "4->4", "3->3"}[i-1], string(registration))
		prior := []int{3, 2, 2, 4, 3}[i-1]
		require.EqualValues(t, prior, before.ScalingStatus["primary"]["worker_count"])
		require.EqualValues(t, i-1, before.ScalingStatus["primary"]["polls"])
		observed, err := os.ReadFile(observedPath())
		require.NoError(t, err)
		require.Equal(t, fmt.Sprint(prior), string(observed))
		if i == 5 {
			break
		}
		want := []int{3, 2, 4, 3}[i-1]
		deadline := time.Now().Add(50 * time.Second)
		for {
			require.True(t, time.Now().Before(deadline), "waiting for configured poll %d", i)
			state := s.dump()
			if state.ScalingStatus["primary"]["polls"] != float64(i) || !state.NextPollTime.AsTime().After(before.NextPollTime.AsTime()) {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			require.Equal(t, before.Spec, state.Spec)
			require.Equal(t, before.ValidationStatus, state.ValidationStatus)
			require.EqualValues(t, want, state.ScalingStatus["primary"]["worker_count"])
			capacity, err := os.ReadFile(observedPath())
			require.NoError(t, err)
			require.Equal(t, fmt.Sprint(want), string(capacity))
			effect, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), s.run+".resize"))
			if want == prior {
				require.True(t, os.IsNotExist(err))
			} else {
				require.NoError(t, err)
				require.Equal(t, fmt.Sprintf("%d->%d", prior, want), string(effect))
			}
			t.Logf("verified configured poll=%d prior=%d desired=%d observed=%s write=%t validation=success", i, prior, want, capacity, want != prior)
			break
		}
	}
	d, err := s.cli.DescribeWorkflowExecution(s.ctx, s.id, "")
	require.NoError(t, err)
	require.Equal(t, first, d.WorkflowExecutionInfo.FirstRunId)
}

// Exercise the normal controller update handler while its timer callback
// is awaiting the first resize. Only registration can change capacity here.
func (s *controllerSwitch) orderProbe(group map[string]any) {
	t := s.t
	origin, replacement := "go-switch-add", "rust-switch-retry-up"
	if !goControl() {
		origin, replacement = "rust-switch-patch", "go-switch-retry-down"
	}
	var run string
	require.Eventually(t, func() bool {
		d, err := s.cli.DescribeWorkflowExecution(s.ctx, s.id, "")
		if err != nil {
			return false
		}
		run = d.WorkflowExecutionInfo.Execution.RunId
		if run == s.run {
			return false
		}
		for _, ev := range s.history(run).Events {
			if ev.GetWorkflowTaskCompletedEventAttributes() != nil {
				return true
			}
		}
		return false
	}, 30*time.Second, 200*time.Millisecond)
	s.stop()
	s.stop = func() {}
	s.run = run
	s.waitFired(run)
	s.start(origin)
	base := filepath.Join(os.Getenv("RESULTS"), run)
	var id string
	require.Eventually(t, func() bool {
		data, err := os.ReadFile(base + ".resize.pending")
		id = string(data)
		return err == nil && id != ""
	}, 30*time.Second, 100*time.Millisecond)
	pending := func() {
		d, err := s.cli.DescribeWorkflowExecution(s.ctx, s.id, run)
		require.NoError(t, err)
		require.Len(t, d.PendingActivities, 1)
		a := d.PendingActivities[0]
		require.Equal(t, id, a.ActivityId)
		require.Equal(t, origin, a.LastWorkerIdentity)
		require.Equal(t, "UpdateWorkerSetSize", a.ActivityType.Name)
		require.Equal(t, e.PENDING_ACTIVITY_STATE_STARTED, a.State)
		require.EqualValues(t, 1, a.Attempt)
	}
	pending()
	read := func(path, want string) {
		b, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, want, string(b))
	}
	read(base+".resize", "1->3")
	read(observedPath(), "3")
	group["update_mask"] = []string{"scaler.details"}
	group["spec"].(map[string]any)["scaling"].(map[string]any)["config"] = boundPayload(1, 2)
	req := map[string]any{"identity": "resize-fixture", "upsert_scaling_groups": map[string]any{"primary": group}}
	ctx, cancel := context.WithTimeout(s.ctx, 45*time.Second)
	defer cancel()
	u, err := s.cli.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: s.id, RunID: run, UpdateName: "update-worker-controller-instance", WaitForStage: client.WorkflowUpdateStageCompleted, Args: []any{req}})
	require.NoError(t, err)
	require.NoError(t, u.Get(ctx, nil))
	pending()
	read(base+".bound", "3->2")
	read(observedPath(), "2")
	t.Logf("registration committed before resize completion origin=%s run=%s activity=%s", origin, run, id)
	s.stop()
	s.stop = func() {}
	s.start(replacement)
	require.Eventually(t, func() bool { b, err := os.ReadFile(base + ".resize.stale"); return err == nil && string(b) == id }, 155*time.Second, time.Second)
	require.Eventually(t, func() bool {
		for _, ev := range s.history(run).Events {
			if ev.GetActivityTaskFailedEventAttributes() != nil {
				return true
			}
		}
		return false
	}, 20*time.Second, 250*time.Millisecond)
	hist := s.history(run)
	var resize, registration, commit, retry, failed int64
	polls := 0
	for _, ev := range hist.Events {
		require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
		if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
			switch a.ActivityType.Name {
			case "PullStats":
				polls++
			case "UpdateWorkerSetSize":
				require.Zero(t, resize)
				resize = ev.EventId
			case "InvokeWorkersToRegisterTaskQueues":
				registration = ev.EventId
			}
		}
		if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil && a.ScheduledEventId == registration {
			commit = ev.EventId
			require.Equal(t, origin, a.Identity)
		}
		if a := ev.GetActivityTaskStartedEventAttributes(); a != nil && a.ScheduledEventId == resize {
			retry = ev.EventId
			require.EqualValues(t, 2, a.Attempt)
			require.Equal(t, replacement, a.Identity)
			require.Equal(t, e.TIMEOUT_TYPE_START_TO_CLOSE, a.LastFailure.GetTimeoutFailureInfo().GetTimeoutType())
		}
		if a := ev.GetActivityTaskFailedEventAttributes(); a != nil && a.ScheduledEventId == resize {
			failed = ev.EventId
			require.Equal(t, "StaleResize", a.Failure.GetApplicationFailureInfo().GetType())
		}
	}
	require.Equal(t, 1, polls)
	require.True(t, 0 < resize && resize < registration && registration < commit && commit < retry && retry < failed)
	read(observedPath(), "2")
	data, err := proto.Marshal(hist)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(base+".pb", data, 0600))
	s.replay(hist, data, replacement)
	t.Logf("verified concurrent registration %s to %s run=%s events=%d,%d,%d,%d,%d capacity=2", origin, replacement, run, resize, registration, commit, retry, failed)
}

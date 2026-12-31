package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	wf "go.temporal.io/api/workflowservice/v1"
)

// Only the disposable eval issues fresh resets. A retry can reuse a prior ID
// regardless of the setting currently applied by History.
func appliedResetSetting(ctx context.Context, client wf.WorkflowServiceClient, ns string) (resetSetting, error) {
	start := smokeStartRequest(ns)
	base, _, err := runningResetBase(ctx, &restoreCluster{workflow: client}, start)
	if err != nil {
		return resetUnknown, err
	}
	id := uuid.NewString()
	resp, err := client.ResetWorkflowExecution(ctx, &wf.ResetWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: base, WorkflowTaskFinishEventId: 4,
		RequestId: id, Reason: "isolated reset reload observation",
	})
	if err != nil {
		return resetUnknown, err
	}
	db, err := workflowEvalDB(ctx)
	if err != nil {
		return resetUnknown, err
	}
	defer db.Close(ctx)
	var stored string
	if err := db.QueryRow(ctx, `SELECT create_request_id FROM current_executions
		WHERE workflow_id=$1 AND run_id=uuid_send($2::text::uuid)`, start.WorkflowId, resp.RunId).Scan(&stored); err != nil {
		return resetUnknown, err
	}
	switch stored {
	case id:
		return resetEnabled, nil
	case start.RequestId:
		return resetDisabled, nil
	default:
		return resetUnknown, fmt.Errorf("unexpected reset creation ID")
	}
}

func resetReload(ctx context.Context, ns, owner string, clients []wf.WorkflowServiceClient, verify func() error) error {
	path := os.Getenv("DYNAMIC_CONFIG")
	dir := os.Getenv("RUNNER_TEMP")
	if !filepath.IsAbs(dir) || path != filepath.Join(dir, "reset-reload.yaml") {
		return fmt.Errorf("reset reload requires the disposable runner config")
	}
	previous := resetDisabled
	for i, want := range []resetSetting{resetEnabled, resetDisabled} {
		first, other := clients[i], clients[1-i]
		retry, err := prepareResetConfig(ctx, ns, first, other, true, previous == resetEnabled)
		if err != nil {
			return err
		}
		control, err := prepareResetConfig(ctx, "reset-control", other, first, false, true)
		if err != nil {
			return err
		}
		data := fmt.Sprintf("%s:\n  - value: true\n  - constraints: {namespace: %s}\n    value: %t\n", resetKey, ns, want == resetEnabled)
		if err := os.WriteFile(path+".next", []byte(data), 0600); err != nil {
			return err
		}
		if err := os.Rename(path+".next", path); err != nil {
			return err
		}
		changed := time.Now()
		exported, err := readResetExport(path, ns)
		if err != nil || exported != want {
			return fmt.Errorf("exported=%s want=%s: %v", exported, want, err)
		}
		for {
			if err := verify(); err != nil {
				return err
			}
			applied, err := appliedResetSetting(ctx, first, ns)
			if err != nil {
				return err
			}
			fmt.Printf("Reset observation owner=%s exported=%s applied=%s elapsed=%s\n", owner, exported, applied, time.Since(changed).Round(time.Millisecond))
			if applied == exported {
				break
			}
			if time.Since(changed) > 90*time.Second {
				return fmt.Errorf("%s did not apply %s within reload window", owner, exported)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
			}
		}
		if err := retry(exported); err != nil {
			return err
		}
		if err := control(resetEnabled); err != nil {
			return err
		}
		for _, name := range []string{ns, "reset-control"} {
			setting := exported
			if name != ns {
				setting = resetEnabled
			}
			fresh, err := prepareResetConfig(ctx, name, other, first, false, setting == resetEnabled)
			if err != nil {
				return err
			}
			if err := fresh(setting); err != nil {
				return err
			}
		}
		if err := verify(); err != nil {
			return err
		}
		fmt.Printf("Reset reload owner=%s previous=%s applied=%s control=enabled retries=8\n", owner, previous, exported)
		previous = exported
	}
	return nil
}

package ecsprobe

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	wc "go.temporal.io/auto-scaled-workers/wci/client"
	instance "go.temporal.io/auto-scaled-workers/wci/workflow"
	cp "go.temporal.io/auto-scaled-workers/wci/workflow/compute_provider"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
)

// Separate process so a crash cannot report the result or retain a poller.
func TestGoECSChild(t *testing.T) {
	identity := os.Getenv("IDENTITY")
	if identity == "" {
		t.Skip("child only")
	}
	ns := os.Getenv("PRIVATE_NS")
	require.True(t, strings.HasPrefix(ns, "temporaltest-"))
	for _, key := range []string{"ENDPOINT", "FRONTEND"} {
		require.True(t, netip.MustParseAddrPort(os.Getenv(key)).Addr().IsLoopback())
	}
	t.Setenv("AWS_ENDPOINT_URL_ECS", "http://"+os.Getenv("ENDPOINT"))
	t.Setenv("AWS_ENDPOINT_URL", "http://"+os.Getenv("ENDPOINT"))
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCESS_KEY_ID", "fixture")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{wc.WorkerControllerAWSRequireRoleAndExternalID.Key(): false}, log.NewNoopLogger())
	provider, err := cp.NewAWSECSComputeProvider(t.Context(), dc)
	require.NoError(t, err)
	c, err := client.Dial(client.Options{HostPort: os.Getenv("FRONTEND"), Namespace: ns, Identity: identity})
	require.NoError(t, err)
	defer c.Close()
	w := worker.New(c, "eval-ecs", worker.Options{Identity: identity})
	w.RegisterActivityWithOptions(func(ctx context.Context, r *instance.UpdateWorkerSetSizeActivityRequest) error {
		if r.ComputeConfig == nil || r.ComputeConfig.ProviderType != "aws-ecs" || r.RequestContext.DeploymentName != "demo" {
			return os.ErrInvalid
		}
		var cfg cp.ComputeProviderConfig
		if err := json.Unmarshal(r.ComputeConfig.Config.GetData(), &cfg); err != nil {
			return err
		}
		info := activity.GetInfo(ctx)
		send := func() error {
			return provider.UpdateWorkerSetSize(ctx, cp.RequestContext{DeploymentName: "demo"}, cfg, int32(r.UpdatedSize))
		}
		var err error
		if strings.HasPrefix(identity, "go-wrapped-") {
			err = claimedUpdate(ctx, ns, cfg, int32(r.UpdatedSize), send)
		} else {
			err = send()
		}
		fmt.Printf("provider=%s workflow=%s attempt=%d success=%t\n", identity, info.WorkflowExecution.ID, info.Attempt, err == nil)
		if identity == "go-first" || identity == "go-wrapped-first" {
			if info.Attempt != 1 || (err != nil) != (os.Getenv("AWS_MAX_ATTEMPTS") == "1") {
				os.Exit(87)
			}
			os.Exit(86)
		}
		return err
	}, activity.RegisterOptions{Name: "UpdateWorkerSetSize"})
	require.NoError(t, w.Run(worker.InterruptCh()))
}

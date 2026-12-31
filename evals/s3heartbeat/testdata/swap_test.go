package temporaltest_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/temporaltest"
)

func archiveProbe(ctx workflow.Context, queue string) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue: queue, StartToCloseTimeout: time.Minute, HeartbeatTimeout: 6 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 2},
	})
	return workflow.ExecuteActivity(ctx, "ArchiveProbe").Get(ctx, nil)
}

func TestArchiveHeartbeatSwap(t *testing.T) {
	s := temporaltest.NewServer(temporaltest.WithT(t))
	c := s.GetDefaultClient()
	s.NewWorker("driver", func(r worker.Registry) { r.RegisterWorkflow(archiveProbe) })
	for _, first := range []string{"GO", "RUST"} {
		t.Run(first, func(t *testing.T) {
			queue := "archive-" + first
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			command := func(lang string) *exec.Cmd {
				cmd := exec.CommandContext(ctx, os.Getenv(lang+"_PROBE"))
				if lang == "GO" {
					cmd.Args = append(cmd.Args, "-test.run=^TestHeartbeatWorker$")
				}
				cmd.Env = append(os.Environ(), "NS="+s.GetDefaultNamespace(), "FRONTEND="+s.GetFrontendHostPort(), "QUEUE="+queue)
				cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
				return cmd
			}
			start := func(lang string) func() {
				cmd := command(lang)
				require.NoError(t, cmd.Start())
				return func() {
					require.NoError(t, cmd.Process.Kill())
					require.Error(t, cmd.Wait())
				}
			}
			kill := start(first)
			run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: "driver"}, archiveProbe, queue)
			require.NoError(t, err)
			path := filepath.Join(os.Getenv("ARCHIVE_DIR"), queue)
			want, err := json.Marshal(struct {
				BatchIdx      int
				IteratorState []byte
			}{1, []byte(`{"NextEventID":2,"FinishedIteration":false}`)})
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				if _, err := os.Stat(path + ".held"); err != nil {
					return false
				}
				d, err := c.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
				if err != nil || len(d.PendingActivities) != 1 {
					return false
				}
				a := d.PendingActivities[0]
				p := a.GetHeartbeatDetails().GetPayloads()
				return a.Attempt == 1 && len(p) == 1 && string(p[0].Metadata["encoding"]) == "json/plain" && string(p[0].Data) == string(want)
			}, 30*time.Second, 100*time.Millisecond)
			kill()
			second, tail := "RUST", "GET0 HEAD1 GET1 HEAD2 PUT2 "
			if first == "RUST" {
				second, tail = "GO", "HEAD1 HEAD2 PUT2 "
			}
			stop := start(second)
			require.NoError(t, run.Get(ctx, nil))
			stop()
			trace, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, "HEAD0 PUT0 HEAD1 PUT1 "+tail, string(trace))
			t.Logf("%s to %s %s", first, second, trace)
			verify := command("GO")
			verify.Env = append(verify.Env, "VERIFY=yes")
			require.NoError(t, verify.Run())
		})
	}
}

package worker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/persistence"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
)

type preflightMetadata struct {
	persistence.MetadataManager
	err      error
	requests []persistence.GetNamespaceRequest
}

func (m *preflightMetadata) GetNamespace(_ context.Context, r *persistence.GetNamespaceRequest) (*persistence.GetNamespaceResponse, error) {
	m.requests = append(m.requests, *r)
	if m.err != nil {
		return nil, m.err
	}
	return &persistence.GetNamespaceResponse{}, nil
}

type preflightLog struct {
	log.Logger
	failures []string
}

func (l *preflightLog) Fatal(msg string, _ ...tag.Tag) { l.failures = append(l.failures, msg) }

func TestPreflightOracle(t *testing.T) {
	var rows [][]string
	for _, test := range []struct {
		name string
		err  error
	}{
		{"present", nil}, {"missing", serviceerror.NewNamespaceNotFound("temporal-system")}, {"unavailable", serviceerror.NewUnavailable("offline")}, {"deadline", context.DeadlineExceeded}, {"invalid", errors.New("invalid namespace record")},
	} {
		m := &preflightMetadata{err: test.err}
		l := &preflightLog{Logger: log.NewNoopLogger()}
		s := &Service{metadataManager: m, logger: l}
		s.ensureSystemNamespaceExists(t.Context())
		require.Equal(t, []persistence.GetNamespaceRequest{{Name: "temporal-system"}}, m.requests)
		reason := "ok"
		if test.err != nil {
			require.Len(t, l.failures, 1)
			reason = l.failures[0]
		} else {
			require.Empty(t, l.failures)
		}
		rows = append(rows, []string{test.name, reason})
	}
	b, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "go.json"), b, 0600))
}

// Exercise the actual Rust listener only in an empty disposable cluster.
// The selected eval namespace is deliberately absent, so no SDK task is claimed.
func TestPreflightProcess(t *testing.T) {
	for k, v := range map[string]string{"GITHUB_ACTIONS": "true", "DBNAME": "temporal_preflight", "VISIBILITY_DBNAME": "temporal_visibility_preflight", "POSTGRES_SEEDS": "127.0.0.1", "DB_PORT": "5432", "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE": "evals-preflight"} {
		require.Equal(t, v, os.Getenv(k))
	}
	mode := os.Getenv("PREFLIGHT_CASE")
	require.Contains(t, []string{"missing", "present"}, mode)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	out, err := os.Create(filepath.Join(os.Getenv("RESULTS"), mode+".log"))
	require.NoError(t, err)
	defer out.Close()
	cmd := exec.CommandContext(ctx, os.Getenv("RUST_SERVER"), "--allow-no-auth", "start", "--service", "worker")
	cmd.Stdout = out
	cmd.Stderr = out
	require.NoError(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	defer func() { cancel(); <-done }()
	conn, err := grpc.NewClient("127.0.0.1:7239", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := health.NewHealthClient(conn)
	for {
		select {
		case err := <-done:
			done <- err
			require.Equal(t, "missing", mode)
			require.NoError(t, ctx.Err())
			require.Error(t, err)
			data, readErr := os.ReadFile(out.Name())
			require.NoError(t, readErr)
			require.Contains(t, string(data), "temporal-system namespace does not exist")
			t.Log("missing metadata stopped startup before serving")
			return
		case <-time.After(100 * time.Millisecond):
			call, stop := context.WithTimeout(ctx, 300*time.Millisecond)
			resp, err := client.Check(call, &health.HealthCheckRequest{Service: ServiceName})
			stop()
			if err == nil && resp.Status == health.HealthCheckResponse_SERVING {
				require.Equal(t, "present", mode)
				t.Log("verified named Worker health with system metadata present")
				return
			}
		}
	}
}

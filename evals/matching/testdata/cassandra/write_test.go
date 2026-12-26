package cassandra_test

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/auth"
	"go.temporal.io/server/common/config"
	connector "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/resolver"
)

type writeAttempt struct{ err error }

func (attempt *writeAttempt) ObserveQuery(_ context.Context, query gocql.ObservedQuery) {
	attempt.err = query.Err
}

func TestBlockedSocket(t *testing.T) {
	dir := os.Getenv("TLS_DIR")
	path := func(name string) string { return filepath.Join(dir, name) }
	for _, transport := range []string{"plain", "tls"} {
		for _, deadline := range []string{"inherited", "distinct"} {
			t.Run(transport+"/"+deadline, func(t *testing.T) {
				cfg := config.Cassandra{Hosts: "127.0.0.1", Port: 9242, Keyspace: "matching_test", MaxConns: 1, Timeout: 1200 * time.Millisecond}
				if transport == "tls" {
					cfg.Port = 9342
					cfg.TLS = &auth.TLS{Enabled: true, EnableHostVerification: true, ServerName: "cassandra.test", CaFile: path("ca.pem"), CertFile: path("client.pem"), KeyFile: path("client.key")}
				}
				expected := cfg.Timeout
				if deadline == "distinct" {
					cfg.WriteTimeout = 300 * time.Millisecond
					expected = cfg.WriteTimeout
				}
				cluster, err := connector.NewCassandraCluster(cfg, resolver.NewNoopResolver())
				require.NoError(t, err)
				require.Equal(t, expected, cluster.WriteTimeout)
				session, err := cluster.CreateSession()
				require.NoError(t, err)
				defer session.Close()
				query := session.Query("/* probe */ SELECT key FROM system.local /*" + strings.Repeat("x", 16<<20) + "*/")
				query.RoutingKey([]byte("local"))
				attempt := &writeAttempt{}
				query.Observer(attempt)
				require.NoError(t, os.WriteFile(path("armed"), nil, 0600))
				start := time.Now()
				err = query.Exec()
				elapsed := time.Since(start)
				require.NoError(t, os.Remove(path("armed")))
				require.NoError(t, os.Remove(path("stalled")))
				t.Logf("Go elapsed=%v: %v, attempt: %v", elapsed, err, attempt.err)
				require.Error(t, err)
				var socketErr net.Error
				require.ErrorAs(t, attempt.err, &socketErr)
				require.True(t, socketErr.Timeout())
				require.ErrorContains(t, attempt.err, "write")
				require.InDelta(t, expected.Milliseconds(), elapsed.Milliseconds(), 500)
				require.GreaterOrEqual(t, elapsed, expected-50*time.Millisecond)
				require.Eventually(t, func() bool { return session.Query("SELECT key FROM system.local").Exec() == nil }, 12*time.Second, 100*time.Millisecond)
				probe := exec.Command(os.Getenv("RUST_PROBE"))
				probe.Dir = dir
				probe.Env = append(os.Environ(), "TRANSPORT="+transport, "DEADLINE="+deadline)
				output, err := probe.CombinedOutput()
				t.Logf("%s", output)
				require.NoError(t, err)
				require.NoError(t, os.Remove(path("stalled")))
			})
		}
	}
}

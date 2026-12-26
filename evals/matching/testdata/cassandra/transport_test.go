package cassandra_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/auth"
	"go.temporal.io/server/common/config"
	connector "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/resolver"
)

func TestTransport(t *testing.T) {
	dir := os.Getenv("TLS_DIR")
	path := func(name string) string { return filepath.Join(dir, name) }
	for _, transport := range []string{"plain", "tls"} {
		for _, mode := range []string{"blocked", "inherited", "split", "slow", "late"} {
			t.Run(transport+"/"+mode, func(t *testing.T) {
				cfg := config.Cassandra{Hosts: "127.0.0.1", Port: 9242, Keyspace: "matching_test", MaxConns: 1, Timeout: 1200 * time.Millisecond, WriteTimeout: 300 * time.Millisecond}
				blocked := mode == "blocked" || mode == "inherited"
				if mode == "split" || mode == "inherited" {
					cfg.WriteTimeout = 0
				}
				if transport == "tls" {
					cfg.Port = 9342
					cfg.TLS = &auth.TLS{Enabled: true, EnableHostVerification: true, ServerName: "cassandra.test", CaFile: path("ca.pem"), CertFile: path("client.pem"), KeyFile: path("client.key")}
				}
				cluster, err := connector.NewCassandraCluster(cfg, resolver.NewNoopResolver())
				require.NoError(t, err)
				session, err := cluster.CreateSession()
				require.NoError(t, err)
				defer session.Close()
				count := 1
				if blocked {
					count = 2
				}
				padding := ""
				if blocked || mode == "split" {
					padding = strings.Repeat("x", 12<<20)
				}
				type outcome struct {
					elapsed time.Duration
					err     error
				}
				gate := make(chan struct{})
				results := make(chan outcome, count)
				for index := range count {
					query := session.Query(fmt.Sprintf("/*probe:go:%s:%s:%d*/ SELECT key FROM system.local /*%s*/", transport, mode, index, padding))
					query.RoutingKey([]byte("local"))
					go func() {
						<-gate
						start := time.Now()
						err := query.Exec()
						results <- outcome{time.Since(start), err}
					}()
				}
				close(gate)
				first := time.Hour
				writeFailure := false
				for range count {
					result := <-results
					first = min(first, result.elapsed)
					t.Logf("Go elapsed=%v error=%v", result.elapsed, result.err)
					switch mode {
					case "blocked", "inherited":
						require.Error(t, result.err)
						writeFailure = writeFailure || (strings.Contains(result.err.Error(), "write") && strings.Contains(result.err.Error(), "timeout"))
						require.Less(t, result.elapsed, 4*time.Second)
					case "split":
						require.NoError(t, result.err)
						require.Greater(t, result.elapsed, cfg.Timeout)
					case "slow":
						require.NoError(t, result.err)
						require.Greater(t, result.elapsed, cfg.WriteTimeout)
					case "late":
						require.Error(t, result.err)
						require.InDelta(t, 1200, result.elapsed.Milliseconds(), 300)
					}
				}
				if blocked {
					require.True(t, writeFailure)
					require.GreaterOrEqual(t, first, cluster.WriteTimeout-60*time.Millisecond)
					require.Less(t, first, 2*cluster.WriteTimeout+400*time.Millisecond)
				}
				require.Eventually(t, func() bool { return session.Query("SELECT key FROM system.local").Exec() == nil }, 12*time.Second, 100*time.Millisecond)
				probe := exec.Command(os.Getenv("RUST_PROBE"), "--ignored", "--exact", "transport::paired", "--nocapture")
				probe.Env = append(os.Environ(), "TRANSPORT="+transport, "MODE="+mode)
				probe.Dir = dir
				output, err := probe.CombinedOutput()
				t.Logf("%s", output)
				require.NoError(t, err)
				for _, language := range []string{"go", "rust"} {
					if blocked {
						require.Eventually(t, func() bool {
							for index := range count {
								raw, _ := os.ReadFile(path(fmt.Sprintf("%s-%s-%s-%d", language, transport, mode, index)))
								if strings.Contains(string(raw), "partial") {return true}
							}
							return false
						}, 5*time.Second, 100*time.Millisecond)
					}
					var events string
					for index := range count {
						name := fmt.Sprintf("%s-%s-%s-%d", language, transport, mode, index)
						raw, err := os.ReadFile(path(name))
						if blocked && os.IsNotExist(err) {
							continue
						}
						require.NoError(t, err)
						t.Logf("%s %s", name, raw)
						events += string(raw)
					}
					if blocked {
						require.Contains(t, events, "partial")
						require.NotContains(t, events, "complete")
					} else {
						require.Equal(t, count, strings.Count(events, "complete"))
						require.Equal(t, count, strings.Count(events, "response"))
					}
				}
			})
		}
	}
}

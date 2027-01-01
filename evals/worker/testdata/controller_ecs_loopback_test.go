package ecsprobe

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
	"github.com/stretchr/testify/require"
	wc "go.temporal.io/auto-scaled-workers/wci/client"
	cp "go.temporal.io/auto-scaled-workers/wci/workflow/compute_provider"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
)

// No conditional writes. A request can outlive its HTTP connection.
type service struct {
	mu                      sync.Mutex
	t                       *testing.T
	delay                   bool
	confirmFirst            bool
	desired, pending, reads int
	writes                  []int
	independent             []int
}

func (s *service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var args map[string]any
	if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&args) != nil || args["cluster"] != "fixture" {
		s.t.Error("invalid ECS request")
		http.Error(w, "invalid", 400)
		return
	}
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	switch op := r.Header.Get("X-Amz-Target"); {
	case strings.HasSuffix(op, ".UpdateService"):
		size, ok := args["desiredCount"].(float64)
		if ok && len(args) == 3 && args["service"] == "independent" {
			s.independent = append(s.independent, int(size))
			fmt.Fprintf(w, `{"service":{"serviceName":"independent","status":"ACTIVE","desiredCount":%d}}`, int(size))
			return
		}
		if !ok || len(args) != 3 || args["service"] != "example" {
			s.t.Errorf("unexpected write %v", args)
			http.Error(w, "invalid", 400)
			return
		}
		s.writes = append(s.writes, int(size))
		s.t.Logf("wire write=%d size=%d sdk=%q", len(s.writes), int(size), r.Header.Get("Amz-Sdk-Request"))
		if len(s.writes) == 1 && !s.confirmFirst {
			if s.delay {
				s.pending = int(size)
			} else {
				s.desired = int(size)
			}
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				s.t.Error(err)
				return
			}
			conn.Close()
			return
		}
		s.desired = int(size)
		fmt.Fprintf(w, `{"service":{"serviceName":"example","status":"ACTIVE","desiredCount":%d}}`, s.desired)
	case strings.HasSuffix(op, ".DescribeServices"):
		s.reads++
		fmt.Fprintf(w, `{"services":[{"serviceName":"example","status":"ACTIVE","desiredCount":%d,"runningCount":%d}]}`, s.desired, s.desired)
	default:
		s.t.Errorf("unexpected target %s", op)
		http.Error(w, "invalid", 400)
	}
}
func (s *service) snapshot() ([]int, int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int(nil), s.writes...), s.desired, s.reads
}
func (s *service) drain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending != 0 {
		s.desired = s.pending
		s.pending = 0
	}
}

var blocked = errors.New("unresolved external dispatch")

// A closed file survives reopening the gate in this disposable fixture. Only
// the intentionally unsafe control releases on adapter success alone.
func dispatch(path string, update func() error) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if errors.Is(err, os.ErrExist) {
		return blocked
	}
	if err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = update(); err != nil {
		return err
	}
	return os.Remove(path)
}
func TestECSLoopback(t *testing.T) {
	for _, tc := range []struct {
		name          string
		single, delay bool
	}{{"default-delayed", false, true}, {"default-applied", false, false}, {"single-delayed", true, true}, {"single-applied", true, false}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
			defer cancel()
			// Both single-attempt cases expose the same readback, including a pending
			// assignment that would be unsafe to release despite the matching count.
			s := &service{t: t, delay: tc.delay, desired: 7}
			server := httptest.NewServer(s)
			defer server.Close()
			t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
			t.Setenv("AWS_ACCESS_KEY_ID", "fixture")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
			t.Setenv("AWS_ENDPOINT_URL", server.URL)
			t.Setenv("AWS_ENDPOINT_URL_ECS", server.URL)
			if tc.single {
				t.Setenv("AWS_MAX_ATTEMPTS", "1")
			}
			dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{wc.WorkerControllerAWSRequireRoleAndExternalID.Key(): false}, log.NewNoopLogger())
			provider, err := cp.NewAWSECSComputeProvider(ctx, dc)
			require.NoError(t, err)
			cfg := cp.ComputeProviderConfig{"cluster": "fixture", "service": "example", "region": "us-east-1"}
			rc := cp.RequestContext{DeploymentName: "demo"}
			gate := filepath.Join(t.TempDir(), "example.pending")
			send := func(n int32) error {
				return dispatch(gate, func() error { return provider.UpdateWorkerSetSize(ctx, rc, cfg, n) })
			}
			err = send(7)
			writes, _, reads := s.snapshot()
			require.Zero(t, reads)
			if tc.single {
				require.Error(t, err)
				require.Equal(t, []int{7}, writes)
			} else {
				require.NoError(t, err)
				require.Equal(t, []int{7, 7}, writes)
			}
			require.NoError(t, provider.ValidateConfig(ctx, rc, cfg))
			sdk, err := config.LoadDefaultConfig(ctx, config.WithRegion("us-east-1"))
			require.NoError(t, err)
			result, err := ecs.NewFromConfig(sdk).DescribeServices(ctx, &ecs.DescribeServicesInput{Cluster: aws.String("fixture"), Services: []string{"example"}})
			require.NoError(t, err)
			require.Len(t, result.Services, 1)
			svc := result.Services[0]
			require.Equal(t, "ACTIVE", aws.ToString(svc.Status))
			require.EqualValues(t, 7, svc.DesiredCount)
			require.EqualValues(t, 7, svc.RunningCount)
			err = send(4)
			if tc.single {
				require.ErrorIs(t, err, blocked)
			} else {
				require.NoError(t, err)
			}
			beforeWrites, before, reads := s.snapshot()
			require.Equal(t, 2, reads)
			if tc.single {
				require.Equal(t, []int{7}, beforeWrites)
				require.Equal(t, 7, before)
			} else {
				require.Equal(t, []int{7, 7, 4}, beforeWrites)
				require.Equal(t, 4, before)
			}
			s.drain()
			_, after, _ := s.snapshot()
			if tc.single {
				require.ErrorIs(t, send(4), blocked)
				require.Equal(t, 7, after)
			} else if tc.delay {
				require.Equal(t, 7, after)
			} else {
				require.Equal(t, 4, after)
			}
			t.Logf("adapter dispatch writes=%v readback=ACTIVE/7/7 blocked=%t beforeDrain=%d afterDrain=%d", writes, tc.single, before, after)
		})
	}
}

// Each delivery starts a new Worker registry in its own process. Only the
// claim directory and the loopback service survive between deliveries.
func TestRustECSLoopback(t *testing.T) {
	for _, delay := range []bool{true, false} {
		t.Run(fmt.Sprintf("delayed-%t", delay), func(t *testing.T) {
			s := &service{t: t, delay: delay, desired: 7}
			server := httptest.NewServer(s)
			defer server.Close()
			root := t.TempDir()
			deliver := func(service, id string, attempt, size int, expected string) {
				cmd := exec.CommandContext(t.Context(), os.Getenv("RUST_PROBE"), "--ignored", "--exact", "deployment::ecs_loopback::deliver", "--nocapture")
				cmd.Env = []string{"CLAIMS=" + root, "ENDPOINT=" + strings.TrimPrefix(server.URL, "http://"), "SERVICE=" + service, "ACTIVITY=" + id, fmt.Sprintf("ATTEMPT=%d", attempt), fmt.Sprintf("SIZE=%d", size), "EXPECTED=" + expected}
				output, err := cmd.CombinedOutput()
				require.NoError(t, err, "%s", output)
				require.Contains(t, string(output), "delivery pid=")
				t.Logf("rust pid=%d service=%s activity=%s attempt=%d result=%s", cmd.Process.Pid, service, id, attempt, expected)
			}
			deliver("example", "original", 1, 7, "unknown outcome")
			path := filepath.Join(root, "fixture-example.pending")
			original, err := os.ReadFile(path)
			require.NoError(t, err)
			require.JSONEq(t, `["fixture","ecs","run","original",7]`, string(original))
			deliver("example", "original", 2, 7, "dispatch blocked")
			deliver("example", "new", 1, 4, "dispatch blocked")
			deliver("independent", "a", 1, 4, "ok")
			deliver("independent", "b", 1, 2, "ok")
			writes, desired, reads := s.snapshot()
			require.Equal(t, []int{7}, writes)
			require.Equal(t, 7, desired)
			require.Zero(t, reads)
			s.drain()
			deliver("example", "after-drain", 1, 4, "dispatch blocked")
			current, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, original, current)
			require.NoFileExists(t, filepath.Join(root, "fixture-independent.pending"))
			s.mu.Lock()
			defer s.mu.Unlock()
			require.Equal(t, []int{7}, s.writes)
			require.Equal(t, []int{4, 2}, s.independent)
			require.Zero(t, s.reads)
			t.Logf("rust delayed=%t primary=%v independent=%v reads=%d claim=retained", delay, s.writes, s.independent, s.reads)
		})
	}
}

func TestPostgresECSClaims(t *testing.T) {
	root := t.TempDir()
	data := filepath.Join(root, "db")
	command := func(name string, args ...string) string {
		out, err := exec.CommandContext(t.Context(), name, args...).CombinedOutput()
		require.NoError(t, err, "%s", out)
		return strings.TrimSpace(string(out))
	}
	command("initdb", "-U", "postgres", "-A", "trust", "--no-locale", "-E", "UTF8", "-D", data)
	running := false
	start := func() {
		command("pg_ctl", "-D", data, "-l", filepath.Join(root, "pg.log"), "-o", "-k "+root+" -p 55432 -h 127.0.0.1 -c fsync=on -c synchronous_commit=on", "-w", "start")
		running = true
	}
	stop := func() { command("pg_ctl", "-D", data, "-m", "fast", "-w", "stop"); running = false }
	defer func() {
		if running {
			stop()
		}
	}()
	start()
	query := func(statement string) string {
		return command("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "55432", "-U", "postgres", "-d", "postgres", "-c", statement)
	}
	query(`CREATE TABLE eval_ecs_claims(target text PRIMARY KEY, owner text NOT NULL, operation text NOT NULL)`)
	s := &service{t: t, delay: true, desired: 7}
	server := httptest.NewServer(s)
	defer server.Close()
	probe := func(service, id string, attempt, size int, expected string) *exec.Cmd {
		return ecsProcess(t, server, "127.0.0.1:55432", service, id, attempt, size, expected)
	}
	// All processes wait on stdin before competing for the same target.
	const count = 8
	var cmds [count]*exec.Cmd
	var logs [count]bytes.Buffer
	var starts [count]io.WriteCloser
	var readers [count]*bufio.Reader
	for i := range cmds {
		cmd := probe("example", fmt.Sprintf("race-%d", i), 1, 7, "race")
		start, err := cmd.StdinPipe()
		require.NoError(t, err)
		starts[i] = start
		stdout, err := cmd.StdoutPipe()
		require.NoError(t, err)
		readers[i] = bufio.NewReader(stdout)
		cmd.Stderr = &logs[i]
		cmds[i] = cmd
		require.NoError(t, cmd.Start())
	}
	for _, reader := range readers {
		for {
			line, err := reader.ReadString('\n')
			require.NoError(t, err)
			if strings.Contains(line, "race ready") {
				break
			}
		}
	}
	t.Logf("all %d independent Rust processes ready", count)
	for _, start := range starts {
		_, err := start.Write([]byte{1})
		require.NoError(t, err)
		require.NoError(t, start.Close())
	}
	winner := ""
	for i, cmd := range cmds {
		raw, err := io.ReadAll(readers[i])
		require.NoError(t, err)
		err = cmd.Wait()
		output := string(raw) + logs[i].String()
		require.NoError(t, err, "%s", output)
		require.Contains(t, output, "delivery pid=")
		if strings.Contains(output, "race winner") {
			require.Empty(t, winner)
			winner = fmt.Sprintf("race-%d", i)
		} else {
			require.Contains(t, output, "race blocked")
		}
	}
	require.NotEmpty(t, winner)
	readClaim := func() string {
		return query(`SELECT target || '|' || owner || '|' || operation FROM eval_ecs_claims ORDER BY target`)
	}
	claim := readClaim()
	require.Contains(t, claim, "us-east-1/fixture/example|")
	require.Contains(t, claim, `["fixture","ecs","run","`+winner+`",7]`)
	deliver := func(service, id string, attempt, size int, expected string) {
		cmd := probe(service, id, attempt, size, expected)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		require.Contains(t, string(out), "delivery pid=")
		t.Logf("postgres pid=%d target=%s activity=%s attempt=%d result=%s", cmd.Process.Pid, service, id, attempt, expected)
	}
	deliver("example", winner, 2, 7, "dispatch blocked")
	deliver("independent", "a", 1, 4, "ok")
	stop()
	deliver("independent", "outage", 1, 5, "claim storage unavailable")
	deliver("example", "outage", 1, 4, "claim storage unavailable")
	start()
	require.Equal(t, claim, readClaim())
	s.drain()
	deliver("example", winner, 3, 7, "dispatch blocked")
	deliver("example", "new", 1, 4, "dispatch blocked")
	deliver("independent", "b", 1, 2, "ok")
	require.Equal(t, claim, readClaim())
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, []int{7}, s.writes)
	require.Equal(t, []int{4, 2}, s.independent)
	require.Zero(t, s.reads)
	t.Logf("postgres processes=%d winner=%s blocked=7 primary=%v independent=%v reads=%d claim retained through restart", count, winner, s.writes, s.independent, s.reads)
}

func ecsProcess(t *testing.T, server *httptest.Server, addr string, service, id string, attempt, size int, expected string) *exec.Cmd {
	cmd := exec.CommandContext(t.Context(), os.Getenv("RUST_PROBE"), "--ignored", "--exact", "deployment::ecs_loopback::deliver", "--nocapture")
	cmd.Dir = t.TempDir()
	cmd.Env = []string{"PG_CLAIMS=" + addr, "ENDPOINT=" + strings.TrimPrefix(server.URL, "http://"), "SERVICE=" + service, "ACTIVITY=" + id, fmt.Sprintf("ATTEMPT=%d", attempt), fmt.Sprintf("SIZE=%d", size), "EXPECTED=" + expected}
	return cmd
}

// Bridge only the disposable cluster's private socket to the adapter's
// loopback TCP connection. For one insert, withhold CommandComplete and
// wait for idle ReadyForQuery before closing the client connection.
func claimBridge(t *testing.T, root string, node int, lose bool) (string, <-chan bool, func()) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	lost := make(chan bool, 1)
	socket := filepath.Join(root, fmt.Sprintf("s%d", node), ".s.PGSQL.5432")
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			workers.Add(1)
			go func() {
				defer workers.Done()
				defer client.Close()
				db, err := net.DialTimeout("unix", socket, time.Second)
				if err != nil {
					return
				}
				defer db.Close()
				deadline := time.Now().Add(90 * time.Second)
				client.SetDeadline(deadline)
				db.SetDeadline(deadline)
				go func() { io.Copy(db, client); db.Close() }()
				if !lose {
					io.Copy(client, db)
					return
				}
				withheld := false
				for {
					var header [5]byte
					if _, err := io.ReadFull(db, header[:]); err != nil {
						return
					}
					length := binary.BigEndian.Uint32(header[1:])
					if length < 4 || length > 1<<20 {
						return
					}
					body := make([]byte, length-4)
					if _, err := io.ReadFull(db, body); err != nil {
						return
					}
					if header[0] == 'C' && string(body) == "INSERT 0 1\x00" {
						withheld = true
					}
					if withheld {
						if header[0] == 'Z' && string(body) == "I" {
							lost <- true
							return
						}
						continue
					}
					if _, err := client.Write(header[:]); err != nil {
						return
					}
					if _, err := client.Write(body); err != nil {
						return
					}
				}
			}()
		}
	}()
	return listener.Addr().String(), lost, func() { listener.Close(); workers.Wait() }
}

func TestECSClaimPromotion(t *testing.T) {
	for _, fault := range []string{"claim", "http"} {
		t.Run(fault, func(t *testing.T) {
			root := t.TempDir()
			t.Setenv("RESIZE_PG_ROOT", root)
			cluster := func(action string) {
				cmd := exec.CommandContext(t.Context(), "bash", os.Getenv("CLAIM_SCRIPT"), action)
				out, err := cmd.CombinedOutput()
				t.Logf("%s %s", action, out)
				require.NoError(t, err)
			}
			defer cluster("cleanup")
			cluster("init")
			query := func(node int, sql string) string {
				cmd := exec.CommandContext(t.Context(), "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", filepath.Join(root, fmt.Sprintf("s%d", node)), "-U", "postgres", "-d", "postgres", "-c", sql)
				out, err := cmd.CombinedOutput()
				require.NoError(t, err, "%s", out)
				return strings.TrimSpace(string(out))
			}
			query(0, `CREATE TABLE eval_ecs_claims(target text PRIMARY KEY, owner text NOT NULL, operation text NOT NULL)`)
			s := &service{t: t, delay: true, desired: 7}
			server := httptest.NewServer(s)
			defer server.Close()
			deliver := func(addr, target, id string, attempt, size int, expected string) {
				cmd := ecsProcess(t, server, addr, target, id, attempt, size, expected)
				out, err := cmd.CombinedOutput()
				require.NoError(t, err, "%s", out)
				require.Contains(t, string(out), "delivery pid=")
				t.Logf("pid=%d target=%s id=%s attempt=%d result=%s", cmd.Process.Pid, target, id, attempt, expected)
			}
			first, lost, closeFirst := claimBridge(t, root, 0, fault == "claim")
			defer closeFirst()
			var want []int
			if fault == "claim" {
				deliver(first, "example", "original", 1, 7, "claim storage unavailable")
				select {
				case <-lost:
					t.Log("withheld INSERT completion through idle ReadyForQuery")
				case <-time.After(time.Second):
					t.Fatal("claim response not withheld")
				}
			} else {
				deliver(first, "example", "original", 1, 7, "unknown outcome")
				want = []int{7}
			}
			const state = `SELECT target,owner,operation FROM eval_ecs_claims ORDER BY target`
			before := query(0, state)
			require.Contains(t, before, `["fixture","ecs","run","original",7]`)
			require.Equal(t, before, query(1, state))
			cluster("stop-claims")
			deliver(first, "example", "original", 2, 7, "claim storage unavailable")
			deliver(first, "independent", "down", 1, 5, "claim storage unavailable")
			writes, _, reads := s.snapshot()
			require.Equal(t, want, writes)
			require.Zero(t, reads)
			cluster("promote-claims")
			require.Equal(t, before, query(1, state))
			next, _, closeNext := claimBridge(t, root, 1, false)
			defer closeNext()
			deliver(next, "example", "original", 3, 7, "dispatch blocked")
			deliver(next, "independent", "a", 1, 4, "ok")
			s.drain()
			deliver(next, "example", "new", 1, 4, "dispatch blocked")
			deliver(next, "independent", "b", 1, 2, "ok")
			require.Equal(t, before, query(1, state))
			require.Equal(t, before, query(2, state))
			s.mu.Lock()
			defer s.mu.Unlock()
			require.Equal(t, want, s.writes)
			require.Equal(t, []int{4, 2}, s.independent)
			require.Zero(t, s.reads)
			t.Logf("lost=%s primary=%v independent=%v reads=%d owner unchanged", fault, s.writes, s.independent, s.reads)
		})
	}
}

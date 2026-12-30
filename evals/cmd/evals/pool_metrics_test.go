package main

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// Both servers report a pool one minute after they opened it, and then every minute.
const poolReportInterval = time.Minute

var poolEndpoints = map[string]string{
	"frontend": "127.0.0.1:9097", "history": "127.0.0.1:9098", "matching": "127.0.0.1:9099",
	"worker": "127.0.0.1:9100",
}

type metricSample struct {
	name   string
	labels map[string]string
	value  float64
}

// Without the value, for comparisons.
func (s metricSample) series() string {
	return fmt.Sprintf("%s %v", s.name, s.labels)
}

type poolReading struct {
	samples []metricSample
	// How many connections to the database the process had, at least and at most, while it reported.
	min, max int
}

type poolRun struct {
	services map[string]poolReading
	// Refreshes of the Frontend before and after the database was read-only.
	before, after []metricSample
	// What happened when connections were lost, in order, and the pools after all of it.
	losses    []connectionLoss
	recovered map[string]poolReading
}

// TestPoolMetrics compares what Go and Rust servers report about their SQL connection pools, and
// each of them with the connections that the process really has.
func TestPoolMetrics(t *testing.T) {
	if os.Getenv("STORE_NAMES") != "1" {
		t.Skip("run through Store names on Actions")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("RESULTS") == "" {
		t.Fatal("requires the dedicated Actions harness")
	}
	plugin := os.Getenv("STORE_PLUGIN")
	if reconnectOnly() && (plugin == "sqlite" || os.Getenv("STORE_CONTAINER") == "") {
		t.Fatal("reconnect requires a dedicated SQL container")
	}
	goRun, rustRun := readPools(t, plugin, cluster.Go), readPools(t, plugin, cluster.Rust)
	for _, service := range slices.Sorted(maps.Keys(poolEndpoints)) {
		t.Run(service, func(t *testing.T) {
			goPools, rustPools := goRun.services[service], rustRun.services[service]
			logPools(t, "Go", goPools)
			logPools(t, "Rust", rustPools)
			if plugin == "sqlite" {
				// Go's SQLite plugin has no database handle, which is what reports them.
				if len(goPools.samples)+len(rustPools.samples) != 0 {
					t.Error("SQLite has pool metrics")
				}
				return
			}
			if len(goPools.samples) == 0 {
				t.Fatal("Go has no pool metrics")
			}
			checkPools(t, "Go", service, goPools, false)
			checkPools(t, "Rust", service, rustPools, false)
			// The other values depend on what the server does at that time.
			want, got := fixedPools(goPools.samples), fixedPools(rustPools.samples)
			if service == "worker" && !rustWorkerReadsVisibility(plugin) {
				want = withoutVisibility(t, want)
			}
			if !slices.Equal(want, got) {
				t.Errorf("metrics differ\nGo:   %q\nRust: %q", want, got)
			}
		})
	}
	if plugin == "sqlite" {
		return
	}
	t.Run("lost connections", func(t *testing.T) { compareLosses(t, plugin, goRun, rustRun) })
	if reconnectOnly() {
		t.Run("reconnect", func(t *testing.T) { compareReconnect(t, goRun, rustRun) })
		return
	}
	t.Run("read-only database", func(t *testing.T) {
		for impl, run := range map[string]poolRun{"Go": goRun, "Rust": rustRun} {
			t.Logf("%s before: %v", impl, run.before)
			t.Logf("%s after:  %v", impl, run.after)
			if frontendAttempts(run.after) <= frontendAttempts(run.before) {
				t.Errorf("%s did not count a refresh", impl)
			}
			for _, s := range run.after {
				failure := s.labels["failure"]
				if s.name == "persistence_session_refresh_failures" && (len(s.labels) != 2 || failure != "throttle" && failure != "error") {
					t.Errorf("%s: unexpected failure %v", impl, s.labels)
				}
			}
		}
	})
}

func logPools(t *testing.T, impl string, pools poolReading) {
	for _, s := range pools.samples {
		t.Logf("%s: %s = %v", impl, s.series(), s.value)
	}
	t.Logf("%s: %d to %d connections", impl, pools.min, pools.max)
}

// checkPools checks the gauges against each other, the configuration and the open sockets. Once
// connections were lost, pools also count dead ones, until they want to use them.
func checkPools(t *testing.T, impl, service string, pools poolReading, lost bool) {
	t.Helper()
	open := 0.0
	for _, kind := range []string{"main", "visibility"} {
		gauge := map[string]float64{}
		for _, s := range pools.samples {
			if s.labels["db_kind"] == kind {
				gauge[strings.TrimPrefix(s.name, "persistence_sql_")] = s.value
			}
		}
		if len(gauge) == 0 {
			continue
		}
		wantMax, maxIdle := poolLimits(service, kind)
		if gauge["max_open_conn"] != wantMax {
			t.Errorf("%s %s: limit %v, configured %v", impl, kind, gauge["max_open_conn"], wantMax)
		}
		if gauge["open_conn"] != gauge["idle_conn"]+gauge["in_use"] || gauge["idle_conn"] > maxIdle ||
			wantMax > 0 && gauge["open_conn"] > wantMax {
			t.Errorf("%s %s: impossible gauges %v", impl, kind, gauge)
		}
		open += gauge["open_conn"]
	}
	// Pools count a connection while it opens, and the two do not report at the same time.
	if open < float64(pools.min-1) || !lost && open > float64(pools.max+1) {
		t.Errorf("%s reports %v connections, but has %d to %d", impl, open, pools.min, pools.max)
	}
}

// poolEnvironment changes some limits, so that the values are not just the defaults.
func poolEnvironment(t *testing.T, plugin, service string) []string {
	t.Helper()
	env := []string{"PROMETHEUS_ENDPOINT=" + poolEndpoints[service]}
	if service == "worker" {
		env = append(env, rustWorkerParts(t, plugin)...)
	}
	if plugin == "sqlite" {
		return env
	}
	switch service {
	case "frontend":
		env = append(env, "SQL_MAX_CONNS=7", "SQL_MAX_IDLE_CONNS=3")
	case "matching":
		env = append(env, "SQL_VIS_MAX_CONNS=0") // unlimited
	case "worker":
		env = append(env, "SQL_MAX_CONNS=9", "SQL_MAX_IDLE_CONNS=4")
	}
	return env
}

func poolLimits(service, kind string) (maxOpen, maxIdle float64) {
	switch {
	case service == "frontend" && kind == "main":
		return 7, 3
	case service == "worker" && kind == "main":
		return 9, 4
	case service == "matching" && kind == "visibility":
		return 0, 10
	case kind == "main":
		return 20, 20
	default:
		return 10, 10
	}
}

// fixedPools returns all series, with the values that do not depend on the load.
func fixedPools(samples []metricSample) []string {
	var fixed []string
	for _, s := range samples {
		text := s.series()
		if s.name == "persistence_sql_max_open_conn" || strings.HasPrefix(s.name, "persistence_session_") {
			text = fmt.Sprintf("%s = %v", text, s.value)
		}
		fixed = append(fixed, text)
	}
	return fixed
}

func frontendAttempts(samples []metricSample) float64 {
	for _, s := range samples {
		if s.name == "persistence_session_refresh_attempts" && s.labels["service_name"] == "frontend" {
			return s.value
		}
	}
	return 0
}

func readPools(t *testing.T, plugin, impl string) poolRun {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	impls, serviceEnv := map[string]string{}, map[string][]string{}
	for service := range poolEndpoints {
		impls[service], serviceEnv[service] = impl, poolEnvironment(t, plugin, service)
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries:   map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")},
		Impl:       impls,
		Env:        storeEnvironment(t, plugin),
		ServiceEnv: serviceEnv,
		LogDir:     filepath.Join(os.Getenv("RESULTS"), plugin, "pools-"+impl),
	})
	if err != nil {
		t.Fatalf("%s: %v", impl, err)
	}
	defer func() {
		if err := c.Stop(); err != nil {
			t.Errorf("%s: %v", impl, err)
		}
	}()
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	frontend := workflowservice.NewWorkflowServiceClient(conn)
	loadPools(ctx, frontend)

	run := poolRun{services: observePools(t, ctx, impl, c.PIDs())}
	if plugin == "sqlite" {
		return run
	}
	logSessions(t, plugin, impl)

	register := func(name string) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		_, err := frontend.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
			Namespace: "pools-" + impl + "-" + name, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		})
		return err
	}
	if reconnectOnly() {
		run.losses = loseConnections(t, ctx, plugin, impl, c.PIDs(), register)
		run.recovered = observePools(t, ctx, impl, c.PIDs())
		return run
	}
	run.before = refreshes(run.services["frontend"].samples)
	setReadOnly(t, plugin, true)
	err = register("read-only")
	t.Logf("%s, read-only: %v", impl, err)
	// lib/pq starts transactions as READ WRITE, which overrides the default of the session.
	if err == nil && (plugin != "postgres12" || impl != cluster.Go) {
		t.Errorf("%s wrote to a read-only database", impl)
	}
	// Then only single statements fail, like the heartbeat of the membership.
	for deadline := time.Now().Add(45 * time.Second); ; time.Sleep(time.Second) {
		samples, err := poolMetrics(ctx, "frontend")
		if err != nil {
			t.Fatalf("%s: %v", impl, err)
		}
		run.after = refreshes(samples)
		if frontendAttempts(run.after) > frontendAttempts(run.before) || time.Now().After(deadline) {
			break
		}
	}
	setReadOnly(t, plugin, false)
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(2 * time.Second) {
		if err = register("writable"); err == nil || strings.Contains(err.Error(), "already exists") {
			break
		}
		if time.Now().After(deadline) {
			t.Errorf("%s did not recover: %v", impl, err)
			break
		}
	}
	run.losses = loseConnections(t, ctx, plugin, impl, c.PIDs(), register)
	run.recovered = observePools(t, ctx, impl, c.PIDs())
	logSessions(t, plugin, impl)
	return run
}

// observePools counts the connections of the services until each of their pools has reported, and
// returns that report. The pools must be open already.
func observePools(t *testing.T, ctx context.Context, impl string, pids map[string]int) map[string]poolReading {
	t.Helper()
	services := map[string]poolReading{}
	for start := time.Now(); time.Since(start) < poolReportInterval+5*time.Second; time.Sleep(100 * time.Millisecond) {
		for service, pid := range pids {
			count, err := databaseConnections(pid, os.Getenv("SQL_PORT"))
			if err != nil {
				t.Fatalf("%s %s: %v", impl, service, err)
			}
			seen, ok := services[service]
			if !ok {
				seen.min = count
			}
			seen.min, seen.max = min(seen.min, count), max(seen.max, count)
			services[service] = seen
		}
	}
	for service, reading := range services {
		var err error
		if reading.samples, err = poolMetrics(ctx, service); err != nil {
			t.Fatalf("%s %s: %v", impl, service, err)
		}
		services[service] = reading
	}
	return services
}

// loadPools reads from both databases at once, so that the pools have to grow.
func loadPools(ctx context.Context, frontend workflowservice.WorkflowServiceClient) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for ctx.Err() == nil {
				_, _ = frontend.ListWorkflowExecutions(ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: "temporal-system", PageSize: 1})
				_, _ = frontend.ListNamespaces(ctx, &workflowservice.ListNamespacesRequest{PageSize: 1})
			}
		})
	}
	wg.Wait()
}

func refreshes(samples []metricSample) []metricSample {
	return slices.DeleteFunc(slices.Clone(samples), func(s metricSample) bool {
		return !strings.HasPrefix(s.name, "persistence_session_")
	})
}

func poolMetrics(ctx context.Context, service string) ([]metricSample, error) {
	samples, err := scrapeMetrics(ctx, poolEndpoints[service])
	return slices.DeleteFunc(samples, func(s metricSample) bool {
		return !strings.HasPrefix(s.name, "persistence_sql_") && !strings.HasPrefix(s.name, "persistence_session_")
	}), err
}

// scrapeMetrics returns the counters and gauges of a server, sorted. Others have no value.
func scrapeMetrics(ctx context.Context, address string) ([]metricSample, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("metrics status %d", resp.StatusCode)
	}
	var parser expfmt.TextParser
	families, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		return nil, err
	}
	var samples []metricSample
	for _, name := range slices.Sorted(maps.Keys(families)) {
		for _, metric := range families[name].GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			samples = append(samples, metricSample{name, labels, metric.GetGauge().GetValue() + metric.GetCounter().GetValue()})
		}
	}
	slices.SortFunc(samples, func(a, b metricSample) int { return strings.Compare(a.series(), b.series()) })
	return samples, nil
}

// databaseConnections counts the established TCP connections of a process to a port.
func databaseConnections(pid int, port string) (int, error) {
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return 0, err
	}
	remote := fmt.Sprintf(":%04X", number)
	sockets := map[string]bool{}
	for _, table := range []string{"tcp", "tcp6"} {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/net/%s", pid, table))
		if err != nil {
			return 0, err
		}
		for line := range strings.Lines(string(data)) {
			if f := strings.Fields(line); len(f) > 9 && strings.HasSuffix(f[2], remote) && f[3] == "01" {
				sockets["socket:["+f[9]+"]"] = true
			}
		}
	}
	dir := fmt.Sprintf("/proc/%d/fd", pid)
	files, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, file := range files {
		// A file can be closed by now.
		if target, err := os.Readlink(filepath.Join(dir, file.Name())); err == nil && sockets[target] {
			count++
		}
	}
	return count, nil
}

func inStoreContainer(t *testing.T, args ...string) string {
	t.Helper()
	container := os.Getenv("STORE_CONTAINER")
	if container == "" {
		t.Fatal("no STORE_CONTAINER")
	}
	out, err := exec.Command("docker", append([]string{"exec", "-e", "MYSQL_PWD=" + os.Getenv("SQL_PASSWORD"), container}, args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("%q: %v: %s", args, err, out)
	}
	return string(out)
}

// logSessions shows whose connections there are, by their last statement.
func logSessions(t *testing.T, plugin, impl string) {
	t.Helper()
	if plugin == "mysql8" {
		return
	}
	t.Logf("%s sessions:\n%s", impl, inStoreContainer(t, "psql", "-U", os.Getenv("SQL_USER"), "-d", "postgres", "-At", "-c",
		"SELECT backend_start::time(3), state_change::time(3), datname, state, left(regexp_replace(query, '\\s+', ' ', 'g'), 90)"+
			" FROM pg_stat_activity WHERE datname IN ("+storeDatabases()+") ORDER BY backend_start"))
}

// setReadOnly makes the database refuse writes, as after a failover to a replica.
func setReadOnly(t *testing.T, plugin string, on bool) {
	t.Helper()
	run := func(args ...string) string { return inStoreContainer(t, args...) }
	value := map[bool]string{true: "ON", false: "OFF"}[on]
	if plugin != "mysql8" {
		// Open sessions change too.
		run("psql", "-U", os.Getenv("SQL_USER"), "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c", "SET default_transaction_read_only = off",
			"-c", "ALTER SYSTEM SET default_transaction_read_only = "+value, "-c", "SELECT pg_reload_conf()")
		time.Sleep(time.Second) // for the sessions to notice
		return
	}
	mysql := []string{"mysql", "-u" + os.Getenv("SQL_USER"), "-N", "-B", "--force", "-e"}
	run(append(mysql, "SET GLOBAL transaction_read_only = "+value)...)
	if on {
		endSessions(t, plugin) // Only new sessions are read-only.
	}
}

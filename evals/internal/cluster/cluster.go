// Package cluster runs the four Temporal services as separate processes, each from either the Go
// or the Rust server binary.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

const (
	Go   = "go"
	Rust = "rust"

	FrontendAddress = "127.0.0.1:7233"

	startTimeout = 90 * time.Second
	stopTimeout  = 60 * time.Second
)

// Services in start order. Matching is first because it reports healthy as soon as it runs, while
// history first waits for its shards.
var Services = []string{"matching", "history", "frontend", "worker"}

// Default ports from go/common/config/config_template_embedded.yaml and the health check names the
// Go services register, which are not their gRPC service names for history, matching and worker.
var health = map[string]struct{ address, name string }{
	"internal-frontend": {"127.0.0.1:7236", "temporal.api.workflowservice.v1.WorkflowService"},
	"frontend":          {FrontendAddress, "temporal.api.workflowservice.v1.WorkflowService"},
	"history":           {"127.0.0.1:7234", "temporal.api.workflowservice.v1.HistoryService"},
	"matching":          {"127.0.0.1:7235", "temporal.api.workflowservice.v1.MatchingService"},
	"worker":            {"127.0.0.1:7239", "temporal.api.workflowservice.v1.WorkerService"},
}

type Config struct {
	// Binaries maps an implementation (Go or Rust) to its server binary.
	Binaries map[string]string
	// Impl maps a service to its implementation.
	Impl map[string]string
	// Env is the complete environment of the server processes.
	Env []string
	// ServiceEnv is added to Env for one service.
	ServiceEnv map[string][]string
	LogDir     string
}

// ExitError reports a server process that stopped when it should be running.
type ExitError struct {
	Service  string
	Impl     string
	ExitCode int
	Output   string
}

func (e *ExitError) Error() string {
	return fmt.Sprintf("%s (%s) exited with code %d: %s", e.Service, e.Impl, e.ExitCode, tail(e.Output, 2000))
}

type process struct {
	cmd     *exec.Cmd
	logPath string
	done    chan struct{}
	exited  time.Time
}

type Cluster struct {
	// ReconcileSchedulerHandoff makes Rust History keep a durable record of
	// starts that an earlier owner may have sent.
	ReconcileSchedulerHandoff bool

	// SchedulerPermit makes Rust History ask for a permit before it sends the
	// starts of the opted-in schedules.
	SchedulerPermit bool

	// DropSchedulerReply only affects the next opt-in History process.
	DropSchedulerReply      bool
	LoseStartResponse       bool
	SchedulerGrantDir       string
	SchedulerGrantPostgres  bool
	SchedulerReceiptOnePage bool
	SchedulerClaimPhase     string
	BlockSchedulerDispatch  bool
	FailSchedulerCommit     bool
	SchedulerQueueProbe     string
	UnavailableCompletion   string
	HoldSchedulerReply      bool
	cfg                     Config
	processes               map[string]*process
	starts                  int
	secondFrontend          string
}

// Start starts every service and waits until all of them serve and have joined membership. On
// error, everything that was started is stopped.
func Start(ctx context.Context, cfg Config) (*Cluster, error) {
	if err := os.MkdirAll(cfg.LogDir, 0o755); err != nil {
		return nil, err
	}
	c := &Cluster{cfg: cfg, processes: map[string]*process{}}
	if err := c.startAll(ctx); err != nil {
		c.Kill()
		return nil, err
	}
	return c, nil
}

func (c *Cluster) startAll(ctx context.Context) error {
	// On an empty database every service tries to insert the cluster metadata row, and in Go the
	// ones that lose the race exit. So let one service finish before starting the others.
	first := Services[0]
	if err := c.launch(first); err != nil {
		return err
	}
	if err := c.waitFor(ctx, func(ctx context.Context) error { return probeHealth(ctx, first) }); err != nil {
		return err
	}
	for _, service := range Services[1:] {
		if err := c.launch(service); err != nil {
			return err
		}
	}
	if err := c.waitFor(ctx, c.probe); err != nil {
		return err
	}
	// Go services call each other with an empty authority, which every implementation must accept.
	for _, service := range Services {
		if err := CheckAuthorities(health[service].address, c.cfg.Impl[service]); err != nil {
			return fmt.Errorf("%s: %w", service, err)
		}
	}
	return nil
}

// PIDs returns the process ID of each running service.
func (c *Cluster) PIDs() map[string]int {
	pids := map[string]int{}
	for service, p := range c.processes {
		pids[service] = p.cmd.Process.Pid
	}
	return pids
}

func (c *Cluster) launch(service string) error {
	impl := c.cfg.Impl[service]
	binary := c.cfg.Binaries[impl]
	if binary == "" {
		return fmt.Errorf("no binary for %s implementation %q", service, impl)
	}
	c.starts++
	logPath := filepath.Join(c.cfg.LogDir, fmt.Sprintf("%02d-%s-%s.log", c.starts, service, impl))
	logFile, err := os.Create(logPath)
	if err != nil {
		return err
	}
	defer logFile.Close()

	cmd := exec.Command(binary, "--allow-no-auth", "start", "--service", service)
	if config := os.Getenv("LEGACY_DLQ_CONFIG"); config != "" && os.Getenv("EVALS_SCENARIO") == "history_handoff" && os.Getenv("GITHUB_ACTIONS") == "true" {
		cmd = exec.Command(binary, "--config-file", config, "--allow-no-auth", "start", "--service", service)
	}
	cmd.Env = c.cfg.Env
	if schedulerTLSDir != "" {
		env, err := schedulerInternodeEnv(service)
		if err != nil {
			return err
		}
		cmd.Env = append(append([]string{}, cmd.Env...), env...)
	}
	if service == "history" && os.Getenv("MIGRATION_SQL_POOL") == "true" && os.Getenv("GITHUB_ACTIONS") == "true" {
		dir := filepath.Join(c.cfg.LogDir, "pool-"+impl)
		if err := os.MkdirAll(dir, 0700); err != nil {
			return err
		}
		cmd.Env = append(append([]string{}, cmd.Env...), "EVAL_HISTORY_POOL="+dir)
	}
	if ContinuousNexusTLS() {
		if _, err := NexusClientTLS(); err != nil {
			return err
		}
		dir := filepath.Join(os.Getenv("RUNNER_TEMP"), "nexus-history-tls")
		cmd.Env = append(append([]string{}, cmd.Env...), "TEMPORAL_SERVER_CONFIG_FILE_PATH="+dir+"/continuous.yaml",
			"TEMPORAL_TLS_FRONTEND_SERVER_NAME=127.0.0.1", "NEXUS_FRONTEND_ROOT="+dir+"/local.pem")
		if service == "frontend" {
			cmd.Env = append(cmd.Env, "TEMPORAL_TLS_FRONTEND_CERT="+dir+"/frontend.pem", "TEMPORAL_TLS_FRONTEND_KEY="+dir+"/frontend.key")
		}
	}
	if service == "history" && (os.Getenv("EVALS_SCENARIO") == "nexus_external_tls" || os.Getenv("EVALS_SCENARIO") == "nexus_tls_successor") {
		dir := os.Getenv("RUNNER_TEMP")
		db := os.Getenv("DBNAME")
		if os.Getenv("GITHUB_ACTIONS") != "true" || !filepath.IsAbs(dir) || os.Getenv("SQL_HOST") != "127.0.0.1" ||
			(db != "temporal_baseline" && db != "temporal_rust_history") {
			return fmt.Errorf("Nexus TLS requires disposable Actions storage")
		}
		roots := filepath.Join(dir, "nexus-history-tls", "roots.pem")
		cmd.Env = append(append([]string{}, cmd.Env...), "SSL_CERT_FILE="+roots)
	}
	if scenario := os.Getenv("EVALS_SCENARIO"); service == "matching" && os.Getenv("GITHUB_ACTIONS") == "true" && (scenario == "history_standalone_unsent_swap" || scenario == "history_standalone_lost_ack" || scenario == "history_standalone_lost_ack_partitions" || scenario == "history_standalone_lost_ack_cancel") {
		cmd.Env = append(append([]string{}, cmd.Env...), "UNSENT_GATE="+os.Getenv("UNSENT_GATE"))
	}
	if service == "history" && os.Getenv("GITHUB_ACTIONS") == "true" && (os.Getenv("EVALS_SCENARIO") == "history_heartbeat_dispatch" || os.Getenv("EVALS_SCENARIO") == "history_activity_metrics") {
		cmd.Env = append(append([]string{}, cmd.Env...), "PROMETHEUS_ENDPOINT=127.0.0.1:9097")
	}
	if service == "history" && os.Getenv("GITHUB_ACTIONS") == "true" && (os.Getenv("EVALS_SCENARIO") == "history_reactivation_concurrent" || os.Getenv("EVALS_SCENARIO") == "history_options" && os.Getenv("OPTIONS_TRANSPORT") == "true") {
		cmd.Env = append(append([]string{}, cmd.Env...), "HISTORY_FAULT_DIR="+os.Getenv("HISTORY_PEERS"))
	}
	if (service == "frontend" || service == "matching") && impl == Go && os.Getenv("SCHEDULER_LONG_OUTAGE") == "true" {
		cmd.Env = append(append([]string{}, cmd.Env...), "EVALS_BLOCKER_TRACE=1")
	}
	if dir := os.Getenv("HISTORY_PEERS"); dir != "" && service != "history" && impl == Go {
		cmd.Env = append(append([]string{}, cmd.Env...), "HISTORY_PEERS="+dir, "HISTORY_CALLER="+service)
	}
	if dir := os.Getenv("MATCHING_TRACE_DIR"); dir != "" && service == "matching" && os.Getenv("EVALS_SCENARIO") == "matching_hosts" {
		cmd.Env = append(append([]string{}, cmd.Env...), "MATCHING_RECEIPTS="+dir)
	}
	if service == "matching" && (os.Getenv("EVALS_SCENARIO") == "matching_nexus_hosts" ||
		(os.Getenv("GITHUB_ACTIONS") == "true" && os.Getenv("MATCHING_POLL_METRICS") == "true" &&
			(os.Getenv("EVALS_SCENARIO") == "matching_polls" || os.Getenv("EVALS_SCENARIO") == "matching_hosts" || os.Getenv("EVALS_SCENARIO") == "matching_eviction")) ||
		os.Getenv("EVALS_SCENARIO") == "matching_describe" ||
		(os.Getenv("EVALS_SCENARIO") == "matching_cancel_fanout" && os.Getenv("MATCHING_CANCEL_FORWARD") == "true")) {
		address := "127.0.0.1:9097"
		if filepath.Base(c.cfg.LogDir) == "peer" {
			address = "127.0.0.1:9098"
		}
		cmd.Env = append(append([]string{}, cmd.Env...), "PROMETHEUS_ENDPOINT="+address)
	}
	if dir := os.Getenv("MATCHING_TRACE_DIR"); dir != "" && service != "matching" && impl == "go" {
		cmd.Env = append(append([]string{}, cmd.Env...), "MATCHING_TRACE_DIR="+dir, "MATCHING_TRACE_CALLER="+service)
	}
	// Keep the new namespace cold until Matching reloads the list on restart.
	if service == "matching" && os.Getenv("EVALS_SCENARIO") == "rename_rpc" {
		cmd.Env = append(append([]string{}, cmd.Env...), "DYNAMIC_CONFIG_FILE_PATH="+os.Getenv("RENAME_CONFIG"))
	}
	if scenario := os.Getenv("EVALS_SCENARIO"); service == "history" && c.UnavailableCompletion != "" && (scenario == "scheduler_delivery_retry" || scenario == "scheduler_delivery_lost_ack" || scenario == "scheduler_delivery_terminal" || scenario == "scheduler_delivery_repeated") {
		cmd.Env = append(append([]string{}, cmd.Env...), "EVALS_UNAVAILABLE_COMPLETION="+c.UnavailableCompletion)
	}
	if service == "history" && c.BlockSchedulerDispatch {
		cmd.Env = append(append([]string{}, cmd.Env...), "EVALS_BLOCK_SCHEDULER_DISPATCH=1")
	}
	if service == "history" && impl == Rust && c.SchedulerGrantPostgres {
		if c.SchedulerGrantDir != "" || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "temporal_rust_history" {
			return fmt.Errorf("PostgreSQL claim requires a clean Actions candidate")
		}
		cmd.Env = append(append([]string{}, cmd.Env...), "EVALS_CLAIM_POSTGRES=1", "EVALS_CLAIM_PHASE="+c.SchedulerClaimPhase)
		if os.Getenv("SCHEDULER_CLAIM_COMMITTED") == "1" {
			cmd.Env = append(cmd.Env, "EVALS_CLAIM_COMMITTED=1")
			if c.SchedulerReceiptOnePage {
				cmd.Env = append(cmd.Env, "EVALS_RECEIPT_ONE_PAGE=1")
			}
		}
	} else if service == "history" && impl == Rust && c.SchedulerGrantDir != "" {
		cmd.Env = append(append([]string{}, cmd.Env...), "EVALS_SCHEDULER_GRANT_DIR="+c.SchedulerGrantDir)
		cmd.Env = append(cmd.Env, "EVALS_CLAIM_PHASE="+c.SchedulerClaimPhase)
	}
	if service == "history" && c.SchedulerQueueProbe != "" && os.Getenv("EVALS_SCENARIO") == "scheduler_predispatch" {
		cmd.Env = append(append([]string{}, cmd.Env...), "EVALS_SCHEDULER_QUEUE="+c.SchedulerQueueProbe)
	}
	if service == "history" && impl == Rust && c.ReconcileSchedulerHandoff {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "temporal_rust_history" {
			return fmt.Errorf("scheduler reconciliation requires a clean Actions candidate")
		}
		cmd.Env = append(append([]string{}, cmd.Env...), "EVALS_SCHEDULER_RECONCILE=1")
	}
	if service == "history" && impl == Rust && c.SchedulerPermit {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "temporal_rust_history" {
			return fmt.Errorf("scheduler permits require a clean Actions candidate")
		}
		cmd.Env = append(append([]string{}, cmd.Env...), "EVALS_SCHEDULER_PERMIT=1")
		if c.FailSchedulerCommit {
			cmd.Env = append(cmd.Env, "EVALS_FAIL_SCHEDULER_COMMIT=1")
		}
	}
	if service == "history" && c.HoldSchedulerReply {
		cmd.Env = append(append([]string{}, cmd.Env...), "EVALS_HOLD_SCHEDULER_REPLY="+logPath+".release")
	}
	if service == "history" && c.DropSchedulerReply {
		cmd.Env = append(append([]string{}, cmd.Env...), "EVALS_DROP_SCHEDULER_REPLY=1")
	}
	if scenario := os.Getenv("EVALS_SCENARIO"); service == "history" && c.LoseStartResponse && (scenario == "scheduler_transfer_retry" || scenario == "scheduler_transfer_limit" || scenario == "scheduler_closed_target" || scenario == "scheduler_handoff_ready") {
		cmd.Env = append(append([]string{}, cmd.Env...), "EVALS_LOSE_START_RESPONSE=1")
	}
	cmd.Env = append(append([]string{}, cmd.Env...), c.cfg.ServiceEnv[service]...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", service, err)
	}
	p := &process{cmd: cmd, logPath: logPath, done: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		p.exited = time.Now()
		close(p.done)
	}()
	c.processes[service] = p
	return nil
}

// checkRunning returns an ExitError if a launched service is no longer running.
func (c *Cluster) checkRunning() error {
	for _, service := range Services {
		p := c.processes[service]
		if p == nil {
			continue
		}
		select {
		case <-p.done:
			output, _ := os.ReadFile(p.logPath)
			return &ExitError{
				Service:  service,
				Impl:     c.cfg.Impl[service],
				ExitCode: p.cmd.ProcessState.ExitCode(),
				Output:   string(output),
			}
		default:
		}
	}
	return nil
}

// waitFor polls probe until it succeeds or a service exits.
func (c *Cluster) waitFor(ctx context.Context, probe func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()
	for {
		if err := c.checkRunning(); err != nil {
			return err
		}
		probeCtx, cancelProbe := context.WithTimeout(ctx, 3*time.Second)
		err := probe(probeCtx)
		cancelProbe()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("cluster not ready after %s: %w", startTimeout, err)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// probe checks service health and membership for the configured topology.
func (c *Cluster) probe(ctx context.Context) error {
	for _, service := range Services {
		if c.processes[service] == nil {
			continue
		}
		if err := probeHealth(ctx, service); err != nil {
			return err
		}
	}
	if c.secondFrontend != "" {
		return c.probeFrontendPair(ctx, true)
	}
	return withConn(FrontendAddress, func(conn *grpc.ClientConn) error {
		response, err := adminservice.NewAdminServiceClient(conn).DescribeCluster(ctx, &adminservice.DescribeClusterRequest{})
		if err != nil {
			return fmt.Errorf("describe cluster: %w", err)
		}
		members := map[string]int32{}
		for _, ring := range response.GetMembershipInfo().GetRings() {
			members[ring.GetRole()] = ring.GetMemberCount()
		}
		for service := range c.processes {
			if members[service] != 1 {
				return fmt.Errorf("membership ring %s has %d members, want 1", service, members[service])
			}
		}
		return nil
	})
}

func probeHealth(ctx context.Context, service string) error {
	target := health[service]
	err := withConn(target.address, func(conn *grpc.ClientConn) error {
		response, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{Service: target.name})
		if err != nil {
			return err
		}
		if response.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			return fmt.Errorf("status %s", response.GetStatus())
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("%s health: %w", service, err)
	}
	return nil
}

func withConn(address string, f func(*grpc.ClientConn) error) error {
	var creds credentials.TransportCredentials = insecure.NewCredentials()
	if schedulerTLSDir != "" && address != FrontendAddress {
		cfg, err := schedulerTLS("probe")
		if err != nil {
			return err
		}
		creds = credentials.NewTLS(cfg)
	}
	if address == FrontendAddress && ContinuousNexusTLS() {
		cfg, err := NexusClientTLS()
		if err != nil {
			return err
		}
		creds = credentials.NewTLS(cfg)
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(creds))
	if err != nil {
		return err
	}
	defer conn.Close()
	return f(conn)
}

// StopService stops one service gracefully.
func (c *Cluster) StopService(service string) error {
	if err := c.checkRunning(); err != nil {
		return err
	}
	p := c.processes[service]
	if p == nil {
		return fmt.Errorf("%s is not running", service)
	}
	// Check only this shutdown. Earlier scenarios may have stopped Matching.
	checkPolls := service == "frontend" && os.Getenv("EVALS_SCENARIO") == "restart_frontend"
	var offset int64
	if checkPolls {
		info, err := os.Stat(p.logPath)
		if err != nil {
			return err
		}
		offset = info.Size()
	}
	var probe *shutdownProbe
	eviction := os.Getenv("MATCHING_SDK_REPOLL") == "true" && os.Getenv("EVALS_SCENARIO") == "matching_eviction" && filepath.Base(c.cfg.LogDir) == "peer"
	if dir := os.Getenv("MATCHING_TRACE_DIR"); dir != "" && service == "matching" && (os.Getenv("EVALS_SCENARIO") == "all" || eviction) {
		window, err := os.ReadFile(filepath.Join(dir, "window"))
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if string(window) == "restart_matching" || string(window) == "restart_matching_with_backlog" || eviction {
			probe, err = newShutdownProbe(dir, string(window))
			if err != nil {
				return err
			}
			defer probe.conn.Close()
			probe.signal = time.Now().UnixNano()
		}
	}
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}
	if probe != nil {
		probe.observe()
	}
	delete(c.processes, service)
	select {
	case <-p.done:
	case <-time.After(stopTimeout):
		_ = p.cmd.Process.Kill()
		<-p.done
		return fmt.Errorf("%s ignored SIGTERM for %s", service, stopTimeout)
	}
	if probe != nil {
		if err := probe.write(p.exited); err != nil {
			return err
		}
	}
	if code := p.cmd.ProcessState.ExitCode(); code != 0 {
		output, _ := os.ReadFile(p.logPath)
		return &ExitError{Service: service, Impl: c.cfg.Impl[service], ExitCode: code, Output: string(output)}
	}
	if checkPolls {
		output, err := os.ReadFile(p.logPath)
		if err != nil {
			return err
		}
		if int64(len(output)) < offset {
			return fmt.Errorf("frontend log truncated during shutdown: %s", p.logPath)
		}
		for _, message := range []string{"Failed to cancel outstanding poller.", "Stopped before all outstanding polls were canceled."} {
			if count := strings.Count(string(output[offset:]), message); count > 0 {
				return fmt.Errorf("%s frontend shutdown: %d occurrences of %q in %s", c.cfg.Impl[service], count, message, p.logPath)
			}
		}
	}
	return nil
}

// CrashService simulates abrupt loss of a process. Reap the old process before
// replacement so the two cannot poll concurrently.
func (c *Cluster) CrashService(service string) error {
	p := c.processes[service]
	if p == nil {
		return fmt.Errorf("%s is not running", service)
	}
	if err := p.cmd.Process.Kill(); err != nil {
		return err
	}
	<-p.done
	delete(c.processes, service)
	return nil
}

// StartService starts a stopped service and waits for the whole cluster to be ready.
func (c *Cluster) StartService(ctx context.Context, service string) error {
	if c.processes[service] != nil {
		return fmt.Errorf("%s is already running", service)
	}
	if err := c.launch(service); err != nil {
		return err
	}
	return c.waitFor(ctx, c.probe)
}

// Stop stops all services gracefully, in reverse start order.
func (c *Cluster) Stop() error {
	defer c.Kill()
	var errs []error
	for i := len(Services) - 1; i >= 0; i-- {
		if c.processes[Services[i]] != nil {
			errs = append(errs, c.StopService(Services[i]))
		}
	}
	return errors.Join(errs...)
}

// Kill terminates whatever is still running.
func (c *Cluster) Kill() {
	for service, p := range c.processes {
		_ = p.cmd.Process.Kill()
		<-p.done
		delete(c.processes, service)
	}
}

func tail(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		return "..." + s[len(s)-n:]
	}
	return s
}

func (c *Cluster) GatewayFrontend(ctx context.Context, config string, auth bool, keys string) error {
	return c.GatewayFrontendAs(ctx, c.cfg.Impl["frontend"], config, auth, keys)
}

// GatewayFrontendAs swaps only the Frontend under the same gateway settings.
func (c *Cluster) GatewayFrontendAs(ctx context.Context, impl, config string, auth bool, keys string) error {
	previous := c.cfg.Env
	defer func() { c.cfg.Env = previous }()
	c.cfg.Env = append(append([]string{}, previous...), "DYNAMIC_CONFIG_FILE_PATH="+config)
	if auth {
		c.cfg.Env = append(c.cfg.Env, "TEMPORAL_AUTH_AUTHORIZER=default", "TEMPORAL_AUTH_CLAIM_MAPPER=default")
		if keys != "" {
			c.cfg.Env = append(c.cfg.Env, "TEMPORAL_JWT_KEY_SOURCE1=file://"+keys)
		}
	}
	return c.SwapQuotaFrontend(ctx, impl)
}

// SwapQuotaFrontend starts a fresh host bucket after the caller has stopped
// the Worker. Only the Frontend serves the document requests under test.
func (c *Cluster) SwapQuotaFrontend(ctx context.Context, impl string) error {
	if err := c.StopService("frontend"); err != nil {
		return err
	}
	c.cfg.Impl["frontend"] = impl
	if err := c.launch("frontend"); err != nil {
		return err
	}
	return c.waitFor(ctx, func(ctx context.Context) error {
		return probeHealth(ctx, "frontend")
	})
}

// SwapNamespaceFrontend replaces only the frontend. The Rust namespace fixture
// exposes WorkflowService health but has no AdminService. On the way back to Go
// require the normal membership check again.
func (c *Cluster) SwapNamespaceFrontend(ctx context.Context, impl string) error {
	if err := c.StopService("frontend"); err != nil {
		return err
	}
	c.cfg.Impl["frontend"] = impl
	if impl == Go {
		return c.StartService(ctx, "frontend")
	}
	if err := c.launch("frontend"); err != nil {
		return err
	}
	return c.waitFor(ctx, func(ctx context.Context) error {
		for _, service := range Services {
			if err := probeHealth(ctx, service); err != nil {
				return err
			}
		}
		return nil
	})
}

// SwapHistory waits for exit and ring removal before reusing the same listen address.
func (c *Cluster) SwapHistory(ctx context.Context, impl string) error {
	if err := c.StopService("history"); err != nil {
		return err
	}
	if name := os.Getenv("EVALS_SCENARIO"); name == "scheduler_unlimited" || name == "scheduler_catchup" {
		// Miss two 15-second ticks with no History process listening.
		fmt.Printf("peer-timing %d stopped for 31s\n", time.Now().UnixNano())
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(31 * time.Second):
		}
	}
	return c.StartStoppedHistory(ctx, impl)
}

func (c *Cluster) StartStoppedHistory(ctx context.Context, impl string) error {
	if c.processes["history"] != nil {
		return fmt.Errorf("history still running")
	}
	if err := c.waitFor(ctx, func(ctx context.Context) error {
		if c.secondFrontend != "" {
			return c.probeFrontendPair(ctx, false)
		}
		return withConn(FrontendAddress, func(conn *grpc.ClientConn) error {
			response, err := adminservice.NewAdminServiceClient(conn).DescribeCluster(ctx, &adminservice.DescribeClusterRequest{})
			if err != nil {
				return err
			}
			for _, ring := range response.GetMembershipInfo().GetRings() {
				if ring.GetRole() == "history" && ring.GetMemberCount() != 0 {
					return fmt.Errorf("previous history host still registered")
				}
			}
			return nil
		})
	}); err != nil {
		return err
	}
	return c.RecoverHistory(ctx, impl)
}

// RecoverFaultingHistory scopes the test overlay to one replacement process.
func (c *Cluster) RecoverFaultingHistory(ctx context.Context, impl, workflow, run string) error {
	previous := c.cfg.Env
	defer func() { c.cfg.Env = previous }()
	c.cfg.Env = append(append([]string{}, previous...), "EVALS_START_WORKFLOW="+workflow, "EVALS_START_RUN="+run)
	return c.RecoverHistory(ctx, impl)
}

// RecoverHistory launches and verifies the chosen binary after the old process has exited.
func (c *Cluster) RecoverHistory(ctx context.Context, impl string) error {
	if c.processes["history"] != nil || (impl != Go && impl != Rust) {
		return fmt.Errorf("cannot recover History as %q", impl)
	}
	c.cfg.Impl["history"] = impl
	if os.Getenv("EVALS_SCENARIO") == "scheduler_unlimited" {
		fmt.Printf("peer-timing %d launch %s\n", time.Now().UnixNano(), impl)
	}
	if err := c.StartService(ctx, "history"); err != nil {
		return err
	}
	if os.Getenv("EVALS_SCENARIO") == "scheduler_unlimited" {
		fmt.Printf("peer-timing %d healthy and joined %s\n", time.Now().UnixNano(), impl)
	}
	pid := c.PIDs()["history"]
	actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil {
		return err
	}
	expected, err := os.Stat(c.cfg.Binaries[impl])
	if err != nil {
		return err
	}
	if !os.SameFile(actual, expected) {
		return fmt.Errorf("unexpected history binary at pid %d", pid)
	}
	fmt.Printf("history takeover impl=%s pid=%d executable=%s\n", impl, pid, c.cfg.Binaries[impl])
	return nil
}

// SchedulerReplyDropped checks the current History process only. Each restart
// gets a new log, so an earlier process cannot satisfy the next fault barrier.
func (c *Cluster) SchedulerReplyDropped(request, workflow, run string) bool {
	data, err := os.ReadFile(c.processes["history"].logPath)
	return err == nil && strings.Contains(string(data), "scheduler dropped reply "+request+" "+workflow+" "+run+"\n")
}

func (c *Cluster) RecoveredAttemptTime(request string, attempt int64) (time.Time, error) {
	data, err := os.ReadFile(c.processes["history"].logPath)
	if err != nil {
		return time.Time{}, err
	}
	prefix := fmt.Sprintf("scheduler recovery attempt %s %d ", request, attempt)
	for _, line := range strings.Split(string(data), "\n") {
		if stamp, ok := strings.CutPrefix(line, prefix); ok {
			var micros int64
			if _, err := fmt.Sscan(stamp, &micros); err != nil {
				return time.Time{}, err
			}
			return time.UnixMicro(micros).UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("missing recovered attempt %d for %s", attempt, request)
}

func (c *Cluster) RetryTransfer(root, request, run string, losses int) (int64, error) {
	data, err := os.ReadFile(c.processes["history"].logPath)
	if err != nil {
		return 0, err
	}
	log := string(data)
	if strings.Count(log, "scheduler lost start response "+request+" "+run+"\n") != losses {
		return 0, fmt.Errorf("expected %d lost replies for %s on %s", losses, request, run)
	}
	prefix := "scheduler retry task " + root + " "
	if c.cfg.Impl["history"] == Rust {
		prefix = "scheduler resolved " + request + " " + root + " "
	}
	for _, line := range strings.Split(log, "\n") {
		if rest, ok := strings.CutPrefix(line, prefix); ok {
			var id int64
			if _, err := fmt.Sscan(rest, &id); err == nil && id > 0 {
				return id, nil
			}
		}
	}
	return 0, fmt.Errorf("missing retry transfer for %s", root)
}

func (c *Cluster) SchedulerDispatchBlocked(request, workflow string) bool {
	data, err := os.ReadFile(c.processes["history"].logPath)
	return err == nil && strings.Contains(string(data), "scheduler blocked dispatch "+request+" "+workflow+"\n")
}

// Check only the current History process. A prior owner cannot satisfy a
// takeover assertion, even when it handled the same physical transfer.
func (c *Cluster) SchedulerTransferObserved(identity, request string, taskID int64, committed bool) bool {
	data, err := os.ReadFile(c.processes["history"].logPath)
	if err != nil {
		return false
	}
	log := string(data)
	want := 0
	if committed {
		want = 1
	}
	return strings.Contains(log, "scheduler resolved "+identity+"\n") &&
		!strings.Contains(log, "scheduler shadow transfer false "+request+"\n") &&
		strings.Count(log, "scheduler shadow retired true "+request+"\n") == want &&
		strings.Count(log, fmt.Sprintf("scheduler stale transfer true %s %d\n", request, taskID)) == want
}

func (c *Cluster) SchedulerStartCalls(request, workflow string, terminal bool) (int, error) {
	data, err := os.ReadFile(c.processes["frontend"].logPath)
	if err != nil {
		return 0, err
	}
	prefix := "scheduler limit RPC "
	if terminal {
		prefix = "scheduler terminal InvalidArgument "
	}
	log := string(data)
	count := strings.Count(log, prefix+request+" "+workflow+"\n")
	if strings.Count(log, prefix) != count {
		return 0, fmt.Errorf("changed request or workflow identity for %s", workflow)
	}
	return count, nil
}

// SchedulerReconciled counts how often the current History process proved or
// refused the target of an ambiguous start.
func (c *Cluster) SchedulerReconciled(request string) (proven, refused int, err error) {
	data, err := os.ReadFile(c.processes["history"].logPath)
	if err != nil {
		return 0, 0, err
	}
	log := string(data)
	return strings.Count(log, "scheduler reconcile proven "+request+" "), strings.Count(log, "scheduler reconcile refused "+request+" "), nil
}

// SchedulerPermitRefused checks whether the current History process refused to
// send a start, because it may have been sent before.
func (c *Cluster) SchedulerPermitRefused(request, reason string) bool {
	data, err := os.ReadFile(c.processes["history"].logPath)
	return err == nil && strings.Contains(string(data), "scheduler permit refused "+request+" "+reason+" ")
}

// SchedulerCommitFailed checks whether the current History process lost a
// schedule commit at the given point.
func (c *Cluster) SchedulerCommitFailed(point, schedule string) bool {
	data, err := os.ReadFile(c.processes["history"].logPath)
	return err == nil && strings.Contains(string(data), "scheduler commit failed "+point+" "+schedule+"\n")
}

func (c *Cluster) HeldSchedulerTask(run string) (int64, error) {
	data, err := os.ReadFile(c.processes["history"].logPath)
	if err != nil {
		return 0, err
	}
	prefix := "scheduler queue hold " + run + " "
	var id int64
	for _, line := range strings.Split(string(data), "\n") {
		if rest, ok := strings.CutPrefix(line, prefix); ok {
			var attempt int
			if _, err := fmt.Sscan(rest, &id, &attempt); err != nil || attempt < 1 {
				return 0, fmt.Errorf("invalid scheduler queue observation %q", line)
			}
		}
	}
	if id <= 0 {
		return 0, fmt.Errorf("waiting for queue acknowledgment barrier for %s", run)
	}
	return id, nil
}

func (c *Cluster) SchedulerQueueReplay(run, request string, id int64) error {
	data, err := os.ReadFile(c.processes["history"].logPath)
	if err != nil {
		return err
	}
	log := string(data)
	if strings.Contains(log, "scheduler shadow transfer ") || strings.Contains(log, "scheduler shadow retired ") ||
		strings.Contains(log, "scheduler configured Frontend start "+request) || strings.Contains(log, "scheduler unexpected replay start") {
		return fmt.Errorf("retired transfer dispatched again for %s", request)
	}
	if !strings.Contains(log, fmt.Sprintf("scheduler queue empty %s %d\n", run, id)) ||
		!strings.Contains(log, fmt.Sprintf("scheduler queue replay %s %d 1\n", run, id)) {
		return fmt.Errorf("waiting for stale queue delivery run=%s task=%d", run, id)
	}
	return nil
}

// SwapMatching reuses the queue storage and checks the new process before any poll.
func (c *Cluster) SwapMatching(ctx context.Context, impl string) error {
	previous := c.PIDs()["matching"]
	if err := c.StopService("matching"); err != nil {
		return err
	}
	return c.StartMatchingReplacement(ctx, impl, previous)
}

// StartMatchingReplacement checks the executable after a graceful stop or a crash.
func (c *Cluster) StartMatchingReplacement(ctx context.Context, impl string, previous int) error {
	c.cfg.Impl["matching"] = impl
	if err := c.StartService(ctx, "matching"); err != nil {
		return err
	}
	return c.verifyMatchingReplacement(impl, previous)
}

func (c *Cluster) verifyMatchingReplacement(impl string, previous int) error {
	pid := c.PIDs()["matching"]
	actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil {
		return err
	}
	expected, err := os.Stat(c.cfg.Binaries[impl])
	if err != nil {
		return err
	}
	if pid == previous || !os.SameFile(actual, expected) {
		return fmt.Errorf("unexpected matching replacement %d -> %d", previous, pid)
	}
	fmt.Printf("matching takeover impl=%s pid=%d previous=%d\n", impl, pid, previous)
	return nil
}

func (c *Cluster) SchedulerReplyHeld(request, workflow, run string) bool {
	data, err := os.ReadFile(c.processes["history"].logPath)
	return err == nil && strings.Contains(string(data), "scheduler held reply "+request+" "+workflow+" "+run+"\n")
}
func (c *Cluster) ReleaseSchedulerReply() error {
	return os.WriteFile(c.processes["history"].logPath+".release", nil, 0600)
}

func (c *Cluster) SchedulerHeldRange(request string, epoch int64) bool {
	data, err := os.ReadFile(c.processes["history"].logPath)
	return err == nil && strings.Contains(string(data), fmt.Sprintf("scheduler held range %s %d\n", request, epoch))
}

// ReplaceHeldHistory preserves the first process while its successful start
// reply is blocked. The second History uses the same database and ring.
func (c *Cluster) ReplaceHeldHistory(ctx context.Context, impl, request, workflow, run string, verify func() error) error {
	old := c.processes["history"]
	if !c.HoldSchedulerReply || !c.SchedulerReplyHeld(request, workflow, run) {
		return errors.New("missing original held reply")
	}
	release := old.logPath + ".release"
	if c.cfg.Impl["history"] == Go {
		if err := os.WriteFile(release, []byte(request+" "+run), 0600); err != nil {
			return err
		}
		parked, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		if err := c.waitFor(parked, func(context.Context) error {
			data, err := os.ReadFile(old.logPath)
			if err != nil {
				return err
			}
			if !strings.Contains(string(data), "scheduler parked write "+request+" ") {
				return errors.New("waiting for pending Go acknowledgment write")
			}
			return nil
		}); err != nil {
			return err
		}
		release += ".resume"
	}
	if err := old.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		return err
	}
	defer func() { _ = old.cmd.Process.Kill(); <-old.done }()
	delete(c.processes, "history")
	original := c.cfg.Env
	c.cfg.Env = append(append([]string{}, original...), "BIND_ON_IP=127.0.0.2", "TEMPORAL_BROADCAST_ADDRESS=127.0.0.2", "CLUSTER_RPC_ADDRESS=127.0.0.1:7233", "CLUSTER_HTTP_ADDRESS=127.0.0.1:7243")
	c.cfg.Impl["history"] = impl
	err := c.launch("history")
	c.cfg.Env = original
	if err != nil {
		return err
	}
	next := c.processes["history"]
	fmt.Printf("concurrent History old=%d replacement=%d impl=%s request=%s\n", old.cmd.Process.Pid, next.cmd.Process.Pid, impl, request)
	if err := c.waitFor(ctx, func(ctx context.Context) error {
		if !c.SchedulerReplyHeld(request, workflow, run) {
			return fmt.Errorf("waiting for replacement reply: %s", next.logPath)
		}
		return verify()
	}); err != nil {
		return err
	}
	if err := os.WriteFile(release, nil, 0600); err != nil {
		return err
	}
	if err := old.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		return err
	}
	resumed, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	return c.waitFor(resumed, func(context.Context) error {
		data, err := os.ReadFile(old.logPath)
		if err != nil {
			return err
		}
		for _, line := range strings.Split(string(data), "\n") {
			if !strings.HasPrefix(line, "scheduler stale rejection "+request+" ") {
				continue
			}
			reason := strings.ToLower(line)
			if !strings.Contains(reason, "previous range id:") || !strings.Contains(reason, "new range id:") {
				return fmt.Errorf("unexpected stale rejection %s", line)
			}
			if err := verify(); err != nil {
				return err
			}
			fmt.Println(line)
			return nil
		}
		return fmt.Errorf("waiting for stale write rejection: %s", tail(string(data), 700))
	})
}

// WaitForHistoryDial observes the Frontend's own reconnect after History stopped.
// It never issues a request, resets gRPC backoff or changes the channel.
func (c *Cluster) WaitForHistoryDial(ctx context.Context, stopped time.Time) error {
	wait, cancel := context.WithTimeout(ctx, 35*time.Second)
	defer cancel()
	path := c.processes["frontend"].logPath
	for {
		log, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, line := range strings.Split(string(log), "\n") {
			var at int64
			if strings.HasSuffix(line, " dial <nil>") {
				if _, err := fmt.Sscanf(line, "nexus-wire %d dial <nil>", &at); err == nil && at > stopped.UnixNano() {
					fmt.Printf("Nexus reload stopped=%d frontend-connected=%d observed=%d\n", stopped.UnixNano(), at, time.Now().UnixNano())
					return nil
				}
			}
		}
		select {
		case <-wait.Done():
			return fmt.Errorf("no Frontend reconnect to History after %s: %w", stopped, wait.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// MatchingFIFO returns only this disposable fixture's physical task events.
func (c *Cluster) MatchingFIFO(queue string) ([]string, error) {
	data, err := os.ReadFile(c.processes["matching"].logPath)
	var events []string
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "FIFO ") && strings.Contains(line, queue) {
			events = append(events, line)
		}
	}
	return events, err
}

// SwapResetHistory scopes the rollback setting to the new History process.
func (c *Cluster) SwapResetHistory(ctx context.Context, impl, name string) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("EVALS_RESET_CONFIG_SWAP") != "true" {
		return fmt.Errorf("reset config replacement requires the isolated Actions fixture")
	}
	path, err := filepath.Abs(name)
	if err != nil {
		return err
	}
	previous := c.cfg.Env
	defer func() { c.cfg.Env = previous }()
	c.cfg.Env = append(append([]string{}, previous...), "DYNAMIC_CONFIG_FILE_PATH="+path)
	return c.SwapHistory(ctx, impl)
}

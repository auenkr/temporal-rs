package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	errorpb "go.temporal.io/api/errordetails/v1"
	historypb "go.temporal.io/api/history/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	op "go.temporal.io/api/operatorservice/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Each cluster owns a distinct database pair and membership ring. Keep the Go
// workers running across swaps so replicated state comes from the real queue.
type restoreCluster struct {
	terminal              *rawTerminal
	cancelStream          *cancelStreamTrace
	outbound              *outboundActivityTrace
	activityRelay         *gapRelay
	adminRounds           chan *adminRound
	mysqlFixture          bool
	siblingCheck          func() error
	plainNamespace        string
	plainClose            *commonpb.WorkflowExecution
	reverse               *gapRelay
	conflict              *signalConflict
	gateway               *nexusTLSGateway
	relayAddress          string
	name, address, config string
	httpPort              int
	env                   []string
	frontend              *exec.Cmd
	peers                 []*exec.Cmd
	conn                  *grpc.ClientConn
	workflow              wf.WorkflowServiceClient
	operator              op.OperatorServiceClient
}

func (c *restoreCluster) launch(ctx context.Context, binary, label string, services ...string) (*exec.Cmd, error) {
	log, err := os.Create(filepath.Join(os.Getenv("RESULTS"), "namespace-logs", c.name+"-"+label+".log"))
	if err != nil {
		return nil, err
	}
	defer log.Close()
	args := []string{"--config-file", c.config, "--allow-no-auth", "start"}
	for _, service := range services {
		args = append(args, "--service", service)
	}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env, cmd.Stdout, cmd.Stderr = c.env, log, log
	if label == "low-resume" && bufferedLow() {
		path, err := filepath.Abs(os.Getenv("BUFFERED_CONFIG"))
		if err != nil {
			return nil, err
		}
		cmd.Env = append(cmd.Env, "DYNAMIC_CONFIG_FILE_PATH="+path)
	}
	if os.Getenv("CANCEL_STREAM") == "runtime" && c.name == "standby" && binary == os.Getenv("RUST_SERVER") && len(services) == 1 && services[0] == "history" {
		mode := "existing"
		if label == "history-rust" {
			mode = "new"
		}
		policy := mode + ":1:1"
		if os.Getenv("CANCEL_MAPPING") != "" {
			policy = fmt.Sprintf("%s:1:all:%d", mode, cancelShardCount("active"))
		}
		cmd.Env = append(cmd.Env, "TEMPORAL_HISTORY_REQUIRED_READER="+policy)
	}
	if c.name == "active" && strings.HasPrefix(os.Getenv("PICKUP_DELIVERY"), "delivery-unsent-") && len(services) == 1 && services[0] == "history" {
		cmd.Env = append(cmd.Env, "TRANSFER_PHASE="+label)
	}
	if c.name == "active" && matchingCrash() && len(services) == 1 && services[0] == "matching" {
		cmd.Env = append(cmd.Env, "MATCHING_PHASE="+label)
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return cmd, nil
}

func stopRestoreServer(cmd *exec.Cmd) error {
	if cmd == nil {
		return nil
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}
	timer := time.AfterFunc(45*time.Second, func() { _ = cmd.Process.Kill() })
	defer timer.Stop()
	return cmd.Wait()
}

func (c *restoreCluster) close() error {
	if c.gateway != nil {
		defer c.gateway.Close()
	}
	if c.conn != nil {
		c.conn.Close()
	}
	errs := []error{stopRestoreServer(c.frontend)}
	for i := len(c.peers) - 1; i >= 0; i-- {
		errs = append(errs, stopRestoreServer(c.peers[i]))
	}
	return errors.Join(errs...)
}

func awaitRestore(ctx context.Context, label string, check func(context.Context) error) error {
	return awaitRestoreFor(ctx, 90*time.Second, label, check)
}

func awaitRestoreFor(ctx context.Context, duration time.Duration, label string, check func(context.Context) error) error {
	wait, cancel := context.WithTimeout(ctx, duration)
	defer cancel()
	for {
		attempt, done := context.WithTimeout(wait, 5*time.Second)
		err := check(attempt)
		done()
		if err == nil {
			fmt.Println(label)
			return nil
		}
		select {
		case <-wait.Done():
			return fmt.Errorf("%s: %w", label, err)
		case <-time.After(time.Second):
		}
	}
}

func (c *restoreCluster) start(ctx context.Context, offset int) error {
	if unequalCleanup() && !liveMapped() {
		return c.startWithPeers(ctx, offset, "go")
	}
	if offset == 1000 && os.Getenv("NATIVE_STREAM") == "true" && os.Getenv("NATIVE_GO_TAKEOVER") == "true" {
		return c.startWithPeers(ctx, offset, "receiver")
	}
	return c.startWithPeers(ctx, offset, os.Getenv("RESTORE_RUST_PEERS"))
}

func (c *restoreCluster) startWithPeers(ctx context.Context, offset int, mode string) error {
	template, err := os.ReadFile("../rust/crates/temporal-config/src/config_template_embedded.yaml")
	if err != nil {
		return err
	}
	config := strings.Replace(string(template), "enableGlobalNamespace: false", "enableGlobalNamespace: true", 1)
	if os.Getenv("MATCHING_XDC_CASSANDRA") == "true" {
		before, sql, ok := strings.Cut(config, `{{- else if eq $db "postgres12" "postgres12_pgx" }}`)
		_, visibility, found := strings.Cut(sql, "        visibility:")
		if !ok || !found || os.Getenv("MATCHING_XDC") != "true" {
			return fmt.Errorf("missing Matching Cassandra template or selector")
		}
		config = before + `{{- else if eq $db "postgres12" "postgres12_pgx" }}
        default:
            cassandra:
                hosts: ` + queueCassandraSeed(c.name) + `
                keyspace: global_` + c.name + `
        visibility:` + visibility
	}
	config = strings.Replace(config, `policy: "noop"`, `policy: "selected-apis-forwarding"`, 1)
	if offset != 0 {
		config = strings.NewReplacer(`currentClusterName: "active"`, `currentClusterName: "standby"`, "        active:", "        standby:", "initialFailoverVersion: 1", "initialFailoverVersion: 2").Replace(config)
		if c.name == "replica" {
			config = strings.NewReplacer(`currentClusterName: "standby"`, `currentClusterName: "replica"`, "        standby:", "        replica:", "initialFailoverVersion: 2", "initialFailoverVersion: 3").Replace(config)
		}
		// Go validates master membership before the first remote-cluster upsert.
		config = strings.Replace(config, "    clusterInformation:", `    clusterInformation:
        active:
            enabled: true
            initialFailoverVersion: 1
            rpcAddress: "127.0.0.1:7233"`, 1)
		if c.relayAddress != "" {
			config = strings.ReplaceAll(config, "127.0.0.1:7233", c.relayAddress)
		}
	}
	if dir := os.Getenv("BOOTSTRAP_CERT_DIR"); dir != "" && offset == 0 {
		config = strings.Replace(config, "    tls:\n        refreshInterval:", "    tls:\n"+bootstrapTLSSettings(dir)+"        refreshInterval:", 1)
	}
	c.httpPort = 7243 + offset
	if dir := os.Getenv("NEXUS_TLS_DIR"); dir != "" {
		c.gateway, err = startNexusTLS(dir, c.httpPort)
		if err != nil {
			return err
		}
		config = strings.Replace(config, "    tls:\n        refreshInterval:", "    tls:\n"+c.gateway.settings+"        refreshInterval:", 1)
	}
	c.config = filepath.Join(os.Getenv("RESULTS"), c.name+".yaml")
	if err := os.WriteFile(c.config, []byte(config), 0600); err != nil {
		return err
	}
	c.env, err = serverEnvironment()
	if err != nil {
		return err
	}
	if os.Getenv("RAW_MULTI_READY") == "true" {
		standby, active := reverseCounts()
		c.env = append(c.env, fmt.Sprintf("NUM_HISTORY_SHARDS=%d", map[string]int{"active": active, "standby": standby}[c.name]))
	}
	if os.Getenv("CANCEL_MAPPING") != "" {
		c.env = append(c.env, fmt.Sprintf("NUM_HISTORY_SHARDS=%d", cancelShardCount(c.name)))
	}
	if unequalCleanup() {
		count := map[string]string{"active": "4", "standby": "8", "replica": "2"}[c.name]
		c.env = append(c.env, "NUM_HISTORY_SHARDS="+count)
	}
	if c.name == "standby" && os.Getenv("TIERED_CLOSED_STATE") == "true" {
		switch count := os.Getenv("TIERED_STANDBY_SHARDS"); count {
		case "2", "8":
			c.env = append(c.env, "NUM_HISTORY_SHARDS="+count)
		case "", "4":
		default:
			return fmt.Errorf("unsupported tiered standby shard count %q", count)
		}
	}
	// DYNAMIC_CONFIG_ACTIVE and DYNAMIC_CONFIG_STANDBY replace DYNAMIC_CONFIG in one cluster.
	if path := os.Getenv("DYNAMIC_CONFIG_" + strings.ToUpper(c.name)); path != "" {
		if path, err = filepath.Abs(path); err != nil {
			return err
		}
		c.env = append(c.env, "DYNAMIC_CONFIG_FILE_PATH="+path)
	}
	if gate := os.Getenv("NATIVE_CRASH"); gate != "" && offset == 0 {
		c.env = append(c.env, "SOURCE_CRASH_GATE="+gate)
	}
	if c.mysqlFixture {
		c.env = append(c.env, "DB=mysql8", "MYSQL_SEEDS=127.0.0.1", "MYSQL_USER="+os.Getenv("SQL_USER"), "MYSQL_PWD="+os.Getenv("SQL_PASSWORD"))
	} else if os.Getenv("RESET_CUT") == "true" && os.Getenv("SQL_PLUGIN") == "mysql8" {
		c.env = append(c.env, "DB=mysql8", "MYSQL_SEEDS="+os.Getenv("SQL_HOST"), "MYSQL_USER="+os.Getenv("SQL_USER"), "MYSQL_PWD="+os.Getenv("SQL_PASSWORD"))
	}
	c.env = append(c.env, "DBNAME=global_"+c.name, "VISIBILITY_DBNAME=visibility_"+c.name, "GOMAXPROCS=2",
		"SQL_MAX_CONNS=6", "SQL_MAX_IDLE_CONNS=2", "SQL_VIS_MAX_CONNS=3", "SQL_VIS_MAX_IDLE_CONNS=1")
	for name, port := range map[string]int{"FRONTEND": 7233, "HISTORY": 7234, "MATCHING": 7235, "WORKER": 7239} {
		c.env = append(c.env, fmt.Sprintf("%s_GRPC_PORT=%d", name, port+offset), fmt.Sprintf("%s_MEMBERSHIP_PORT=%d", name, port+offset-300))
	}
	if c.gateway != nil {
		c.env = append(c.env, "TEMPORAL_TLS_REFRESH_INTERVAL=500ms", "CLUSTER_HTTP_ADDRESS="+c.gateway.address)
	}
	c.env = append(c.env, fmt.Sprintf("FRONTEND_HTTP_PORT=%d", c.httpPort))
	c.address = fmt.Sprintf("127.0.0.1:%d", 7233+offset)
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if os.Getenv("BOOTSTRAP_TRACE_DIR") != "" {
		opts = append(opts, grpc.WithUnaryInterceptor(bootstrapTrace(c.address)))
	}
	c.conn, err = grpc.NewClient(c.address, opts...)
	if err != nil {
		return err
	}
	c.workflow, c.operator = wf.NewWorkflowServiceClient(c.conn), op.NewOperatorServiceClient(c.conn)
	binary, label := os.Getenv("GO_SERVER"), "go"
	if os.Getenv("EVALS_SCENARIO") == "frontend_bootstrap" {
		switch os.Getenv("FRONTEND_IMPL") {
		case "rust":
			binary, label = os.Getenv("RUST_SERVER"), "rust"
		case "go":
		default:
			return fmt.Errorf("missing bootstrap implementation")
		}
		fmt.Printf("fresh %s frontend %s at %s binary=%s\n", c.name, label, c.address, binary)
	}
	c.frontend, err = c.launch(ctx, binary, label, "frontend")
	if err != nil {
		return err
	}
	if err := c.ready(ctx); err != nil {
		return err
	}
	if os.Getenv("MATCHING_XDC") == "true" {
		if mode == "go-rust" || mode == "rust-go" {
			if (mode == "go-rust") == (offset != 0) {
				mode = "matching"
			} else {
				mode = "go"
			}
		}
		gate := os.Getenv("MATCHING_CHILD_GATE")
		if offset == 0 {
			gate = ""
		}
		c.env = append(c.env, "MATCHING_CHILD_GATE="+gate)
		fmt.Printf("%s Matching mode=%s child gate=%t\n", c.name, mode, gate != "")
	}
	// The first and the second cluster on their own, such as matching_history.
	if first, second, ok := strings.Cut(mode, "_"); ok {
		mode = first
		if offset != 0 {
			mode = second
		}
	}
	if mode == "sender-rust" {
		mode = "history"
	}
	if offset != 0 && os.Getenv("NATIVE_RUST_RECEIVER") == "true" {
		mode = "history"
	}
	if mode == "sender" || mode == "receiver" || mode == "receiver-reverse" {
		rustHistory := (offset != 0) == (mode == "receiver")
		mode = "go"
		if rustHistory {
			mode = "history"
		}
	}
	if (offset != 0 && os.Getenv("DISPLACED_SOURCE") == "true") || (offset == 0 && os.Getenv("DISPLACED_RUST_RECEIVER") == "true") {
		mode = "history"
	}
	if mode == "wait-progress" && os.Getenv("GITHUB_ACTIONS") == "true" && os.Getenv("EVALS_SCENARIO") == "wait_progress" {
		// The wait driver owns Worker startup and must reap it before replacement.
		services := []string{"matching", "history"}
		placement := os.Getenv("EVALS_WAIT_RUST_HISTORY")
		if c.name == placement || (placement == "both" && (c.name == "active" || c.name == "standby")) {
			binary := os.Getenv("RUST_SERVER")
			if os.Getenv("EVALS_WAIT_MARKERS") == "1" {
				binary = os.Getenv("RUST_MARKER_HISTORY")
				if binary == "" || binary == os.Getenv("RUST_SERVER") {
					return fmt.Errorf("marker comparison requires a separate pinned History executable")
				}
			}
			peer, err := c.launch(ctx, binary, "wait-rust-history", "history")
			if err != nil {
				return err
			}
			c.peers = append(c.peers, peer)
			services = []string{"matching"}
			if _, err := verifyBinary(peer.Process.Pid, binary); err != nil {
				return err
			}
			fmt.Printf("Rust History cluster=%s pid=%d binary=%s\n", c.name, peer.Process.Pid, binary)
		}
		peer, err := c.launch(ctx, os.Getenv("GO_SERVER"), "wait-peers", services...)
		if err == nil {
			c.peers = append(c.peers, peer)
		}
		return err
	}
	if mode != "go" && mode != "history" && mode != "matching" && mode != "both" {
		return fmt.Errorf("unknown RESTORE_RUST_PEERS: %q", mode)
	}
	// Keep Matching and Worker alive across both directions of the active History swap.
	isolateHistory := offset == 0 && (os.Getenv("DISPLACED_COLD") == "true" || os.Getenv("ACTIVE_REAPPLY_RESTART") == "true" || os.Getenv("STREAM_COMMIT") != "" || os.Getenv("FAILBACK_PREDELIVERY") == "true")
	if os.Getenv("HISTORY_HANDOVER") == "true" {
		isolateHistory = true
	}
	if offset == 0 && (os.Getenv("FAILBACK_REVERSE_RECEIVER") != "" || os.Getenv("RAW_SOURCE_RESTART") == "true") {
		isolateHistory = true
	}
	if os.Getenv("READER_REVERSE") == "true" || offset == 1000 && (os.Getenv("TIERED_EXISTING_SNAPSHOT") == "true" || os.Getenv("READER_RESUME") == "true" || os.Getenv("READER_OWNER") == "true" || os.Getenv("RAW_RESTART") == "true") {
		isolateHistory = true
	}
	if offset == 0 && os.Getenv("PICKUP_DELIVERY") != "" {
		isolateHistory = true
		c.env = append(c.env, "PICKUP_GATE="+os.Getenv("RESULTS"))
	}
	if os.Getenv("DELAYED_HISTORY_FAILOVER") == "true" || os.Getenv("EVALS_SCENARIO") == "standalone_retry" || os.Getenv("EVALS_SCENARIO") == "standalone_timeout_retry" || os.Getenv("EVALS_SCENARIO") == "standalone_schedule_to_start" || os.Getenv("NATIVE_SOURCE_SWAP") != "" {
		isolateHistory = true
	}
	if os.Getenv("EVALS_SCENARIO") == "state_backfill" && (os.Getenv("SNAPSHOT_TOKEN_CASE") == "restart" || coldUpdateReplay()) {
		isolateHistory = true
	}
	if offset != 0 && (unequalCleanup() || os.Getenv("BUFFERED_DUPLICATE") == "true" || os.Getenv("NATIVE_CRASH") != "" || os.Getenv("DISPLACED_SOURCE_RESTART") == "true" || os.Getenv("VALIDITY_SWAP") == "true" || os.Getenv("LEGACY_DLQ_XDC") == "true" || os.Getenv("EVALS_SCENARIO") == "state_backfill" || os.Getenv("FAILBACK_COLD_RENEWALS") == "true") {
		isolateHistory = true
	}
	goServices := []string{"worker"}
	if offset != 0 && os.Getenv("MATCHING_XDC") == "true" {
		worker, err := c.launch(ctx, os.Getenv("GO_SERVER"), "worker-before-lag", "worker")
		if err != nil {
			return err
		}
		c.peers = append(c.peers, worker)
		goServices = nil
	}
	restartStandby := offset == 1000 && (os.Getenv("ROLLBACK_OVERDUE") == "true" || os.Getenv("RUNNING_CANCEL") == "true")
	if restartStandby && swapLow() && mode == "both" {
		mode = "matching"
	}
	for _, service := range []string{"matching", "history"} {
		if service == "history" && (isolateHistory && mode == "go" || restartStandby && (mode == "go" || mode == "matching")) {
			peer, err := c.launch(ctx, os.Getenv("GO_SERVER"), "history-go", service)
			if err != nil {
				return err
			}
			c.peers = append(c.peers, peer)
			continue
		}
		if mode != "both" && mode != service {
			goServices = append(goServices, service)
			continue
		}
		peer, err := c.launch(ctx, os.Getenv("RUST_SERVER"), service+"-rust", service)
		if err != nil {
			return err
		}
		c.peers = append(c.peers, peer)
		fmt.Printf("%s Rust %s pid=%d\n", c.name, service, peer.Process.Pid)
	}
	if offset == 0 && matchingCrash() {
		if mode != "go" || len(c.peers) != 1 {
			return fmt.Errorf("expected fixed Go History")
		}
		binary := os.Getenv("GO_SERVER")
		if strings.HasPrefix(os.Getenv("PICKUP_DELIVERY"), "delivery-unsent-matching-rust-") {
			binary = os.Getenv("RUST_SERVER")
		}
		owner, err := c.launch(ctx, binary, "accepted", "matching")
		if err != nil {
			return err
		}
		c.peers = append(c.peers, owner)
		goServices = []string{"worker"}
	}
	peers, err := c.launch(ctx, os.Getenv("GO_SERVER"), "peers", goServices...)
	if err != nil {
		return err
	}
	c.peers = append(c.peers, peers)
	return nil
}

func (c *restoreCluster) ready(ctx context.Context) error {
	return awaitRestore(ctx, c.name+" frontend ready", func(ctx context.Context) error {
		resp, err := c.workflow.GetClusterInfo(ctx, &wf.GetClusterInfoRequest{})
		if err != nil {
			return err
		}
		if resp.GetClusterName() != c.name {
			return fmt.Errorf("unexpected cluster %s", resp.GetClusterName())
		}
		return nil
	})
}

func (c *restoreCluster) swap(ctx context.Context, binary, label string) error {
	if err := stopRestoreServer(c.frontend); err != nil {
		return err
	}
	var err error
	c.frontend, err = c.launch(ctx, binary, label, "frontend")
	if err != nil {
		return err
	}
	return c.ready(ctx)
}

func (c *restoreCluster) waitState(ctx context.Context, name string, state enumspb.NamespaceState, description string) error {
	return awaitRestore(ctx, fmt.Sprintf("%s saw %s %s", c.name, state, description), func(ctx context.Context) error {
		ns, err := c.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
		if err != nil {
			return err
		}
		if !ns.IsGlobalNamespace || ns.NamespaceInfo.GetState() != state || ns.NamespaceInfo.GetDescription() != description {
			return fmt.Errorf("unexpected namespace: %v", ns)
		}
		return nil
	})
}

func globalRestore() (err error) {
	multi := os.Getenv("MULTI_PEER_CLEANUP") == "true"
	if multi && (os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("EVALS_SCENARIO") != "buffered_owner" || os.Getenv("SQL_PLUGIN") != "postgres12" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("BUFFERED_DUPLICATE") == "true") {
		return fmt.Errorf("multi-peer cleanup requires isolated Actions PostgreSQL")
	}
	limit := 10 * time.Minute
	if os.Getenv("NATIVE_STANDBY") == "true" || repeatedRollover() {
		limit = 18 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	if err := os.MkdirAll(filepath.Join(os.Getenv("RESULTS"), "namespace-logs"), 0755); err != nil {
		return err
	}
	active, standby := &restoreCluster{name: "active"}, &restoreCluster{name: "standby"}
	defer func() { err = errors.Join(err, standby.close(), active.close()) }()
	streamEpoch := time.Now()
	if err := active.start(ctx, 0); err != nil {
		return err
	}
	var continuity continuityFixture
	if os.Getenv("READER_CONTINUITY") == "true" {
		if err := continuity.seed(ctx, active); err != nil {
			return err
		}
	}
	if os.Getenv("READER_READINESS") == "true" {
		if err := fixtureReaders(ctx, "missing-reader"); err != nil {
			return err
		}
	}
	if os.Getenv("EVALS_SCENARIO") == "standalone_retry" {
		return standaloneRetry(ctx, active)
	}
	if os.Getenv("EVALS_SCENARIO") == "standalone_timeout_retry" {
		return standaloneTimeoutRetries(ctx, active)
	}
	if os.Getenv("EVALS_SCENARIO") == "standalone_schedule_to_start" {
		return standaloneScheduleToStart(ctx, active)
	}
	var relay *gapRelay
	if os.Getenv("READER_STALL") == "true" {
		if continuity.ns == "" || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_PLUGIN") != "postgres12" {
			return fmt.Errorf("expected disposable reader fixture")
		}
		continuity.stall = &readerStall{release: make(chan struct{}), held: make(chan int64, 1)}
		relay = &gapRelay{source: active.conn, stall: continuity.stall}
		address, stop, err := relay.listen()
		if err != nil {
			return err
		}
		defer stop()
		standby.relayAddress = address
	}
	duplicate := os.Getenv("BUFFERED_DUPLICATE") == "true"
	if duplicate && (os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("EVALS_SCENARIO") != "buffered_owner" || os.Getenv("SQL_PLUGIN") != "postgres12") {
		return fmt.Errorf("buffered duplicate requires isolated Actions PostgreSQL")
	}
	if duplicate || os.Getenv("FAILBACK_DIVERGENCE") == "true" || os.Getenv("FAILBACK_INCREMENTAL") == "true" || os.Getenv("HISTORY_BACKFILL") == "true" || os.Getenv("REMOTE_NAMESPACE") == "true" || os.Getenv("REPLICATION_POLL_LIVE") == "true" || os.Getenv("LEGACY_DLQ_XDC") == "true" {
		if os.Getenv("REMOTE_NAMESPACE") == "true" {
			active.adminRounds = make(chan *adminRound)
		}
		relay = &gapRelay{source: active.conn, adminRounds: active.adminRounds}
		if os.Getenv("RAW_TERMINAL") == "true" {
			relay.terminal = &rawTerminal{}
			if os.Getenv("RAW_RESTART") == "true" {
				if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PLUGIN") != "postgres12" {
					return fmt.Errorf("raw restart requires isolated Actions PostgreSQL")
				}
				standby.terminal = relay.terminal
				standby.terminal.pending = make(chan rawRetry)
				if os.Getenv("RAW_SOURCE_RESTART") == "true" {
					standby.terminal.source = active
				}
			}
		}
		if duplicate {
			relay.buffered = &bufferedReplay{}
		}
		if os.Getenv("FAILBACK_DIVERGENCE") == "true" {
			active.activityRelay = relay
			relay.forkActivity = newActivityFork(1, 2)
		}
		if os.Getenv("EVALS_SCENARIO") == "state_backfill" {
			relay.adminRounds = make(chan *adminRound)
			switch os.Getenv("SNAPSHOT_TOKEN_CASE") {
			case "update-three-runs-queue", "update-three-runs-queue-outage", "update-three-runs-queue-crash":
				relay.updateQueue = &updateQueueProbe{ready: make(chan struct{})}
			}
		}
		var address string
		if os.Getenv("RAW_RELAY_RESTART") == "true" {
			p := standby.terminal
			if p == nil || p.source == nil || os.Getenv("RAW_JOINT_RESTART") != "true" {
				return fmt.Errorf("relay replacement requires joint History downtime")
			}
			p.process = &rawProcess{address: "127.0.0.1:0"}
			defer p.process.stop()
			if os.Getenv("RAW_BOTH_RELAYS") == "true" {
				p.reverse = &rawProcess{address: "127.0.0.1:0", reverse: true}
				defer p.reverse.stop()
			}
			if err := p.startRelay(ctx); err != nil {
				return err
			}
			address = p.process.address
		} else {
			var stop func()
			address, stop, err = relay.listen()
			if err != nil {
				return err
			}
			defer stop()
		}
		standby.relayAddress = address
		if os.Getenv("FAILBACK_INCREMENTAL") == "true" {
			standby.activityRelay = relay
		}
		active.address = address
	}
	if multi {
		relay = &gapRelay{source: active.conn, cleanup: &cleanupGate{}}
		if mappedStandalone() && os.Getenv("MAPPED_COLD") == "true" {
			relay.cleanup.cold = &mappedColdProbe{source: active, receiver: standby, offline: make(chan struct{})}
		}
		if mappedRepair() {
			relay.cleanup.repair = &repairProbe{source: active, receiver: standby}
		}
		address, stop, e := relay.listen()
		if e != nil {
			return e
		}
		defer stop()
		standby.relayAddress = address
	}
	if err := standby.start(ctx, 1000); err != nil {
		return err
	}
	if os.Getenv("EVALS_SCENARIO") == "frontend_bootstrap" {
		for _, c := range []*restoreCluster{active, standby} {
			if err := bootstrapProof(c, "before"); err != nil {
				return err
			}
		}
		if err := frontendBootstrap(ctx, active, standby); err != nil {
			return err
		}
		for _, c := range []*restoreCluster{active, standby} {
			if err := bootstrapProof(c, "after"); err != nil {
				return err
			}
		}
		return nil
	}
	var resetReplay *gapRelay
	if os.Getenv("EVALS_SCENARIO") == "state_backfill" && (os.Getenv("SNAPSHOT_TOKEN_CASE") == "update-failback" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "update-lagged" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "update-direct" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "update-stream" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "update-reconnect" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "update-forward" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "update-late-start" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "update-late-close" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "timer-promotion" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "timer-overdue" || timerWorkerCase(os.Getenv("SNAPSHOT_TOKEN_CASE")) || os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-lag" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-delayed" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-delayed-20" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-blocked" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "history-blocked" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "history-evicted" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "history-inflight" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "history-commit" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "branch-commit" || continuationGate() || coldUpdateReplay()) {
		reverse := &gapRelay{source: standby.conn, adminRounds: make(chan *adminRound)}
		standby.adminRounds = reverse.adminRounds
		address, stop, err := reverse.listen()
		if err != nil {
			return err
		}
		defer stop()
		standby.address = address
	} else if os.Getenv("RESET_REPLAY") == "true" {
		resetReplay = &gapRelay{source: standby.conn}
		address, stop, err := resetReplay.listen()
		if err != nil {
			return err
		}
		defer stop()
		standby.address = address
	} else if os.Getenv("GAP_ORDER") != "" && !multi {
		standby.reverse = &gapRelay{source: standby.conn, release: make(chan struct{})}
		if os.Getenv("STREAM_COMMIT") != "" {
			standby.reverse.disconnect = make(chan struct{})
			standby.reverse.blockAck.Store(true)
		}
		if os.Getenv("GAP_ORDER") == "restart" {
			standby.reverse.committed = make(chan struct{}, 1)
			standby.reverse.blockAck.Store(true)
		}
		if standby.terminal != nil && standby.terminal.reverse != nil {
			standby.address = standby.terminal.reverse.address
		} else {
			address, stop, err := standby.reverse.listen()
			if err != nil {
				return err
			}
			defer stop()
			standby.address = address
		}
		defer func() {
			for _, check := range standby.reverse.checks {
				if e := check(); e != nil {
					err = errors.Join(err, e)
				}
			}
		}()
	}
	pairs := [][2]*restoreCluster{{active, standby}, {standby, active}}
	var replica *restoreCluster
	if multi || os.Getenv("EVALS_SCENARIO") == "namespace_peer" {
		replica = &restoreCluster{name: "replica"}
		defer func() { err = errors.Join(err, replica.close()) }()
		if err := replica.start(ctx, 2000); err != nil {
			return err
		}
		pairs = append(pairs, [2]*restoreCluster{active, replica}, [2]*restoreCluster{replica, active})
		for _, peer := range []*restoreCluster{standby, replica} {
			if multi {
				continue
			}
			observer := &gapRelay{source: peer.conn, namespaceTarget: peer.name}
			address, stop, err := observer.listen()
			if err != nil {
				return err
			}
			defer stop()
			peer.address = address
		}
	}
	var outboundAddress string
	if mode := os.Getenv("CANCEL_STREAM"); mode == "immediate" || mode == "ready" || mode == "durable" || mode == "bootstrap" || mode == "runtime" {
		standby.cancelStream = &cancelStreamTrace{mode: mode, release: make(chan struct{})}
		if mode == "bootstrap" || mode == "runtime" {
			standby.cancelStream.bootstrap = &reverseBootstrap{first: make(chan struct{}), denied: make(chan struct{})}
		}
		observer := &gapRelay{source: standby.conn, cancelStream: standby.cancelStream}
		address, stop, err := observer.listen()
		if err != nil {
			return err
		}
		defer stop()
		outboundAddress = address
	}
	if os.Getenv("READER_ACK_LOSS") == "true" {
		if continuity.stall == nil || len(continuity.runs) != 2 || os.Getenv("READER_REVERSE") != "true" {
			return fmt.Errorf("expected disposable reverse reader fixture")
		}
		continuity.loss = &reverseLoss{run: continuity.runs[0].RunId, disconnect: make(chan struct{}), repeat: os.Getenv("READER_EFFECT") == "true"}
		observer := &gapRelay{source: standby.conn, loss: continuity.loss}
		address, stop, err := observer.listen()
		if err != nil {
			return err
		}
		defer stop()
		outboundAddress = address
	}
	if os.Getenv("FAILBACK_OUTBOUND") == "true" {
		standby.outbound = &outboundActivityTrace{}
		observer := &gapRelay{source: standby.conn, outbound: standby.outbound}
		if os.Getenv("FAILBACK_DIVERGENCE") == "true" {
			standby.activityRelay = observer
			observer.forkActivity = newActivityFork(2, 3)
			if os.Getenv("DISPLACED_COLD") == "true" {
				observer.cold = &coldDisplaced{disconnected: make(chan struct{})}
				if os.Getenv("DISPLACED_SOURCE_RESTART") == "true" {
					observer.cold.sourceDown = make(chan struct{})
				}
				if os.Getenv("DISPLACED_REPEAT") == "true" {
					observer.cold.secondDown = make(chan struct{})
				}
			}
		}
		address, stop, e := observer.listen()
		if e != nil {
			return e
		}
		defer stop()
		outboundAddress = address
	}
	for _, pair := range pairs {
		address := pair[1].address
		if (multi || continuity.stall != nil) && pair[0] == standby && pair[1] == active {
			address = standby.relayAddress
		}
		if pair[1] == standby && outboundAddress != "" {
			address = outboundAddress
		}
		_, err := pair[0].operator.AddOrUpdateRemoteCluster(ctx, &op.AddOrUpdateRemoteClusterRequest{
			FrontendAddress: address, EnableRemoteClusterConnection: true, EnableReplication: true,
		})
		if err != nil {
			return fmt.Errorf("connect %s: %w", pair[0].name, err)
		}
	}
	// First prove the failover expectations with both Go frontends.
	if err := awaitRestore(ctx, "active knows standby", func(ctx context.Context) error {
		resp, err := active.operator.ListClusters(ctx, &op.ListClustersRequest{})
		if err != nil {
			return err
		}
		if len(resp.GetClusters()) != 1+len(pairs)/2 {
			return fmt.Errorf("unexpected clusters: %v", resp)
		}
		return nil
	}); err != nil {
		return err
	}
	if trace := standby.cancelStream; trace != nil && trace.bootstrap != nil {
		if err := trace.bootstrap.initialize(ctx, standby); err != nil {
			return err
		}
	}
	if os.Getenv("READER_READINESS") == "true" {
		if err := fixtureReaders(ctx, "caught-up", active, standby); err != nil {
			return err
		}
		if os.Getenv("READER_CONTINUITY") == "true" {
			return continuity.verify(ctx, active, standby)
		}
		return nil
	}
	name := "restore-" + uuid.NewString()
	if os.Getenv("EVALS_SCENARIO") == "history_direct_reapply" && os.Getenv("REAPPLY_NEXUS_RECREATE") == "strict" {
		name = "restore-nexus-strict"
	}
	members := []*replicationpb.ClusterReplicationConfig{{ClusterName: active.name}, {ClusterName: standby.name}}
	if multi {
		members = append(members, &replicationpb.ClusterReplicationConfig{ClusterName: replica.name})
	}
	if err := awaitRestore(ctx, "Go registered replicated namespace", func(ctx context.Context) error {
		_, err := active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
			Namespace: name, IsGlobalNamespace: true, ActiveClusterName: active.name,
			Clusters:                         members,
			WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
		})
		return err
	}); err != nil {
		return err
	}
	if err := standby.waitState(ctx, name, enumspb.NAMESPACE_STATE_REGISTERED, ""); err != nil {
		return err
	}
	if multi {
		if err := replica.waitState(ctx, name, enumspb.NAMESPACE_STATE_REGISTERED, ""); err != nil {
			return err
		}
		return multiPeerCleanup(ctx, active, standby, replica, name, relay.cleanup)
	}
	if os.Getenv("HISTORY_HANDOVER") == "true" {
		return historyHandover(ctx, active, standby, name)
	}
	if os.Getenv("EVALS_SCENARIO") == "namespace_peer" {
		return namespacePeer(ctx, active, standby, replica)
	}
	if os.Getenv("EVALS_SCENARIO") == "history_direct_reapply" {
		return directHistoryReapply(ctx, active, name)
	}
	if gate := os.Getenv("NATIVE_CRASH"); gate != "" {
		return nativeCrash(ctx, active, standby, name, gate)
	}
	if os.Getenv("NATIVE_STREAM") == "true" {
		return nativeStream(ctx, active, standby, name)
	}
	if os.Getenv("REPLICATION_POLL_LIVE") == "true" {
		return liveReplicationPoll(ctx, active, standby, name, relay)
	}
	if os.Getenv("LEGACY_DLQ_XDC") == "true" {
		return legacyDLQCrossCluster(ctx, active, standby, name, relay)
	}
	if os.Getenv("EVALS_SCENARIO") == "state_backfill" {
		return stateBackfill(ctx, active, standby, name, relay)
	}
	if os.Getenv("MATCHING_XDC") == "true" {
		return matchingXDC(ctx, active, standby, name)
	}
	if os.Getenv("ACTIVITY_FAILOVER") == "true" {
		remote := standby.name
		if os.Getenv("ACTIVITY_FAILBACK") == "true" {
			remote = active.name
		}
		if err := waitForReplicationAcks(ctx, remote, streamEpoch, time.Time{}); err != nil {
			return err
		}
		if swapLow() && remote == active.name {
			if err := waitForReplicationAcks(ctx, standby.name, streamEpoch, time.Time{}); err != nil {
				return fmt.Errorf("forward readers before callback registration: %w", err)
			}
		}
		return activityFailover(ctx, active, standby, name)
	}
	if os.Getenv("REMOTE_NAMESPACE") == "true" {
		return compareRemoteNamespace(ctx, active, standby, name)
	}
	if os.Getenv("MIXED_REAPPLY") == "true" {
		standby.conflict = &signalConflict{relay: relay}
		return compareFailover(ctx, active, standby, nil, true, "reset-closed")
	}
	if os.Getenv("EVALS_SCENARIO") == "buffered_owner" {
		if err := waitForReplicationAcks(ctx, standby.name, streamEpoch, time.Time{}); err != nil {
			return err
		}
		return bufferedOwner(ctx, active, standby, name, relay)
	}
	if mode := os.Getenv("FORMER_PREFIX"); mode != "" {
		return formerPrefix(ctx, active, standby, name, mode)
	}
	// Require actual execution refresh and nonzero final stats, not only the record.
	if err := restoreWorkflow(ctx, active, standby, name, streamEpoch); err != nil {
		return fmt.Errorf("populate restore namespace: %w", err)
	}
	if err := awaitRestore(ctx, "workflow visible before restore", func(ctx context.Context) error {
		count, err := active.workflow.CountWorkflowExecutions(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: name})
		if err != nil {
			return err
		}
		if count.Count != 1 {
			return fmt.Errorf("expected one execution, got %d", count.Count)
		}
		return nil
	}); err != nil {
		return err
	}
	if relay != nil && standby.reverse == nil {
		if err := compareReapplication(ctx, active, name); err != nil {
			return fmt.Errorf("active reapplication: %w", err)
		}
	}
	if _, err := active.operator.SoftDeleteNamespace(ctx, &op.SoftDeleteNamespaceRequest{Namespace: name}); err != nil {
		return fmt.Errorf("soft delete: %w", err)
	}
	if err := standby.waitState(ctx, name, enumspb.NAMESPACE_STATE_SOFT_DELETED, ""); err != nil {
		return err
	}
	if _, err := active.operator.RestoreNamespace(ctx, &op.RestoreNamespaceRequest{Namespace: name}); err != nil {
		return fmt.Errorf("restore: %w", err)
	}
	if os.Getenv("HISTORY_RESET") == "true" {
		for _, kind := range []string{"reset-closed", "reset-running", "reset-scheduled"} {
			if err := compareFailover(ctx, active, standby, nil, true, kind); err != nil {
				return fmt.Errorf("%s: %w", kind, err)
			}
		}
		if resetReplay != nil && os.Getenv("RESTORE_RUST_PEERS") == "sender-rust" && (resetReplay.attempt.Load() < 4 || resetReplay.unsafeAck.Load()) {
			return fmt.Errorf("reset replay attempts=%d unsafeAck=%v", resetReplay.attempt.Load(), resetReplay.unsafeAck.Load())
		}
		if resetReplay != nil && !resetReplay.replayed.Load() {
			return fmt.Errorf("missing reset termination replay")
		}
		return nil
	}
	if relay != nil {
		if standby.reverse != nil {
			// The wire watermark can advance before the first throttled shard
			// write. Establish the durable baseline before withholding an ack.
			if err := awaitRestore(ctx, "reverse shard 1 reader persisted before failover", func(ctx context.Context) error {
				shard, err := adminservice.NewAdminServiceClient(standby.conn).GetShard(ctx, &adminservice.GetShardRequest{ShardId: 1})
				if err != nil {
					return err
				}
				reader := shard.GetShardInfo().GetQueueStates()[3].GetReaderStates()[1<<32|1]
				if len(reader.GetScopes()) == 0 {
					return fmt.Errorf("waiting for first reverse checkpoint")
				}
				fmt.Printf("reverse initial persisted shard=1 exclusive=%d\n", reader.Scopes[0].GetRange().GetInclusiveMin().GetTaskId())
				return nil
			}); err != nil {
				return err
			}
		}
		if err := compareFailover(ctx, active, standby, nil, true, "retry"); err != nil {
			return err
		}
		if p := relay.terminal; p != nil && p.reverse != nil {
			if err := p.reverse.verifyReverse(ctx, standby); err != nil {
				return err
			}
		}
		if p := relay.terminal; p != nil && p.process != nil {
			if !p.dropped.Load() || !p.released.Load() || p.attempts.Load() < 6 {
				return fmt.Errorf("missing independent relay retries: %d", p.attempts.Load())
			}
		} else if !relay.dropped.Load() || !relay.repaired.Load() {
			return fmt.Errorf("stream repair not observed: dropped=%v fetched=%v", relay.dropped.Load(), relay.repaired.Load())
		}
		fmt.Println("verified missing stream event 3 recovered through raw history (2,4)")
		if p := relay.terminal; p != nil {
			return awaitRestore(ctx, "raw terminal recovery acknowledgement", func(call context.Context) error {
				if p.unsafe.Load() || !p.released.Load() || p.attempts.Load() < 2 || p.covered.Load() <= p.blocked.Load() {
					return fmt.Errorf("raw terminal attempts=%d unsafe=%v blocked=%d ack=%d", p.attempts.Load(), p.unsafe.Load(), p.blocked.Load(), p.covered.Load())
				}
				if p.pending != nil {
					_, cursor, err := rawCheckpoint(call)
					if err != nil || cursor <= p.blocked.Load() {
						return fmt.Errorf("waiting for recovered reader cursor=%d: %v", cursor, err)
					}
					fmt.Printf("raw terminal recovered persisted=%d\n", cursor)
				}
				fmt.Printf("raw terminal verified blocked=%d recovered ack=%d attempts=%d\n", p.blocked.Load(), p.covered.Load(), p.attempts.Load())
				return nil
			})
		}
		if os.Getenv("GAP_ORDER") == "restart" && os.Getenv("RESTORE_RUST_PEERS") == "sender-rust" {
			early := relay.early.Load()
			if early == nil {
				return fmt.Errorf("no forward retry start captured")
			}
			a := early.GetHistoryTaskAttributes()
			data := a.Events
			if data == nil && len(a.EventsBatches) == 1 {
				data = a.EventsBatches[0]
			}
			h := new(historypb.History)
			if err := proto.Unmarshal(data.GetData(), h); err != nil || len(h.Events) == 0 {
				return fmt.Errorf("invalid replay fixture")
			}
			h.Events[0].TaskId++
			raw, err := proto.Marshal(h)
			if err != nil {
				return err
			}
			conn, err := grpc.NewClient("127.0.0.1:8234", grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return err
			}
			defer conn.Close()
			_, err = historyservice.NewHistoryServiceClient(conn).ReplicateEventsV2(ctx, &historyservice.ReplicateEventsV2Request{NamespaceId: a.NamespaceId, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: a.WorkflowId, RunId: a.RunId}, VersionHistoryItems: a.VersionHistoryItems, Events: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: raw}})
			if err == nil || !strings.Contains(err.Error(), "earlier epoch event mismatch") {
				return fmt.Errorf("changed earlier epoch replay returned %v", err)
			}
			fmt.Println("verified changed earlier epoch payload rejected")
		}
		if err := compareFailover(ctx, active, standby, nil, true, "reset-gap"); err != nil {
			return err
		}
		request, run := relay.resetRequest.Load(), relay.resetRun.Load()
		if os.Getenv("GAP_ORDER") == "restart" && !relay.replayed.Load() {
			return fmt.Errorf("earlier epoch replay not exercised")
		}
		if !relay.resetDropped.Load() || request == nil || run == nil || *request != *run {
			return fmt.Errorf("missing raw reset recovery for the reset run")
		}
		if os.Getenv("PLAIN_CLOSE_GAP") == "true" {
			if err := verifyPlainClose(ctx, active, standby); err != nil {
				return err
			}
		}
		fmt.Println("verified missing reset base recovered through reset run raw history (0,4)")
		if standby.reverse != nil {
			return nil
		}
		standby.conflict = &signalConflict{relay: relay}
		return compareFailover(ctx, active, standby, nil, true, "reset-closed")
	}
	if os.Getenv("HISTORY_CONTINUE") == "true" {
		for _, successor := range []string{"continue", "retry", "cron", "cron-failure"} {
			if err := compareFailover(ctx, active, standby, nil, true, successor); err != nil {
				return fmt.Errorf("%s successor: %w", successor, err)
			}
		}
		return nil
	}
	if os.Getenv("HISTORY_FORK") == "true" {
		for i := 0; i < 3; i++ {
			if err := compareFailover(ctx, active, standby, nil, true, ""); err != nil {
				return fmt.Errorf("fork trial %d: %w", i+1, err)
			}
		}
		return nil
	}
	goHTTP := make(map[int64][]nexusHTTPResult)
	if err := compareFailover(ctx, active, standby, goHTTP, true, ""); err != nil {
		return fmt.Errorf("Go failover: %w", err)
	}
	if err := checkNexusTLS("Go", active, standby); err != nil {
		return err
	}
	var want *op.DescribeNamespaceRestoreResponse
	var previousRun string
	expectedExecutions := int64(1)
	check := func(c *restoreCluster) error {
		return awaitRestore(ctx, c.name+" returned the completed restore job", func(ctx context.Context) error {
			progress, err := c.operator.DescribeNamespaceRestore(ctx, &op.DescribeNamespaceRestoreRequest{Namespace: name})
			if err != nil {
				return err
			}
			if progress.State != enumspb.NAMESPACE_RESTORE_STATE_COMPLETED || progress.RunId == "" || progress.RunId == previousRun || progress.HostCluster != active.name {
				return fmt.Errorf("missing host progress: %v", progress)
			}
			if progress.TotalExecutionCount != expectedExecutions || progress.ProcessedExecutionCount != expectedExecutions {
				return fmt.Errorf("expected %d refreshed executions: %v", expectedExecutions, progress)
			}
			if want == nil {
				want = progress
				fmt.Println("restore", want)
			}
			if !proto.Equal(want, progress) {
				return fmt.Errorf("want %v, got %v", want, progress)
			}
			return nil
		})
	}
	if err := check(active); err != nil {
		return err
	}
	if err := check(standby); err != nil {
		return err
	}
	baseline, err := restoreRejections(ctx, active, standby, name, want)
	if err != nil {
		return err
	}
	// Go History schedules the operations. Keep them outside the restore
	// namespace so the exact refresh counts remain independent of callbacks.
	callbackNS := "callbacks-" + uuid.NewString()
	var pending []httpCompletion
	var goCallbacks []nexusHTTPResult
	if mode := os.Getenv("RESTORE_RUST_PEERS"); mode == "go" || mode == "matching" {
		_, err := active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
			Namespace: callbackNS, IsGlobalNamespace: true, ActiveClusterName: active.name,
			Clusters:                         []*replicationpb.ClusterReplicationConfig{{ClusterName: active.name}, {ClusterName: standby.name}},
			WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
		})
		if err != nil {
			return err
		}
		if err := standby.waitState(ctx, callbackNS, enumspb.NAMESPACE_STATE_REGISTERED, ""); err != nil {
			return err
		}
		pending, err = prepareHTTPCompletions(ctx, callbackNS)
		if err != nil {
			return fmt.Errorf("prepare global callbacks: %w", err)
		}
		goCallbacks, err = completeHTTPAt(ctx, active.workflow, callbackNS, pending, 0, standby.httpPort)
		if err != nil {
			return fmt.Errorf("Go forwarded callbacks: %w", err)
		}
	}
	if standby.gateway != nil {
		standby.gateway.calls.Store(0)
		active.gateway.calls.Store(0)
	}
	if err := standby.swap(ctx, os.Getenv("RUST_SERVER"), "rust"); err != nil {
		return err
	}
	if err := check(standby); err != nil {
		return err
	}
	// Idle shards may retain the first acknowledgement for the same task ID.
	streamEpoch = time.Now()
	if err := active.swap(ctx, os.Getenv("RUST_SERVER"), "rust"); err != nil {
		return err
	}
	if err := check(active); err != nil {
		return err
	}
	if err := check(standby); err != nil {
		return err
	}
	candidate, err := restoreRejections(ctx, active, standby, name, want)
	if err != nil {
		return err
	}
	if err := compareAnswers("restore rejections", 0, baseline, candidate); err != nil {
		return err
	}
	_, err = active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, UpdateInfo: &namespacepb.UpdateNamespaceInfo{Description: "via-rust"}})
	if err != nil {
		return fmt.Errorf("global update: %w", err)
	}
	if err := standby.waitState(ctx, name, enumspb.NAMESPACE_STATE_REGISTERED, "via-rust"); err != nil {
		return err
	}
	// A second restore runs through Rust on both clusters. Go still executes
	// the job and must be able to close it through the Rust Admin service.
	previousRun, want = want.RunId, nil
	if err := restoreWorkflow(ctx, active, standby, name, streamEpoch); err != nil {
		return fmt.Errorf("Rust standby start: %w", err)
	}
	expectedExecutions++
	if err := awaitRestore(ctx, "Rust standby start visible on active", func(ctx context.Context) error {
		count, err := active.workflow.CountWorkflowExecutions(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: name})
		if err != nil {
			return err
		}
		if count.Count != expectedExecutions {
			return fmt.Errorf("expected %d executions, got %d", expectedExecutions, count.Count)
		}
		return nil
	}); err != nil {
		return err
	}
	if _, err := active.operator.SoftDeleteNamespace(ctx, &op.SoftDeleteNamespaceRequest{Namespace: name}); err != nil {
		return fmt.Errorf("Rust soft delete: %w", err)
	}
	if err := standby.waitState(ctx, name, enumspb.NAMESPACE_STATE_SOFT_DELETED, "via-rust"); err != nil {
		return err
	}
	if _, err := active.operator.RestoreNamespace(ctx, &op.RestoreNamespaceRequest{Namespace: name}); err != nil {
		return fmt.Errorf("Rust restore: %w", err)
	}
	if err := check(active); err != nil {
		return err
	}
	if err := check(standby); err != nil {
		return err
	}
	if err := compareFailover(ctx, active, standby, goHTTP, false, ""); err != nil {
		return err
	}
	if err := checkNexusTLS("Rust", active, standby); err != nil {
		return err
	}
	// As in the Go phase, finish both wrong-name probes before any
	// callbacks can populate the standby Frontend's HTTP/2 pool.
	if len(pending) > 0 {
		got, err := completeHTTPAt(ctx, active.workflow, callbackNS, pending, 1, standby.httpPort)
		if err != nil {
			return fmt.Errorf("Rust forwarded callbacks: %w", err)
		}
		if !slices.Equal(goCallbacks, got) {
			return fmt.Errorf("standby callbacks: Go %+v, Rust %+v", goCallbacks, got)
		}
		fmt.Printf("matched %d forwarded callback responses with terminal histories\n", len(got))
	}
	for _, c := range []*restoreCluster{active, standby} {
		if err := c.swap(ctx, os.Getenv("GO_SERVER"), "go-return"); err != nil {
			return err
		}
		if err := check(c); err != nil {
			return err
		}
	}
	return nil
}

// Promotion starts in the active cell at version 1. Failover to the peer
// advances to 2 and switching back uses the next increment (11).
func compareFailover(ctx context.Context, active, standby *restoreCluster, goHTTP map[int64][]nexusHTTPResult, baseline bool, successor string) error {
	name := "promote-" + uuid.NewString()
	if _, err := active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
		Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
	}); err != nil {
		return err
	}
	_, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{
		Namespace: name, PromoteNamespace: true, ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			Clusters: []*replicationpb.ClusterReplicationConfig{{ClusterName: active.name}, {ClusterName: standby.name}},
		},
	})
	if err != nil {
		return fmt.Errorf("promote: %w", err)
	}
	var takeover *commonpb.WorkflowExecution
	var bootstrap *rawBootstrap
	var fork *forkProbe
	if os.Getenv("HISTORY_FORK") == "true" {
		fork = &forkProbe{}
	}
	mode := os.Getenv("RESTORE_RUST_PEERS")
	sourceIndex := 0
	if mode == "receiver-reverse" {
		sourceIndex = 1
		if err := waitForReplicationAcks(ctx, active.name, time.Now(), time.Time{}); err != nil {
			return err
		}
	}
	versions := []int64{1, 2, 11}
	for i, version := range versions {
		target := []*restoreCluster{active, standby, active}[i]
		if i > 0 {
			if _, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{
				Namespace: name, ReplicationConfig: &replicationpb.NamespaceReplicationConfig{ActiveClusterName: target.name},
			}); err != nil {
				return fmt.Errorf("failover to %s: %w", target.name, err)
			}
		}
		for _, c := range []*restoreCluster{active, standby} {
			if err := awaitRestore(ctx, fmt.Sprintf("%s saw failover version %d", c.name, version), func(ctx context.Context) error {
				ns, err := c.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
				if err != nil {
					return err
				}
				if fork != nil {
					fork.ns = ns.NamespaceInfo.Id
				}
				if !ns.IsGlobalNamespace || ns.FailoverVersion != version || ns.GetReplicationConfig().GetActiveClusterName() != target.name ||
					len(ns.FailoverHistory) != i+1 || ns.FailoverHistory[i].FailoverVersion != version {
					return fmt.Errorf("unexpected failover state %v", ns)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		if i > 0 {
			previous := []*restoreCluster{active, standby}[i-1]
			if err := checkFailoverRouting(ctx, name, previous, target, version, fork); err != nil {
				return fmt.Errorf("routing at version %d: %w", version, err)
			}
			if i == 2 && standby.reverse != nil && successor == "retry" {
				if os.Getenv("PLAIN_CLOSE_GAP") == "true" {
					if err := awaitRestore(ctx, "plain close held on shard 1", func(context.Context) error {
						if standby.reverse.mixedLast.Load() == 0 {
							return fmt.Errorf("waiting for delayed task start")
						}
						return nil
					}); err != nil {
						return err
					}
				}
				fmt.Println("reverse release after retry failback v11")
				if standby.terminal != nil && standby.terminal.reverse != nil {
					if os.Getenv("RAW_READINESS") == "true" {
						runID := takeover.RunId
						if bootstrap != nil {
							runID = bootstrap.run.RunId
						}
						if err := standby.terminal.reverse.heldTarget(ctx, standby, runID); err != nil {
							return err
						}
						if bootstrap != nil {
							if err := bootstrap.absent(ctx); err != nil {
								return err
							}
						}
					}
					if _, err := standby.terminal.reverse.input.Write([]byte{1}); err != nil {
						return err
					}
					if bootstrap != nil && os.Getenv("RAW_TAIL_FIRST") == "true" {
						outage := os.Getenv("RAW_MIDDLE_OUTAGE") == "true"
						early := os.Getenv("RAW_BOOTSTRAP_RUST_RECEIVER") == "true"
						if outage && early {
							if err := standby.terminal.reverse.restoreMiddle(ctx, standby, true); err != nil {
								return err
							}
						}
						// A replacement Go receiver can apply the newest and oldest
						// during the outage, before it requests the middle itself.
						if !(early && os.Getenv("RAW_SWAP_RECEIVER") == "true" && os.Getenv("RAW_SWAP_TO_RUST") != "true") {
							if err := standby.terminal.reverse.releasePredecessors(ctx); err != nil {
								return err
							}
						}
						if outage && !early {
							if err := standby.terminal.reverse.restoreMiddle(ctx, standby, false); err != nil {
								return err
							}
						}
					}
				}
				close(standby.reverse.release)
				if os.Getenv("GAP_ORDER") == "restart" {
					r := standby.reverse
					select {
					case <-r.committed:
					case <-time.After(45 * time.Second):
						return fmt.Errorf("no post-commit ack")
					}
					if r.unsafeAck.Load() || r.attempt.Load() != 3 {
						return fmt.Errorf("unsafe reverse acknowledgement at attempt %d", r.attempt.Load())
					}
					if err := r.checks[0](); err != nil {
						return err
					}
					if err := stopRestoreServer(active.peers[0]); err != nil {
						return err
					}
					r.blockAck.Store(false)
					restarted, err := active.launch(ctx, os.Getenv("RUST_SERVER"), "history-restarted", "history")
					if err != nil {
						return err
					}
					active.peers[0] = restarted
					if err := awaitRestore(ctx, "redelivered after History restart", func(context.Context) error {
						if r.attempt.Load() < 4 {
							return fmt.Errorf("missing restart replay")
						}
						return r.checks[0]()
					}); err != nil {
						return err
					}
				}
			}
			if fork != nil && i == 1 {
				if err := fork.terminate(ctx, name, takeover); err != nil {
					return err
				}
				continue
			}
			if i == sourceIndex+1 && takeover != nil {
				if os.Getenv("RAW_BOOTSTRAP_RUST_RECEIVER") == "true" && successor == "retry" {
					if err := replacePromotedHistory(ctx, active, "go", "rust", "bootstrap-receiver"); err != nil {
						return err
					}
					since := time.Time{}
					if os.Getenv("RAW_BOOTSTRAP_RUST_PAIR") != "true" && os.Getenv("RAW_FIXED_GO") != "true" {
						if err := replacePromotedHistory(ctx, standby, "rust", "go", "bootstrap-sender"); err != nil {
							return err
						}
						since = time.Now()
					}
					if err := waitForReplicationAcks(ctx, active.name, since, time.Time{}); err != nil {
						return err
					}
				}
				local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
				terminate := takeover
				if successor != "" {
					terminate = &commonpb.WorkflowExecution{WorkflowId: takeover.WorkflowId}
				}
				if _, err := target.workflow.TerminateWorkflowExecution(local, &wf.TerminateWorkflowExecutionRequest{
					Namespace: name, WorkflowExecution: terminate, Reason: "replication takeover",
				}); err != nil {
					return fmt.Errorf("terminate original run after takeover: %w", err)
				}
				closed, err := fullLocalHistory(local, target.workflow, name, takeover)
				if err != nil {
					return err
				}
				if os.Getenv("RAW_MULTI_READY") == "true" && successor == "retry" {
					snapshotRun := takeover
					if os.Getenv("RAW_HOLD_LOW") == "true" {
						if err := awaitRestore(local, "HIGH termination before LOW snapshot", func(call context.Context) error {
							got, err := fullLocalHistory(call, active.workflow, name, takeover)
							if err != nil || !proto.Equal(got, closed) {
								return fmt.Errorf("waiting for termination: %v", err)
							}
							return nil
						}); err != nil {
							return err
						}
						if os.Getenv("RAW_BOOTSTRAP") == "true" {
							if os.Getenv("RAW_FIXED_GO") == "true" || os.Getenv("RAW_SWAP_BOTH") == "true" {
								standby.terminal.reverse.senderPID = standby.peers[0].Process.Pid
								if err := standby.terminal.reverse.checkSender(standby, "before-chain"); err != nil {
									return err
								}
							}
							bootstrap, err = newRawBootstrap(local, standby, active, name)
							if err != nil {
								return err
							}
							standby.terminal.reverse.bootstrap = bootstrap
							if os.Getenv("RAW_OUTAGE_PROGRESS") == "true" {
								if err := standby.terminal.reverse.seedOutageProbes(local, standby); err != nil {
									return err
								}
							}
							snapshotRun = bootstrap.run
						}
						if bootstrap != nil && bootstrap.next != nil && os.Getenv("RAW_TAIL_FIRST") == "true" {
							generated, err := adminservice.NewAdminServiceClient(standby.conn).GenerateLastHistoryReplicationTasks(ctx, &adminservice.GenerateLastHistoryReplicationTasksRequest{
								Namespace: name, Execution: bootstrap.next.run, TargetClusters: []string{active.name},
							})
							if err != nil || generated.GetHistoryLength() != int64(len(bootstrap.next.want.Events)) {
								return fmt.Errorf("generate first retry successor LOW: %v %v", generated, err)
							}
							// Require separate LOW frames without fabricating a watermark.
							if err := awaitRestore(ctx, "first retry LOW frame", func(context.Context) error {
								if standby.terminal.reverse.tailState.Load() == nil {
									return fmt.Errorf("waiting for successor snapshot")
								}
								return nil
							}); err != nil {
								return err
							}
						}
						generated, err := adminservice.NewAdminServiceClient(standby.conn).GenerateLastHistoryReplicationTasks(ctx, &adminservice.GenerateLastHistoryReplicationTasksRequest{
							Namespace: name, Execution: snapshotRun, TargetClusters: []string{active.name},
						})
						length := len(closed.Events)
						if bootstrap != nil {
							length = len(bootstrap.want.Events)
						}
						if err != nil || generated.GetHistoryLength() != int64(length) {
							return fmt.Errorf("generate LOW snapshot: %v %v", generated, err)
						}
						if bootstrap != nil && bootstrap.middle != nil {
							if err := awaitRestore(ctx, "oldest LOW frame", func(context.Context) error {
								if standby.terminal.reverse.captured.Load() == nil {
									return fmt.Errorf("waiting for root snapshot")
								}
								return nil
							}); err != nil {
								return err
							}
							generated, err := adminservice.NewAdminServiceClient(standby.conn).GenerateLastHistoryReplicationTasks(ctx, &adminservice.GenerateLastHistoryReplicationTasksRequest{
								Namespace: name, Execution: bootstrap.middle.run, TargetClusters: []string{active.name},
							})
							if err != nil || generated.GetHistoryLength() != int64(len(bootstrap.middle.want.Events)) {
								return fmt.Errorf("generate middle LOW: %v %v", generated, err)
							}
						}
						if bootstrap != nil && bootstrap.next != nil && os.Getenv("RAW_TAIL_FIRST") != "true" {
							generated, err := adminservice.NewAdminServiceClient(standby.conn).GenerateLastHistoryReplicationTasks(ctx, &adminservice.GenerateLastHistoryReplicationTasksRequest{
								Namespace: name, Execution: bootstrap.next.run, TargetClusters: []string{active.name},
							})
							if err != nil || generated.GetHistoryLength() != int64(len(bootstrap.next.want.Events)) {
								return fmt.Errorf("generate retry successor LOW: %v %v", generated, err)
							}
						}
					}
					if err := standby.terminal.reverse.seedHealthy(ctx, standby, active, name, snapshotRun.RunId); err != nil {
						return err
					}
				}
				events := closed.GetEvents()
				if standby.reverse != nil {
					run := proto.Clone(takeover).(*commonpb.WorkflowExecution)
					check := func() error {
						readCtx, cancel := context.WithTimeout(local, 5*time.Second)
						defer cancel()
						source, err := fullLocalHistory(readCtx, target.workflow, name, run)
						if err != nil {
							return err
						}
						if !proto.Equal(source, closed) {
							return fmt.Errorf("source history changed for %s", run.RunId)
						}
						shard, err := adminservice.NewAdminServiceClient(target.conn).GetShard(readCtx, &adminservice.GetShardRequest{ShardId: 1})
						if err != nil {
							return err
						}
						reader := shard.GetShardInfo().GetQueueStates()[3].GetReaderStates()[1<<32|1]
						if len(reader.GetScopes()) == 0 {
							return fmt.Errorf("no persisted replication reader on shard 1")
						}
						cursor := reader.Scopes[0].GetRange().GetInclusiveMin().GetTaskId()
						taskID := standby.reverse.firstID.Load()
						if successor == "reset-gap" {
							taskID = standby.reverse.resetID.Load()
						}
						if standby.reverse.blockAck.Load() && cursor > taskID {
							return fmt.Errorf("checkpoint passed blocked task %d", taskID)
						}
						fmt.Printf("reverse persisted shard=1 exclusive=%d run=%s source=%d intact=true\n", cursor, run.RunId, len(source.Events))
						got, err := fullLocalHistory(readCtx, previous.workflow, name, run)
						if err != nil {
							return err
						}
						fmt.Printf("reverse history %s run=%s events=%d want=%d equal=%v\n", name, run.RunId, len(got.Events), len(closed.Events), proto.Equal(got, closed))
						if !proto.Equal(got, closed) {
							if taskID > 0 && cursor > taskID {
								return fmt.Errorf("acknowledged missing history task %d at %d", taskID, cursor)
							}
							return fmt.Errorf("reverse history missing for %s", run.RunId)
						}
						return nil
					}
					standby.reverse.checks = append(standby.reverse.checks, check)
					if os.Getenv("GAP_ORDER") == "catchup" {
						if err := waitForReplicationAcks(ctx, previous.name, time.Time{}, time.Time{}); err != nil {
							return err
						}
						if err := awaitRestore(ctx, "exact reverse history before failback", func(context.Context) error { return check() }); err != nil {
							return err
						}
					}
				}
				length := 3
				switch successor {
				case "reset-closed", "reset-scheduled", "reset-gap":
					length = 7
				case "reset-running":
					length = 8
				}
				if len(events) != length || events[length-1].Version != version || events[length-1].EventType != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED {
					return fmt.Errorf("unexpected takeover events %v", events)
				}
				for _, event := range events[:length-1] {
					if event.Version != versions[sourceIndex] {
						return fmt.Errorf("wrong takeover prefix %v", event)
					}
				}
				if strings.HasPrefix(successor, "reset-") {
					if err := awaitRestore(local, "original owner observed termination of reset fork", func(ctx context.Context) error {
						back, err := fullLocalHistory(ctx, previous.workflow, name, takeover)
						if err != nil {
							return err
						}
						if !proto.Equal(back, closed) {
							return fmt.Errorf("reset termination differs after reverse replication: %v vs %v", back, closed)
						}
						return nil
					}); err != nil {
						return err
					}
				}
				fmt.Printf("new owner terminated replicated run %s at version %d\n", takeover.RunId, version)
			}
			// Fork and continuation runs exercise History without a Frontend swap.
			if goHTTP != nil {
				// Reject the wrong certificate before successful dispatches can
				// populate the Go HTTP/2 connection pool for this destination.
				var answers []nexusHTTPResult
				if target.gateway != nil {
					rejection, err := target.gateway.rejectWrongName(ctx, previous.httpPort, name)
					if err != nil {
						return err
					}
					answers = append(answers, rejection)
				}
				dispatches, err := dispatchAt(ctx, target.workflow, previous.operator, name, previous.httpPort, true)
				if err != nil {
					return fmt.Errorf("Nexus forwarding at version %d: %w", version, err)
				}
				answers = append(answers, dispatches...)
				if target.gateway != nil && ((mode == "go" && i == 2) || (mode == "both" && i == 1)) {
					if err := rotateForwarding(ctx, previous.httpPort, name); err != nil {
						return fmt.Errorf("rotation at version %d: %w", version, err)
					}
				}
				if baseline {
					goHTTP[version] = answers
				} else if !slices.Equal(goHTTP[version], answers) {
					return fmt.Errorf("Nexus forwarding at version %d: Go %+v, Rust %+v", version, goHTTP[version], answers)
				}
				fmt.Printf("Nexus forwarding to %s at version %d, %d responses\n", target.name, version, len(answers))
			}
		}
		if i == sourceIndex && (mode == "receiver" || mode == "receiver-reverse" || mode == "go" || strings.HasPrefix(mode, "sender")) {
			replica := []*restoreCluster{standby, active}[i]
			request := smokeStartRequest(name)
			configureSuccessor(request, successor)
			if successor == "reset-gap" {
				request.WorkflowId = "reset-gap-" + request.WorkflowId
			} else if os.Getenv("HISTORY_BACKFILL") == "true" {
				request.WorkflowId = "gap-" + request.WorkflowId
			}
			if fork != nil {
				request.WorkflowId = shardOneWorkflow(fork.ns)
			}
			if standby.reverse != nil || os.Getenv("MIXED_REAPPLY") == "true" || os.Getenv("RESET_REPLAY") == "true" {
				desc, err := target.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
				if err != nil {
					return err
				}
				prefix := "gap-"
				if os.Getenv("RESET_REPLAY") == "true" {
					prefix = successor + "-"
				}
				if successor == "reset-gap" {
					prefix = "reset-gap-"
				}
				request.WorkflowId = shardOnePrefixed(desc.NamespaceInfo.Id, prefix)
				fmt.Printf("reverse case=%s order=%s namespace=%s workflow=%s shard=1\n", successor, os.Getenv("GAP_ORDER"), desc.NamespaceInfo.Id, request.WorkflowId)
			}
			if err := awaitRestore(ctx, "start open run on original owner", func(ctx context.Context) error {
				started, err := target.workflow.StartWorkflowExecution(ctx, request)
				if err != nil {
					return err
				}
				takeover = &commonpb.WorkflowExecution{WorkflowId: request.WorkflowId, RunId: started.RunId}
				return nil
			}); err != nil {
				return err
			}
			if err := awaitRestore(ctx, "standby has open run before promotion", func(ctx context.Context) error {
				if successor == "reset-gap" {
					// The relay withholds the predecessor through the reset.
					return nil
				}
				local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
				read := &wf.GetWorkflowExecutionHistoryRequest{Namespace: name, Execution: takeover}
				before, err := target.workflow.GetWorkflowExecutionHistory(local, read)
				if err != nil {
					return err
				}
				replicated, err := replica.workflow.GetWorkflowExecutionHistory(local, read)
				if err != nil {
					return err
				}
				if len(before.History.Events) != 2 || before.History.Events[0].Version != version || !proto.Equal(before.History, replicated.History) {
					return fmt.Errorf("open run differs: %v vs %v", before.History, replicated.History)
				}
				return nil
			}); err != nil {
				return err
			}
			if strings.HasPrefix(successor, "reset-") {
				next, err := resetReplica(ctx, target, replica, request, takeover, version, successor)
				if err != nil {
					return fmt.Errorf("reset replicated run: %w", err)
				}
				takeover = next
			} else if successor != "" {
				next, err := continueReplica(ctx, target, replica, request, takeover, version, successor)
				if err != nil {
					return fmt.Errorf("continue replicated run: %w", err)
				}
				takeover = next
			}
		}
	}
	if standby.siblingCheck != nil {
		check := standby.siblingCheck
		standby.siblingCheck = nil
		if err := check(); err != nil {
			return err
		}
	}
	if standby.conflict != nil {
		return standby.conflict.verify(ctx, active, standby, name, takeover)
	}
	if fork != nil {
		return fork.observe(ctx, active, standby, name, takeover)
	}
	return nil
}

// Neither a standby nor a stale worker may supersede a completed job.
func restoreRejections(ctx context.Context, active, standby *restoreCluster, name string, expected *op.DescribeNamespaceRestoreResponse) ([]standaloneAnswer, error) {
	ns, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return nil, err
	}
	id := ns.GetNamespaceInfo().GetId()
	_, inactive := standby.operator.RestoreNamespace(ctx, &op.RestoreNamespaceRequest{NamespaceId: id})
	admin := adminservice.NewAdminServiceClient(active.conn)
	_, stale := admin.CloseNamespaceRestore(ctx, &adminservice.CloseNamespaceRestoreRequest{
		NamespaceId: id, RestoreId: "stale-job", State: enumspb.NAMESPACE_RESTORE_STATE_FAILED,
	})
	_, invalid := admin.CloseNamespaceRestore(ctx, &adminservice.CloseNamespaceRestoreRequest{
		NamespaceId: id, RestoreId: "stale-job", State: enumspb.NAMESPACE_RESTORE_STATE_RUNNING,
	})
	if status.Code(inactive) != codes.FailedPrecondition || status.Code(stale) != codes.FailedPrecondition || status.Code(invalid) != codes.InvalidArgument {
		return nil, fmt.Errorf("unexpected restore rejections: standby %v, stale %v, invalid %v", inactive, stale, invalid)
	}
	after, err := active.operator.DescribeNamespaceRestore(ctx, &op.DescribeNamespaceRestoreRequest{NamespaceId: id})
	if err != nil || !proto.Equal(after, expected) {
		return nil, fmt.Errorf("restore changed after rejected calls: %v, %v", after, err)
	}
	return []standaloneAnswer{
		{name: "standby restore", err: inactive},
		{name: "stale completion", err: stale},
		{name: "invalid completion state", err: invalid},
	}, nil
}

// Require local standby state whenever the active History has a stream sender.
func restoreWorkflow(ctx context.Context, active, standby *restoreCluster, name string, streamEpoch time.Time) error {
	mode := os.Getenv("RESTORE_RUST_PEERS")
	if mode == "go" || mode == "matching" || mode == "receiver" || strings.HasPrefix(mode, "sender") {
		if err := waitForReplicationAcks(ctx, standby.name, streamEpoch, time.Time{}); err != nil {
			return err
		}
	}
	// Explicit opt-out must preserve the standby rejection and routing details.
	probe := smokeStartRequest(name)
	if err := awaitRestore(ctx, "standby rejected start with redirection disabled", func(ctx context.Context) error {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		_, err := standby.workflow.StartWorkflowExecution(local, probe)
		if status.Code(err) == codes.FailedPrecondition {
			for _, detail := range status.Convert(err).Details() {
				if d, ok := detail.(*errorpb.NamespaceNotActiveFailure); ok && d.Namespace == name && d.CurrentCluster == standby.name && d.ActiveCluster == active.name {
					return nil
				}
			}
		}
		return fmt.Errorf("expected NamespaceNotActive on standby, got %v", err)
	}); err != nil {
		return err
	}
	writeEpoch := time.Now()
	execution, history, err := workflowSmokeFrom(ctx, standby.workflow, active.workflow, name, active.httpPort)
	if err != nil {
		return err
	}
	if mode == "history" || mode == "both" || mode == "receiver-reverse" {
		return nil
	}
	conn, err := grpc.NewClient("127.0.0.1:8234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	ns, err := standby.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	if err := awaitRestore(ctx, "standby stored the same five events with redirection disabled", func(ctx context.Context) error {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		response, err := standby.workflow.GetWorkflowExecutionHistory(local, &wf.GetWorkflowExecutionHistoryRequest{
			Namespace: name, Execution: execution,
		})
		if err != nil {
			return err
		}
		if !proto.Equal(response.History, history) {
			return fmt.Errorf("standby history differs: %v", response.History)
		}
		state, err := historyservice.NewHistoryServiceClient(conn).GetMutableState(local, &historyservice.GetMutableStateRequest{NamespaceId: ns.NamespaceInfo.Id, Execution: execution})
		if err != nil {
			return err
		}
		if !proto.Equal(state.Execution, execution) || state.NextEventId != 6 || state.WorkflowStatus != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED || len(state.GetVersionHistories().GetHistories()) != 1 {
			return fmt.Errorf("unexpected standby state %v", state)
		}
		items := state.VersionHistories.Histories[0].Items
		if len(items) != 1 || items[0].EventId != 5 || items[0].Version != history.Events[4].Version {
			return fmt.Errorf("unexpected standby version history %v", items)
		}
		return nil
	}); err != nil {
		return err
	}
	return waitForReplicationAcks(ctx, standby.name, streamEpoch, writeEpoch)
}

// Without a persisted reader, Go starts catch-up at the current end of the
// queue. Require a fresh acknowledgement from every shard before writing.
// After the swap this also proves the reverse direction of the Rust bridge.
func waitForReplicationAcks(ctx context.Context, remote string, since, writeEpoch time.Time) error {
	standby, expected := reverseCounts()
	if os.Getenv("CANCEL_MAPPING") != "" {
		standby, expected = cancelShardCount("standby"), cancelShardCount("active")
	}
	address := "127.0.0.1:7234"
	if remote == "active" {
		expected = standby
		address = "127.0.0.1:8234"
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := historyservice.NewHistoryServiceClient(conn)
	required := make(map[int32]int64)
	return awaitRestore(ctx, "all active shards received fresh standby acknowledgements", func(ctx context.Context) error {
		resp, err := client.GetReplicationStatus(ctx, &historyservice.GetReplicationStatusRequest{RemoteClusters: []string{remote}})
		if err != nil {
			return err
		}
		if len(resp.Shards) != expected {
			return fmt.Errorf("expected %d local shards, got %d", expected, len(resp.Shards))
		}
		// Go TrackTasks ignores repeated watermarks. Idle shards retain their
		// timestamp while the shard receiving a workflow advances.
		advanced := writeEpoch.IsZero()
		for _, shard := range resp.Shards {
			if _, seen := required[shard.ShardId]; !seen {
				required[shard.ShardId] = shard.MaxReplicationTaskId
			}
			if id := shard.RemoteClusters[remote].GetAckedTaskId(); id < required[shard.ShardId] {
				return fmt.Errorf("waiting for %s shard %d ack %d, have %d", remote, shard.ShardId, required[shard.ShardId], id)
			}
			ack := shard.RemoteClusters[remote].GetAckedTaskVisibilityTime()
			if ack == nil || ack.AsTime().Before(since) {
				return fmt.Errorf("waiting for %s ack on shard %d, last %v", remote, shard.ShardId, ack)
			}
			advanced = advanced || !ack.AsTime().Before(writeEpoch)
		}
		if !advanced {
			return fmt.Errorf("no shard acknowledged the workflow write")
		}
		return nil
	})
}

// DescribeNamespace reads persistence before the History caches converge.
// Signal a nonexistent execution locally to probe ownership without creating
// a workflow on a stale owner, then exercise forwarding from the old active.
func checkFailoverRouting(ctx context.Context, name string, previous, target *restoreCluster, version int64, fork *forkProbe) error {
	probe := &wf.SignalWorkflowExecutionRequest{
		Namespace: name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: uuid.NewString()},
		SignalName: "probe", RequestId: uuid.NewString(),
	}
	if err := awaitRestore(ctx, "History observed failover to "+target.name, func(ctx context.Context) error {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		_, err := previous.workflow.SignalWorkflowExecution(local, probe)
		for _, detail := range status.Convert(err).Details() {
			if d, ok := detail.(*errorpb.NamespaceNotActiveFailure); ok && d.Namespace == name && d.ActiveCluster == target.name && d.CurrentCluster == previous.name {
				_, err = target.workflow.SignalWorkflowExecution(local, probe)
				if status.Code(err) == codes.NotFound {
					return nil
				}
				return fmt.Errorf("expected missing execution on %s, got %v", target.name, err)
			}
		}
		return fmt.Errorf("expected inactive namespace on %s, got %v", previous.name, err)
	}); err != nil {
		return err
	}
	// History ownership and the Frontend routing caches converge separately.
	// Probe the same nonexistent run with forwarding enabled before starting
	// a real workflow. The old owner must now relay the new owner's NotFound.
	if err := awaitRestore(ctx, "Frontend forwards to "+target.name, func(ctx context.Context) error {
		_, err := previous.workflow.SignalWorkflowExecution(ctx, probe)
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("expected forwarded missing execution from %s, got %v", target.name, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if os.Getenv("FORMER_PREFIX") != "" {
		return nil
	}
	if fork != nil {
		if version == 2 {
			return fork.completeDuringPartition(ctx, previous, target, name)
		}
		return nil
	}
	if err := awaitRestore(ctx, "Both HTTP gateways observed failover to "+target.name, func(ctx context.Context) error {
		return probeNexusOwners(ctx, name, previous.httpPort, target.httpPort)
	}); err != nil {
		return err
	}
	starter := failoverStarter{previous.workflow, previous.name, target.name}
	req := smokeStartRequest(name)
	plain := os.Getenv("PLAIN_CLOSE_GAP") == "true" && version == 2 && target.plainClose == nil
	if plain {
		ns, err := target.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
		if err != nil {
			return err
		}
		req.WorkflowId = shardOnePrefixed(ns.NamespaceInfo.Id, "plain-close-")
	}
	run, history, err := workflowSmokeRequest(ctx, starter, target.workflow, name, target.httpPort, req)
	if err != nil {
		return err
	}
	for _, event := range history.Events {
		if event.Version != version {
			return fmt.Errorf("event %d has version %d, want %d", event.EventId, event.Version, version)
		}
	}
	if plain {
		target.plainNamespace = name
		target.plainClose = run
		fmt.Printf("plain close workflow=%s run=%s shard=1 events=5 version=2\n", run.WorkflowId, run.RunId)
	}
	fmt.Printf("forwarded start to %s and completed five events at version %d\n", target.name, version)
	return nil
}

// A forwarded signal can converge before Start. Retry only the exact old
// owner rejection, through the same Frontend, with the same request ID and
// within workflowSmokeFrom's original start deadline.
type failoverStarter struct {
	wf.WorkflowServiceClient
	previous, target string
}

func (s failoverStarter) StartWorkflowExecution(ctx context.Context, req *wf.StartWorkflowExecutionRequest, opts ...grpc.CallOption) (*wf.StartWorkflowExecutionResponse, error) {
	for {
		resp, err := s.WorkflowServiceClient.StartWorkflowExecution(ctx, req, opts...)
		if status.Code(err) != codes.FailedPrecondition {
			return resp, err
		}
		stale := false
		for _, detail := range status.Convert(err).Details() {
			if d, ok := detail.(*errorpb.NamespaceNotActiveFailure); ok && d.Namespace == req.Namespace && d.CurrentCluster == s.previous && d.ActiveCluster == s.target {
				stale = true
				break
			}
		}
		if !stale {
			return nil, err
		}
		fmt.Printf("waiting for %s to forward the same start to %s\n", s.previous, s.target)
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func verifyPlainClose(ctx context.Context, active, standby *restoreCluster) error {
	return awaitRestore(ctx, "plain close retained and later reset acknowledged", func(ctx context.Context) error {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		var prior *historypb.History
		for _, peer := range []*restoreCluster{active, standby} {
			h, err := fullLocalHistory(local, peer.workflow, standby.plainNamespace, standby.plainClose)
			if err != nil || len(h.GetEvents()) != 5 || h.Events[3].GetWorkflowTaskFailedEventAttributes().GetCause() != enumspb.WORKFLOW_TASK_FAILED_CAUSE_FAILOVER_CLOSE_COMMAND || h.Events[4].GetWorkflowTaskScheduledEventAttributes() == nil || (prior != nil && !proto.Equal(prior, h)) {
				return fmt.Errorf("%s wrong plain close winner %v: %v", peer.name, h, err)
			}
			prior = h
			state, err := adminservice.NewAdminServiceClient(peer.conn).DescribeMutableState(local, &adminservice.DescribeMutableStateRequest{Namespace: standby.plainNamespace, Execution: standby.plainClose})
			branches := state.GetDatabaseMutableState().GetExecutionInfo().GetVersionHistories()
			if err != nil || len(branches.GetHistories()) != 2 || branches.CurrentVersionHistoryIndex < 0 || branches.CurrentVersionHistoryIndex > 1 {
				return fmt.Errorf("%s missing plain close fork %v: %v", peer.name, branches, err)
			}
			win, lose := branches.Histories[branches.CurrentVersionHistoryIndex].Items, branches.Histories[1-branches.CurrentVersionHistoryIndex].Items
			if len(win) != 2 || win[0].EventId != 3 || win[0].Version != 2 || win[1].EventId != 5 || win[1].Version != 11 || len(lose) != 1 || lose[0].EventId != 5 || lose[0].Version != 2 {
				return fmt.Errorf("%s unexpected plain close fork %v", peer.name, branches)
			}
		}
		r := standby.reverse
		fmt.Printf("plain close winner=3@2,5@11 retained=5@2 held=%d reset=%d ack=%d\n", r.mixedLast.Load(), r.resetID.Load(), r.cursor.Load())
		if r.resetID.Load() <= r.mixedLast.Load() || r.cursor.Load() <= r.resetID.Load() {
			return fmt.Errorf("waiting for reset acknowledgement")
		}
		return nil
	})
}

package scenarios

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	enums "go.temporal.io/api/enums/v1"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// The Go companion owns only Frontend, Matching and Worker. Keep it running
// while switching the independent sender's sole History process.
type senderHistory struct {
	cmd  *exec.Cmd
	impl string
}

func (s *senderHistory) check(ctx context.Context) error {
	pid := s.cmd.Process.Pid
	actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil {
		return err
	}
	expected, err := os.Stat(s.cmd.Path)
	if err != nil || !os.SameFile(actual, expected) {
		return fmt.Errorf("wrong sender executable at %d: %v", pid, err)
	}
	out, err := exec.CommandContext(ctx, "ss", "-lntp").Output()
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(out), "\n") {
		if strings.Contains(line, "127.0.0.2:7234 ") && strings.Contains(line, fmt.Sprintf("pid=%d,", pid)) {
			return nil
		}
	}
	return fmt.Errorf("sender %s pid %d missing History listener", s.impl, pid)
}

func (s *senderHistory) launch(ctx context.Context, impl string) error {
	if _, err := cluster.NexusClientTLS(); err != nil {
		return err
	}
	if s.cmd != nil || os.Getenv("NEXUS_AUTOMATIC") != "true" || os.Getenv("NEXUS_RUST_SENDER") != "true" ||
		os.Getenv("NEXUS_SENDER_SWAP") != "true" || os.Getenv("SQL_PORT") != "5432" ||
		(impl != cluster.Go && impl != cluster.Rust) {
		return fmt.Errorf("unexpected sender swap configuration")
	}
	dir := filepath.Join(os.Getenv("RUNNER_TEMP"), "nexus-history-tls")
	binary := "sender"
	if impl == cluster.Go {
		binary = "sender-go"
	}
	log, err := os.Create(filepath.Join(dir, "sender-"+impl+".log"))
	if err != nil {
		return err
	}
	defer log.Close()
	cmd := exec.CommandContext(ctx, filepath.Join(dir, binary), "--allow-no-auth", "start", "--service", "history")
	cmd.Stdout, cmd.Stderr = log, log
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"),
		"DB=postgres12", "POSTGRES_SEEDS=127.0.0.1", "DB_PORT=15432", "NUM_HISTORY_SHARDS=4",
		"POSTGRES_USER=" + os.Getenv("SQL_USER"), "POSTGRES_PWD=" + os.Getenv("SQL_PASSWORD"),
		"DBNAME=" + os.Getenv("DBNAME") + "_sender", "VISIBILITY_DBNAME=" + os.Getenv("VISIBILITY_DBNAME") + "_sender",
		"BIND_ON_IP=127.0.0.2", "TEMPORAL_BROADCAST_ADDRESS=127.0.0.2",
		"DYNAMIC_CONFIG_FILE_PATH=" + dir + "/sender.yaml", "SSL_CERT_FILE=" + dir + "/roots.pem",
		"RESPONSE_FILE=" + dir + "/responses",
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	s.cmd, s.impl = cmd, impl
	return eventually(ctx, 15*time.Second, func() error { return s.check(ctx) })
}

func (s *senderHistory) stop() error {
	if s.cmd == nil {
		return nil
	}
	cmd := s.cmd
	s.cmd = nil
	err := cmd.Process.Signal(syscall.SIGTERM)
	timer := time.AfterFunc(20*time.Second, func() { _ = cmd.Process.Kill() })
	defer timer.Stop()
	if waitErr := cmd.Wait(); waitErr != nil {
		return fmt.Errorf("reap %s sender History: %w", s.impl, waitErr)
	}
	return err
}

func (a *automaticCallback) replaceSender(ctx context.Context, env *Env) error {
	s := a.history
	if err := s.check(ctx); err != nil {
		return err
	}
	before, err := a.stored(ctx, 1)
	if err != nil {
		return err
	}
	due, old, pid := a.due, s.impl, s.cmd.Process.Pid
	next := cluster.Go
	if old == cluster.Go {
		next = cluster.Rust
	}
	if err := s.stop(); err != nil {
		return err
	}
	stopped, err := a.stored(ctx, 1)
	if err != nil || !proto.Equal(before, stopped) || !time.Now().Before(due) {
		return fmt.Errorf("backoff changed or elapsed while sender stopped: %v", err)
	}
	if err := s.launch(ctx, next); err != nil {
		return err
	}
	if err := a.observe(ctx, enums.CALLBACK_STATE_BACKING_OFF, 1); err != nil {
		return fmt.Errorf("inherited backoff: %w", err)
	}
	after, err := a.stored(ctx, 1)
	if err != nil || !proto.Equal(before, after) || !due.Equal(a.due) || !time.Now().Before(due) ||
		pid == s.cmd.Process.Pid || env.Cluster.PIDs()["history"] != 0 {
		return fmt.Errorf("sender replacement lost backoff or target outage: %v", err)
	}
	if err := a.responses(false); err != nil {
		return err
	}
	if err := a.op.unchanged(ctx); err != nil {
		return err
	}
	fmt.Printf("Sender takeover %s->%s pid=%d->%d due=%d inherited=%d sql=equal target=stopped\n",
		old, next, pid, s.cmd.Process.Pid, due.UnixNano(), a.due.UnixNano())
	return nil
}

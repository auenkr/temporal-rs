package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

type stickyBinding struct {
	queue   string
	timeout time.Duration
	started int64
}

func readStickyBinding(ctx context.Context, run, phase string) (stickyBinding, error) {
	key, err := uuid.Parse(run)
	if err != nil {
		return stickyBinding{}, err
	}
	db := os.Getenv("DBNAME")
	if db != "temporal_gateway_poll_"+os.Getenv("HISTORY_IMPL")+"_"+os.Getenv("FRONTEND_IMPL") {
		return stickyBinding{}, errors.New("unexpected gateway database")
	}
	query := fmt.Sprintf("SELECT encode(data,'hex') FROM executions WHERE run_id=decode('%x','hex')", key[:])
	cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", os.Getenv("SQL_USER"), "-d", db, "-c", query)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stderr = os.Stderr
	raw, err := cmd.Output()
	if err != nil {
		return stickyBinding{}, err
	}
	data, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil || len(data) == 0 {
		return stickyBinding{}, fmt.Errorf("missing or invalid execution row for %s", run)
	}
	var info persistence.WorkflowExecutionInfo
	if err := proto.Unmarshal(data, &info); err != nil {
		return stickyBinding{}, err
	}
	binding := stickyBinding{info.StickyTaskQueue, info.StickyScheduleToStartTimeout.AsDuration(), info.LastCompletedWorkflowTaskStartedEventId}
	fmt.Printf("gateway-binding phase=%s run=%s queue=%q timeout=%s present=%t started=%d\n", phase, run, binding.queue, binding.timeout, info.StickyScheduleToStartTimeout != nil, binding.started)
	if binding.queue == "" && info.StickyScheduleToStartTimeout != nil {
		return binding, errors.New("sticky timeout retained without queue")
	}
	return binding, nil
}

func checkStickyRow(ctx context.Context, run, phase string, before stickyBinding) error {
	got, err := readStickyBinding(ctx, run, phase)
	if err != nil {
		return err
	}
	if got.queue != "" || got.started != before.started {
		return fmt.Errorf("unexpected persisted state at %s: %+v", phase, got)
	}
	return nil
}

func verifyStickyCleanup(ctx context.Context, services *cluster.Cluster, run string, before stickyBinding, routes chan string, normal string, ready func() error) error {
	var mismatch error
	check := func(phase, want string) {
		select {
		case got := <-routes:
			fmt.Printf("gateway-route phase=%s run=%s queue=%q expected=%q\n", phase, run, got, want)
			if got != want {
				mismatch = errors.Join(mismatch, fmt.Errorf("wrong queue at %s", phase))
			}
		default:
			mismatch = errors.Join(mismatch, fmt.Errorf("no query poll at %s", phase))
		}
	}
	check("held", before.queue)
	check("sdk", normal)
	check("http", normal)
	old := services.PIDs()
	next := cluster.Rust
	if os.Getenv("HISTORY_IMPL") == cluster.Rust {
		next = cluster.Go
	}
	if err := services.StopService("history"); err != nil {
		return err
	}
	mismatch = errors.Join(mismatch, checkStickyRow(ctx, run, "stopped", before))
	if err := services.StartStoppedHistory(ctx, next); err != nil {
		return err
	}
	now := services.PIDs()
	if now["history"] == old["history"] || now["frontend"] != old["frontend"] || now["matching"] != old["matching"] || now["worker"] != 0 {
		return errors.New("unexpected process change during sticky takeover")
	}
	if err := ready(); err != nil {
		return err
	}
	check("successor", normal)
	return errors.Join(mismatch, checkStickyRow(ctx, run, "reloaded", before))
}

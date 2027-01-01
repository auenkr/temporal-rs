package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// Keep the same blocked task across stream reconnects. The relay drops event
// 3 from the stream and returns a successful empty terminal page once.
type rawTerminal struct {
	reverse  *rawProcess
	process  *rawProcess
	report   func(rawReport)
	dropped  atomic.Bool
	source   *restoreCluster
	pending  chan rawRetry
	blocked  atomic.Int64
	attempts atomic.Int32
	released atomic.Bool
	unsafe   atomic.Bool
	covered  atomic.Int64
}

func (p *rawTerminal) observe(ack int64) {
	if p.report != nil {
		p.report(rawReport{Kind: "ack", ID: ack})
	}
	if id := p.blocked.Load(); id > 0 && ack > id {
		if !p.released.Load() {
			p.unsafe.Store(true)
		}
		p.covered.Store(ack)
	}
}

func (p *rawTerminal) resend(ctx context.Context, req *adminservice.GetWorkflowExecutionRawHistoryV2Request, page *adminservice.GetWorkflowExecutionRawHistoryV2Response) error {
	var batch historypb.History
	if p.blocked.Load() <= 0 || page.VersionHistory == nil || proto.Unmarshal(page.HistoryBatches[0].Data, &batch) != nil || len(batch.Events) != 1 || batch.Events[0].EventId != 3 {
		return fmt.Errorf("expected blocked task and event 3 for raw resend")
	}
	if p.report != nil {
		p.report(rawReport{Kind: "attempt"})
	}
	if p.attempts.Add(1) == 1 {
		page.HistoryBatches, page.HistoryNodeIds, page.NextPageToken = nil, nil, nil
		fmt.Printf("raw terminal blocked=%d empty resend (2,4)\n", p.blocked.Load())
		return nil
	}
	if p.released.Load() {
		return nil
	}
	conn, err := grpc.NewClient("127.0.0.1:8234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	state, err := historyservice.NewHistoryServiceClient(conn).GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: req.NamespaceId, Execution: req.Execution})
	if err != nil {
		return err
	}
	histories := state.GetVersionHistories().GetHistories()
	if !proto.Equal(state.Execution, req.Execution) || state.NextEventId != 3 || len(histories) != 1 || len(histories[0].Items) != 1 || histories[0].Items[0].EventId != 2 || p.unsafe.Load() {
		p.unsafe.Store(true)
		if p.report != nil {
			p.report(rawReport{Kind: "unsafe"})
		}
		return fmt.Errorf("early terminal advanced standby next=%d histories=%v ack=%d", state.NextEventId, histories, p.covered.Load())
	}
	fmt.Printf("raw terminal retry next=3 version tip=2 blocked=%d\n", p.blocked.Load())
	if p.pending != nil {
		retry := rawRetry{ctx.Done(), make(chan struct{}), req, page}
		select {
		case p.pending <- retry:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-retry.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	p.released.Store(true)
	if p.report != nil {
		p.report(rawReport{Kind: "released"})
	}
	return nil
}

type rawRetry struct {
	done    <-chan struct{}
	release chan struct{}
	request *adminservice.GetWorkflowExecutionRawHistoryV2Request
	page    *adminservice.GetWorkflowExecutionRawHistoryV2Response
}

func (p *rawTerminal) restart(ctx context.Context, peer *restoreCluster) error {
	owners := []string{"go", "go", "go"}
	sources := []string{"go", "go", "go"}
	if os.Getenv("RESTORE_RUST_PEERS") == "receiver" {
		owners = []string{"rust", "go", "rust"}
		sources = []string{"go", "rust", "go"}
		if os.Getenv("RAW_BOOTSTRAP_RUST_RECEIVER") == "true" {
			owners = append(owners, "go")
			sources = append(sources, "rust")
		}
	}
	var previous int64
	for i, owner := range owners {
		var retry rawRetry
		select {
		case retry = <-p.pending:
		case <-time.After(90 * time.Second):
			return fmt.Errorf("no blocked resend on owner %d (%s)", i, owner)
		case <-ctx.Done():
			return ctx.Err()
		}
		if r := p.reverse; r != nil {
			initial := r.ack.Load()
			if err := awaitRestore(ctx, "fresh reverse acknowledgement", func(context.Context) error {
				if os.Getenv("RAW_MULTI_READY") == "true" {
					for slot, pair := range rawPairs(true) {
						live := r.lane(slot + 1).live.Load()
						if live == nil || live.ack.Load() <= 0 {
							return fmt.Errorf("no live reverse acknowledgement for %v", pair)
						}
					}
					fmt.Printf("reverse owner=%d observed pairs=%v\n", i, rawPairs(true))
				}
				if r.ack.Load() <= 0 {
					return fmt.Errorf("no reverse acknowledgement on relay pid=%d", r.cmd.Process.Pid)
				}
				return nil
			}); err != nil {
				return err
			}
			fmt.Printf("reverse readiness owner=%d pid=%d atRetry=%d fresh=%d\n", i, r.cmd.Process.Pid, initial, r.ack.Load())
			if i == 0 && os.Getenv("RAW_READINESS") == "true" {
				r.prior = r.live.Load()
			}
		}
		epoch, cursor, err := rawCheckpoint(ctx)
		if err != nil || cursor <= 0 || cursor < previous || cursor > p.blocked.Load() || p.unsafe.Load() {
			return fmt.Errorf("owner %d persisted=%d previous=%d blocked=%d unsafe=%t: %v", i, cursor, previous, p.blocked.Load(), p.unsafe.Load(), err)
		}
		previous = cursor
		fmt.Printf("raw terminal owner=%d impl=%s persisted=%d blocked=%d\n", i, owner, cursor, p.blocked.Load())
		if i == len(owners)-1 {
			if p.process != nil {
				_, err := p.process.input.Write([]byte{1})
				return err
			}
			close(retry.release)
			return nil
		}
		joint := os.Getenv("RAW_JOINT_RESTART") == "true"
		if joint {
			if p.source == nil {
				return fmt.Errorf("joint restart requires isolated source")
			}
			if _, err := stopRawHistory(peer, owner); err != nil {
				return err
			}
			select {
			case <-retry.done:
			case <-time.After(10 * time.Second):
				return fmt.Errorf("receiver RPC still live before source crash %d", i)
			}
		}
		if p.source != nil {
			previous, err = p.restartSource(ctx, retry, sources[i], sources[i+1], epoch, cursor)
			if err != nil {
				return err
			}
		}
		if joint {
			if _, err := startRawHistory(ctx, peer, owners[i+1], fmt.Sprintf("raw-restart-%d", i)); err != nil {
				return err
			}
			continue
		}
		if err := replacePromotedHistory(ctx, peer, owner, owners[i+1], fmt.Sprintf("raw-restart-%d", i)); err != nil {
			return err
		}
		select {
		case <-retry.done:
		case <-time.After(10 * time.Second):
			return fmt.Errorf("old resend remained live after crash %d", i)
		}
	}
	return fmt.Errorf("missing final owner")
}

func stopRawHistory(cell *restoreCluster, from string) (int, error) {
	old := cell.peers[0]
	if _, err := verifiedExecutable(old.Process.Pid, from); err != nil {
		return 0, err
	}
	if err := old.Process.Kill(); err != nil {
		return 0, err
	}
	if old.Wait() == nil || old.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		return 0, fmt.Errorf("unexpected %s exit %v", cell.name, old.ProcessState)
	}
	cell.peers[0] = nil
	fmt.Printf("raw exited %s impl=%s pid=%d SIGKILL\n", cell.name, from, old.Process.Pid)
	return old.Process.Pid, nil
}

func startRawHistory(ctx context.Context, cell *restoreCluster, to, label string) (int, error) {
	if cell.peers[0] != nil {
		return 0, fmt.Errorf("%s History still owned", cell.name)
	}
	cmd, err := cell.launch(ctx, os.Getenv(strings.ToUpper(to)+"_SERVER"), label, "history")
	if err != nil {
		return 0, err
	}
	cell.peers[0] = cmd
	if _, err := verifiedExecutable(cmd.Process.Pid, to); err != nil {
		return 0, err
	}
	fmt.Printf("raw started %s impl=%s pid=%d\n", cell.name, to, cmd.Process.Pid)
	return cmd.Process.Pid, nil
}

// Probe the replacement directly through the active Frontend. Never release
// the old RPC's cached page to the receiver after the source has changed.
func (p *rawTerminal) restartSource(ctx context.Context, retry rawRetry, from, to string, epoch, cursor int64) (int64, error) {
	active := p.source
	oldPID, err := stopRawHistory(active, from)
	if err != nil {
		return 0, err
	}
	if p.process != nil {
		if err := p.process.stop(); err != nil {
			return 0, err
		}
	}
	if p.reverse != nil {
		if err := p.reverse.stop(); err != nil {
			return 0, err
		}
	}
	offlineEpoch, offline, err := rawCheckpoint(ctx)
	if err != nil || offlineEpoch != epoch || offline < cursor || offline > p.blocked.Load() || p.unsafe.Load() {
		return 0, fmt.Errorf("source offline epoch=%d cursor=%d blocked=%d: %v", offlineEpoch, offline, p.blocked.Load(), err)
	}
	fmt.Printf("raw offline epoch=%d cursor=%d blocked=%d\n", offlineEpoch, offline, p.blocked.Load())
	if p.process != nil {
		if err := p.startRelay(ctx); err != nil {
			return 0, err
		}
	}
	newPID, err := startRawHistory(ctx, active, to, fmt.Sprintf("raw-source-%d", epoch))
	if err != nil {
		return 0, err
	}
	client := adminservice.NewAdminServiceClient(active.conn)
	var page *adminservice.GetWorkflowExecutionRawHistoryV2Response
	if err := awaitRestore(ctx, "replacement source raw read", func(call context.Context) error {
		var readErr error
		page, readErr = client.GetWorkflowExecutionRawHistoryV2(call, retry.request)
		return readErr
	}); err != nil {
		return 0, err
	}
	if !proto.Equal(page, retry.page) {
		return 0, fmt.Errorf("replacement source changed raw event 3 page: %v vs %v", page, retry.page)
	}
	newEpoch, next, err := rawCheckpoint(ctx)
	if err != nil || newEpoch <= epoch || next < offline || next > p.blocked.Load() || p.unsafe.Load() {
		return 0, fmt.Errorf("replacement epoch=%d cursor=%d offline=%d blocked=%d: %v", newEpoch, next, offline, p.blocked.Load(), err)
	}
	fmt.Printf("raw source %s->%s pid=%d->%d epoch=%d->%d cursor=%d offline=%d reopened=%d blocked=%d\n", from, to, oldPID, newPID, epoch, newEpoch, cursor, offline, next, p.blocked.Load())
	return next, nil
}

func rawCheckpoint(ctx context.Context) (int64, int64, error) {
	if os.Getenv("RAW_TIERED") != "true" {
		return pollCheckpoint(ctx)
	}
	epoch, scopes, err := replicationReaderScopes(ctx)
	if err != nil {
		return 0, 0, err
	}
	ids, err := tieredPositions(scopes)
	return epoch, ids[0], err
}

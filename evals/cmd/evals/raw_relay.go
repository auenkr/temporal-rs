package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// Inputs after bind are release bytes only. Reports go out on fd 3,
// separate from ordinary logs. Neither a task nor a cursor crosses back in.
type rawReport struct {
	High    int64
	Low     int64
	Shard   int
	Stream  int32
	Run     string
	Kind    string
	Address string
	ID      int64
	Request []byte
	Page    []byte
}

func runRawRelay(args []string) error {
	if len(args) != 2 || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("RAW_RELAY_RESTART") != "true" {
		return fmt.Errorf("raw relay requires isolated Actions fixture")
	}
	address, err := net.ResolveTCPAddr("tcp4", args[0])
	if err != nil || !address.IP.IsLoopback() {
		return fmt.Errorf("expected loopback relay address")
	}
	listener, err := net.ListenTCP("tcp4", address)
	if err != nil {
		return err
	}
	upstream := "127.0.0.1:7233"
	if args[1] == "reverse" {
		upstream = "127.0.0.1:8233"
	}
	conn, err := grpc.NewClient(upstream, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	out := json.NewEncoder(os.NewFile(3, "observations"))
	var mu sync.Mutex
	report := func(event rawReport) {
		mu.Lock()
		defer mu.Unlock()
		if err := out.Encode(event); err != nil {
			fatal(err)
		}
	}
	p := &rawTerminal{pending: make(chan rawRetry), report: report}
	relay := &gapRelay{source: conn, terminal: p}
	releaseEvent := make(chan struct{})
	rootRelease := make(chan struct{})
	midRelease := make(chan struct{})
	if args[1] == "reverse" {
		relay = &gapRelay{source: conn, release: releaseEvent, rootRelease: rootRelease, midRelease: midRelease, reverseReport: report}
	}
	server := grpc.NewServer(grpc.UnknownServiceHandler(relay.forward))
	go func() {
		var release [1]byte
		if _, err := io.ReadFull(os.Stdin, release[:]); err != nil || release[0] != 1 {
			return
		}
		close(releaseEvent)
		if os.Getenv("RAW_TAIL_FIRST") == "true" && args[1] == "reverse" {
			if os.Getenv("RAW_SWAP_RECEIVER") == "true" {
				for {
					if _, err := io.ReadFull(os.Stdin, release[:]); err != nil {
						return
					}
					switch release[0] {
					case 2:
						close(rootRelease)
					case 3:
						close(midRelease)
					case 4:
						relay.middleRestored.Store(true)
					case 6, 7:
						relay.probeOpen[release[0]-6].Store(true)
					case 8:
						relay.ancestryOpen.Store(true)
					case 5:
						relay.replaced.Store(true)
						report(rawReport{Kind: "swap-ready", Stream: relay.streams.Load()})
					}
				}
			}
			restore := func() bool {
				if _, err := io.ReadFull(os.Stdin, release[:]); err != nil || release[0] != 4 {
					return false
				}
				relay.middleRestored.Store(true)
				return true
			}
			outage := os.Getenv("RAW_MIDDLE_OUTAGE") == "true"
			early := os.Getenv("RAW_BOOTSTRAP_RUST_RECEIVER") == "true"
			if outage && early && !restore() {
				return
			}
			if _, err := io.ReadFull(os.Stdin, release[:]); err == nil && release[0] == 2 {
				close(rootRelease)
				if os.Getenv("RAW_THREE_RUNS") == "true" {
					if _, err := io.ReadFull(os.Stdin, release[:]); err == nil && release[0] == 3 {
						close(midRelease)
						if outage && !early {
							restore()
						}
					}
				}
			}
		}
	}()
	if args[1] == "reverse" {
		report(rawReport{Kind: "ready", Address: listener.Addr().String()})
		return server.Serve(listener)
	}
	go func() {
		for retry := range p.pending {
			request, err := proto.Marshal(retry.request)
			if err != nil {
				fatal(err)
			}
			page, err := proto.Marshal(retry.page)
			if err != nil {
				fatal(err)
			}
			report(rawReport{Kind: "retry", ID: p.blocked.Load(), Request: request, Page: page})
			select {
			case <-retry.done:
				report(rawReport{Kind: "cancel"})
			case <-releaseEvent:
				close(retry.release)
				return
			}
		}
	}()
	report(rawReport{Kind: "ready", Address: listener.Addr().String()})
	return server.Serve(listener)
}

type reverseLane struct {
	live atomic.Pointer[reverseStream]
	run  atomic.Pointer[string]
	ack  atomic.Int64
	task atomic.Int64
}

func (r *rawProcess) lane(shard int) *reverseLane {
	if shard == 1 {
		return &r.reverseLane
	}
	return &r.other[shard-2]
}

// The controller observes all generations, including acknowledgements sent
// before the replacement has rediscovered the blocked task.
type rawProcess struct {
	reverseLane
	bootstrap *rawBootstrap
	probes    []*rawBootstrap
	probeIDs  sync.Map
	probeHits sync.Map
	probeRead sync.Map
	ownerMark string
	missing   atomic.Int32
	missRun   atomic.Pointer[string]
	proof     atomic.Pointer[string]
	firstWave int64
	released  [3]int64
	senderPID int
	sender    string
	captured  atomic.Pointer[[]byte]
	tailState atomic.Pointer[[]byte]
	midState  atomic.Pointer[[]byte]
	failed    atomic.Pointer[rawReport]
	recovered atomic.Pointer[rawReport]
	tailID    atomic.Int64
	maxLow    atomic.Int64
	swapReady atomic.Bool
	cutoff    int32
	redeliver sync.Map
	other     [3]reverseLane
	targets   [4]int64
	prior     *reverseStream
	reverse   bool
	cmd       *exec.Cmd
	input     io.WriteCloser
	drained   chan struct{}
	address   string
}

func (p *rawTerminal) startRelay(ctx context.Context) error {
	if p.reverse != nil {
		if err := p.reverse.start(ctx, p); err != nil {
			return err
		}
	}
	return p.process.start(ctx, p)
}

func (r *rawProcess) start(ctx context.Context, p *rawTerminal) error {
	if r.cmd != nil {
		return fmt.Errorf("relay still running")
	}
	read, write, err := os.Pipe()
	if err != nil {
		return err
	}
	defer write.Close()
	direction := "forward"
	if r.reverse {
		direction = "reverse"
	}
	for shard := 1; shard <= 4; shard++ {
		lane := r.lane(shard)
		lane.ack.Store(0)
		lane.task.Store(0)
		lane.run.Store(nil)
	}
	cmd := exec.CommandContext(ctx, os.Args[0], "raw-relay", r.address, direction)
	cmd.Stdout, cmd.Stderr, cmd.ExtraFiles = os.Stdout, os.Stderr, []*os.File{write}
	r.input, err = cmd.StdinPipe()
	if err != nil {
		read.Close()
		return err
	}
	if err := cmd.Start(); err != nil {
		read.Close()
		return err
	}
	write.Close()
	r.cmd, r.drained = cmd, make(chan struct{})
	decoder := json.NewDecoder(read)
	var ready rawReport
	if err := decoder.Decode(&ready); err != nil || ready.Kind != "ready" || (r.address != "127.0.0.1:0" && r.address != ready.Address) {
		read.Close()
		close(r.drained)
		return fmt.Errorf("relay failed to bind %s: %v", r.address, err)
	}
	r.address = ready.Address
	fmt.Printf("fresh raw relay direction=%s pid=%d address=%s\n", direction, cmd.Process.Pid, r.address)
	go func() {
		defer close(r.drained)
		for shard := 1; shard <= 4; shard++ {
			defer r.lane(shard).live.Store(nil)
		}
		defer read.Close()
		var done chan struct{}
		var latest [5]int32
		for {
			var event rawReport
			if err := decoder.Decode(&event); err != nil {
				if err != io.EOF {
					p.unsafe.Store(true)
				}
				return
			}
			var lane *reverseLane
			if event.Shard >= 1 && event.Shard <= 4 {
				lane = r.lane(event.Shard)
			}
			switch event.Kind {
			case "reverse-open":
				if lowBlockCount() == 64 && event.Shard == 1 {
					fmt.Printf("LOW profile open stream=%d ms=%d\n", event.Stream, time.Now().UnixMilli())
				}
				if event.Stream > latest[event.Shard] {
					latest[event.Shard] = event.Stream
					lane.ack.Store(0)
					lane.live.Store(&reverseStream{id: event.Stream})
				}
			case "reverse-close":
				if lowBlockCount() == 64 && event.Shard == 1 {
					fmt.Printf("LOW profile close stream=%d ms=%d\n", event.Stream, time.Now().UnixMilli())
				}
				if event.Stream == latest[event.Shard] {
					lane.live.Store(nil)
					lane.ack.Store(0)
				}
			case "reverse-ack":
				if event.Shard == 1 && event.Low > r.maxLow.Load() {
					r.maxLow.Store(event.Low)
				}
				if current := lane.live.Load(); current != nil && current.id == event.Stream {
					current.positions.Store(&[2]int64{event.High, event.Low})
					current.ack.Store(event.ID)
					lane.ack.Store(event.ID)
				}
			case "swap-ready":
				r.cutoff = event.Stream
				r.redeliver.Clear()
				r.failed.Store(nil)
				r.swapReady.Store(true)
			case "replacement-task":
				if event.Stream > r.cutoff {
					r.redeliver.Store(event.ID, &event)
				}
			case "middle-unavailable":
				r.failed.Store(&event)
			case "missing-history":
				r.missRun.CompareAndSwap(nil, &event.Run)
				if event.Run != *r.missRun.Load() || (event.ID == 0) != (os.Getenv("RAW_SWAP_TO_RUST") == "true") {
					p.unsafe.Store(true)
				}
				r.missing.Add(1)
			case "ancestry-read":
				r.proof.Store(&event.Run)
			case "probe-unavailable":
				r.probeHits.Store(event.Run, event.ID)
			case "middle-restored":
				r.recovered.Store(&event)
			case "middle-state":
				r.midState.CompareAndSwap(nil, &event.Page)
			case "tail-state":
				r.tailID.Store(event.ID)
				r.tailState.CompareAndSwap(nil, &event.Page)
			case "snapshot":
				r.captured.CompareAndSwap(nil, &event.Page)
			case "probe-read":
				r.probeRead.Store(event.Run, event.ID)
			case "probe-delay-end":
				fmt.Printf("LOW profile delay-end run=%s ms=%d\n", event.Run, event.ID)
			case "probe-low":
				if lowBlockCount() == 64 {
					fmt.Printf("LOW profile frame run=%s ms=%d\n", event.Run, time.Now().UnixMilli())
				}
				if prior, loaded := r.probeIDs.LoadOrStore(event.Run, &event); loaded && prior.(*rawReport).ID != event.ID {
					p.unsafe.Store(true)
				}
			case "reverse-task":
				lane.run.CompareAndSwap(nil, &event.Run)
				lane.task.CompareAndSwap(0, event.ID)
			case "ack":
				p.observe(event.ID)
			case "blocked":
				if !p.blocked.CompareAndSwap(0, event.ID) && p.blocked.Load() != event.ID {
					p.unsafe.Store(true)
				}
			case "drop":
				p.dropped.Store(true)
			case "attempt":
				p.attempts.Add(1)
			case "retry":
				req := new(adminservice.GetWorkflowExecutionRawHistoryV2Request)
				page := new(adminservice.GetWorkflowExecutionRawHistoryV2Response)
				if done != nil || event.ID != p.blocked.Load() || proto.Unmarshal(event.Request, req) != nil || proto.Unmarshal(event.Page, page) != nil {
					p.unsafe.Store(true)
					return
				}
				done = make(chan struct{})
				select {
				case p.pending <- rawRetry{done, nil, req, page}:
				case <-ctx.Done():
					return
				}
			case "cancel":
				close(done)
				done = nil
			case "released":
				p.released.Store(true)
			case "unsafe":
				p.unsafe.Store(true)
			}
		}
	}()
	return nil
}

func (r *rawProcess) stop() error {
	if r.cmd == nil {
		return nil
	}
	cmd := r.cmd
	if err := cmd.Process.Kill(); err != nil {
		return err
	}
	if cmd.Wait() == nil || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		return fmt.Errorf("unexpected relay exit %v", cmd.ProcessState)
	}
	select {
	case <-r.drained:
	case <-time.After(5 * time.Second):
		return fmt.Errorf("relay observations did not drain")
	}
	r.cmd = nil
	fmt.Printf("raw exited relay pid=%d SIGKILL\n", cmd.Process.Pid)
	return nil
}

// A forward repair can finish before the failback termination has travelled
// in reverse. Record the first observation separately from eventual readiness.
func (r *rawProcess) verifyReverse(ctx context.Context, standby *restoreCluster) error {
	if len(standby.reverse.checks) != 1 {
		return fmt.Errorf("expected one reverse history comparison")
	}
	fmt.Printf("reverse at failback pid=%d task=%d ack=%d\n", r.cmd.Process.Pid, r.task.Load(), r.ack.Load())
	if os.Getenv("RAW_READINESS") == "true" {
		return r.checkReconnect(ctx, standby)
	}
	client := adminservice.NewAdminServiceClient(standby.conn)
	if err := awaitRestore(ctx, "reverse termination acknowledged and persisted", func(call context.Context) error {
		id, ack := r.task.Load(), r.ack.Load()
		if id <= 0 || ack <= id {
			return fmt.Errorf("waiting for reverse termination task=%d ack=%d", id, ack)
		}
		shard, err := client.GetShard(call, &adminservice.GetShardRequest{ShardId: 1})
		if err != nil {
			return err
		}
		scopes := shard.GetShardInfo().GetQueueStates()[3].GetReaderStates()[1<<32|1].GetScopes()
		if len(scopes) != 1 || scopes[0].GetRange().GetInclusiveMin().GetTaskId() <= id {
			return fmt.Errorf("reverse reader has not covered %d", id)
		}
		standby.reverse.firstID.Store(id)
		fmt.Printf("reverse covered pid=%d task=%d ack=%d persisted=%d\n", r.cmd.Process.Pid, id, ack, scopes[0].GetRange().GetInclusiveMin().GetTaskId())
		return nil
	}); err != nil {
		return err
	}
	return standby.reverse.checks[0]()
}

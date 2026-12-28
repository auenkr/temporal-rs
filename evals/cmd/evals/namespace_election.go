package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"
)

type electionPolls struct {
	sync.Mutex
	pids []int
}

func (polls *electionPolls) listen(source *grpc.ClientConn) (string, func(), error) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	relay := gapRelay{source: source}
	pattern := regexp.MustCompile(`pid=([0-9]+),`)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(service any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		if method == admin.AdminService_GetNamespaceReplicationMessages_FullMethodName {
			client, _ := peer.FromContext(stream.Context())
			output, err := exec.CommandContext(stream.Context(), "ss", "-Htnp", "src", client.Addr.String(), "dst", listener.Addr().String()).Output()
			match := pattern.FindSubmatch(output)
			pid := 0
			if err == nil && len(match) == 2 {
				pid, _ = strconv.Atoi(string(match[1]))
			}
			polls.Lock()
			polls.pids = append(polls.pids, pid)
			polls.Unlock()
			fmt.Printf("namespace poll pid=%d peer=%s err=%v\n", pid, client.Addr, err)
		}
		return relay.forward(service, stream)
	}))
	go func() { _ = server.Serve(listener) }()
	return listener.Addr().String(), server.Stop, nil
}

func (polls *electionPolls) snapshot() []int {
	polls.Lock()
	defer polls.Unlock()
	return append([]int(nil), polls.pids...)
}

func (p replicationPair) workerRing(ctx context.Context, count int) (int, error) {
	var owner int
	err := awaitRestore(ctx, fmt.Sprintf("standby ring size %d", count), func(ctx context.Context) error {
		info, err := admin.NewAdminServiceClient(p.standby.conn).DescribeCluster(ctx, &admin.DescribeClusterRequest{})
		if err != nil {
			return err
		}
		for _, ring := range info.GetMembershipInfo().GetRings() {
			if ring.Role != "worker" || len(ring.Members) != count {
				continue
			}
			var nearest uint32
			owner = 0
			for _, member := range ring.Members {
				address := member.Identity
				_, port, err := net.SplitHostPort(address)
				if err != nil || (port != "8239" && port != "8249") {
					return fmt.Errorf("unexpected Worker %s", address)
				}
				for replica := 0; replica < 100; replica++ {
					distance := farm.Fingerprint32([]byte(address+strconv.Itoa(replica))) - farm.Fingerprint32([]byte(p.active.name))
					if owner == 0 || distance < nearest {
						owner, _ = strconv.Atoi(port)
						nearest = distance
					}
				}
			}
			fmt.Printf("members=%v expected owner port=%d\n", ring.Members, owner)
			return nil
		}
		return fmt.Errorf("Worker ring not converged: %v", info.GetMembershipInfo())
	})
	return owner, err
}

func (p replicationPair) electWorker(ctx context.Context, first string, polls *electionPolls) (err error) {
	other := map[string]string{"go": "rust", "rust": "go"}[first]
	binaries := map[string]string{"go": os.Getenv("GO_SERVER"), "rust": os.Getenv("RUST_SERVER")}
	workers := map[int]*exec.Cmd{}
	defer func() {
		for _, worker := range workers {
			err = errors.Join(err, stopRestoreServer(worker))
		}
	}()
	for port, impl := range map[int]string{8239: first, 8249: other} {
		cluster := *p.standby.restoreCluster
		cluster.env = append(append([]string{}, cluster.env...), fmt.Sprintf("WORKER_GRPC_PORT=%d", port), fmt.Sprintf("WORKER_MEMBERSHIP_PORT=%d", port-300))
		worker, err := cluster.launch(ctx, binaries[impl], "worker-"+impl, "worker")
		if err != nil {
			return err
		}
		workers[port] = worker
		fmt.Printf("standby %s port=%d pid=%d\n", impl, port, worker.Process.Pid)
	}
	probe := deadLetterProbe{replicationPair: p}
	for _, size := range []int{2, 1} {
		port, err := p.workerRing(ctx, size)
		if err != nil {
			return err
		}
		worker := workers[port]
		if worker == nil {
			return fmt.Errorf("unexpected owner port %d", port)
		}
		time.Sleep(8 * time.Second)
		start := len(polls.snapshot())
		name := "election-" + uuid.NewString()
		if err := p.register(ctx, name, "election"); err != nil {
			return err
		}
		record, err := p.same(ctx, name, "elected owner applied create", 1)
		if err != nil || !record.IsGlobalNamespace {
			return fmt.Errorf("global namespace not replicated: %v", err)
		}
		if err := probe.sourceCommitted(ctx, name); err != nil {
			return err
		}
		time.Sleep(5 * time.Second)
		if current, err := p.workerRing(ctx, size); err != nil || current != port {
			return fmt.Errorf("ring changed: %d vs %d: %v", current, port, err)
		}
		window := polls.snapshot()[start:]
		if len(window) < 4 {
			return fmt.Errorf("insufficient polls: %v", window)
		}
		for _, pid := range window {
			if pid != worker.Process.Pid {
				return fmt.Errorf("expected only pid %d, saw %v", worker.Process.Pid, window)
			}
		}
		delete(workers, port)
		if err := stopRestoreServer(worker); err != nil {
			return err
		}
		cursor, err := p.persistedCursor(ctx)
		if err != nil || cursor != int64(2-size) {
			return fmt.Errorf("unexpected durable ACK %d: %v", cursor, err)
		}
		fmt.Printf("ring=%d sole poller=%d polls=%d stopped ACK=%d\n", size, worker.Process.Pid, len(window), cursor)
	}
	return p.checkSourceCleanup(ctx, first, 1, func(cluster *workerCluster, impl string) error {
		worker, err := cluster.launch(ctx, binaries[impl], "worker-"+impl, "worker")
		cluster.worker = worker
		return err
	})
}

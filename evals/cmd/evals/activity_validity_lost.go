package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"

	"github.com/google/uuid"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const lostPickupMessage = "fixture suppressed committed pickup response"

type pickupEvidence struct {
	id      string
	reply   *hs.RecordActivityTaskStartedResponse
	rows    string
	attempt string
}

type pickupRelay struct {
	hs.UnimplementedHistoryServiceServer
	owner    hs.HistoryServiceClient
	run      uuid.UUID
	calls    atomic.Int32
	evidence chan pickupEvidence
}

// Include the tuple's creating transaction so an identical LastAttempt rewrite
// is distinguishable from a replay that updates only execution bookkeeping.
func attemptTuple(ctx context.Context, run uuid.UUID) (string, error) {
	query := fmt.Sprintf(`SELECT xmin::text,encode(data,'hex') FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND chasm_path=convert_to('LastAttempt','UTF8')`, run[:])
	cmd := exec.CommandContext(ctx, "psql", "-X", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", "global_standby", "-Atc", query)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	out, err := cmd.Output()
	if err != nil || len(strings.Fields(string(out))) != 1 || !strings.Contains(string(out), "|") {
		return "", fmt.Errorf("expected one durable attempt: %v", err)
	}
	return string(out), nil
}

func (p *pickupRelay) RecordActivityTaskStarted(ctx context.Context, req *hs.RecordActivityTaskStartedRequest) (*hs.RecordActivityTaskStartedResponse, error) {
	p.calls.Add(1)
	reply, err := p.owner.RecordActivityTaskStarted(ctx, req)
	if err != nil {
		return nil, err
	}
	rows, err := standaloneRows(ctx, "global_standby", p.run)
	if err != nil {
		return nil, err
	}
	attempt, err := attemptTuple(ctx, p.run)
	if err != nil {
		return nil, err
	}
	p.evidence <- pickupEvidence{req.RequestId, reply, rows, attempt}
	return nil, status.Error(codes.Unavailable, lostPickupMessage)
}

func (p *pickupRelay) open() (hs.HistoryServiceClient, func(), error) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("VALIDITY_SWAP") != "true" {
		return nil, nil, fmt.Errorf("lost pickup requires isolated Actions swap")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	s := grpc.NewServer()
	hs.RegisterHistoryServiceServer(s, p)
	go func() { _ = s.Serve(ln) }()
	conn, err := grpc.NewClient("passthrough:///"+ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		s.Stop()
		return nil, nil, err
	}
	return hs.NewHistoryServiceClient(conn), func() {
		conn.Close()
		s.Stop()
	}, nil
}

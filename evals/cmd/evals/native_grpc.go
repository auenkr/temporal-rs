package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
)

const publicGRPC = "127.0.0.1:7233"

// Refuse redials so that an apparently successful persistent RPC cannot
// conceal the server retiring its original connection during rotation.
func listenerConnection(cfg *tls.Config) (*grpc.ClientConn, error) {
	var used atomic.Bool
	return grpc.NewClient("passthrough:///"+publicGRPC, grpc.WithTransportCredentials(credentials.NewTLS(cfg)), grpc.WithDisableRetry(), grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
		if used.Swap(true) {
			return nil, errors.New("unexpected gRPC reconnect")
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}))
}

func listenerIdentity(ctx context.Context, conn *grpc.ClientConn, dir, label string, id *string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var p peer.Peer
	info, err := wf.NewWorkflowServiceClient(conn).GetClusterInfo(ctx, &wf.GetClusterInfoRequest{}, grpc.Peer(&p))
	if err != nil {
		return fmt.Errorf("%s GetClusterInfo: %w", label, err)
	}
	leaf, err := tls.LoadX509KeyPair(dir+"/server.pem", dir+"/server.key")
	if err != nil {
		return err
	}
	state := p.AuthInfo.(credentials.TLSInfo).State
	if p.Addr.String() != publicGRPC || state.NegotiatedProtocol != "h2" || len(state.VerifiedChains) == 0 || !bytes.Equal(state.PeerCertificates[0].Raw, leaf.Certificate[0]) || info.GetClusterId() == "" || (*id != "" && *id != info.GetClusterId()) {
		return fmt.Errorf("%s unexpected authenticated peer or cluster %s", label, info.GetClusterId())
	}
	*id = info.GetClusterId()
	fmt.Printf("%s %s -> %s GetClusterInfo OK cluster=%s server=%x\n", label, p.LocalAddr, p.Addr, *id, state.PeerCertificates[0].SerialNumber)
	return nil
}

func freshListener(ctx context.Context, cfg *tls.Config, dir, label string, id *string) error {
	conn, err := listenerConnection(cfg)
	if err != nil {
		return err
	}
	defer conn.Close()
	return listenerIdentity(ctx, conn, dir, label, id)
}

func rejectListenerTrust(ctx context.Context, cfg *tls.Config, wrongName bool) error {
	bad := cfg.Clone()
	bad.NextProtos = []string{"h2"}
	if wrongName {
		bad.ServerName = "wrong.nexus.test"
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := (&tls.Dialer{Config: bad}).DialContext(ctx, "tcp", publicGRPC)
	if err == nil {
		conn.Close()
		return errors.New("unexpected public listener trust")
	}
	var name x509.HostnameError
	var issuer x509.UnknownAuthorityError
	if (wrongName && !errors.As(err, &name)) || (!wrongName && !errors.As(err, &issuer)) {
		return err
	}
	fmt.Printf("%s rejected: %v\n", publicGRPC, err)
	return nil
}

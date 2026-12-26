package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"time"

	admin "go.temporal.io/server/api/adminservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func bootstrapTLSSettings(dir string) string {
	return fmt.Sprintf(`        remoteClusters:
            127.0.0.2:
                client:
                    serverName: cluster.test
                    rootCaFiles: ["%[1]s/trusted.pem"]
            127.0.0.3:
                client:
                    serverName: cluster.test
                    rootCaFiles: ["%[1]s/trusted.pem"]
                server:
                    requireClientAuth: true
                    certFile: "%[1]s/client.pem"
                    keyFile: "%[1]s/client.key"
                    clientCaFiles: ["%[1]s/trusted.pem"]
`, dir)
}

// Terminate only the outbound discovery RPC and forward it to the real peer.
type discoveryGateway struct {
	admin.UnimplementedAdminServiceServer
	upstream   admin.AdminServiceClient
	mutual     bool
	calls      atomic.Int32
	handshakes atomic.Int32
}

func (g *discoveryGateway) DescribeCluster(ctx context.Context, r *admin.DescribeClusterRequest) (*admin.DescribeClusterResponse, error) {
	g.calls.Add(1)
	peerInfo, ok := peer.FromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing peer")
	}
	ti, ok := peerInfo.AuthInfo.(credentials.TLSInfo)
	if !ok || ti.State.ServerName != "cluster.test" || g.mutual && (len(ti.State.VerifiedChains) == 0 || ti.State.PeerCertificates[0].VerifyHostname("caller.test") != nil) {
		return nil, status.Error(codes.Unauthenticated, "unexpected discovery identity")
	}
	return g.upstream.DescribeCluster(ctx, r)
}

func bootstrapSQL(ctx context.Context, query string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", "global_active", "-c", query)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	return cmd
}

func bootstrapDisk(ctx context.Context) (*p.ClusterMetadata, int64, error) {
	data, err := bootstrapSQL(ctx, `SELECT version,encode(data,'hex') FROM cluster_metadata_info WHERE cluster_name='standby'`).CombinedOutput()
	if err != nil {
		return nil, 0, fmt.Errorf("cluster row %s: %w", data, err)
	}
	var version int64
	var payload string
	if _, err := fmt.Sscanf(strings.Replace(string(data), "|", " ", 1), "%d %s", &version, &payload); err != nil {
		return nil, 0, err
	}
	raw, err := hex.DecodeString(payload)
	if err != nil {
		return nil, 0, err
	}
	row := &p.ClusterMetadata{}
	return row, version, proto.Unmarshal(raw, row)
}

func bootstrapTrust(ctx context.Context, local, remote *restoreCluster, id *admin.DescribeClusterResponse, dir string) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" {
		return fmt.Errorf("requires disposable Actions certificates")
	}
	pem, err := os.ReadFile(dir + "/trusted.pem")
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return fmt.Errorf("invalid CA")
	}
	for _, tc := range []struct {
		label, host, cert string
		mutual, valid     bool
	}{
		{"trusted", "127.0.0.2", "server", false, true},
		{"mutual", "127.0.0.3", "server", true, true},
		{"wrong SAN", "127.0.0.2", "wrong", false, false},
		{"untrusted issuer", "127.0.0.2", "untrusted", false, false},
		{"missing client", "127.0.0.2", "server", true, false},
	} {
		cert, err := tls.LoadX509KeyPair(dir+"/"+tc.cert+".pem", dir+"/"+tc.cert+".key")
		if err != nil {
			return err
		}
		gateway := &discoveryGateway{upstream: admin.NewAdminServiceClient(remote.conn), mutual: tc.mutual}
		cfg := &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { gateway.handshakes.Add(1); return &cert, nil }}
		if tc.mutual {
			cfg.ClientAuth = tls.RequireAndVerifyClientCert
			cfg.ClientCAs = roots
		}
		listener, err := net.Listen("tcp", tc.host+":0")
		if err != nil {
			return err
		}
		server := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)))
		admin.RegisterAdminServiceServer(server, gateway)
		defer server.Stop()
		go server.Serve(listener)
		proxy := &restoreCluster{name: remote.name, address: listener.Addr().String()}
		for _, operator := range []bool{false, true} {
			before, v, err := bootstrapDisk(ctx)
			if err != nil {
				return err
			}
			call, cancel := context.WithTimeout(ctx, 15*time.Second)
			err = bootstrapUpsert(call, local, proxy, operator, false, operator)
			cancel()
			fmt.Printf("discovery %s operator=%t status=%v calls=%d handshakes=%d error=%v\n", tc.label, operator, status.Code(err), gateway.calls.Load(), gateway.handshakes.Load(), err)
			row, next, readErr := bootstrapDisk(ctx)
			if readErr != nil {
				return readErr
			}
			if tc.valid {
				if err != nil || next != v+1 || row.ClusterId != id.ClusterId || row.ClusterAddress != proxy.address || row.IsConnectionEnabled || row.IsReplicationEnabled != operator || gateway.calls.Load() == 0 {
					return fmt.Errorf("%s version %d→%d row %v: %v", tc.label, v, next, row, err)
				}
				if err := bootstrapRows(ctx, local, proxy, id, true, false, operator); err != nil {
					return err
				}
			} else if status.Code(err) != codes.Unavailable || gateway.calls.Load() != 0 || gateway.handshakes.Load() == 0 || next != v || !proto.Equal(before, row) {
				return fmt.Errorf("%s unexpected rejection or mutation version %d→%d: %v", tc.label, v, next, err)
			}
		}
	}
	if err := bootstrapUpsert(ctx, local, remote, false, true, true); err != nil {
		return err
	}
	// Observe both committed transitions even when Frontend transparently
	// retries the writer whose compare-and-swap lost the first round.
	if out, err := bootstrapSQL(ctx, `CREATE TABLE bootstrap_commits(version bigint primary key, data bytea);
CREATE FUNCTION record_bootstrap() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO bootstrap_commits VALUES (NEW.version, NEW.data); RETURN NEW; END $$;
CREATE TRIGGER record_bootstrap AFTER UPDATE ON cluster_metadata_info FOR EACH ROW
WHEN (NEW.cluster_name='standby') EXECUTE FUNCTION record_bootstrap();`).CombinedOutput(); err != nil {
		return fmt.Errorf("commit observer: %s %w", out, err)
	}
	for _, operator := range []bool{false, true} {
		if err := raceClusterPolicy(ctx, local, remote, id, operator); err != nil {
			return err
		}
	}
	return bootstrapUpsert(ctx, local, remote, true, true, true)
}

// Hold the row until both RPCs have read the same version and are waiting for
// SELECT FOR UPDATE. A client start barrier alone permits two sequential saves.
func raceClusterPolicy(ctx context.Context, local, remote *restoreCluster, id *admin.DescribeClusterResponse, operator bool) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	_, v, err := bootstrapDisk(ctx)
	if err != nil {
		return err
	}
	lock := bootstrapSQL(ctx, "")
	lock.Args = lock.Args[:len(lock.Args)-2]
	input, err := lock.StdinPipe()
	if err != nil {
		return err
	}
	output, err := lock.StdoutPipe()
	if err != nil {
		return err
	}
	lock.Stderr = os.Stderr
	if err := lock.Start(); err != nil {
		return err
	}
	released := false
	defer func() {
		if !released {
			input.Close()
			lock.Wait()
		}
	}()
	if _, err := fmt.Fprintln(input, `BEGIN; SELECT version FROM cluster_metadata_info WHERE cluster_name='standby' FOR UPDATE;`); err != nil {
		return err
	}
	var locked int64
	if _, err := fmt.Fscanln(output, &locked); err != nil || locked != v {
		return fmt.Errorf("lock %d expected %d: %v", locked, v, err)
	}
	type result struct {
		enabled bool
		err     error
	}
	results := make(chan result, 2)
	for _, enabled := range []bool{false, true} {
		go func(enabled bool) {
			results <- result{enabled, bootstrapUpsert(ctx, local, remote, operator, enabled, !enabled)}
		}(enabled)
	}
	for {
		count, err := bootstrapSQL(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query ILIKE '%cluster_metadata_info%FOR UPDATE%'`).CombinedOutput()
		if err != nil {
			return fmt.Errorf("waiter query: %s %w", count, err)
		}
		if strings.TrimSpace(string(count)) == "2" {
			break
		}
		select {
		case early := <-results:
			return fmt.Errorf("writer returned before barrier: %v", early.err)
		case <-time.After(25 * time.Millisecond):
		}
	}
	if _, err := fmt.Fprintln(input, "COMMIT;"); err != nil {
		return err
	}
	input.Close()
	released = true
	if err := lock.Wait(); err != nil {
		return err
	}
	first, second := <-results, <-results
	fmt.Printf("two locked writers operator=%t results=%v,%v\n", operator, first.err, second.err)
	if first.err != nil || second.err != nil || first.enabled == second.enabled {
		return fmt.Errorf("unexpected race results: %v %v", first.err, second.err)
	}
	row, next, err := bootstrapDisk(ctx)
	if err != nil || next != v+2 {
		return fmt.Errorf("race version %d→%d: %v", v, next, err)
	}
	out, err := bootstrapSQL(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM bootstrap_commits WHERE version > %d ORDER BY version`, v)).CombinedOutput()
	if err != nil || len(strings.Fields(string(out))) != 2 {
		return fmt.Errorf("missing committed transitions: %v", err)
	}
	for i, payload := range strings.Fields(string(out)) {
		raw, err := hex.DecodeString(payload)
		var saved p.ClusterMetadata
		if err != nil || proto.Unmarshal(raw, &saved) != nil || saved.ClusterId != id.ClusterId || saved.ClusterName != remote.name || saved.ClusterAddress != remote.address || saved.IsConnectionEnabled == saved.IsReplicationEnabled || (i == 0 && saved.IsConnectionEnabled == row.IsConnectionEnabled) || (i == 1 && !proto.Equal(&saved, row)) {
			return fmt.Errorf("invalid committed transition %d: %v", i, &saved)
		}
		fmt.Printf("committed %s version %d immutable ID %s connection=%t replication=%t\n", remote.name, v+int64(i)+1, saved.ClusterId, saved.IsConnectionEnabled, saved.IsReplicationEnabled)
	}
	return bootstrapRows(ctx, local, remote, id, true, row.IsConnectionEnabled, row.IsReplicationEnabled)
}

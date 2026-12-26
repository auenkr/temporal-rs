package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func internalRoundTrip(ctx workflow.Context, value string) (string, error) { return value, nil }

func TestInternalFrontend(t *testing.T) {
	if os.Getenv("EVALS_SCENARIO") != "internal_frontend" || os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Skip("disposable Actions cluster only")
	}
	impl := os.Getenv("INTERNAL_FRONTEND_IMPL")
	if (impl != "go" && impl != "rust") || os.Getenv("DBNAME") != "internal_"+impl || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("unexpected fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	env, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	env = append(env, "USE_INTERNAL_FRONTEND=true")
	const internal = "internal-frontend"
	original := cluster.Services
	cluster.Services = []string{"matching", "history", internal, "frontend", "worker"}
	defer func() { cluster.Services = original }()
	dir := filepath.Join(os.Getenv("RESULTS"), "internal_"+impl)
	cfg := cluster.Config{Env: env, LogDir: dir, Binaries: map[string]string{"go": os.Getenv("GO_SERVER"), "rust": os.Getenv("RUST_SERVER")}, Impl: map[string]string{"matching": "go", "history": "go", "worker": "go", "frontend": "go", internal: impl}}
	c, err := cluster.Start(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	check := func(role string, ports ...int) {
		pid := c.PIDs()[role]
		path, err := verifiedExecutable(pid, cfg.Impl[role])
		if err != nil {
			t.Fatal(err)
		}
		for _, port := range ports {
			out, err := exec.Command("ss", "-H", "-ltnp", fmt.Sprintf("sport = :%d", port)).CombinedOutput()
			if err != nil || strings.Count(string(out), "pid=") != 1 || !strings.Contains(string(out), fmt.Sprintf("pid=%d,", pid)) {
				t.Fatalf("%s %d %v %s", role, port, err, out)
			}
			t.Log(role, path, pid, port)
		}
	}
	check(internal, 7236, 7246, 6936)
	check("frontend", 7233, 7243, 6933)
	var id string
	read := func(port int) {
		err := awaitRestore(ctx, "read namespace", func(attempt context.Context) error {
			req, _ := http.NewRequestWithContext(attempt, "GET", fmt.Sprintf("http://127.0.0.1:%d/api/v1/namespaces/temporal-system", port), nil)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			var data struct{ NamespaceInfo struct{ ID string } }
			if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
				return err
			}
			if resp.StatusCode != 200 || data.NamespaceInfo.ID == "" || (id != "" && id != data.NamespaceInfo.ID) {
				return fmt.Errorf("port %d status %d namespace %+v", port, resp.StatusCode, data)
			}
			id = data.NamespaceInfo.ID
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Log(port, id)
	}
	read(7243)
	read(7246)
	for _, role := range []string{"frontend", internal} {
		old := c.PIDs()[role]
		if err := c.StopService(role); err != nil {
			t.Fatal(err)
		}
		if role == internal {
			read(7243)
		} else {
			read(7246)
		}
		if err := c.StartService(ctx, role); err != nil {
			t.Fatal(err)
		}
		if c.PIDs()[role] == old {
			t.Fatal("unchanged PID")
		}
		read(7243)
		read(7246)
	}
	check(internal, 7236, 7246, 6936)
	check("frontend", 7233, 7243, 6933)
	t.Run("cross-route", func(t *testing.T) {
		clients := []client.Client{}
		for _, addr := range []string{"127.0.0.1:7233", "127.0.0.1:7236"} {
			cl, err := client.DialContext(ctx, client.Options{HostPort: addr, Namespace: "temporal-system"})
			if err != nil {
				t.Fatal(err)
			}
			defer cl.Close()
			clients = append(clients, cl)
		}
		for i, cl := range clients {
			q := fmt.Sprintf("internal-proof-%d", i)
			w := worker.New(clients[1-i], q, worker.Options{})
			w.RegisterWorkflow(internalRoundTrip)
			if err := w.Start(); err != nil {
				t.Fatal(err)
			}
			defer w.Stop()
			run, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: q, ID: q, WorkflowExecutionTimeout: time.Minute}, internalRoundTrip, q)
			if err != nil {
				t.Fatal(err)
			}
			var result string
			if err := run.Get(ctx, &result); err != nil || result != q {
				t.Fatalf("%s %q %v", q, result, err)
			}
		}
	})
	if err := c.Stop(); err != nil {
		t.Fatal(err)
	}
	testRoleTLS(t, ctx, cfg, impl)
}

func testRoleTLS(t *testing.T, ctx context.Context, cfg cluster.Config, impl string) {
	dir := os.Getenv("ROLE_CERTS")
	env := append(cfg.Env,
		"TEMPORAL_AUTH_AUTHORIZER=default",
		"TEMPORAL_AUTH_CLAIM_MAPPER=default",
		"TEMPORAL_TLS_REQUIRE_CLIENT_AUTH=true",
		"TEMPORAL_TLS_INTERNODE_SERVER_NAME=127.0.0.1",
		"TEMPORAL_TLS_FRONTEND_SERVER_NAME=127.0.0.1",
		"TEMPORAL_TLS_SERVER_CERT="+dir+"/node.crt",
		"TEMPORAL_TLS_SERVER_KEY="+dir+"/node.key",
		"TEMPORAL_TLS_SERVER_CA_CERT="+dir+"/node.ca",
		"TEMPORAL_TLS_FRONTEND_CERT="+dir+"/public.crt",
		"TEMPORAL_TLS_FRONTEND_KEY="+dir+"/public.key",
		"TEMPORAL_TLS_CLIENT1_CA_CERT="+dir+"/public.ca",
		"TEMPORAL_TLS_CLIENT2_CA_CERT="+dir+"/public.ca",
	)
	log, err := os.Create(filepath.Join(cfg.LogDir, "dual.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	cmd := exec.CommandContext(ctx, cfg.Binaries[impl], "start", "--service", "frontend", "--service", "internal-frontend")
	cmd.Env = env
	cmd.Stdout = log
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cmd.Process.Signal(syscall.SIGTERM)
		if err := cmd.Wait(); err != nil {
			t.Error(err)
		}
	}()
	for _, role := range []string{"node", "public"} {
		port, httpPort, want := 7236, 7246, codes.OK
		if role == "public" {
			port, httpPort, want = 7233, 7243, codes.PermissionDenied
		}
		roots := x509.NewCertPool()
		ca, err := os.ReadFile(dir + "/" + role + ".ca")
		if err != nil || !roots.AppendCertsFromPEM(ca) {
			t.Fatal("CA", err)
		}
		wrongCA := "public"
		if role == "public" {
			wrongCA = "node"
		}
		for _, peer := range []string{role, "", wrongCA, role} {
			config := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
			if peer != "" {
				cert, err := tls.LoadX509KeyPair(dir+"/"+peer+".crt", dir+"/"+peer+".key")
				if err != nil {
					t.Fatal(err)
				}
				config.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cert, nil }
			}
			probe := func(attempt context.Context) error {
				conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", port), grpc.WithTransportCredentials(credentials.NewTLS(config)))
				if err != nil {
					return err
				}
				defer conn.Close()
				_, err = workflowservice.NewWorkflowServiceClient(conn).DescribeNamespace(metadata.AppendToOutgoingContext(attempt, "authorization", "Bearer invalid"), &workflowservice.DescribeNamespaceRequest{Namespace: "temporal-system"})
				code := status.Code(err)
				req, _ := http.NewRequestWithContext(attempt, "GET", fmt.Sprintf("https://127.0.0.1:%d/api/v1/namespaces/temporal-system", httpPort), nil)
				req.Header.Set("Authorization", "Bearer invalid")
				resp, httpErr := (&http.Client{Transport: &http.Transport{TLSClientConfig: config, DisableKeepAlives: true}}).Do(req)
				httpCode := 0
				if resp != nil {
					resp.Body.Close()
					httpCode = resp.StatusCode
				}
				t.Logf("role=%s peer=%q rpc=%v http=%d errors=%v %v", role, peer, code, httpCode, err, httpErr)
				if peer != role {
					alert := "tls: unknown certificate authority"
					if peer == "" {
						alert = "tls: certificate required"
					}
					if code != codes.Unavailable || httpErr == nil || httpCode != 0 {
						return fmt.Errorf("expected client certificate rejection, got %v %d", code, httpCode)
					}
					// TLS 1.3 can deliver the alert after the client handshake.
					// Read before writing so a broken pipe cannot obscure it.
					for _, target := range []int{port, httpPort} {
						settings := config.Clone()
						if target == port {
							settings.NextProtos = []string{"h2"}
						}
						dialer := tls.Dialer{Config: settings}
						socket, rejection := dialer.DialContext(attempt, "tcp", fmt.Sprintf("127.0.0.1:%d", target))
						if rejection == nil {
							deadline, _ := attempt.Deadline()
							socket.SetReadDeadline(deadline)
							_, rejection = socket.Read(make([]byte, 1))
							socket.Close()
						}
						if rejection == nil || !strings.Contains(rejection.Error(), alert) {
							return fmt.Errorf("port %d expected %s, got %v", target, alert, rejection)
						}
						t.Log(target, rejection)
					}
					return nil
				} else if code == want && ((role == "node" && httpCode == 200) || (role == "public" && httpCode == 403)) {
					return nil
				}
				return fmt.Errorf("unexpected %v %d", code, httpCode)
			}
			if peer != role {
				// A single accepted request violates the listener boundary.
				attempt, done := context.WithTimeout(ctx, 5*time.Second)
				err := probe(attempt)
				done()
				if err != nil {
					t.Fatal(err)
				}
			} else if err := awaitRestore(ctx, "role access", probe); err != nil {
				t.Fatal(err)
			}
		}
	}
}

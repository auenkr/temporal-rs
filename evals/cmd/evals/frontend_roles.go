package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v4"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func frontendRoles(ctx context.Context, env *scenarios.Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("FRONTEND_TRACE_DIR") == "" {
		return fmt.Errorf("frontend_roles requires the disposable Actions trace fixture")
	}
	if err := env.Cluster.StopService("worker"); err != nil {
		return err
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	public, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "fixture", Algorithm: "RS256", Use: "sig"}}})
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "frontend-roles")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	keys := filepath.Join(dir, "jwks.json")
	if err := os.WriteFile(keys, public, 0600); err != nil {
		return err
	}
	config, err := filepath.Abs("config/frontend-gateway.yaml")
	if err != nil {
		return err
	}
	if err := env.Cluster.GatewayFrontend(ctx, config, true, keys); err != nil {
		return err
	}
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := wf.NewWorkflowServiceClient(conn)
	first, second := "roles-a-"+uuid.NewString(), "roles-b-"+uuid.NewString()
	lifecycle := os.Getenv("EVALS_SCENARIO") == "frontend_lifecycle"
	if lifecycle {
		first, second = "lifecycle-primary", "lifecycle-secondary"
	}
	identities := map[string]string{}
	for name, permission := range map[string]string{
		"reader": first + ":read", "writer": first + ":write", "admin": first + ":admin",
		"other": second + ":read", "system": "temporal-system:admin",
	} {
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
			"sub": name, "permissions": []string{permission}, "exp": time.Now().Add(5 * time.Minute).Unix(),
		})
		token.Header["kid"] = "fixture"
		signed, err := token.SignedString(key)
		if err != nil {
			return err
		}
		identities[name] = "Bearer " + signed
	}
	system := metadata.AppendToOutgoingContext(ctx, "authorization", identities["system"])
	if lifecycle {
		admin := metadata.AppendToOutgoingContext(ctx, "authorization", identities["admin"])
		reader := metadata.AppendToOutgoingContext(ctx, "authorization", identities["reader"])
		return frontendLifecycle(system, admin, reader, service, first, second)
	}
	for _, namespace := range []string{first, second} {
		_, err := service.RegisterNamespace(system, &wf.RegisterNamespaceRequest{
			Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		})
		if err != nil {
			return fmt.Errorf("system register: %w", err)
		}
		deadline := time.Now().Add(30 * time.Second)
		for {
			_, err := service.CountWorkflowExecutions(system, &wf.CountWorkflowExecutionsRequest{Namespace: namespace})
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("namespace readiness: %w", err)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	for _, transport := range []string{"grpc", "http"} {
		for _, test := range []struct {
			role, namespace string
			access          int
		}{
			{"reader", first, 1}, {"writer", first, 2}, {"admin", first, 3},
			{"reader", second, 0}, {"writer", second, 0}, {"admin", second, 0},
			{"other", second, 1}, {"other", first, 0}, {"system", second, 3},
		} {
			namespace := test.namespace
			id := uuid.NewString()
			path := "/api/v1/namespaces/" + namespace
			for _, operation := range []struct {
				name, path string
				access     int
				in, out    proto.Message
			}{
				{"DescribeNamespace", path, 1, &wf.DescribeNamespaceRequest{Namespace: namespace}, &wf.DescribeNamespaceResponse{}},
				{"StartWorkflowExecution", path + "/workflows/" + id, 2, &wf.StartWorkflowExecutionRequest{
					Namespace: namespace, WorkflowId: id, RequestId: id, WorkflowType: &commonpb.WorkflowType{Name: "fixture"},
					TaskQueue: &taskqueuepb.TaskQueue{Name: "roles"}, WorkflowExecutionTimeout: durationpb.New(time.Minute),
				}, &wf.StartWorkflowExecutionResponse{}},
				{"UpdateNamespace", "/cluster/namespaces/" + namespace + "/update", 3, &wf.UpdateNamespaceRequest{
					Namespace: namespace, UpdateInfo: &namespacepb.UpdateNamespaceInfo{Description: id},
				}, &wf.UpdateNamespaceResponse{}},
			} {
				allowed := test.access >= operation.access
				err := roleCall(ctx, conn, transport, identities[test.role], operation.name, operation.path, operation.in, operation.out, allowed)
				if err != nil {
					return fmt.Errorf("%s %s %s first=%t allowed=%t: %w", transport, test.role, operation.name, namespace == first, allowed, err)
				}
				fmt.Printf("role %s %s %s first=%t allowed=%t\n", transport, test.role, operation.name, namespace == first, allowed)
				if !allowed {
					continue
				}
				switch response := operation.out.(type) {
				case *wf.DescribeNamespaceResponse:
					if response.GetNamespaceInfo().GetName() != namespace {
						return fmt.Errorf("wrong namespace in read")
					}
				case *wf.StartWorkflowExecutionResponse:
					if response.GetRunId() == "" {
						return fmt.Errorf("missing workflow run ID")
					}
					_, err := service.TerminateWorkflowExecution(system, &wf.TerminateWorkflowExecutionRequest{
						Namespace: namespace, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: response.GetRunId()},
					})
					if err != nil {
						return fmt.Errorf("terminate started run: %w", err)
					}
				case *wf.UpdateNamespaceResponse:
					if response.GetNamespaceInfo().GetDescription() != id {
						return fmt.Errorf("admin update not applied")
					}
				}
			}
		}
	}
	return nil
}

func roleCall(ctx context.Context, conn *grpc.ClientConn, transport, auth, name, path string, in, out proto.Message, allowed bool) error {
	if transport == "grpc" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", auth)
		err := conn.Invoke(ctx, "/temporal.api.workflowservice.v1.WorkflowService/"+name, in, out)
		if allowed {
			return err
		}
		if status.Code(err) != codes.PermissionDenied || status.Convert(err).Message() != "Request unauthorized." {
			return fmt.Errorf("expected PermissionDenied, got %v", err)
		}
		return nil
	}
	method := http.MethodGet
	var body []byte
	if name != "DescribeNamespace" {
		method = http.MethodPost
		encoded, err := protojson.Marshal(in)
		if err != nil {
			return err
		}
		body = encoded
	}
	request, err := http.NewRequestWithContext(ctx, method, "http://127.0.0.1:7243"+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json+no-payload-shorthand")
	request.Header.Set("Accept", "application/json+no-payload-shorthand")
	request.Header.Set("Authorization", auth)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return err
	}
	if allowed && response.StatusCode == http.StatusOK {
		return protojson.Unmarshal(data, out)
	}
	var denied struct {
		Code    int
		Message string
	}
	if !allowed && response.StatusCode == http.StatusForbidden && json.Unmarshal(data, &denied) == nil && denied.Code == 7 && denied.Message == "Request unauthorized." {
		return nil
	}
	return fmt.Errorf("unexpected HTTP %s: %.200s", response.Status, data)
}

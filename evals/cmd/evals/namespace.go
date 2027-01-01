package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func namespaceSmoke() (err error) {
	timeout := 6 * time.Minute
	if os.Getenv("EVALS_GAP_HISTORY") == "true" || os.Getenv("EVALS_SDK_HISTORY_EXIT") == "true" {
		timeout = 18 * time.Minute
	}
	if os.Getenv("EVALS_ACTIVITY_GAP_EXPIRY") == "true" {
		timeout = 12 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	env, err := serverEnvironment()
	if err != nil {
		return err
	}
	if os.Getenv("NATIVE_HTTPS") == "true" {
		return nativeHTTPS(ctx, env)
	}
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	if os.Getenv("CHASM_BUSINESS_IDS") == "true" && os.Getenv("CHASM_RUST_HISTORY") == "true" {
		impl["history"] = cluster.Rust
	}
	if os.Getenv("EVALS_GAP_HISTORY") == "true" && os.Getenv("EVALS_FIXED_MATCHING") == cluster.Rust {
		impl["matching"] = cluster.Rust
	}
	logDir := filepath.Join(os.Getenv("RESULTS"), "namespace-logs")
	if os.Getenv("OPENAPI_QUOTA") == "true" {
		logDir = filepath.Join(logDir, "openapi-quota")
	}
	var serviceEnv map[string][]string
	if os.Getenv("MIGRATION_SQL_HANDSHAKE") == "true" {
		listener, err := sqlHandshakeListener(ctx, logDir)
		if err != nil {
			return err
		}
		defer listener.Close()
		serviceEnv = map[string][]string{"history": {fmt.Sprintf("DB_PORT=%d", listener.Addr().(*net.TCPAddr).Port), "VISIBILITY_DB_PORT=" + os.Getenv("SQL_PORT")}}
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("NAMESPACE_FRONTEND")},
		Impl:     impl, Env: env, LogDir: logDir, ServiceEnv: serviceEnv,
	})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, c.Stop()) }()
	if os.Getenv("EVALS_SWS_MIXED") == "true" || os.Getenv("EVALS_MIXED_HELD_UPDATE") == "true" {
		return mixedWorkflowFrontends(ctx, c, env)
	}
	if os.Getenv("MIGRATION_FRONTEND") == "true" {
		return migrationFrontend(ctx, c)
	}
	if os.Getenv("CHASM_STARTUP") == "true" {
		return c.VerifyFrontendStartup(ctx)
	}
	if os.Getenv("CHASM_BUSINESS_IDS") == "true" {
		return liveBusinessIDs(ctx, c)
	}
	if os.Getenv("SHARD_CONTROL") == "true" {
		return shardControl(ctx, c)
	}
	if os.Getenv("OPENAPI_QUOTA") == "true" {
		return openAPIQuota(ctx, c)
	}
	if os.Getenv("NEXUS_HISTORY_SWAP") == "true" {
		return nexusHistorySwap(ctx, c)
	}
	goName, rustName := "go-"+uuid.NewString(), "rust-"+uuid.NewString()
	var goID, rustID, deprecatedID string
	deprecatedName := goName + "-deprecated"
	deploymentName := goName + "-deployments"
	var execution *commonpb.WorkflowExecution
	var rustHistory *historypb.History
	var deployment deploymentState
	var targets standaloneTargets
	var goNexus []nexusHTTPResult
	var pending []httpCompletion
	var goCompletion []nexusHTTPResult
	var goDispatch []nexusHTTPResult
	var rustAnswers, rustAdmin, rustEndpoints []standaloneAnswer
	var admin adminTarget
	for i, implementation := range []string{cluster.Go, cluster.Rust, cluster.Go} {
		if i > 0 {
			if err := c.SwapNamespaceFrontend(ctx, implementation); err != nil {
				return err
			}
		}
		if err := checkOpenAPI(ctx, implementation); err != nil {
			return err
		}
		if err := cluster.CheckAuthorities(cluster.FrontendAddress, implementation); err != nil {
			return err
		}
		conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		client := workflowservice.NewWorkflowServiceClient(conn)
		err = func() error {
			defer conn.Close()
			if i < 2 {
				name := []string{goName, rustName}[i]
				req := &workflowservice.RegisterNamespaceRequest{Namespace: name, Description: implementation, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)}
				if _, err := client.RegisterNamespace(ctx, req); err != nil {
					return err
				}
				if _, err := client.RegisterNamespace(ctx, req); status.Code(err) != codes.AlreadyExists {
					return fmt.Errorf("duplicate registration returned %v", err)
				}
			}
			for j, name := range []string{goName, rustName, deprecatedName} {
				if i == 0 && j != 0 {
					continue
				}
				resp, err := client.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: name})
				if err != nil {
					return err
				}
				info := resp.GetNamespaceInfo()
				id := []*string{&goID, &rustID, &deprecatedID}[j]
				want := enumspb.NAMESPACE_STATE_REGISTERED
				if i == 2 && j == 2 {
					want = enumspb.NAMESPACE_STATE_DEPRECATED
				}
				if info.GetId() == "" || (*id != "" && *id != info.GetId()) || info.GetState() != want ||
					info.GetDescription() != []string{cluster.Go, cluster.Rust, cluster.Go}[j] || resp.GetConfig().GetWorkflowExecutionRetentionTtl().AsDuration() != 24*time.Hour {
					return fmt.Errorf("unexpected namespace %s: %v", name, resp)
				}
				*id = info.GetId()
				if err := checkHTTPNamespace(ctx, name, *id); err != nil {
					return err
				}
			}
			if i == 0 {
				// Keep the standalone targets registered across both comparison passes.
				_, err := client.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: deprecatedName, Description: cluster.Go, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
				if err != nil {
					return err
				}
				// Deployment updates can continue as new. Keep those changing visibility rows
				// out of the namespaces used for exact Admin list and count comparisons.
				_, err = client.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: deploymentName, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
				if err != nil {
					return err
				}
				goNexus, err = nexusHTTP(ctx, goName)
				if err != nil {
					return err
				}
				pending, err = prepareHTTPCompletions(ctx, deploymentName)
				if err != nil {
					return fmt.Errorf("prepare HTTP callback: %w", err)
				}
				goCompletion, err = completeHTTPBatch(ctx, client, deploymentName, pending, 0)
				if err != nil {
					return err
				}
				goDispatch, err = dispatchHTTP(ctx, client, operatorservice.NewOperatorServiceClient(conn), goName)
				if err != nil {
					return err
				}
				return targets.start(ctx, conn, client, goName)
			}
			if err := checkHTTPStart(ctx, client, deploymentName); err != nil {
				return err
			}
			if i == 1 {
				got, err := nexusHTTP(ctx, goName)
				if err != nil {
					return err
				}
				for index, result := range got {
					if result != goNexus[index] {
						return fmt.Errorf("Nexus HTTP case %d Go %+v Rust %+v", index, goNexus[index], result)
					}
				}
				completion, err := completeHTTPBatch(ctx, client, deploymentName, pending, 1)
				if err != nil {
					return err
				}
				for index, result := range completion {
					if result != goCompletion[index] {
						return fmt.Errorf("callback %d Go %+v Rust %+v", index, goCompletion[index], result)
					}
				}
				dispatch, err := dispatchHTTP(ctx, client, operatorservice.NewOperatorServiceClient(conn), goName)
				if err != nil {
					return err
				}
				for index, result := range dispatch {
					if result != goDispatch[index] {
						return fmt.Errorf("dispatch %d Go %+v Rust %+v", index, goDispatch[index], result)
					}
				}
				deployment, err = deploymentSmoke(ctx, client, deploymentName)
				if err != nil {
					return fmt.Errorf("create deployment through Rust: %w", err)
				}
				if err := targets.check(ctx, client, goName); err != nil {
					return err
				}
				if err := startThroughRust(ctx, client, goName); err != nil {
					return fmt.Errorf("standalone through Rust: %w", err)
				}
				if err := targets.startNexusThroughRust(ctx, client, goName); err != nil {
					return fmt.Errorf("standalone through Rust: %w", err)
				}
				execution, rustHistory, err = workflowSmoke(ctx, client, rustName)
				if err != nil {
					return err
				}
				fmt.Println("Rust frontend started, polled, completed and read the workflow")
				seen := map[string]bool{}
				req := &workflowservice.ListNamespacesRequest{PageSize: 1}
				for {
					page, err := client.ListNamespaces(ctx, req)
					if err != nil {
						return err
					}
					for _, ns := range page.GetNamespaces() {
						id := ns.GetNamespaceInfo().GetId()
						if seen[id] {
							return fmt.Errorf("duplicate namespace in pagination: %s", id)
						}
						seen[id] = true
					}
					req.NextPageToken = page.GetNextPageToken()
					if len(req.NextPageToken) == 0 {
						break
					}
				}
				if !seen[goID] || !seen[rustID] {
					return fmt.Errorf("missing namespace in list: %v", seen)
				}
				// The transfer and visibility tasks of the workflow change its state after it is closed.
				time.Sleep(2 * time.Second)
				rustAnswers, err = targets.standaloneAnswers(ctx, client, goName, goID)
				if err != nil {
					return err
				}
				admin = adminTarget{standalone: goName, namespace: rustName, namespaceID: rustID, execution: execution}
				if err := adminWindow("admin_local", "rust", c.PIDs()["frontend"], "", true); err != nil {
					return err
				}
				rustAdmin, err = admin.answers(ctx, adminservice.NewAdminServiceClient(conn))
				if err != nil {
					return err
				}
				if err := adminWindow("admin_local", "rust", c.PIDs()["frontend"], "", false); err != nil {
					return err
				}
				rustEndpoints = endpointAnswers(ctx, operatorservice.NewOperatorServiceClient(conn), rustName, "-first")
				_, err = client.DeprecateNamespace(ctx, &workflowservice.DeprecateNamespaceRequest{Namespace: deprecatedName})
				return err
			}
			if i == 2 {
				replayed, err := deploymentSmoke(ctx, client, deploymentName)
				if err != nil {
					return fmt.Errorf("replay deployment through Go: %w", err)
				}
				if !proto.Equal(deployment.parent, replayed.parent) || !proto.Equal(deployment.version, replayed.version) {
					return fmt.Errorf("deployment changed across frontend swap: Rust %v %v, Go %v %v", deployment.parent, deployment.version, replayed.parent, replayed.version)
				}
				fmt.Println("Go replayed Rust deployment creation and returned the same state")
				if err := adminWindow("admin_local", "go", c.PIDs()["frontend"], "", true); err != nil {
					return err
				}
				goAdmin, err := admin.answers(ctx, adminservice.NewAdminServiceClient(conn))
				if err != nil {
					return err
				}
				if err := compareAnswers("Admin", 25, goAdmin, rustAdmin); err != nil {
					return err
				}
				if err := adminWindow("admin_local", "go", c.PIDs()["frontend"], "", false); err != nil {
					return err
				}
				// Two endpoints are created, updated and deleted.
				if err := compareAnswers("Nexus endpoint", 11, endpointAnswers(ctx, operatorservice.NewOperatorServiceClient(conn), rustName, "-second"), rustEndpoints); err != nil {
					return err
				}
				// Two activities and one Nexus operation are described and polled.
				goAnswers, err := targets.standaloneAnswers(ctx, client, goName, goID)
				if err != nil {
					return err
				}
				if err := compareAnswers("standalone", 8, goAnswers, rustAnswers); err != nil {
					return err
				}
				goHistory, err := smokeHistory(ctx, client, rustName, execution, 7243)
				if err != nil {
					return err
				}
				if !proto.Equal(goHistory, rustHistory) {
					return fmt.Errorf("Go and Rust returned different workflow histories")
				}
				fmt.Println("Go frontend returned the same five history events")
			}
			return nil
		}()
		if err != nil {
			return fmt.Errorf("frontend %s step %d: %w", implementation, i, err)
		}
		fmt.Printf("namespace RPCs passed on %s frontend, step %d\n", implementation, i)
	}
	return nil
}

// Compare both HTTP bindings with the gRPC namespace ID on each side of the swap.
func checkHTTPNamespace(ctx context.Context, name, id string) error {
	for _, prefix := range []string{"/cluster/namespaces/", "/api/v1/namespaces/"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:7243"+prefix+name+"?pretty", nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		var result struct {
			NamespaceInfo struct{ ID, Name string }
			Message       string
		}
		err = json.NewDecoder(resp.Body).Decode(&result)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK || result.NamespaceInfo.ID != id || result.NamespaceInfo.Name != name {
			return fmt.Errorf("HTTP %s: %s, response %+v, decode error %v", req.URL, resp.Status, result, err)
		}
	}
	return checkHTTPMissingNamespace(ctx, name+"-missing")
}

func checkHTTPMissingNamespace(ctx context.Context, name string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:7243/api/v1/namespaces/"+name, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var result struct {
		Code    int
		Details []struct {
			Type      string `json:"@type"`
			Namespace string
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return err
	}
	if resp.StatusCode != http.StatusNotFound || result.Code != int(codes.NotFound) || len(result.Details) != 1 ||
		result.Details[0].Type != "type.googleapis.com/temporal.api.errordetails.v1.NamespaceNotFoundFailure" || result.Details[0].Namespace != name {
		return fmt.Errorf("HTTP missing namespace %s: %s, response %+v", name, resp.Status, result)
	}
	return nil
}

type deploymentState struct {
	parent  *workflowservice.DescribeWorkerDeploymentResponse
	version *workflowservice.DescribeWorkerDeploymentVersionResponse
}

// Replay the same request through both frontends against a single deployment workflow.
func deploymentSmoke(ctx context.Context, client workflowservice.WorkflowServiceClient, ns string) (deploymentState, error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	req := &workflowservice.CreateWorkerDeploymentRequest{
		Namespace: ns, DeploymentName: "evals-deployment", Identity: "evals", RequestId: "evals-create",
	}
	created, err := client.CreateWorkerDeployment(ctx, req)
	if err != nil {
		return deploymentState{}, err
	}
	state, err := client.DescribeWorkerDeployment(ctx, &workflowservice.DescribeWorkerDeploymentRequest{
		Namespace: ns, DeploymentName: req.DeploymentName,
	})
	if err != nil {
		return deploymentState{}, err
	}
	if state.GetWorkerDeploymentInfo().GetName() != req.DeploymentName || len(state.GetConflictToken()) == 0 ||
		!bytes.Equal(created.GetConflictToken(), state.GetConflictToken()) {
		return deploymentState{}, fmt.Errorf("inconsistent deployment create %v and describe %v", created, state)
	}
	version := &deploymentpb.WorkerDeploymentVersion{DeploymentName: req.DeploymentName, BuildId: "evals-v1"}
	_, err = client.CreateWorkerDeploymentVersion(ctx, &workflowservice.CreateWorkerDeploymentVersionRequest{
		Namespace: ns, DeploymentVersion: version, Identity: req.Identity, RequestId: "evals-version",
	})
	if err != nil {
		return deploymentState{}, fmt.Errorf("create version: %w", err)
	}
	detail, err := client.DescribeWorkerDeploymentVersion(ctx, &workflowservice.DescribeWorkerDeploymentVersionRequest{
		Namespace: ns, DeploymentVersion: version, ReportTaskQueueStats: true,
	})
	if err != nil {
		return deploymentState{}, fmt.Errorf("describe version: %w", err)
	}
	state, err = client.DescribeWorkerDeployment(ctx, &workflowservice.DescribeWorkerDeploymentRequest{
		Namespace: ns, DeploymentName: req.DeploymentName,
	})
	if err != nil {
		return deploymentState{}, err
	}
	if !proto.Equal(version, detail.GetWorkerDeploymentVersionInfo().GetDeploymentVersion()) ||
		len(state.GetWorkerDeploymentInfo().GetVersionSummaries()) != 1 {
		return deploymentState{}, fmt.Errorf("missing version in %v or %v", detail, state)
	}
	return deploymentState{state, detail}, nil
}

// Request the very same completion event in Temporal JSON and protobuf JSON.
func checkHTTPResult(ctx context.Context, ns string, execution *commonpb.WorkflowExecution, httpPort int) error {
	for _, full := range []bool{false, true} {
		url := fmt.Sprintf("http://127.0.0.1:%d/api/v1/namespaces/", httpPort) + ns + "/workflows/" + execution.WorkflowId + "/history?execution.run_id=" + execution.RunId
		accept := "application/json+pretty"
		if full {
			url += "&pretty&noPayloadShorthand"
			accept += "+no-payload-shorthand"
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		if !full {
			req.Header.Set("Accept", accept)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		var answer struct {
			History struct {
				Events []struct {
					Completed struct {
						Result json.RawMessage
					} `json:"workflowExecutionCompletedEventAttributes"`
				}
			}
		}
		err = json.NewDecoder(resp.Body).Decode(&answer)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK || len(answer.History.Events) != 5 || resp.Header.Get("Content-Type") != accept {
			return fmt.Errorf("HTTP history %s: %s, type %q, events %d, decode %v", url, resp.Status, resp.Header.Get("Content-Type"), len(answer.History.Events), err)
		}
		result := answer.History.Events[4].Completed.Result
		if full {
			var values struct{ Payloads []struct{ Data []byte } }
			if json.Unmarshal(result, &values) != nil || len(values.Payloads) != 1 || string(values.Payloads[0].Data) != `{"answer":42}` {
				return fmt.Errorf("unexpected protobuf JSON result %s", result)
			}
		} else {
			var values []struct{ Answer int }
			if json.Unmarshal(result, &values) != nil || len(values) != 1 || values[0].Answer != 42 {
				return fmt.Errorf("unexpected shorthand result %s", result)
			}
		}
	}
	return nil
}

func checkHTTPStart(ctx context.Context, client workflowservice.WorkflowServiceClient, ns string) error {
	id := uuid.NewString()
	url := "http://127.0.0.1:7243/api/v1/namespaces/" + ns + "/workflows/" + id
	body := fmt.Sprintf(`{"workflowType":{"name":"HTTPWorkflow"},"taskQueue":{"name":"http-%s"},"requestId":"%s","input":[{"answer":42},"text"]}`, id, id)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBufferString(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	var started struct{ RunID, Message string }
	err = json.NewDecoder(resp.Body).Decode(&started)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || started.RunID == "" {
		return fmt.Errorf("HTTP start %s: %s, response %+v, decode %v", url, resp.Status, started, err)
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: started.RunID}
	history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: ns, Execution: execution,
	})
	if err != nil {
		return err
	}
	if len(history.GetHistory().GetEvents()) == 0 {
		return fmt.Errorf("empty history for HTTP start %s", id)
	}
	input := history.History.Events[0].GetWorkflowExecutionStartedEventAttributes().GetInput().GetPayloads()
	if len(input) != 2 || string(input[0].Metadata["encoding"]) != "json/plain" ||
		string(input[0].Data) != `{"answer":42}` || string(input[1].Data) != `"text"` {
		return fmt.Errorf("unexpected HTTP workflow input %v", input)
	}
	_, err = client.TerminateWorkflowExecution(ctx, &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: execution, Reason: "HTTP input checked",
	})
	return err
}

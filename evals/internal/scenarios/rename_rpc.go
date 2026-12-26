package scenarios

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func RenameRPC(impl string) Scenario {
	return Scenario{Name: "rename_rpc", Once: true, Run: func(ctx context.Context, e *Env) error {
		if os.Getenv("DBNAME") != "temporal_rename_rpc_"+impl || os.Getenv("MATCHING_CASSANDRA_CONFIG") == "" {
			return fmt.Errorf("requires isolated Cassandra cluster")
		}
		peers := e.Cluster.PIDs()
		suffix := uuid.NewString()
		old := "evals-rename-" + suffix
		if err := e.registerNamespace(ctx, old); err != nil {
			return err
		}
		var id string
		change := func(mode string) error {
			cmd := exec.CommandContext(ctx, "../bin/rename-fixture", mode, old, suffix)
			cmd.Stderr = os.Stderr
			out, err := cmd.Output()
			if err != nil {
				return fmt.Errorf("%s: %w", mode, err)
			}
			current := strings.TrimSpace(string(out))
			if _, err := uuid.Parse(current); err != nil || (id != "" && current != id) {
				return fmt.Errorf("unexpected namespace ID %q", current)
			}
			id = current
			return nil
		}
		if err := change("interrupt"); err != nil {
			return err
		}
		probe := func(phase string, want codes.Code) error {
			conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return err
			}
			defer conn.Close()
			call, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			_, err = matchingservice.NewMatchingServiceClient(conn).GetTaskQueueUserData(call, &matchingservice.GetTaskQueueUserDataRequest{
				NamespaceId: id, TaskQueue: "rename-" + uuid.NewString(), TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			})
			fmt.Printf("rename impl=%s phase=%s pid=%d id=%s GetTaskQueueUserData=%s err=%v\n", impl, phase, e.Cluster.PIDs()["matching"], id, status.Code(err), err)
			if status.Code(err) != want && !(phase == "cold" && status.Code(err) == codes.Unavailable) {
				return fmt.Errorf("%s expected %s, got %v", phase, want, err)
			}
			return nil
		}
		if err := probe("cold", codes.NotFound); err != nil {
			return err
		}
		if err := e.Cluster.SwapMatching(ctx, impl); err != nil {
			return err
		}
		if err := change("verify"); err != nil {
			return err
		}
		if err := probe("split-restart", codes.OK); err != nil {
			return err
		}
		if err := renameDispatch(ctx, old, id); err != nil {
			return err
		}
		if err := change("retry"); err != nil {
			return err
		}
		if err := probe("retry", codes.OK); err != nil {
			return err
		}
		if err := e.Cluster.SwapMatching(ctx, impl); err != nil {
			return err
		}
		if err := probe("recovered-restart", codes.OK); err != nil {
			return err
		}
		if err := renameDispatch(ctx, old+"-new", id); err != nil {
			return err
		}
		for _, service := range []string{"frontend", "history", "worker"} {
			if e.Cluster.PIDs()[service] != peers[service] {
				return fmt.Errorf("peer %s changed", service)
			}
		}
		return nil
	}}
}

func renameDispatch(ctx context.Context, name, id string) error {
	sdk, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: name})
	if err != nil {
		return err
	}
	defer sdk.Close()
	if err := eventually(ctx, 30*time.Second, func() error {
		ns, err := sdk.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: name})
		if err != nil {
			return err
		}
		if ns.GetNamespaceInfo().GetId() != id || ns.GetNamespaceInfo().GetName() != name {
			return fmt.Errorf("namespace mismatch for %s", name)
		}
		_, err = sdk.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: name})
		return err
	}); err != nil {
		return err
	}
	w := worker.New(sdk, taskQueue, worker.Options{})
	register(w)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	if err := workflowActivity(ctx, &Env{Client: sdk, Namespace: name}); err != nil {
		return fmt.Errorf("dispatch %s: %w", name, err)
	}
	fmt.Printf("rename dispatch name=%s id=%s workflow+activity completed\n", name, id)
	return nil
}

package scenarios

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"google.golang.org/grpc/codes"
)

// Use identical workflow IDs across namespaces to catch cross-namespace deletion.
const (
	operatorOpen   = "operator-running"
	operatorClosed = "operator-completed"
)

type operatorRuns map[string]string

func operatorWorker(ctx context.Context, ns string) (*Env, error) {
	cl, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	if err != nil {
		return nil, err
	}
	w := worker.New(cl, taskQueue, worker.Options{})
	w.RegisterWorkflow(completeWorkflow)
	w.RegisterWorkflow(waitWorkflow)
	if err := w.Start(); err != nil {
		cl.Close()
		return nil, err
	}
	return &Env{Namespace: ns, Client: cl, worker: w}, nil
}

func seedOperatorRuns(ctx context.Context, ns string) (operatorRuns, error) {
	e, err := operatorWorker(ctx, ns)
	if err != nil {
		return nil, err
	}
	defer e.Close()
	return startOperatorRuns(ctx, e)
}

func startOperatorRuns(ctx context.Context, e *Env) (operatorRuns, error) {
	open, err := e.startID(ctx, operatorOpen, waitWorkflow)
	if err != nil {
		return nil, err
	}
	if err := e.waitForState(ctx, open, waiting); err != nil {
		return nil, err
	}
	closed, err := e.startID(ctx, operatorClosed, completeWorkflow, e.Namespace)
	if err != nil {
		return nil, err
	}
	var result string
	if err := closed.Get(ctx, &result); err != nil || result != "completed:"+e.Namespace {
		return nil, fmt.Errorf("completed workflow %q %v", result, err)
	}
	runs := operatorRuns{operatorOpen: open.GetRunID(), operatorClosed: closed.GetRunID()}
	return runs, verifyOperatorVisibility(ctx, e.Client.WorkflowService(), e.Namespace, runs)
}

func verifyOperatorVisibility(ctx context.Context, svc wf.WorkflowServiceClient, ns string, runs operatorRuns) error {
	return eventually(ctx, 25*time.Second, func() error {
		page, err := svc.ListWorkflowExecutions(ctx, &wf.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 10})
		if err != nil {
			return err
		}
		if len(page.Executions) != len(runs) || len(page.NextPageToken) != 0 {
			return fmt.Errorf("%s visibility count %d want %d", ns, len(page.Executions), len(runs))
		}
		seen := make(map[string]bool)
		for _, info := range page.Executions {
			id := info.GetExecution().GetWorkflowId()
			want := enums.WORKFLOW_EXECUTION_STATUS_COMPLETED
			if id == operatorOpen {
				want = enums.WORKFLOW_EXECUTION_STATUS_RUNNING
			}
			if seen[id] || runs[id] == "" || info.GetExecution().GetRunId() != runs[id] || info.Status != want {
				return fmt.Errorf("%s unexpected visible execution %v", ns, info)
			}
			seen[id] = true
		}
		fmt.Printf("operator_lifecycle visibility %s %v\n", ns, runs)
		return nil
	})
}

func verifyOperatorStorage(ctx context.Context, id string, count int) error {
	for _, db := range []struct{ name, query, want string }{
		{os.Getenv("DBNAME"), `SELECT (SELECT count(*) FROM executions WHERE namespace_id=decode(replace(:'id','-',''),'hex')),
(SELECT count(*) FROM current_executions WHERE namespace_id=decode(replace(:'id','-',''),'hex'));`, fmt.Sprintf("%d|%d", count, count)},
		{os.Getenv("VISIBILITY_DBNAME"), `SELECT count(*) FROM executions_visibility WHERE namespace_id=:'id';`, fmt.Sprint(count)},
	} {
		cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", "temporal", "-d", db.name, "-v", "id="+id)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(db.query)
		out, err := cmd.CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != db.want {
			return fmt.Errorf("%s namespace %s rows %q want %q: %v", db.name, id, out, db.want, err)
		}
		fmt.Printf("operator_lifecycle storage %s %s %s\n", db.name, id, db.want)
	}
	return nil
}

func verifyOperatorReuse(ctx context.Context, ns string, prior operatorRuns) error {
	e, err := operatorWorker(ctx, ns)
	if err != nil {
		return err
	}
	defer e.Close()
	if err := verifyOperatorVisibility(ctx, e.Client.WorkflowService(), ns, nil); err != nil {
		return err
	}
	for id, run := range prior {
		if _, err := e.Client.DescribeWorkflowExecution(ctx, id, run); serviceerror.ToStatus(err).Code() != codes.NotFound {
			return fmt.Errorf("stale run %s returned %v", run, err)
		}
	}
	fresh, err := e.startID(ctx, operatorClosed, completeWorkflow, "replacement")
	if err != nil {
		return err
	}
	var result string
	if err := fresh.Get(ctx, &result); err != nil || result != "completed:replacement" || fresh.GetRunID() == prior[operatorClosed] {
		return fmt.Errorf("replacement result %q %v", result, err)
	}
	return verifyOperatorVisibility(ctx, e.Client.WorkflowService(), ns, operatorRuns{operatorClosed: fresh.GetRunID()})
}

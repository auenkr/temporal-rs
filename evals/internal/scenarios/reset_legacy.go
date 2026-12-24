package scenarios

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// Only the disposable comparison database is modified. Keep the original event
// boundaries and IDs, changing just the fields absent from older Go histories.
func legacyResetBatch(ctx context.Context, run string, node int64, namespace string) error {
	query := func(sql string, args ...string) (string, error) {
		cmd := exec.CommandContext(ctx, "psql", append([]string{"-XAtq", "-v", "ON_ERROR_STOP=1",
			"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"),
			"-d", os.Getenv("DBNAME"), "-v", "rid=" + run, "-v", fmt.Sprintf("node=%d", node)}, args...)...)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(sql)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return "", fmt.Errorf("legacy reset fixture: %w (%s)", err, out)
		}
		return strings.TrimSpace(string(out)), nil
	}
	const where = " WHERE tree_id=uuid_send(:'rid'::uuid) AND node_id=:node AND data_encoding='Proto3'"
	old, err := query("SELECT encode(data,'hex') FROM history_node" + where)
	if err != nil {
		return err
	}
	raw, err := hex.DecodeString(old)
	if err != nil {
		return err
	}
	var batch historypb.History
	if err := proto.Unmarshal(raw, &batch); err != nil {
		return err
	}
	changed := 0
	for _, event := range batch.Events {
		if a := event.GetWorkflowExecutionStartedEventAttributes(); node == 1 && a.GetParentWorkflowExecution() != nil && a.GetParentWorkflowNamespaceId() != "" {
			a.ParentWorkflowNamespace = namespace
			a.ParentWorkflowNamespaceId = ""
			changed++
		}
		if a := event.GetStartChildWorkflowExecutionInitiatedEventAttributes(); node != 1 && a.GetNamespaceId() != "" {
			a.Namespace = namespace
			a.NamespaceId = ""
			changed++
		}
	}
	if changed != 1 {
		return fmt.Errorf("expected one namespace reference in node %d, got %d", node, changed)
	}
	data, err := proto.Marshal(&batch)
	if err != nil {
		return err
	}
	updated, err := query("UPDATE history_node SET data=decode(:'new','hex')"+where+
		" AND data=decode(:'old','hex') RETURNING node_id", "-v", "old="+old, "-v", "new="+hex.EncodeToString(data))
	if err != nil {
		return err
	}
	return equal("updated history node", updated, fmt.Sprint(node))
}

func ResetLegacy(original string) Scenario {
	return Scenario{Name: "reset_legacy", Once: true, Run: func(ctx context.Context, env *Env) error {
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		parent, err := env.start(ctx, policyParent, enumspb.PARENT_CLOSE_POLICY_TERMINATE, true)
		if err != nil {
			return err
		}
		var childRun string
		if err := parent.Get(ctx, &childRun); err != nil {
			return err
		}
		child := resetWorkflow{env: env, id: parent.GetID() + "-child"}
		base := resetWorkflow{env: env, id: parent.GetID()}
		events, err := base.history(ctx, parent.GetRunID())
		if err != nil {
			return err
		}
		var finish int64
		for _, event := range events {
			if event.GetWorkflowTaskCompletedEventAttributes() != nil {
				finish = event.GetEventId()
			}
		}
		if finish <= 4 {
			return fmt.Errorf("no parent task after child failure")
		}
		if err := legacyResetBatch(ctx, childRun, 1, env.Namespace); err != nil {
			return err
		}
		if err := legacyResetBatch(ctx, parent.GetRunID(), 4, env.Namespace); err != nil {
			return err
		}
		// A second child references a namespace that no longer exists. Its reset
		// must fail without changing the current execution.
		other, err := env.start(ctx, policyParent, enumspb.PARENT_CLOSE_POLICY_TERMINATE, true)
		if err != nil {
			return err
		}
		var missingRun string
		if err := other.Get(ctx, &missingRun); err != nil {
			return err
		}
		missing := resetWorkflow{env: env, id: other.GetID() + "-child"}
		if err := legacyResetBatch(ctx, missingRun, 1, "missing-"+uuid.NewString()); err != nil {
			return err
		}
		// Restart even for Go so cached events cannot hide legacy data.
		if err := env.Cluster.SwapHistory(ctx, original); err != nil {
			return err
		}
		_, err = missing.reset(ctx, missingRun, uuid.NewString())
		var notFound *serviceerror.NamespaceNotFound
		if !errors.As(err, &notFound) {
			return fmt.Errorf("missing parent namespace returned %v", err)
		}
		nextChild, err := child.reset(ctx, childRun, uuid.NewString())
		if err != nil {
			return err
		}
		next, err := env.Client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
			Namespace: env.Namespace, WorkflowExecution: base.execution(parent.GetRunID()),
			Reason: "legacy child", RequestId: uuid.NewString(), WorkflowTaskFinishEventId: finish,
		})
		if err != nil {
			return err
		}
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		unchanged, err := env.Client.DescribeWorkflowExecution(ctx, missing.id, "")
		if err != nil {
			return err
		}
		if err := equal("current child after rejected reset", unchanged.GetWorkflowExecutionInfo().GetExecution().GetRunId(), missingRun); err != nil {
			return err
		}
		desc, err := env.Client.DescribeWorkflowExecution(ctx, child.id, nextChild)
		if err != nil {
			return err
		}
		info := desc.GetWorkflowExecutionInfo()
		if info.GetParentNamespaceId() != ns.GetNamespaceInfo().GetId() || !proto.Equal(info.GetParentExecution(), base.execution(parent.GetRunID())) {
			return fmt.Errorf("wrong parent after Go takeover: %v", info)
		}
		if err := wantResult(ctx, env.Client.GetWorkflow(ctx, base.id, next.GetRunId()), childRun); err != nil {
			return err
		}
		return env.Cluster.SwapHistory(ctx, original)
	}}
}

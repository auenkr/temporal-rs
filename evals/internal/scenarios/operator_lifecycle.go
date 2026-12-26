package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"
)

var OperatorLifecycle = Scenario{Name: "operator_lifecycle", Once: true, Run: operatorLifecycle}

func operatorLifecycle(ctx context.Context, e *Env) error {
	impl := os.Getenv("FRONTEND_IMPL")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || (impl != "go" && impl != "rust") || os.Getenv("DBNAME") != "operator_"+impl || os.Getenv("VISIBILITY_DBNAME") != "operator_"+impl+"_visibility" {
		return fmt.Errorf("expected disposable operator databases")
	}
	name := "evals-operator-" + uuid.NewString()
	if err := e.registerNamespace(ctx, name); err != nil {
		return err
	}
	svc := e.Client.WorkflowService()
	api := e.Client.OperatorService()
	describe := func(ns string) (*wf.DescribeNamespaceResponse, error) {
		return svc.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	}
	initial, err := describe(name)
	if err != nil {
		return err
	}
	id := initial.GetNamespaceInfo().GetId()
	if len(id) < 5 {
		return fmt.Errorf("missing namespace ID")
	}
	check := func(label string, err error, code codes.Code, msg string) error {
		s := serviceerror.ToStatus(err)
		fmt.Printf("operator_lifecycle %s %v %q\n", label, s.Code(), s.Message())
		if s.Code() != code || s.Message() != msg {
			return fmt.Errorf("%s got %v want %s %q", label, err, code, msg)
		}
		return nil
	}
	add := func(attrs map[string]enums.IndexedValueType) error {
		_, err := api.AddSearchAttributes(ctx, &op.AddSearchAttributesRequest{Namespace: name, SearchAttributes: attrs})
		return err
	}
	remove := func(keys ...string) error {
		_, err := api.RemoveSearchAttributes(ctx, &op.RemoveSearchAttributesRequest{Namespace: name, SearchAttributes: keys})
		return err
	}
	const keyword = enums.INDEXED_VALUE_TYPE_KEYWORD
	for _, tc := range []struct {
		label string
		err   error
		msg   string
	}{
		{"empty add", add(nil), "SearchAttributes are not set on request."},
		{"reserved add", add(map[string]enums.IndexedValueType{"WorkflowId": keyword}), "Search attribute WorkflowId is reserved by system."},
		{"unknown type", add(map[string]enums.IndexedValueType{"EvalUnknown": -1}), "Unknown search attribute type: -1."},
		{"empty remove", remove(), "SearchAttributes are not set on request."},
		{"reserved remove", remove("WorkflowId"), "Unable to remove non-custom search attributes: WorkflowId."},
	} {
		if err := check(tc.label, tc.err, codes.InvalidArgument, tc.msg); err != nil {
			return err
		}
	}
	attrs := map[string]enums.IndexedValueType{"EvalCategory": keyword, "EvalCount": enums.INDEXED_VALUE_TYPE_INT}
	for range 2 {
		if err := add(attrs); err != nil {
			return err
		}
	}
	list := func(want int) error {
		r, err := api.ListSearchAttributes(ctx, &op.ListSearchAttributesRequest{Namespace: name})
		if err != nil {
			return err
		}
		if len(r.CustomAttributes) != want || r.SystemAttributes["WorkflowId"] != keyword {
			return fmt.Errorf("unexpected list %v", r)
		}
		if want > 0 {
			for k, v := range attrs {
				if r.CustomAttributes[k] != v {
					return fmt.Errorf("missing %s", k)
				}
			}
		}
		return nil
	}
	if err := list(2); err != nil {
		return err
	}
	for range 2 {
		if err := remove("EvalCategory", "EvalCount"); err != nil {
			return err
		}
	}
	if err := list(0); err != nil {
		return err
	}
	_, err = api.DescribeNamespaceRestore(ctx, &op.DescribeNamespaceRestoreRequest{Namespace: name})
	if err := check("never restored", err, codes.NotFound, "Namespace "+name+" has never been restored."); err != nil {
		return err
	}
	_, err = api.SoftDeleteNamespace(ctx, &op.SoftDeleteNamespaceRequest{Namespace: "temporal-system"})
	if err := check("protected soft delete", err, codes.FailedPrecondition, "The system namespace can't be soft-deleted."); err != nil {
		return err
	}
	_, err = api.RestoreNamespace(ctx, &op.RestoreNamespaceRequest{Namespace: "temporal-system"})
	if err := check("protected restore", err, codes.FailedPrecondition, "The system namespace can't be restored."); err != nil {
		return err
	}
	if _, err := api.SoftDeleteNamespace(ctx, &op.SoftDeleteNamespaceRequest{NamespaceId: id}); err != nil {
		return fmt.Errorf("soft delete: %w", err)
	}
	state := func(ns string, want enums.NamespaceState) error {
		r, err := describe(ns)
		if err != nil {
			return err
		}
		info := r.GetNamespaceInfo()
		if info.GetState() != want || info.GetId() != id {
			return fmt.Errorf("%s expected %v got %v", ns, want, info)
		}
		return nil
	}
	if err := state(name, enums.NAMESPACE_STATE_SOFT_DELETED); err != nil {
		return err
	}
	if _, err := api.RestoreNamespace(ctx, &op.RestoreNamespaceRequest{Namespace: name}); err != nil {
		return fmt.Errorf("restore: %w", err)
	}
	if err := eventually(ctx, 90*time.Second, func() error {
		r, err := api.DescribeNamespaceRestore(ctx, &op.DescribeNamespaceRestoreRequest{NamespaceId: id})
		if err != nil {
			return err
		}
		if r.State != enums.NAMESPACE_RESTORE_STATE_COMPLETED || r.RunId == "" || r.HostCluster == "" {
			return fmt.Errorf("restore status %v", r)
		}
		return state(name, enums.NAMESPACE_STATE_REGISTERED)
	}); err != nil {
		return err
	}
	fmt.Println("operator_lifecycle restore completed")
	_, err = api.DeleteNamespace(ctx, &op.DeleteNamespaceRequest{Namespace: name, NamespaceId: id})
	if err := check("ambiguous delete", err, codes.InvalidArgument, "Only one of namespace name or Id should be set on request."); err != nil {
		return err
	}
	_, err = api.DeleteNamespace(ctx, &op.DeleteNamespaceRequest{Namespace: "temporal-system"})
	if err := check("protected delete", err, codes.FailedPrecondition, "unable to delete system namespace"); err != nil {
		return err
	}
	control, err := describe(e.Namespace)
	if err != nil {
		return err
	}
	controlID := control.GetNamespaceInfo().GetId()
	if controlID == "" || control.GetNamespaceInfo().GetState() != enums.NAMESPACE_STATE_REGISTERED {
		return fmt.Errorf("invalid control namespace %v", control)
	}
	controlRuns, err := startOperatorRuns(ctx, e)
	if err != nil {
		return fmt.Errorf("control: %w", err)
	}
	firstRuns, err := seedOperatorRuns(ctx, name)
	if err != nil {
		return fmt.Errorf("first target: %w", err)
	}
	if err := verifyOperatorStorage(ctx, id, 2); err != nil {
		return err
	}
	deleted, err := api.DeleteNamespace(ctx, &op.DeleteNamespaceRequest{Namespace: name, NamespaceDeleteDelay: durationpb.New(2 * time.Second)})
	if err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	want := name + "-deleted-" + id[:5]
	if deleted.DeletedNamespace != want {
		return fmt.Errorf("deleted name %q want %q", deleted.DeletedNamespace, want)
	}
	if err := state(want, enums.NAMESPACE_STATE_DELETED); err != nil {
		return err
	}
	_, err = describe(name)
	if serviceerror.ToStatus(err).Code() != codes.NotFound {
		return fmt.Errorf("original name after deletion: %v", err)
	}
	if err := verifyDeleteInput(ctx, svc, name, "", 2*time.Second); err != nil {
		return err
	}
	other := name + "-by-id"
	if err := e.registerNamespace(ctx, other); err != nil {
		return err
	}
	second, err := describe(other)
	if err != nil {
		return err
	}
	otherID := second.GetNamespaceInfo().GetId()
	if len(otherID) < 5 {
		return fmt.Errorf("missing second namespace ID")
	}
	secondRuns, err := seedOperatorRuns(ctx, other)
	if err != nil {
		return fmt.Errorf("second target: %w", err)
	}
	if err := verifyOperatorStorage(ctx, otherID, 2); err != nil {
		return err
	}
	prior := map[string]operatorRuns{id: firstRuns, otherID: secondRuns}
	byID, err := api.DeleteNamespace(ctx, &op.DeleteNamespaceRequest{NamespaceId: otherID})
	if err != nil || byID.GetDeletedNamespace() != other+"-deleted-"+otherID[:5] {
		return fmt.Errorf("delete by ID returned %v %v", byID, err)
	}
	if err := verifyDeleteInput(ctx, svc, "", otherID, 4*time.Second); err != nil {
		return err
	}
	for _, target := range []struct{ original, renamed, oldID string }{
		{name, want, id}, {other, byID.GetDeletedNamespace(), otherID},
	} {
		if err := verifyReclamation(ctx, svc, target.renamed); err != nil {
			return err
		}
		for _, req := range []*wf.DescribeNamespaceRequest{{Namespace: target.original}, {Namespace: target.renamed}, {Id: target.oldID}} {
			if _, err := svc.DescribeNamespace(ctx, req); serviceerror.ToStatus(err).Code() != codes.NotFound {
				return fmt.Errorf("expected removed namespace %v, got %v", req, err)
			}
		}
		if err := verifyNamespaceRows(ctx, target.oldID, target.renamed, target.original, ""); err != nil {
			return err
		}
		if err := verifyOperatorStorage(ctx, target.oldID, 0); err != nil {
			return err
		}
		if err := e.registerNamespace(ctx, target.original); err != nil {
			return fmt.Errorf("reuse %s: %w", target.original, err)
		}
		replacement, err := describe(target.original)
		if err != nil {
			return err
		}
		newID := replacement.GetNamespaceInfo().GetId()
		if newID == "" || newID == target.oldID || replacement.GetNamespaceInfo().GetState() != enums.NAMESPACE_STATE_REGISTERED {
			return fmt.Errorf("invalid replacement %v", replacement)
		}
		if _, err := svc.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Id: target.oldID}); serviceerror.ToStatus(err).Code() != codes.NotFound {
			return fmt.Errorf("old ID after reuse: %v", err)
		}
		if err := verifyNamespaceRows(ctx, target.oldID, target.renamed, target.original, newID); err != nil {
			return err
		}
		if err := verifyOperatorReuse(ctx, target.original, prior[target.oldID]); err != nil {
			return fmt.Errorf("reuse %s: %w", target.original, err)
		}
		fmt.Printf("operator_lifecycle removed %s reused %s old=%s new=%s\n", target.renamed, target.original, target.oldID, newID)
	}
	untouched, err := describe(e.Namespace)
	if err != nil || untouched.GetNamespaceInfo().GetId() != controlID || untouched.GetNamespaceInfo().GetState() != enums.NAMESPACE_STATE_REGISTERED {
		return fmt.Errorf("unrelated namespace changed: %v %v", untouched, err)
	}
	if err := verifyOperatorVisibility(ctx, svc, e.Namespace, controlRuns); err != nil {
		return err
	}
	if err := verifyOperatorStorage(ctx, controlID, 2); err != nil {
		return err
	}
	if err := e.Client.SignalWorkflow(ctx, operatorOpen, controlRuns[operatorOpen], finishSignal, "intact"); err != nil {
		return err
	}
	var result string
	if err := e.Client.GetWorkflow(ctx, operatorOpen, controlRuns[operatorOpen]).Get(ctx, &result); err != nil || result != "intact" {
		return fmt.Errorf("control result %q %v", result, err)
	}
	fmt.Printf("operator_lifecycle control intact %s %s\n", e.Namespace, controlID)
	return nil
}

func verifyReclamation(ctx context.Context, svc wf.WorkflowServiceClient, renamed string) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	req := &wf.GetWorkflowExecutionHistoryRequest{
		Namespace: "temporal-system", Execution: &common.WorkflowExecution{WorkflowId: "temporal-sys-reclaim-namespace-resources-workflow/" + renamed},
		WaitNewEvent: true, HistoryEventFilterType: enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT,
	}
	for {
		r, err := svc.GetWorkflowExecutionHistory(ctx, req)
		if err != nil {
			return fmt.Errorf("reclaim %s: %w", renamed, err)
		}
		events := r.GetHistory().GetEvents()
		if len(events) == 0 {
			req.NextPageToken = r.NextPageToken
			continue
		}
		closeEvent := events[len(events)-1]
		result := closeEvent.GetWorkflowExecutionCompletedEventAttributes().GetResult().GetPayloads()
		if len(result) != 1 {
			return fmt.Errorf("unexpected reclaim close %v", closeEvent)
		}
		var stats struct {
			NamespaceDeleted   bool
			DeleteSuccessCount int
			DeleteErrorCount   int
		}
		if err := json.Unmarshal(result[0].Data, &stats); err != nil || !stats.NamespaceDeleted || stats.DeleteSuccessCount != 2 || stats.DeleteErrorCount != 0 {
			return fmt.Errorf("unexpected reclaim result %s %v", result[0].Data, err)
		}
		fmt.Printf("operator_lifecycle reclaim %s %s\n", renamed, result[0].Data)
		return nil
	}
}

// Check the physical rows independently of either Frontend's namespace cache.
func verifyNamespaceRows(ctx context.Context, oldID, renamed, original, newID string) error {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", "temporal", "-d", os.Getenv("DBNAME"),
		"-v", "old="+oldID, "-v", "renamed="+renamed, "-v", "original="+original)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT name, encode(id, 'hex') FROM namespaces
WHERE id = decode(replace(:'old', '-', ''), 'hex') OR name IN (:'renamed', :'original');`)
	out, err := cmd.CombinedOutput()
	want := ""
	if newID != "" {
		want = original + "|" + strings.ReplaceAll(newID, "-", "")
	}
	if err != nil || strings.TrimSpace(string(out)) != want {
		return fmt.Errorf("physical rows %q want %q: %v", out, want, err)
	}
	return nil
}

func verifyDeleteInput(ctx context.Context, svc wf.WorkflowServiceClient, name, id string, delay time.Duration) error {
	const workflow = "temporal-sys-delete-namespace-workflow"
	r, err := svc.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{
		Namespace: "temporal-system", Execution: &common.WorkflowExecution{WorkflowId: workflow + "/" + name}, MaximumPageSize: 1,
	})
	if err != nil {
		return err
	}
	events := r.GetHistory().GetEvents()
	if len(events) == 0 {
		return fmt.Errorf("missing delete history")
	}
	started := events[0].GetWorkflowExecutionStartedEventAttributes()
	input := started.GetInput().GetPayloads()
	if started.GetWorkflowType().GetName() != workflow || started.GetTaskQueue().GetName() != "default-worker-tq" || len(input) != 1 {
		return fmt.Errorf("unexpected delete start %v", started)
	}
	var params struct {
		Namespace, NamespaceID string
		NamespaceDeleteDelay   time.Duration
		DeleteExecutionsConfig struct {
			DeleteActivityRPS, PageSize, PagesPerExecution, ConcurrentDeleteExecutionsActivities int
		}
	}
	if err := json.Unmarshal(input[0].Data, &params); err != nil {
		return err
	}
	cfg := params.DeleteExecutionsConfig
	if params.Namespace != name || params.NamespaceID != id || params.NamespaceDeleteDelay != delay || cfg.DeleteActivityRPS != 37 || cfg.PageSize != 81 || cfg.PagesPerExecution != 16 || cfg.ConcurrentDeleteExecutionsActivities != 2 {
		return fmt.Errorf("unexpected delete parameters %+v", params)
	}
	fmt.Printf("operator_lifecycle verified Worker input %+v\n", params)
	return nil
}

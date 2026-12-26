package scenarios

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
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
	deleted, err := api.DeleteNamespace(ctx, &op.DeleteNamespaceRequest{Namespace: name, NamespaceDeleteDelay: durationpb.New(time.Hour)})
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
	return nil
}

// Disposable dependency wrappers for the pinned Go restore component.
package restorenamespace

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	admin "go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"google.golang.org/grpc"
)

type evalVisibility struct {
	manager.VisibilityManager
	dir, id string
	resume  bool
}

type evalBean struct {
	client.Bean
	scope   *evalVisibility
	cluster string
}

type evalAdmin struct {
	admin.AdminServiceClient
	scope *evalVisibility
}

func (c *component) BindRestoreEval(dir, id string) {
	_, err := os.Stat(filepath.Join(dir, "resume"))
	if err != nil && !os.IsNotExist(err) {
		panic(err)
	}
	a := c.activities
	v := &evalVisibility{a.visibilityManager, dir, id, err == nil}
	a.visibilityManager = v
	a.clientBean = &evalBean{a.clientBean, v, a.currentCluster}
}

func (v *evalVisibility) CountWorkflowExecutions(ctx context.Context, req *manager.CountWorkflowExecutionsRequest) (*manager.CountWorkflowExecutionsResponse, error) {
	if v.resume || string(req.NamespaceID) != v.id || req.Namespace != "evals-restore-target" {
		panic("unexpected restore count")
	}
	return v.VisibilityManager.CountWorkflowExecutions(ctx, req)
}

func (v *evalVisibility) ListWorkflowExecutions(ctx context.Context, req *manager.ListWorkflowExecutionsRequestV2) (*manager.ListWorkflowExecutionsResponse, error) {
	if string(req.NamespaceID) != v.id || req.Namespace != "evals-restore-target" || req.PageSize != 1000 {
		panic("wrong restore list scope")
	}
	if v.resume {
		if len(req.NextPageToken) == 0 {
			panic("lost checkpoint")
		}
		path := filepath.Join(v.dir, "resumed.token")
		if _, err := os.Stat(path); os.IsNotExist(err) {
			if err := os.WriteFile(path, req.NextPageToken, 0600); err != nil {
				panic(err)
			}
		}
	} else if len(req.NextPageToken) > 0 {
		if err := os.WriteFile(filepath.Join(v.dir, "blocked.token"), req.NextPageToken, 0600); err != nil {
			panic(err)
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	page := *req
	page.PageSize = 1
	return v.VisibilityManager.ListWorkflowExecutions(ctx, &page)
}

func (b *evalBean) GetRemoteAdminClient(cluster string) (admin.AdminServiceClient, error) {
	if cluster != b.cluster {
		panic("unexpected restore cluster")
	}
	cl, err := b.Bean.GetRemoteAdminClient(cluster)
	if err != nil {
		return nil, err
	}
	return &evalAdmin{cl, b.scope}, nil
}

func (a *evalAdmin) CloseNamespaceRestore(ctx context.Context, req *admin.CloseNamespaceRestoreRequest, opts ...grpc.CallOption) (*admin.CloseNamespaceRestoreResponse, error) {
	if req.NamespaceId != a.scope.id {
		panic("unexpected restore close")
	}
	return a.AdminServiceClient.CloseNamespaceRestore(ctx, req, opts...)
}

func (a *evalAdmin) RefreshWorkflowTasks(ctx context.Context, req *admin.RefreshWorkflowTasksRequest, opts ...grpc.CallOption) (*admin.RefreshWorkflowTasksResponse, error) {
	if req.NamespaceId != a.scope.id || uuid.Validate(req.Execution.RunId) != nil {
		panic("unexpected refresh")
	}
	resp, err := a.AdminServiceClient.RefreshWorkflowTasks(ctx, req, opts...)
	if err == nil {
		f, e := os.OpenFile(filepath.Join(a.scope.dir, "refresh-"+req.Execution.RunId), os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
		if e != nil {
			panic(e)
		}
		_, e = fmt.Fprintf(f, "%d %s", os.Getpid(), req.Execution.WorkflowId)
		if f.Close() != nil || e != nil {
			panic("cannot record refresh")
		}
	}
	return resp, err
}

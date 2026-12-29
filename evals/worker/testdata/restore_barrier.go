// Disposable dependency wrappers for the pinned Go restore component.
package restorenamespace

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"
	admin "go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
)

type evalVisibility struct {
	manager.VisibilityManager
	dir     string
	targets map[string]string
	resume  bool
	lateID  func() string
}

func (v *evalVisibility) target(id string) string {
	if name := v.targets[id]; name != "" {
		return name
	}
	if v.lateID != nil && v.lateID() == id {
		return "evals-restore-second"
	}
	return ""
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
	v := &evalVisibility{VisibilityManager: a.visibilityManager, dir: dir, targets: map[string]string{id: "evals-restore-target"}, resume: err == nil}
	if os.Getenv("RESTORE_DISCOVERY") == "1" {
		// Guard the oracle's outgoing calls independently of its own job-ID lookup.
		v.lateID = sync.OnceValue(func() string {
			ns, err := a.namespaceRegistry.GetNamespace(namespace.Name("evals-restore-second"))
			if err != nil || ns.IsGlobalNamespace() || ns.ID().String() == primitives.SystemNamespaceID || ns.ID().String() == id {
				panic("unexpected late namespace")
			}
			return ns.ID().String()
		})
	}
	if data, readErr := os.ReadFile(filepath.Join(dir, "second.id")); readErr == nil {
		second := string(data)
		if uuid.Validate(second) != nil || second == id || second == primitives.SystemNamespaceID {
			panic("invalid second target")
		}
		v.targets[second] = "evals-restore-second"
	} else if !os.IsNotExist(readErr) {
		panic(readErr)
	}
	a.visibilityManager = v
	a.clientBean = &evalBean{a.clientBean, v, a.currentCluster}
}

func (v *evalVisibility) CountWorkflowExecutions(ctx context.Context, req *manager.CountWorkflowExecutionsRequest) (*manager.CountWorkflowExecutionsResponse, error) {
	if name := v.target(string(req.NamespaceID)); v.resume || name == "" || string(req.Namespace) != name {
		panic("unexpected restore count")
	}
	return v.VisibilityManager.CountWorkflowExecutions(ctx, req)
}

func (v *evalVisibility) ListWorkflowExecutions(ctx context.Context, req *manager.ListWorkflowExecutionsRequestV2) (*manager.ListWorkflowExecutionsResponse, error) {
	if name := v.target(string(req.NamespaceID)); name == "" || string(req.Namespace) != name || req.PageSize != 1000 {
		panic("wrong restore list scope")
	}
	if len(v.targets) > 1 || v.lateID != nil {
		if os.Getenv("RESTORE_OVERLAP") == "1" {
			page := *req
			page.PageSize = 1
			if req.Namespace == "evals-restore-second" {
				page.PageSize = 2
			}
			base := filepath.Join(v.dir, string(req.Namespace))
			if len(req.NextPageToken) > 0 {
				if _, err := os.Stat(base + ".midjoin"); err == nil {
					base += ".second"
				}
				if _, err := os.Stat(base + ".release"); os.IsNotExist(err) {
					if err := os.WriteFile(base+".token", req.NextPageToken, 0600); err != nil {
						return nil, err
					}
					for {
						if _, err := os.Stat(base + ".release"); err == nil {
							break
						} else if !os.IsNotExist(err) {
							return nil, err
						}
						select {
						case <-ctx.Done():
							return nil, ctx.Err()
						case <-time.After(50 * time.Millisecond):
						}
					}
				}
			}
			return v.VisibilityManager.ListWorkflowExecutions(ctx, &page)
		}
		return v.VisibilityManager.ListWorkflowExecutions(ctx, req)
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
	if a.scope.target(req.NamespaceId) == "" {
		panic("unexpected restore close")
	}
	return a.AdminServiceClient.CloseNamespaceRestore(ctx, req, opts...)
}

func (a *evalAdmin) RefreshWorkflowTasks(ctx context.Context, req *admin.RefreshWorkflowTasksRequest, opts ...grpc.CallOption) (*admin.RefreshWorkflowTasksResponse, error) {
	if a.scope.target(req.NamespaceId) == "" || uuid.Validate(req.Execution.RunId) != nil {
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

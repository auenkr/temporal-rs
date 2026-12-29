package deletenamespace

import (
    "context"
    "errors"
    "sync/atomic"
    "time"

    "go.temporal.io/sdk/temporal"
    "go.temporal.io/sdk/worker"
    "go.temporal.io/sdk/workflow"
    "go.temporal.io/server/common/cluster"
    "go.temporal.io/server/common/namespace"
    "go.temporal.io/server/common/persistence"
)

type lookupCluster struct { cluster.Metadata }
func (lookupCluster) GetCurrentClusterName() string { return "active" }

type LookupProbe struct {
    lookup *localActivities
    reads, checks, nexus, marks atomic.Int32
    resolved namespace.Name
    OnCall func(string)
}

func (probe *LookupProbe) record(name string) {
    if probe.OnCall!=nil {probe.OnCall(name)}
}

func NewLookupProbe(store persistence.MetadataManager, resolved string, protected bool) *LookupProbe {
    probe := &LookupProbe{resolved: namespace.Name(resolved)}
    probe.lookup = &localActivities{
        metadataManager: store,
        clusterMetadata: lookupCluster{},
        replicationResolverFactory: namespace.NewDefaultReplicationResolverFactory(),
        protectedNamespaces: func() []string {
            probe.record("ValidateProtectedNamespacesActivity")
            probe.checks.Add(1)
            time.Sleep(3*time.Second)
            if protected { return []string{resolved} }
            return nil
        },
        allowDeleteNamespaceIfNexusEndpointTarget: func() bool {
            probe.record("ValidateNexusEndpointsActivity")
            probe.nexus.Add(1)
            return true
        },
    }
    return probe
}

func (probe *LookupProbe) Counts() [4]int32 {
    return [4]int32{probe.reads.Load(),probe.checks.Load(),probe.nexus.Load(),probe.marks.Load()}
}

func (probe *LookupProbe) Register(w worker.Worker) {
    w.RegisterActivity(probe.GetNamespaceInfoActivity)
    w.RegisterActivity(probe.lookup.ValidateProtectedNamespacesActivity)
    w.RegisterActivity(probe.lookup.ValidateNexusEndpointsActivity)
    w.RegisterActivity(probe.MarkNamespaceDeletedActivity)
}

func (probe *LookupProbe) GetNamespaceInfoActivity(ctx context.Context, id namespace.ID, name namespace.Name) (getNamespaceInfoResult,error) {
    probe.record("lookup")
    probe.reads.Add(1)
    return probe.lookup.GetNamespaceInfoActivity(ctx,id,name)
}

func (probe *LookupProbe) MarkNamespaceDeletedActivity(_ context.Context,name namespace.Name) error {
    probe.record("MarkNamespaceDeletedActivity")
    probe.marks.Add(1)
    if name!=probe.resolved {return temporal.NewNonRetryableApplicationError("wrong name","Unexpected",nil)}
    time.Sleep(3*time.Second)
    return temporal.NewNonRetryableApplicationError("stop before mutation","Boundary",nil)
}

func (probe *LookupProbe) Prefix(ctx workflow.Context,id namespace.ID,name namespace.Name) (string,error) {
    local:=workflow.WithLocalActivityOptions(ctx,localActivityOptions)
    var info getNamespaceInfoResult
    if err:=workflow.ExecuteLocalActivity(local,probe.GetNamespaceInfoActivity,id,name).Get(ctx,&info);err!=nil{return "",err}
    err:=validateNamespace(ctx,info)
    if err==nil {
        err=workflow.ExecuteLocalActivity(local,probe.MarkNamespaceDeletedActivity,info.Namespace).Get(ctx,nil)
    }
    var app *temporal.ApplicationError
    if !errors.As(err,&app) || !app.NonRetryable() {return "",errors.New("unexpected validation outcome")}
    return app.Type(),nil
}

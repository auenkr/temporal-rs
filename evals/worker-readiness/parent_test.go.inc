package parentclosepolicy

import (
    "errors"
    "fmt"
    "os"
    "strings"
    "testing"

    "github.com/stretchr/testify/require"
    "go.temporal.io/sdk/activity"
    "go.temporal.io/sdk/client"
    "go.temporal.io/sdk/worker"
    "go.temporal.io/sdk/workflow"
    "go.temporal.io/server/common/dynamicconfig"
    "go.temporal.io/server/common/log"
    "go.temporal.io/server/common/membership"
    "go.temporal.io/server/common/metrics"
    "go.temporal.io/server/common/sdk"
)

type parentFactory struct {
    sdk.ClientFactory
    rows []string
    fail bool
}

type recorder struct {
    worker.Worker
    f *parentFactory
    queue string
}

func (f *parentFactory) GetSystemClient() client.Client { return nil }
func (f *parentFactory) NewWorker(_ client.Client, q string, o worker.Options) worker.Worker {
    f.rows=append(f.rows,fmt.Sprintf("%s options %s %d %d %d %d", q,o.Identity,o.MaxConcurrentWorkflowTaskPollers,o.MaxConcurrentActivityTaskPollers,o.MaxConcurrentWorkflowTaskExecutionSize,o.MaxConcurrentActivityExecutionSize))
    return &recorder{f:f, queue:q}
}
func (r *recorder) RegisterWorkflowWithOptions(_ any,o workflow.RegisterOptions) {
    r.f.rows=append(r.f.rows,r.queue+" workflow "+o.Name)
}
func (r *recorder) RegisterActivityWithOptions(_ any,o activity.RegisterOptions) {
    r.f.rows=append(r.f.rows,r.queue+" activity "+o.Name)
}
func (r *recorder) Start() error {
    if r.f.fail {r.f.rows=append(r.f.rows,r.queue+" rejected");return errors.New("fixture refusal")}
    r.f.rows=append(r.f.rows,r.queue+" start")
    return nil
}
func (r *recorder) Stop() { r.f.rows=append(r.f.rows,r.queue+" stop") }

func TestIsolatedParentComposition(t *testing.T) {
    dc:=dynamicconfig.NewNoopCollection()
    f:=&parentFactory{}
    for _,fail:=range []bool{false,true} {
        f.fail=fail
        p:=New(&BootstrapParams{
            SdkClientFactory:f, Logger:log.NewNoopLogger(), MetricsHandler:metrics.NoopMetricsHandler,
            HostInfo:membership.NewHostInfoFromAddress("127.0.0.1:7239"),
            Config:Config{
                MaxConcurrentActivityExecutionSize:dynamicconfig.WorkerParentCloseMaxConcurrentActivityExecutionSize.Get(dc),
                MaxConcurrentWorkflowTaskExecutionSize:dynamicconfig.WorkerParentCloseMaxConcurrentWorkflowTaskExecutionSize.Get(dc),
                MaxConcurrentActivityTaskPollers:dynamicconfig.WorkerParentCloseMaxConcurrentActivityTaskPollers.Get(dc),
                MaxConcurrentWorkflowTaskPollers:dynamicconfig.WorkerParentCloseMaxConcurrentWorkflowTaskPollers.Get(dc),
            },
        })
        p.Stop()
        err:=p.Start()
        if fail { require.ErrorContains(t,err,"fixture refusal") } else { require.NoError(t,err) }
        p.Stop()
    }
    require.Len(t,f.rows,9)
    require.NoError(t,os.WriteFile(os.Getenv("QUEUE_RESULTS")+"/go.txt",[]byte(strings.Join(f.rows,"\n")+"\n"),0600))
}

package deletenamespace

import (
    "encoding/json"
    "os"
    "reflect"
    "sort"
    "testing"

    "github.com/stretchr/testify/require"
    "go.temporal.io/sdk/worker"
    "go.temporal.io/sdk/workflow"
)

type registrationProbe struct {
    worker.Registry
    Workflows []string
    Locals []string
}

func (p *registrationProbe) RegisterWorkflowWithOptions(_ interface{}, opts workflow.RegisterOptions) {
    p.Workflows=append(p.Workflows,opts.Name)
}

func (p *registrationProbe) RegisterActivity(a interface{}) {
    typ:=reflect.TypeOf(a)
    for i:=0;i<typ.NumMethod();i++ { p.Locals=append(p.Locals,typ.Method(i).Name) }
}

func TestFamilyRegistration(t *testing.T) {
    probe:=&registrationProbe{}
    (&deleteNamespaceComponent{}).RegisterWorkflow(probe)
    sort.Strings(probe.Locals)
    data,err:=json.Marshal([][]string{probe.Workflows,probe.Locals})
    require.NoError(t,err)
    t.Log(string(data))
    require.NoError(t,os.WriteFile(os.Getenv("FAMILY_REFERENCE"),data,0600))
}

package worker

import (
	"encoding/json"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/sdk"
	"os"
	"path/filepath"
	"testing"
)

type hostProbe struct {
	sdkworker.Worker
	host  string
	trace *[]string
}

func (p hostProbe) Start() error { *p.trace = append(*p.trace, "start-"+p.host); return nil }
func (p hostProbe) Stop()        { *p.trace = append(*p.trace, "stop-"+p.host) }

type hostFactory struct {
	sdk.ClientFactory
	probe hostProbe
	t     *testing.T
}

func (f hostFactory) GetSystemClient() client.Client { return nil }
func (f hostFactory) NewWorker(_ client.Client, q string, o sdkworker.Options) sdkworker.Worker {
	require.Equal(f.t, primitives.DefaultWorkerTaskQueue, q)
	require.Equal(f.t, "temporal-system@"+f.probe.host, o.Identity)
	return f.probe
}
func TestPerHostManager(t *testing.T) {
	var trace []string
	var hosts []*workerManager
	for _, id := range []string{"a", "b"} {
		m := NewWorkerManager(nil, log.NewNoopLogger(), hostFactory{probe: hostProbe{host: id, trace: &trace}, t: t}, membership.NewHostInfoFromAddress(id))
		m.Start()
		m.Start()
		hosts = append(hosts, m)
	}
	for _, m := range hosts {
		m.Stop()
		m.Stop()
	}
	require.Equal(t, []string{"start-a", "start-b", "stop-a", "stop-b"}, trace)
	data, err := json.Marshal(trace)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("HOST_RESULTS"), "go.json"), data, 0600))
}

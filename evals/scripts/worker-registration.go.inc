package worker

import (
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/worker/dlq"
	"go.temporal.io/server/service/worker/migration"
	"go.temporal.io/server/service/worker/restorenamespace"
	workercommon "go.temporal.io/server/service/worker/common"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

type manifestFactory struct {
	sdk.ClientFactory
	t                   *testing.T
	rows, local, remote []string
}
type manifestWorker struct {
	sdkworker.Worker
	factory *manifestFactory
	queue   string
	local   bool
}

func (m *manifestFactory) GetSystemClient() client.Client { return nil }
func (m *manifestFactory) NewWorker(_ client.Client, q string, o sdkworker.Options) sdkworker.Worker {
	if q != primitives.DefaultWorkerTaskQueue {
		if o.LocalActivityWorkerOnly {
			require.Equal(m.t, primitives.MigrationShardedActivityTQ, q)
			require.False(m.t, o.DisableWorkflowWorker)
		} else {
			require.True(m.t, o.DisableWorkflowWorker)
		}
	}
	return &manifestWorker{factory: m, queue: q, local: o.LocalActivityWorkerOnly}
}
func (w *manifestWorker) Start() error { return nil }
func (w *manifestWorker) Stop()        {}
func (w *manifestWorker) RegisterWorkflowWithOptions(_ any, o workflow.RegisterOptions) {
	w.factory.rows = append(w.factory.rows, w.queue+" workflow "+o.Name)
}
func (w *manifestWorker) RegisterActivity(a any) {
	w.RegisterActivityWithOptions(a, activity.RegisterOptions{})
}
func (w *manifestWorker) RegisterActivityWithOptions(a any, o activity.RegisterOptions) {
	record := func(n string) {
		if w.local {
			w.factory.local = append(w.factory.local, n)
			return
		}
		if w.queue == primitives.MigrationShardedActivityTQ {
			w.factory.remote = append(w.factory.remote, n)
		}
		w.factory.rows = append(w.factory.rows, w.queue+" activity "+n)
	}
	typ := reflect.TypeOf(a)
	if typ.Kind() == reflect.Func {
		record(o.Name)
		return
	}
	for i := 0; i < typ.NumMethod(); i++ {
		record(o.Name + typ.Method(i).Name)
	}
}
func TestGlobalQueueManifest(t *testing.T) {
	f := &manifestFactory{t: t}
	manager := NewWorkerManager(append(migration.EvalRegistrations(), dlq.EvalRegistration()), log.NewNoopLogger(), f, membership.NewHostInfoFromAddress("fixture"))
	manager.Start()
	manager.Stop()
	require.Len(t, f.local, 15)
	require.ElementsMatch(t, f.local, f.remote)
	sort.Strings(f.rows)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("REGISTRATION_RESULTS"), "go.txt"), []byte(strings.Join(f.rows, "\n")+"\n"), 0600))
	require.Len(t, f.rows, 72)
}

func TestRestoreQueueManifest(t *testing.T) {
	f := &manifestFactory{t: t}
	components := []workercommon.WorkerComponent{dlq.EvalRegistration(), restorenamespace.EvalRegistration()}
	manager := NewWorkerManager(components, log.NewNoopLogger(), f, membership.NewHostInfoFromAddress("fixture"))
	manager.Start()
	manager.Stop()
	require.Empty(t, f.local)
	require.Len(t, f.rows, 10)
	sort.Strings(f.rows)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("REGISTRATION_RESULTS"), "restore-go.txt"), []byte(strings.Join(f.rows, "\n")+"\n"), 0600))
}

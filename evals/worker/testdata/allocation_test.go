package worker

import (
	"fmt"
	"os"
	"testing"

	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/namespace"
)

type orderedHosts struct {
	membership.ServiceResolver
	hosts []membership.HostInfo
}

func (r orderedHosts) LookupN(key string, n int) []membership.HostInfo {
	if key != "namespace-id" {
		panic("unexpected lookup key")
	}
	return r.hosts[:min(n, len(r.hosts))]
}

func TestRustWorkerAllocation(t *testing.T) {
	out, err := os.Create(os.Getenv("WORKER_ALLOCATION"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	ns := namespace.NewLocalNamespaceForTest(&persistence.NamespaceInfo{Id: "namespace-id", Name: "customer"}, nil, "active")
	ring := orderedHosts{}
	for size := 1; size <= 12; size++ {
		ring.hosts = append(ring.hosts, membership.NewHostInfoFromAddress(fmt.Sprint(size)))
		for count := range 65 {
			for local := 0; local <= size; local++ {
				w := perNamespaceWorker{wm: &PerNamespaceWorkerManager{
					serviceResolver: ring,
					self:            membership.NewHostInfoFromAddress(fmt.Sprint(local)),
				}}
				got, err := w.getWorkerAllocation(refreshArgs{ns: ns, count: count})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := fmt.Fprintln(out, size, count, local, got.total, got.local); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}

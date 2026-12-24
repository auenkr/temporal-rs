package historyqueues

import (
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"testing"

	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/queues"
)

//go:embed priority.txt
var priorities string

type missingRegistry struct{ namespace.Registry }

func (missingRegistry) GetNamespaceByID(namespace.ID) (*namespace.Namespace, error) {
	return nil, errors.New("unknown namespace")
}

type executable struct {
	queues.Executable
	kind enumsspb.TaskType
}

func (e executable) GetType() enumsspb.TaskType { return e.kind }
func (executable) GetNamespaceID() string       { return "missing" }

func TestPriorities(t *testing.T) {
	assigner := queues.NewPriorityAssigner(missingRegistry{}, "current")
	for _, line := range strings.Split(strings.TrimSpace(priorities), "\n") {
		var id int32
		var want string
		if _, err := fmt.Sscan(line, &id, &want); err != nil {
			t.Fatal(err)
		}
		if got := assigner.Assign(executable{kind: enumsspb.TaskType(id)}).String(); got != want {
			t.Errorf("task %d got %s, want %s", id, got, want)
		}
	}
}

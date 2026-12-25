// Overlay exposes the pinned validator's private result tags without running handleFailures.
package executions

import (
	"context"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/namespace"
	"google.golang.org/protobuf/types/known/durationpb"
	"time"
)

type fixtureRegistry struct{ namespace.Registry }

func (fixtureRegistry) GetNamespaceByID(id namespace.ID) (*namespace.Namespace, error) {
	return namespace.NewLocalNamespaceForTest(&pb.NamespaceInfo{Id: string(id), Name: "evals-execution"}, &pb.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)}, "active"), nil
}
func ValidateForEval(ctx context.Context, state *pb.WorkflowMutableState) ([]string, error) {
	validator := NewMutableStateValidator(fixtureRegistry{}, func() time.Duration { return 2 * time.Hour })
	results, err := validator.Validate(ctx, &MutableState{WorkflowMutableState: state})
	var tags []string
	for _, result := range results {
		tags = append(tags, result.failureType)
	}
	return tags, err
}

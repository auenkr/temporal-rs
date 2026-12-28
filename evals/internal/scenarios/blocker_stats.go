package scenarios

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

type blockerRead struct{}
type blockerStats struct{}

func (blockerStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (blockerStats) HandleConn(context.Context, stats.ConnStats)                       {}
func (blockerStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }

// A stats End records one gRPC attempt inside the SDK's history iterator.
func (blockerStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	end, ok := event.(*stats.End)
	if !ok {
		return
	}
	if run, ok := ctx.Value(blockerRead{}).(string); ok {
		fmt.Printf("blocker-attempt run=%s start=%s end=%s code=%s\n", run,
			end.BeginTime.UTC().Format(time.RFC3339Nano), end.EndTime.UTC().Format(time.RFC3339Nano), status.Code(end.Error))
	}
}

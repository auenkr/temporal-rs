package scenarios

import (
	"context"
	"fmt"

	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type nexusCompletionTrace struct {
	calls      int
	successes  []proto.Message
	duplicates []string
}

func (trace *nexusCompletionTrace) record(ctx context.Context, method string, request, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
	err := invoke(ctx, method, request, reply, conn, options...)
	trace.calls++
	fmt.Printf("nexus direct call=%d method=%s code=%s\n", trace.calls, method, status.Code(err))
	if err == nil {
		trace.successes = append(trace.successes, proto.Clone(request.(proto.Message)))
	} else if len(trace.successes) > len(trace.duplicates) {
		accepted := trace.successes[len(trace.successes)-1]
		if !proto.Equal(accepted, request.(proto.Message)) || status.Code(err) != codes.NotFound {
			return status.Error(codes.Internal, "expected exact duplicate completion rejection")
		}
		trace.duplicates = append(trace.duplicates, status.Convert(err).Message())
	}
	return err
}

func (trace *nexusCompletionTrace) replay(ctx context.Context, count int) error {
	if trace.calls != count*5 || len(trace.successes) != count || len(trace.duplicates) != count {
		return fmt.Errorf("unexpected completion trace: calls=%d successes=%d duplicates=%d", trace.calls, len(trace.successes), len(trace.duplicates))
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := historyservice.NewHistoryServiceClient(conn)
	for index, accepted := range trace.successes {
		switch request := accepted.(type) {
		case *historyservice.CompleteNexusOperationRequest:
			_, err = service.CompleteNexusOperation(ctx, request)
		case *historyservice.CompleteNexusOperationChasmRequest:
			_, err = service.CompleteNexusOperationChasm(ctx, request)
		default:
			return fmt.Errorf("unexpected completion request %T", request)
		}
		if status.Code(err) != codes.NotFound || status.Convert(err).Message() != trace.duplicates[index] {
			return fmt.Errorf("Go replay %d: got %v, want NotFound %q", index, err, trace.duplicates[index])
		}
		fmt.Printf("nexus direct replay=%d code=%s same_message=true\n", index, status.Code(err))
	}
	return nil
}

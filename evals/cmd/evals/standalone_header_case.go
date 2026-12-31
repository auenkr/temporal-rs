package main

import (
	"context"
	"fmt"
	"strings"

	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Exercise the public gRPC map before it becomes an HTTP header. Both
// frontends write to the same Go History, with distinct operation IDs.
func (s *standaloneTargets) checkNexusHeaderCase(ctx context.Context, api wf.WorkflowServiceClient, ns, writer string) error {
	const key = "X-İ"
	normalized := strings.ToLower(key)
	value := strings.Repeat("v", 8192-len(normalized))
	for _, tc := range []struct{ key, value, message string }{
		{"Request-Tİmeout", "1s", `nexus_header contains a disallowed key: "Request-Tİmeout"`},
		{key, value + "v", "nexus_header exceeds size limit"},
	} {
		req := s.nexusStart(ns, "invalid-header-"+writer)
		req.NexusHeader = map[string]string{tc.key: tc.value}
		_, err := api.StartNexusOperationExecution(ctx, req)
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != tc.message {
			return fmt.Errorf("%s Nexus header %q: %v", writer, tc.key, err)
		}
	}
	req := s.nexusStart(ns, "header-boundary-"+writer)
	req.NexusHeader = map[string]string{key: value}
	started, err := api.StartNexusOperationExecution(ctx, req)
	if err != nil || !started.GetStarted() || started.GetRunId() == "" {
		return fmt.Errorf("%s Nexus header at limit: %v %v", writer, started, err)
	}
	desc, err := api.DescribeNexusOperationExecution(ctx, &wf.DescribeNexusOperationExecutionRequest{
		Namespace: ns, OperationId: req.OperationId, RunId: started.RunId,
	})
	headers := desc.GetInfo().GetNexusHeader()
	if err != nil || desc.GetRunId() != started.RunId || len(headers) != 1 || headers[normalized] != value {
		return fmt.Errorf("%s stored Nexus header %q: keys=%d bytes=%d err=%v", writer, normalized, len(headers), len(headers[normalized]), err)
	}
	fmt.Printf("Nexus header parity writer=%s stored=%q bytes=8192 oversized=rejected reserved=rejected\n", writer, normalized)
	return s.checkHeaderCollisions(ctx, api, ns, writer)
}

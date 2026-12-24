package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/historyservice/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/protobuf/proto"
)

type standaloneCallback struct {
	token     string
	state     enumspb.NexusOperationExecutionStatus
	want      *historyservice.CompleteNexusOperationChasmRequest
	responses [2]nexusHTTPResult
}

type standaloneHTTP [][2]standaloneCallback

func prepareStandaloneHTTP(ctx context.Context, ns string) (standaloneHTTP, error) {
	c, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	env := &scenarios.Env{Client: c, Namespace: ns}
	var cases standaloneHTTP
	for _, state := range []enumspb.NexusOperationExecutionStatus{
		enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED,
		enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED,
		enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED,
	} {
		var pair [2]standaloneCallback
		for i := range pair {
			token, want, err := scenarios.StartStandaloneHTTP(ctx, env, state)
			if err != nil {
				return nil, fmt.Errorf("prepare standalone %s: %w", state, err)
			}
			pair[i] = standaloneCallback{token: token, state: state, want: want}
		}
		cases = append(cases, pair)
	}
	return cases, nil
}

func (cases standaloneHTTP) complete(ctx context.Context, ns string, side int) error {
	for i := range cases {
		op := &cases[i][side]
		path := "/nexus/callback"
		if (i+side)%2 == 0 {
			path = "/namespaces/" + ns + path
		}
		state, body := "succeeded", string(op.want.GetSuccess().GetData())
		if failure := op.want.GetFailure(); failure != nil {
			state = "failed"
			if failure.GetCanceledFailureInfo() != nil {
				state = "canceled"
			}
			// No cancellation info on the wire. The completion state must supply it.
			body = fmt.Sprintf(`{"message":%q,"metadata":{"type":"temporal.api.failure.v1.Failure"},"details":{}}`, failure.Message)
		}
		for attempt, code := range []int{http.StatusOK, http.StatusBadRequest} {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1:7243"+path, strings.NewReader(body))
			if err != nil {
				return err
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Nexus-Operation-State", state)
			req.Header.Set("Temporal-Callback-Token", op.token)
			req.Header.Set("Nexus-Operation-Token", "async-token")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return err
			}
			data, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || resp.StatusCode != code {
				return fmt.Errorf("%s attempt %d: HTTP %d %q, %v", state, attempt, resp.StatusCode, data, err)
			}
			op.responses[attempt] = recordNexusHTTP(resp, data)
		}
		fmt.Printf("standalone %s HTTP responses %+v\n", state, op.responses)
		if side == 1 && cases[i][0].responses != op.responses {
			return fmt.Errorf("%s Go %+v Rust %+v", state, cases[i][0].responses, op.responses)
		}
	}
	return nil
}

func (cases standaloneHTTP) verify(ctx context.Context, wf workflowservice.WorkflowServiceClient, ns string) error {
	for _, pair := range cases {
		for _, op := range pair {
			_, id, run, err := commonnexus.CompletionTarget(op.want.Completion)
			if err != nil {
				return err
			}
			for _, runID := range []string{run, ""} {
				desc, err := wf.DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
					Namespace: ns, OperationId: id, RunId: runID, IncludeOutcome: true,
				})
				if err != nil {
					return err
				}
				if desc.RunId != run || desc.GetInfo().GetStatus() != op.state || !proto.Equal(desc.GetResult(), op.want.GetSuccess()) || !proto.Equal(desc.GetFailure(), op.want.GetFailure()) {
					return fmt.Errorf("Go reread %s operation %s run %q: %v", op.state, id, runID, desc)
				}
			}
		}
	}
	return nil
}

package deletenamespace

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	p "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.uber.org/mock/gomock"
)

func TestNexusValidationRegistry(t *testing.T) {
	const activity = "ValidateNexusEndpointsActivity"
	type scenario struct {
		Name, ID string
		Bypass   bool
		Pages    []string
	}
	data, err := os.ReadFile(os.Getenv("NEXUS_CASES"))
	require.NoError(t, err)
	var cases []scenario
	require.NoError(t, json.Unmarshal(data, &cases))
	require.Len(t, cases, 10)
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	var current scenario
	var calls [][]any
	endpoints := persistence.NewMockNexusEndpointManager(gomock.NewController(t))
	endpoints.EXPECT().ListNexusEndpoints(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, req *persistence.ListNexusEndpointsRequest) (*persistence.ListNexusEndpointsResponse, error) {
		i := len(calls)
		calls = append(calls, []any{req.LastKnownTableVersion, req.PageSize, fmt.Sprintf("%x", req.NextPageToken)})
		page := current.Pages[i]
		res := &persistence.ListNexusEndpointsResponse{TableVersion: 87}
		if i+1 < len(current.Pages) {
			res.NextPageToken = []byte{0, 255, byte(i + 1)}
		}
		spec := &p.NexusEndpointSpec{Name: fmt.Sprintf("endpoint-%d", i)}
		switch page {
		case "empty":
			return res, nil
		case "unavailable":
			return nil, serviceerror.NewUnavailable("offline")
		case "not-found":
			return nil, serviceerror.NewNotFound("gone")
		case "absent":
			spec = nil
		case "external":
			spec.Target = &p.NexusEndpointTarget{Variant: &p.NexusEndpointTarget_External_{External: &p.NexusEndpointTarget_External{Url: "https://example.invalid"}}}
		case "match", "other":
			id := "other"
			if page == "match" {
				id = "wanted"
			}
			spec.Target = &p.NexusEndpointTarget{Variant: &p.NexusEndpointTarget_Worker_{Worker: &p.NexusEndpointTarget_Worker{NamespaceId: id}}}
		default:
			panic(page)
		}
		res.Entries = []*p.NexusEndpointEntry{{Endpoint: &p.NexusEndpoint{Spec: spec}}}
		return res, nil
	}).AnyTimes()
	component := &deleteNamespaceComponent{
		nexusEndpointManager: endpoints, logger: log.NewNoopLogger(),
		allowDeleteNamespaceIfNexusEndpointTarget: func() bool { return current.Bypass },
		nexusEndpointListDefaultPageSize:          func() int { return 2 + len(calls) },
	}
	env.RegisterActivity(component.deleteNamespaceLocalActivities())
	var rows [][]any
	for _, c := range cases {
		current, calls = c, [][]any{}
		_, err := env.ExecuteActivity(activity, namespace.ID(c.ID), namespace.Name("orders"))
		chain := [][]any{}
		for err != nil {
			var app *temporal.ApplicationError
			require.True(t, errors.As(err, &app), "%v", err)
			chain = append(chain, []any{app.Type(), app.NonRetryable(), app.Message()})
			err = app.Unwrap()
		}
		rows = append(rows, []any{c.Name, activity, calls, chain})
	}
	raw, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "go.json"), raw, 0600))
}

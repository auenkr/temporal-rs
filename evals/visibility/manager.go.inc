package visibility

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
	"go.temporal.io/server/common/searchattribute"
	"google.golang.org/protobuf/proto"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestElasticsearchManagerParity(t *testing.T) {
	const ns = "bfd5c907-f899-4baf-a7b2-2ab85e623ebd"
	base, err := url.Parse("http://127.0.0.1:19200")
	require.NoError(t, err)
	cfg := &esconfig.Config{URL: *base, Version: "v8", Indices: map[string]string{esconfig.VisibilityAppName: "temporal_visibility_v1_eval_list"}}
	mapper := searchattribute.NewTestMapperProvider(&searchattribute.TestMapper{})
	logger := log.NewNoopLogger()
	es, err := elasticsearch.NewVisibilityStore(cfg, nil, searchattribute.NewTestEsProvider(), mapper, nil, nil, dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true), metrics.NoopMetricsHandler, logger)
	require.NoError(t, err)
	m := newVisibilityManagerImpl(es, logger, mapper, nil, nil)
	defer m.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	rust := func(op, q string, token []byte, out proto.Message) bool {
		input, err := json.Marshal(map[string]any{"operation": op, "query": q, "size": 2, "token": json.RawMessage(token)})
		require.NoError(t, err)
		cmd := exec.CommandContext(ctx, os.Getenv("RUST_LIST_EVAL"))
		cmd.Stdin = bytes.NewReader(input)
		data, err := cmd.CombinedOutput()
		require.NoError(t, err, string(data))
		text := strings.TrimSpace(string(data))
		if text == "invalid" {
			return false
		}
		raw, err := base64.StdEncoding.DecodeString(text)
		require.NoError(t, err)
		require.NoError(t, proto.Unmarshal(raw, out))
		return true
	}
	for _, q := range []string{"", "AliasForCustomKeywordField = 'red'", "ExecutionStatus = 'Running'", "ORDER BY AliasForCustomIntField ASC", "RunId = 'absent'", "GROUP BY ExecutionStatus"} {
		var token []byte
		for page := 0; ; page++ {
			require.Less(t, page, 8)
			g, err := m.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{NamespaceID: ns, Namespace: "test-namespace", Query: q, PageSize: 2, NextPageToken: token})
			r := &api.ListWorkflowExecutionsResponse{}
			ok := rust("public-list", q, token, r)
			if q == "GROUP BY ExecutionStatus" {
				require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
				require.False(t, ok)
				break
			}
			require.NoError(t, err)
			require.True(t, ok)
			require.Len(t, r.Executions, len(g.Executions))
			for i, e := range g.Executions {
				require.True(t, proto.Equal(e, r.Executions[i]), "%q Go %v Rust %v", q, e, r.Executions[i])
				require.Contains(t, e.GetSearchAttributes().GetIndexedFields(), "AliasForCustomKeywordField")
				require.Contains(t, e.GetMemo().GetFields(), "note")
			}
			require.Equal(t, len(g.NextPageToken) == 0, len(r.NextPageToken) == 0)
			if len(g.NextPageToken) == 0 {
				break
			}
			token = g.NextPageToken
			if page%2 == 0 {
				token = r.NextPageToken
			}
		}
		t.Logf("public list %q matched", q)
	}
	for _, q := range []string{"", "RunId = 'absent'", "AliasForCustomKeywordField = 'red'", "GROUP BY ExecutionStatus", "GROUP BY TemporalNamespaceDivision", "GROUP BY WorkflowId"} {
		g, err := m.CountWorkflowExecutions(ctx, &manager.CountWorkflowExecutionsRequest{NamespaceID: ns, Namespace: "test-namespace", Query: q})
		r := &api.CountWorkflowExecutionsResponse{}
		ok := rust("public-count", q, nil, r)
		if q == "GROUP BY WorkflowId" {
			require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			require.False(t, ok)
			continue
		}
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, proto.Equal(&api.CountWorkflowExecutionsResponse{Count: g.Count, Groups: g.Groups}, r), q)
		t.Logf("public count %q matched %d", q, r.Count)
	}
}

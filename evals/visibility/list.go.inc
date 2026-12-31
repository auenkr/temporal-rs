package elasticsearch

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/client"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
)

const listIndex = "temporal_visibility_v1_eval_list"

type listPage struct {
	Rows    [][]any
	Token   map[string]any
	Invalid bool
}

func (s *ESVisibilitySuite) rustPage(query string, size int, token json.RawMessage) listPage {
	input, err := json.Marshal(map[string]any{"query": query, "size": size, "token": token})
	s.NoError(err)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Getenv("RUST_LIST_EVAL"))
	cmd.Stdin = bytes.NewReader(input)
	output, err := cmd.CombinedOutput()
	s.NoError(err, string(output))
	var result listPage
	d := json.NewDecoder(bytes.NewReader(output))
	d.UseNumber()
	s.NoError(d.Decode(&result), string(output))
	return result
}

func (s *ESVisibilitySuite) goPage(query string, size int, token []byte) listPage {
	page, err := s.visibilityStore.ListWorkflowExecutions(context.Background(), &manager.ListWorkflowExecutionsRequestV2{
		Namespace: testNamespace, NamespaceID: testNamespaceID, PageSize: size, Query: query, NextPageToken: token,
	})
	if err != nil {
		s.ErrorAs(err, new(*serviceerror.InvalidArgument))
		return listPage{Invalid: true}
	}
	result := listPage{Rows: [][]any{}}
	for _, e := range page.Executions {
		attrs := map[string]any{}
		for name, p := range e.SearchAttributes.GetIndexedFields() {
			attrs[name] = base64.StdEncoding.EncodeToString(p.Data)
		}
		result.Rows = append(result.Rows, []any{e.RunID, e.WorkflowID, e.NamespaceID, e.TypeName, json.Number(fmt.Sprint(int32(e.Status))),
			e.StartTime.Format(time.RFC3339Nano), e.ExecutionTime.Format(time.RFC3339Nano), e.CloseTime.Format(time.RFC3339Nano),
			json.Number(fmt.Sprint(e.ExecutionDuration.Nanoseconds())), json.Number(fmt.Sprint(e.HistoryLength)),
			json.Number(fmt.Sprint(e.HistorySizeBytes)), json.Number(fmt.Sprint(e.StateTransitionCount)),
			e.TaskQueue, e.ParentWorkflowID, e.ParentRunID, e.RootWorkflowID, e.RootRunID,
			base64.StdEncoding.EncodeToString(e.Memo.GetData()), e.Memo.GetEncodingType().String(), attrs})
	}
	if len(page.NextPageToken) > 0 {
		d := json.NewDecoder(bytes.NewReader(page.NextPageToken))
		d.UseNumber()
		s.NoError(d.Decode(&result.Token))
	}
	return result
}

func (s *ESVisibilitySuite) TestListNode() {
	base, err := url.Parse(nodeURL)
	s.NoError(err)
	c, err := client.NewClient(&esconfig.Config{URL: *base, Version: "v8"}, &http.Client{Timeout: 10 * time.Second}, log.NewNoopLogger())
	s.NoError(err)
	v := s.visibilityStore
	v.index = listIndex
	v.esClient = c
	v.metricsHandler = metrics.NoopMetricsHandler
	for i, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		language := []string{"go", "rust"}[i%2]
		row := 1
		if i >= 3 && i <= 5 {
			row = 3
		}
		w := capturedWrite(s.T(), language, listIndex, row, int64(100+i))
		d := w.Request.Doc
		w.Request.ID = GetDocID("wf-"+id, id)
		d["WorkflowId"] = "wf-" + id
		d["RunId"] = id
		d["NamespaceId"] = testNamespaceID.String()
		d["StartTime"] = time.Unix(1700000000, int64(i+1)).UTC().Format(time.RFC3339Nano)
		d["ExecutionTime"] = d["StartTime"]
		d["CustomKeywordField"] = []string{"blue", "red"}[i%2]
		d["CustomIntField"] = int64(9007199254740993 + i)
		if row == 3 {
			closeNs := int64(10)
			if id == "f" {
				closeNs = 9
			}
			d["CloseTime"] = time.Unix(1700000001, closeNs).UTC().Format(time.RFC3339Nano)
			d["HistoryLength"] = i + 1
		}
		if id == "g" {
			d["TemporalNamespaceDivision"] = "hidden"
		}
		if id == "h" {
			d["NamespaceId"] = "another"
		}
		s.Equal([]string{"ACK"}, sendNodeBatch(s.T(), language, []nodeWrite{w}))
	}
	resp, err := http.Post(nodeURL+"/"+listIndex+"/_refresh", "application/json", nil)
	s.NoError(err)
	resp.Body.Close()
	s.Equal(200, resp.StatusCode)
	for _, tc := range []struct {
		q    string
		size int
		ids  string
	}{
		{"", 2, "cbaedf"},
		{"", 1, "cbaedf"},
		{"ExecutionStatus = 'Running'", 2, "cba"},
		{"CloseTime IS NOT NULL AND HistoryLength BETWEEN 4 AND 5", 1, "ed"},
		{"AliasForCustomKeywordField = 'blue'", 2, "cae"},
		{"WorkflowId STARTS_WITH 'wf-' AND RunId IN ('a','d','f')", 2, "adf"},
		{"(RunId = 'a' OR RunId = 'b') AND ExecutionStatus != 'Completed'", 1, "ba"},
		{"TemporalNamespaceDivision = 'hidden'", 2, "g"},
		{"StartTime < NOW() ORDER BY WorkflowType ASC", 2, "fedcba"},
		{"ORDER BY AliasForCustomIntField ASC", 2, "abcdef"},
		{"ORDER BY HistoryLength DESC", 2, "fedcba"},
		{"RunId = 'absent'", 2, ""},
	} {
		var token json.RawMessage
		var ids strings.Builder
		var queryTime any
		for page := 0; ; page++ {
			s.Less(page, 10, tc.q)
			goResult := s.goPage(tc.q, tc.size, token)
			rust := s.rustPage(tc.q, tc.size, token)
			s.False(goResult.Invalid, tc.q)
			s.Equal(goResult.Rows, rust.Rows, tc.q)
			for _, row := range rust.Rows {
				ids.WriteString(row[0].(string))
			}
			if goResult.Token == nil {
				s.Nil(rust.Token)
				break
			}
			s.NotNil(rust.Token)
			s.Equal(goResult.Token["SearchAfter"], rust.Token["SearchAfter"], tc.q)
			if page > 0 {
				s.Equal(queryTime, goResult.Token["QueryTime"])
				s.Equal(queryTime, rust.Token["QueryTime"])
			}
			// Give both implementations the same incoming token, alternating its producer.
			next := goResult.Token
			if page%2 == 0 {
				next = rust.Token
			}
			queryTime = next["QueryTime"]
			s.NotNil(queryTime)
			token, err = json.Marshal(next)
			s.NoError(err)
		}
		s.Equal(tc.ids, ids.String(), tc.q)
		s.T().Logf("list %q size=%d matched %q", tc.q, tc.size, tc.ids)
	}
	for _, tc := range []struct{ q, token string }{
		{"GROUP BY ExecutionStatus", "null"},
		{"", `{"SearchAfter":[1]}`},
		{"", `{"SearchAfter":["bad",1]}`},
	} {
		s.True(s.goPage(tc.q, 2, []byte(tc.token)).Invalid)
		s.True(s.rustPage(tc.q, 2, []byte(tc.token)).Invalid)
	}
}

package s3store

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/archiver"
	"go.temporal.io/server/common/searchattribute"
)

// Exercise only the parser and key builder. No bucket or client is needed.
func TestRustS3Time(t *testing.T) {
	dir := os.Getenv("ARCHIVE_DIR")
	require.NotEmpty(t, dir)
	type result struct{ Query, Prefix, Error string }
	var cases []result
	parser := NewQueryParser()
	for _, condition := range []string{
		"CloseTime='2023-11-15T00:13:21.123456789+02:00' AND SearchPrecision='Day'",
		"StartTime='2023-11-14T23:59:59-03:30' AND SearchPrecision='Hour'",
		"CloseTime='2023-11-15T0:13:21+02:00' AND SearchPrecision='Minute'",
		"StartTime='2023-11-15T7:08:09.123456789Z' AND SearchPrecision='Second'",
		"CloseTime=1700000001123456789 AND SearchPrecision='Second'",
		"CloseTime='2023-11-15T00:00:00Z'",
		"SearchPrecision='Day'",
		"StartTime=1 AND SearchPrecision='hour'",
		"StartTime=1 AND SearchPrecision='Hour' AND SearchPrecision='Minute'",
		"StartTime=1 AND CloseTime=2 AND SearchPrecision='Day'",
		"CloseTime>1 AND SearchPrecision='Day'",
		"CloseTime='2023-11-15T25:00:00Z' AND SearchPrecision='Day'",
	} {
		row := result{Query: "WorkflowId='fixture' AND " + condition}
		parsed, err := parser.Parse(row.Query)
		if err != nil {
			row.Error = err.Error()
		} else {
			key, stamp := secondaryIndexKeyCloseTimeout, parsed.closeTime
			if parsed.startTime != nil {
				key, stamp = secondaryIndexKeyStartTimeout, parsed.startTime
			}
			prefix := constructTimeBasedSearchKey("", "ns", primaryIndexKeyWorkflowID, *parsed.workflowID, key, *stamp, *parsed.searchPrecision)
			row.Prefix = strings.TrimPrefix(prefix, "ns/visibility/")
		}
		cases = append(cases, row)
	}
	data, err := json.Marshal(cases)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "s3-time.json"), data, 0600))
}

func TestRustS3Pages(t *testing.T) {
	dir := os.Getenv("ARCHIVE_DIR")
	endpoint := os.Getenv("S3_FIXTURE")
	require.True(t, strings.HasPrefix(endpoint, "http://127.0.0.1:"))
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint), UsePathStyle: true,
		Region: "us-east-1", Credentials: aws.AnonymousCredentials{},
	})
	store := &visibilityArchiver{s3cli: client, queryParser: NewQueryParser()}
	uri, err := archiver.NewURI("s3://bucket/archive")
	require.NoError(t, err)
	page := func(query string, size int, token []byte, want ...string) []byte {
		t.Helper()
		response, err := store.Query(t.Context(), uri, &archiver.QueryVisibilityRequest{
			NamespaceID: "ns", Query: query, PageSize: size, NextPageToken: token,
		}, searchattribute.TestNameTypeMap())
		require.NoError(t, err)
		require.Len(t, response.Executions, len(want))
		for i, run := range want {
			require.Equal(t, run, response.Executions[i].Execution.RunId)
		}
		return response.NextPageToken
	}
	const query = "WorkflowType='sample' AND CloseTime='2023-11-15T0:00:00.999+02:00' AND SearchPrecision='Second'"
	if os.Getenv("READ_RUST") == "" {
		for name, token := range map[string][]byte{
			"all":    page("", 1, nil, "a"),
			"second": page(query, 1, nil, "b"),
		} {
			require.NotEmpty(t, token)
			require.NoError(t, os.WriteFile(filepath.Join(dir, name+".go"), token, 0600))
		}
		return
	}
	token, err := os.ReadFile(filepath.Join(dir, "all.rust"))
	require.NoError(t, err)
	require.NotEmpty(t, token)
	require.Empty(t, page("", 2, token, "d"))
	token, err = os.ReadFile(filepath.Join(dir, "second.rust"))
	require.NoError(t, err)
	require.NotEmpty(t, token)
	require.Empty(t, page(query, 1, token, "c"))
}

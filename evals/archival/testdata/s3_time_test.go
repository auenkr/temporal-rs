package s3store

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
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

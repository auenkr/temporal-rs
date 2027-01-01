package main

import (
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	archiverpb "go.temporal.io/server/api/archiver/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/codec"
	"google.golang.org/protobuf/proto"
)

type pendingArchive struct {
	task  *persistencespb.ArchivalTaskInfo
	shard int
}

// Read all shards in the disposable database. The total is independent of
// pagination. Recheck the rows after stopping History before using evidence.
func pendingArchives(sql func(string) string, namespaceID string, interrupt bool) (map[string]pendingArchive, error) {
	out := make(map[string]pendingArchive)
	total := -1
	for offset := 0; ; offset++ {
		row := sql(fmt.Sprintf(`SELECT count(*) OVER (),shard_id,task_id,data_encoding,encode(data,'hex')
FROM history_scheduled_tasks WHERE category_id=5 ORDER BY shard_id,visibility_timestamp,task_id LIMIT 1 OFFSET %d`, offset))
		if interrupt && offset == 1 {
			row = "" // Simulate a page source that ends before the advertised total.
		}
		if row == "" {
			if offset != total || len(out) == 0 {
				return nil, fmt.Errorf("incomplete task inventory")
			}
			return out, nil
		}
		fields := strings.Split(row, "|")
		if len(fields) != 5 || !strings.EqualFold(fields[3], "Proto3") {
			return nil, fmt.Errorf("invalid archival task encoding")
		}
		count, err := strconv.Atoi(fields[0])
		if err != nil || count <= offset || (offset > 0 && count != total) {
			return nil, fmt.Errorf("unstable task inventory")
		}
		total = count
		shard, err := strconv.Atoi(fields[1])
		if err != nil {
			return nil, err
		}
		data, err := hex.DecodeString(fields[4])
		task := &persistencespb.ArchivalTaskInfo{}
		if err != nil || proto.Unmarshal(data, task) != nil || task.TaskType != enumsspb.TASK_TYPE_ARCHIVAL_ARCHIVE_EXECUTION || strconv.FormatInt(task.TaskId, 10) != fields[2] {
			return nil, fmt.Errorf("invalid archival task on shard %d", shard)
		}
		if task.NamespaceId != namespaceID {
			continue
		}
		if _, err := uuid.Parse(task.RunId); err != nil || task.WorkflowId == "" || url.PathEscape(task.WorkflowId) != task.WorkflowId {
			return nil, fmt.Errorf("unsupported task identity")
		}
		prefix := fmt.Sprintf("archive/%s/history/%s/%s/%d/", namespaceID, task.WorkflowId, task.RunId, task.Version)
		if _, exists := out[prefix]; exists {
			return nil, fmt.Errorf("ambiguous archival task")
		}
		out[prefix] = pendingArchive{task, shard}
	}
}

// An old closed run need not be current. Never substitute its successor.
func (p pendingArchive) validate(sql func(string) string, history *historypb.History) error {
	t := p.task
	next := sql(fmt.Sprintf(`SELECT next_event_id FROM executions WHERE shard_id=%d AND namespace_id=uuid_send('%s'::uuid) AND workflow_id=convert_from(decode('%x','hex'),'UTF8') AND run_id=uuid_send('%s'::uuid)`, p.shard, t.NamespaceId, t.WorkflowId, t.RunId))
	if next == "" {
		return fmt.Errorf("stale task without exact execution")
	}
	events := history.GetEvents()
	if len(events) == 0 || next != strconv.Itoa(len(events)+1) {
		return fmt.Errorf("incomplete live evidence")
	}
	for i, event := range events {
		if event.GetEventId() != int64(i+1) {
			return fmt.Errorf("noncontiguous live history")
		}
	}
	last := events[len(events)-1]
	if last.Version != t.Version || last.EventType != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED {
		return fmt.Errorf("unverified close version or event")
	}
	return nil
}

func compareInventory(client *http.Client, endpoint, scope, namespace string, histories map[string]*historypb.History, partial bool) error {
	query := url.Values{"list-type": {"2"}, "prefix": {scope}, "max-keys": {"1"}}
	seen := map[string]bool{}
	var keys []string
	maxKeys := 0
	for _, h := range histories {
		maxKeys += len(h.Events)
	}
	for {
		resp, err := client.Get(endpoint + "?" + query.Encode())
		if err != nil {
			return err
		}
		var page struct {
			Keys                  []string `xml:"Contents>Key"`
			IsTruncated           *bool
			NextContinuationToken string
		}
		err = xml.NewDecoder(resp.Body).Decode(&page)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || page.IsTruncated == nil || len(page.Keys) != 1 || len(keys) >= maxKeys {
			return fmt.Errorf("unexpected inventory page")
		}
		key := page.Keys[0]
		if len(keys) > 0 && key <= keys[len(keys)-1] {
			return fmt.Errorf("unordered inventory")
		}
		keys = append(keys, key)
		token := page.NextContinuationToken
		if !*page.IsTruncated && token == "" {
			break
		}
		if !*page.IsTruncated || token == "" || seen[token] {
			return fmt.Errorf("invalid continuation after %d keys", len(keys))
		}
		seen[token] = true
		query.Set("continuation-token", token)
	}
	// Establish run coverage before reading any bodies. A valid terminal
	// LIST page alone cannot prove that every pending run was present.
	counts := map[string]int{}
	for _, key := range keys {
		prefix := key[:strings.LastIndex(key, "/")+1]
		if histories[prefix] == nil || key != prefix+strconv.Itoa(counts[prefix]) {
			return fmt.Errorf("unexpected generation or part %q", key)
		}
		counts[prefix]++
	}
	if len(counts) != len(histories) {
		return fmt.Errorf("missing entire pending run")
	}
	consumed := map[string]int{}
	for _, key := range keys {
		prefix := key[:strings.LastIndex(key, "/")+1]
		h := histories[prefix]
		i, err := strconv.Atoi(strings.TrimPrefix(key, prefix))
		if err != nil {
			return err
		}
		if partial && i == 2 {
			return fmt.Errorf("incomplete comparison")
		}
		resp, err := client.Get(endpoint + "/" + key)
		if err != nil {
			return err
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || err != nil {
			return fmt.Errorf("part %d HTTP %d", i, resp.StatusCode)
		}
		blob := &archiverpb.HistoryBlob{}
		if err := codec.NewJSONPBEncoder().Decode(data, blob); err != nil {
			return fmt.Errorf("part %d decode: %w", i, err)
		}
		start := consumed[prefix]
		end := start
		for _, batch := range blob.Body {
			if len(batch.GetEvents()) == 0 {
				return fmt.Errorf("empty batch")
			}
			for _, event := range batch.Events {
				if end >= len(h.Events) || !proto.Equal(event, h.Events[end]) {
					return fmt.Errorf("part %d differs at event %d", i, end+1)
				}
				end++
			}
		}
		if end == start {
			return fmt.Errorf("empty part")
		}
		ids := strings.Split(strings.TrimPrefix(prefix, scope), "/")
		want := &archiverpb.HistoryBlobHeader{
			Namespace: namespace, NamespaceId: strings.Split(scope, "/")[1], WorkflowId: ids[0], RunId: ids[1],
			FirstFailoverVersion: h.Events[start].Version, LastFailoverVersion: h.Events[end-1].Version,
			FirstEventId: int64(start + 1), LastEventId: int64(end), EventCount: int64(end - start), IsLast: end == len(h.Events),
		}
		if !proto.Equal(blob.Header, want) {
			return fmt.Errorf("part %d invalid header", i)
		}
		consumed[prefix] = end
	}
	for prefix, h := range histories {
		if consumed[prefix] != len(h.Events) {
			return fmt.Errorf("incomplete inventory after %d keys", len(keys))
		}
	}
	return nil
}

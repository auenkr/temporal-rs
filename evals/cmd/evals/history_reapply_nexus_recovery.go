package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/google/uuid"
	server "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// Forward the POST to the fixed loopback Frontend. Abort the downstream
// connection before writing any headers, only after the upstream reply.
func nexusDropResponse(client *http.Client, req *http.Request) error {
	upstream := make(chan error, 1)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forward := r.Clone(req.Context())
		forward.URL, forward.Host, forward.RequestURI = req.URL, req.URL.Host, ""
		resp, err := client.Do(forward)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				err = fmt.Errorf("upstream callback HTTP %d", resp.StatusCode)
			}
		}
		upstream <- err
		panic(http.ErrAbortHandler)
	}))
	defer proxy.Close()
	downstream := req.Clone(req.Context())
	downstream.URL.Host = proxy.Listener.Addr().String()
	downstream.Host = downstream.URL.Host
	resp, err := client.Do(downstream)
	if resp != nil {
		resp.Body.Close()
		return fmt.Errorf("unexpected downstream callback HTTP %d", resp.StatusCode)
	}
	if !errors.Is(err, io.EOF) {
		return fmt.Errorf("expected lost callback response: %v", err)
	}
	select {
	case err := <-upstream:
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("downstream closed before Frontend replied")
	}
	fmt.Println("Nexus callback Frontend=200 client=EOF")
	return nil
}

// Ignore the separate schedule-to-close timer. The shard rounds scheduled
// task visibility up to the next millisecond before writing timer_tasks.
func nexusRetryRow(ctx context.Context, db *workerCluster, run string, due time.Time) (int64, error) {
	rows, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM timer_tasks WHERE position(convert_to('%s','UTF8') IN data)>0`, uuid.MustParse(run)))
	if err != nil {
		return 0, err
	}
	var id int64
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		var task pb.TimerTaskInfo
		if err != nil || proto.Unmarshal(data, &task) != nil {
			return 0, fmt.Errorf("invalid physical timer for run %s", run)
		}
		if task.RunId == run && task.TaskType == server.TASK_TYPE_STATE_MACHINE_TIMER && task.VisibilityTime.AsTime().Equal(due.Add(time.Millisecond).Truncate(time.Millisecond)) {
			if id != 0 || task.TaskId <= 0 {
				return 0, fmt.Errorf("unexpected retry tasks %d and %d", id, task.TaskId)
			}
			id = task.TaskId
		}
	}
	return id, nil
}

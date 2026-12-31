package scenarios

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"

	"github.com/google/uuid"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func prepareReverseReset(ctx context.Context, env *Env, reverse func(string, string, int32, []byte) (*workflowservice.GetWorkflowExecutionHistoryReverseResponse, error), deleteBaseNamespace string) (func() error, error) {
	id := uuid.NewString()
	w := resetWorkflow{env: env, id: id, queue: id}
	base, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id}, "reset")
	if err != nil {
		return nil, err
	}
	old := base.GetRunID()
	if err := w.completeTask(ctx, old, false); err != nil {
		return nil, err
	}
	if err := w.signal(ctx, old, "before-reset"); err != nil {
		return nil, err
	}
	before, err := w.history(ctx, old)
	if err != nil || len(before) != 6 || before[3].GetWorkflowTaskCompletedEventAttributes() == nil {
		return nil, fmt.Errorf("unexpected pre-reset history: %v, %v", before, err)
	}
	// Keep expectations in forward order and compare entire persistence batches.
	page := func(runID string, size int32, token []byte, events []*historypb.HistoryEvent) ([]byte, error) {
		want := slices.Clone(events)
		slices.Reverse(want)
		got, err := reverse(id, runID, size, token)
		if err != nil || !proto.Equal(got.GetHistory(), &historypb.History{Events: want}) {
			return nil, fmt.Errorf("reset reverse run %q want %v got %v: %v", runID, want, got, err)
		}
		if events[0].EventId == 1 && len(got.NextPageToken) != 0 {
			return nil, fmt.Errorf("reset reverse retained terminal cursor")
		}
		return got.NextPageToken, nil
	}
	saved, err := page("", 1, nil, before[4:])
	if err != nil {
		return nil, err
	}
	if err := checkLiveReverseCursor(saved, old, before[5], 4); err != nil {
		return nil, err
	}
	fork, err := w.reset(ctx, old, uuid.NewString())
	if err != nil || fork == "" || fork == old {
		return nil, fmt.Errorf("reset returned %q: %v", fork, err)
	}
	closed, err := w.history(ctx, old)
	if err != nil || len(closed) != 7 || closed[6].GetWorkflowExecutionTerminatedEventAttributes() == nil {
		return nil, fmt.Errorf("expected terminated base: %v, %v", closed, err)
	}
	current, err := w.history(ctx, fork)
	if err != nil || len(current) != 6 || current[3].GetWorkflowTaskFailedEventAttributes() == nil ||
		!proto.Equal(&historypb.History{Events: current[:3]}, &historypb.History{Events: before[:3]}) {
		return nil, fmt.Errorf("expected shared prefix and reset at event four: %v, %v", current, err)
	}
	boundary, err := page(fork, 1, nil, current[3:])
	if err != nil {
		return nil, err
	}
	if err := checkLiveReverseCursor(boundary, fork, current[5], 3); err != nil {
		return nil, err
	}
	if deleteBaseNamespace != "" {
		mysql := os.Getenv("REVERSE_MYSQL") == "1"
		port := "5432"
		if mysql {
			port = "33306"
		}
		db := os.Getenv("DBNAME")
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != port ||
			(db != "temporal_baseline" && db != "temporal_rust_history") {
			return nil, fmt.Errorf("requires disposable Actions SQL")
		}
		// Save a cursor whose entire remaining range survives on disk.
		prefix, err := page(old, 1, saved, before[3:4])
		if err != nil {
			return nil, err
		}
		if err := checkLiveReverseCursor(prefix, old, before[5], 3); err != nil {
			return nil, err
		}
		conn, err := historyConn(ctx)
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		deleted, err := historyservice.NewHistoryServiceClient(conn).ForceDeleteWorkflowExecution(ctx, &historyservice.ForceDeleteWorkflowExecutionRequest{
			NamespaceId: deleteBaseNamespace, Request: &adminservice.DeleteWorkflowExecutionRequest{Execution: w.execution(old)},
		})
		if err != nil || deleted.GetResponse() == nil || len(deleted.Response.Warnings) != 0 {
			return nil, fmt.Errorf("delete terminated base: %v, %v", deleted, err)
		}
		var rows string
		if mysql {
			rows, err = reverseResetMySQLRows(ctx, db, deleteBaseNamespace, id, old)
		} else {
			rows, err = repairRows(ctx, deleteBaseNamespace, base, `SELECT
			(SELECT count(*) FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid)),
			(SELECT count(*) FROM history_tree WHERE tree_id=uuid_send(:'rid'::uuid)),
			(SELECT array_agg(node_id ORDER BY node_id) FROM history_node WHERE tree_id=uuid_send(:'rid'::uuid));`)
		}
		if err != nil || rows != "0 1 {1,3,4}" {
			return nil, fmt.Errorf("expected only shared nodes and reset suffix, got %q: %v", rows, err)
		}
		fmt.Printf("reverse retention port=%s rows=%s\n", port, rows)
		return func() error {
			// Go rejects a missing branch before looking up the deleted run,
			// but an explicit run mismatch takes precedence over both.
			cursor := &tokenspb.HistoryContinuation{}
			if err := proto.Unmarshal(prefix, cursor); err != nil {
				return err
			}
			cursor.BranchToken = nil
			missingBranch, err := proto.Marshal(cursor)
			if err != nil {
				return err
			}
			for _, check := range []struct{ run, message string }{
				{"", "Invalid NextPageToken."},
				{old, "Invalid NextPageToken."},
				{fork, "RunId in the request does not match the NextPageToken."},
			} {
				if _, err := reverse(id, check.run, 1, missingBranch); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != check.message {
					return fmt.Errorf("missing branch expected InvalidArgument %q, got %v", check.message, err)
				}
			}
			want := fmt.Sprintf("workflow execution not found for workflow ID %q and run ID %q", id, old)
			for _, check := range []struct {
				run   string
				token []byte
			}{{"", saved}, {"", prefix}, {old, saved}, {old, prefix}, {old, nil}} {
				if _, err := reverse(id, check.run, 1, check.token); status.Code(err) != codes.NotFound || status.Convert(err).Message() != want {
					return fmt.Errorf("expected deleted base NotFound %q, got %v", want, err)
				}
			}
			if _, err := reverse(id, fork, 1, prefix); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "RunId in the request does not match the NextPageToken." {
				return fmt.Errorf("deleted base cursor with reset run: %v", err)
			}
			last, err := page("", 1, boundary, current[2:3])
			if err != nil {
				return err
			}
			if err := checkLiveReverseCursor(last, fork, current[5], 2); err != nil {
				return err
			}
			if _, err := page("", 1, last, current[:2]); err != nil {
				return err
			}
			if _, err := page(fork, 100, boundary, current[:3]); err != nil {
				return err
			}
			for _, runID := range []string{"", fork} {
				if _, err := page(runID, 100, nil, current); err != nil {
					return err
				}
			}
			return nil
		}, nil
	}
	return func() error {
		// Both tips are six. Only the base can return a completed task at four.
		next, err := page("", 1, saved, before[3:4])
		if err != nil {
			return err
		}
		if err := checkLiveReverseCursor(next, old, before[5], 3); err != nil {
			return err
		}
		for _, cursor := range []struct {
			run   string
			token []byte
		}{{old, next}, {fork, boundary}} {
			last, err := page("", 1, cursor.token, before[2:3])
			if err != nil {
				return err
			}
			if err := checkLiveReverseCursor(last, cursor.run, before[5], 2); err != nil {
				return err
			}
			if _, err := page("", 1, last, before[:2]); err != nil {
				return err
			}
		}
		if _, err := page(old, 100, nil, closed); err != nil {
			return err
		}
		for _, runID := range []string{fork, ""} {
			if _, err := page(runID, 100, nil, current); err != nil {
				return err
			}
		}
		if _, err := reverse(id, fork, 1, saved); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "RunId in the request does not match the NextPageToken." {
			return fmt.Errorf("reset run accepted base cursor or returned wrong error: %v", err)
		}
		if _, err := page(old, 100, saved, before[:4]); err != nil {
			return err
		}
		_, err = page(fork, 100, boundary, current[:3])
		return err
	}, nil
}

func reverseResetMySQLRows(ctx context.Context, db, namespace, workflow, run string) (string, error) {
	cmd := exec.CommandContext(ctx, "mysql", "--no-defaults", "--protocol=TCP", "-h", "127.0.0.1", "-P", "33306",
		"-u", os.Getenv("SQL_USER"), "--batch", "--raw", "--skip-column-names", db)
	cmd.Env = append(os.Environ(), "MYSQL_PWD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(fmt.Sprintf(`SET @tree = UUID_TO_BIN('%s');
		SELECT CONCAT_WS(' ',
			(SELECT COUNT(*) FROM executions WHERE namespace_id=UUID_TO_BIN('%s') AND workflow_id='%s' AND run_id=@tree),
			(SELECT COUNT(*) FROM history_tree WHERE tree_id=@tree),
			(SELECT CONCAT('{', GROUP_CONCAT(node_id ORDER BY node_id), '}') FROM history_node WHERE tree_id=@tree));`,
		uuid.MustParse(run), uuid.MustParse(namespace), uuid.MustParse(workflow)))
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	history "go.temporal.io/api/history/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Only the disposable global-restore fixture calls these APIs. The offline
// continuity command has no client and cannot invoke the repair path.
func (f *continuityFixture) backfill(ctx context.Context, active, standby *restoreCluster, pairs []historyPair) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PLUGIN") != "postgres12" ||
		active.address != "127.0.0.1:7233" || standby.address != "127.0.0.1:8233" || active.name != "active" || standby.name != "standby" ||
		!strings.HasPrefix(f.name, "continuity-") || len(pairs) != 3 || !pairs[0].DestinationNotFound || !pairs[1].DestinationNotFound || pairs[2].DestinationNotFound {
		return fmt.Errorf("expected isolated pre-reader runs and replicated control")
	}
	source := admin.NewAdminServiceClient(active.conn)
	target := admin.NewAdminServiceClient(standby.conn)
	db := &workerCluster{restoreCluster: standby}
	versions := make([]string, len(pairs))
	abandoned := make([]string, len(pairs))
	growth := os.Getenv("READER_GROWTH") == "true"
	if growth && os.Getenv("READER_RESUME") == "true" {
		return fmt.Errorf("select one backfill interruption")
	}
	if os.Getenv("READER_INFLIGHT") == "true" {
		if f.loss == nil || !f.loss.repeat {
			return fmt.Errorf("expected repeated reverse ACK fixture")
		}
		if err := f.beginHandoff(ctx, active, standby); err != nil {
			return err
		}
		defer os.RemoveAll(f.dir)
	}
	for pass := 1; pass <= 2; pass++ {
		for i, run := range f.runs {
			pair := &pairs[i]
			if i < 2 {
				var checkpoint func(*admin.ImportWorkflowExecutionRequest) error
				if pass == 1 && os.Getenv("READER_RESUME") == "true" {
					checkpoint = func(req *admin.ImportWorkflowExecutionRequest) error {
						return f.resumeImport(ctx, standby, target, i, req, &abandoned[i])
					}
				}
				var staged string
				if pass == 1 && i == 0 && growth {
					checkpoint = func(req *admin.ImportWorkflowExecutionRequest) error {
						return f.signalDuringImport(ctx, active, db, req, &staged)
					}
				}
				err := importKnownRun(ctx, source, target, f.name, run, *pair, checkpoint)
				if staged != "" {
					if status.Code(err) == codes.AlreadyExists && status.Convert(err).Message() == "duplicate task, completing it" {
						err = nil
					}
					if err == nil {
						err = f.awaitGrowth(ctx, active, standby, source, target, pair, staged, &abandoned[i])
					}
				}
				if err == errLostImportToken {
					if i == 1 && os.Getenv("READER_SCANNER") == "true" {
						if err := f.scanUnpublished(ctx, standby, run); err != nil {
							return err
						}
						abandoned[i] = ""
					}
					err = importKnownRun(ctx, source, target, f.name, run, *pair, func(req *admin.ImportWorkflowExecutionRequest) error {
						return f.checkRestaged(ctx, standby, i, abandoned[i])
					})
				}
				if err != nil {
					return fmt.Errorf("import pass=%d run=%d: %w", pass, i, err)
				}
			}
			got, err := fullLocalHistory(ctx, standby.workflow, f.name, run)
			if err != nil {
				return fmt.Errorf("read destination run %d: %w", i, err)
			}
			current, err := fullLocalHistory(ctx, active.workflow, f.name, run)
			if err != nil || !proto.Equal(current, got) {
				return fmt.Errorf("history mismatch run=%d pass=%d: %v", i, pass, err)
			}
			pair.DestinationNotFound = false
			if pair.Destination, err = proto.Marshal(got); err != nil {
				return err
			}
			id, err := uuid.Parse(run.RunId)
			if err != nil {
				return err
			}
			rows, err := db.sql(ctx, fmt.Sprintf(`WITH k AS (SELECT decode('%x','hex') AS id)
SELECT (SELECT xmin FROM executions WHERE run_id=id AND next_event_id=%d),
 (SELECT xmin FROM current_executions WHERE run_id=id AND workflow_id='%s'),
 (SELECT string_agg(encode(branch_id,'hex') || ':' || xmin::text, ',' ORDER BY branch_id) FROM history_tree WHERE tree_id=id),
 (SELECT string_agg(node_id::text || ':' || encode(branch_id,'hex') || ':' || xmin::text, ',' ORDER BY node_id,branch_id) FROM history_node WHERE tree_id=id)
FROM k`, id[:], pair.SourceNext, run.WorkflowId))
			parts := strings.Split(rows, "|")
			if err != nil || len(parts) != 4 || parts[0] == "" || parts[1] == "" || parts[2] == "" || parts[3] == "" {
				return fmt.Errorf("invalid destination rows run=%d rows=%q: %v", i, rows, err)
			}
			nodes, err := publishedNodes(parts[2], parts[3], abandoned[i])
			if err != nil {
				return fmt.Errorf("run=%d: %w", i, err)
			}
			two := i == 1 || (growth && i == 0)
			if f.stall != nil && i == 0 {
				if len(nodes) != int(pair.SourceNext)-2 {
					return fmt.Errorf("unexpected signal nodes %v", nodes)
				}
				for j := range nodes {
					id := j + 2
					if j == 0 {
						id = 1
					}
					if !strings.HasPrefix(nodes[j], fmt.Sprintf("%d:", id)) {
						return fmt.Errorf("unexpected signal node %s", nodes[j])
					}
				}
			} else if !strings.HasPrefix(nodes[0], "1:") || (!two && len(nodes) != 1) || (two && (len(nodes) != 2 || !strings.HasPrefix(nodes[1], "3:"))) {
				return fmt.Errorf("unexpected history nodes run=%d: %q", i, nodes)
			}
			if pass == 2 && rows != versions[i] {
				return fmt.Errorf("duplicate import rewrote run=%d before=%s after=%s", i, versions[i], rows)
			}
			versions[i] = rows
			fmt.Printf("backfill pass=%d run=%d rows=%s\n", pass, i, rows)
		}
		raw, err := json.Marshal(pairs)
		if err != nil {
			return err
		}
		var report bytes.Buffer
		if err := historyContinuity(bytes.NewReader(raw), &report); err != nil {
			return fmt.Errorf("backfill pass %d: %s %w", pass, report.String(), err)
		}
	}
	fmt.Println("backfill continuity and duplicate import verified")
	if f.inflight != nil {
		if err := f.checkHandoff(ctx, active, standby); err != nil {
			return err
		}
	}
	if f.loss != nil && f.loss.repeat {
		return f.workerEffects(ctx, active, standby)
	}
	return nil
}

func importKnownRun(ctx context.Context, source, target admin.AdminServiceClient, name string, run *common.WorkflowExecution, pair historyPair, checkpoint func(*admin.ImportWorkflowExecutionRequest) error) error {
	return importWithHooks(ctx, source, target, name, run, pair, checkpoint, nil)
}

func importWithHooks(ctx context.Context, source, target admin.AdminServiceClient, name string, run *common.WorkflowExecution, pair historyPair, checkpoint, beforeCommit func(*admin.ImportWorkflowExecutionRequest) error) error {
	var want history.History
	if err := proto.Unmarshal(pair.Source, &want); err != nil || len(want.Events) == 0 || pair.RunID != run.RunId || pair.WorkflowID != run.WorkflowId {
		return fmt.Errorf("invalid known run")
	}
	raw, err := source.GetWorkflowExecutionRawHistoryV2(ctx, &admin.GetWorkflowExecutionRawHistoryV2Request{
		NamespaceId: pair.NamespaceID, Execution: run, MaximumPageSize: 100,
		EndEventId: pair.SourceNext, EndEventVersion: want.Events[len(want.Events)-1].Version,
	})
	if err != nil || len(raw.GetHistoryBatches()) == 0 || len(raw.NextPageToken) != 0 || raw.VersionHistory == nil {
		return fmt.Errorf("expected one complete raw history page: %v", err)
	}
	var exported history.History
	for _, blob := range raw.HistoryBatches {
		var batch history.History
		if err := proto.Unmarshal(blob.Data, &batch); err != nil {
			return err
		}
		exported.Events = append(exported.Events, batch.Events...)
	}
	if !proto.Equal(&want, &exported) {
		return fmt.Errorf("source export changed before import")
	}
	req := &admin.ImportWorkflowExecutionRequest{Namespace: name, Execution: run, VersionHistory: raw.VersionHistory}
	for index, batch := range raw.HistoryBatches {
		req.HistoryBatches = []*common.DataBlob{batch}
		resp, err := target.ImportWorkflowExecution(ctx, req)
		if err != nil || len(resp.GetToken()) == 0 {
			return fmt.Errorf("stage batch %d: %v", index, err)
		}
		req.Token = resp.Token
		if index == 0 && checkpoint != nil {
			if err := checkpoint(req); err != nil {
				return err
			}
		}
	}
	req.HistoryBatches = nil
	if beforeCommit != nil {
		if err := beforeCommit(req); err != nil {
			return err
		}
	}
	resp, err := target.ImportWorkflowExecution(ctx, req)
	if err != nil || len(resp.GetToken()) != 0 {
		if err != nil {
			return fmt.Errorf("commit staged history: %w", err)
		}
		return fmt.Errorf("commit returned a continuation token")
	}
	return nil
}

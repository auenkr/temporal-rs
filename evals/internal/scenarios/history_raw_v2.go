package scenarios

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func HistoryRawV2(original string) Scenario {
	return Scenario{Name: "history_raw_v2", Once: true, Run: func(ctx context.Context, env *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" {
			return fmt.Errorf("requires disposable Actions PostgreSQL")
		}
		desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		ns := desc.GetNamespaceInfo().GetId()
		run, err := env.start(ctx, completeWorkflow, "v2")
		if err != nil {
			return err
		}
		if err := wantResult(ctx, run, "completed:v2"); err != nil {
			return err
		}
		fixture, err := seedCursorFork(ctx, ns, run)
		if err != nil {
			return err
		}
		ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		type request = adminservice.GetWorkflowExecutionRawHistoryV2Request
		for _, pair := range [][2]string{{cluster.Go, original}, {original, cluster.Go}} {
			execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
			cases := []struct {
				req    *request
				branch int
				start  int64
				nodes  []int64
				stale  bool
			}{
				{&request{}, 0, 0, []int64{1, 3, 4}, false},
				{&request{EndEventId: 6, EndEventVersion: 10}, 1, 0, []int64{1, 3, 4}, false},
				{&request{EndEventId: 6, EndEventVersion: 10}, 1, 0, []int64{1, 3, 4}, true},
				{&request{StartEventId: 4, StartEventVersion: 10}, 0, 3, []int64{4}, false},
			}
			for phase, side := range pair {
				if phase == 1 {
					if err := env.Cluster.SwapHistory(ctx, side); err != nil {
						return err
					}
				}
				conn, err := historyConn(ctx)
				if err != nil {
					return err
				}
				defer conn.Close()
				host := historyservice.NewHistoryServiceClient(conn)
				call := func(req *request) (*adminservice.GetWorkflowExecutionRawHistoryV2Response, error) {
					reply, err := host.GetWorkflowExecutionRawHistoryV2(ctx, &historyservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Request: req})
					return reply.GetResponse(), err
				}
				for index := range cases {
					probe := &cases[index]
					req := probe.req
					req.NamespaceId, req.Execution, req.MaximumPageSize = ns, execution, 1
					for page := 0; ; page++ {
						if page >= 8 {
							return fmt.Errorf("V2 cursor did not terminate")
						}
						response, err := call(req)
						if err != nil || !proto.Equal(response.GetVersionHistory(), fixture.histories.Histories[probe.branch]) || len(response.HistoryBatches) != len(response.HistoryNodeIds) || len(response.HistoryBatches) > 1 {
							return fmt.Errorf("%s V2 case %d page %d: %v, %v", side, index, page, response, err)
						}
						for offset, node := range response.HistoryNodeIds {
							want := fixture.nodes[node]
							if probe.branch == 1 && node == 4 {
								want = fixture.fork
							}
							blob := response.HistoryBatches[offset]
							if len(probe.nodes) == 0 || probe.nodes[0] != node || blob.EncodingType != enumspb.ENCODING_TYPE_PROTO3 || !bytes.Equal(blob.Data, want) {
								return fmt.Errorf("%s V2 case %d unexpected persisted node %d, remaining %v", side, index, node, probe.nodes)
							}
							probe.nodes = probe.nodes[1:]
						}
						if len(response.NextPageToken) == 0 {
							if phase == 0 || len(probe.nodes) != 0 {
								return fmt.Errorf("%s V2 premature terminal case %d: %v", side, index, probe.nodes)
							}
							break
						}
						token := &tokenspb.RawHistoryContinuation{}
						if proto.Unmarshal(response.NextPageToken, token) != nil || !proto.Equal(token.VersionHistories, fixture.histories) || token.NamespaceId != ns || token.WorkflowId != run.GetID() || token.RunId != run.GetRunID() || token.StartEventId != probe.start || token.StartEventVersion != 0 || token.EndEventId != 6 || token.EndEventVersion != req.EndEventVersion || len(token.PersistenceToken) == 0 || bytes.Equal(req.NextPageToken, response.NextPageToken) {
							return fmt.Errorf("%s V2 invalid case %d cursor: %v", side, index, token)
						}
						req.NextPageToken = response.NextPageToken
						if phase == 0 {
							if len(response.HistoryBatches) != 1 {
								return fmt.Errorf("empty V2 first page")
							}
							if probe.stale {
								req.NextPageToken, err = staleRawBranch(response.NextPageToken, probe.branch)
								if err != nil {
									return err
								}
							}
							break
						}
					}
				}
				empty, err := call(&request{NamespaceId: ns, Execution: execution, MaximumPageSize: 1, StartEventId: 4, StartEventVersion: 10, EndEventId: 5, EndEventVersion: 10})
				if err != nil || !proto.Equal(empty.GetVersionHistory(), fixture.histories.Histories[1]) || len(empty.HistoryBatches)+len(empty.HistoryNodeIds)+len(empty.NextPageToken) != 0 {
					return fmt.Errorf("%s V2 adjacent exclusive bounds: %v, %v", side, empty, err)
				}
				missing, err := proto.Marshal(&tokenspb.RawHistoryContinuation{RunId: run.GetRunID()})
				if err != nil {
					return err
				}
				for _, check := range []struct {
					req  *request
					want string
				}{
					{&request{StartEventId: -1, StartEventVersion: 10}, "Invalid FirstEventId and NextEventId combination."},
					{&request{NextPageToken: missing}, "Invalid version histories."},
					{&request{NextPageToken: cases[0].req.NextPageToken, EndEventId: 6, EndEventVersion: 10}, "Invalid pagination token."},
					{&request{NextPageToken: cases[0].req.NextPageToken, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: uuid.NewString()}}, "Invalid pagination token."},
				} {
					check.req.NamespaceId, check.req.MaximumPageSize = ns, 1
					if check.req.Execution == nil {
						check.req.Execution = execution
					}
					if _, err := call(check.req); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != check.want {
						return fmt.Errorf("%s V2 want %q got %v", side, check.want, err)
					}
				}
			}
			fmt.Printf("direct V2 %s -> %s verified current, explicit fork refresh, fork fallback, exclusive LCA, empty range, persisted bytes and four errors\n", pair[0], pair[1])
		}
		execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
		other, err := env.start(ctx, completeWorkflow, "other execution")
		if err != nil {
			return err
		}
		if err := wantResult(ctx, other, "completed:other execution"); err != nil {
			return err
		}
		alternate := &commonpb.WorkflowExecution{WorkflowId: other.GetID(), RunId: other.GetRunID()}
		for _, target := range []string{original, cluster.Go} {
			if err := rawHistorySwitch(ctx, env, ns, execution, alternate, fixture, target, original); err != nil {
				return err
			}
		}
		return env.Cluster.SwapHistory(ctx, original)
	}}
}

type rawSwitchPage interface {
	GetHistoryBatches() []*commonpb.DataBlob
	GetHistoryNodeIds() []int64
	GetVersionHistory() *historyspb.VersionHistory
	GetNextPageToken() []byte
}

func rawHistorySwitch(ctx context.Context, env *Env, ns string, execution, alternate *commonpb.WorkflowExecution, fixture *cursorFork, target, original string) error {
	type probe struct {
		version    string
		start, end int64
		saved      []byte
		missing    bool
	}
	probes := []probe{{version: "V1", start: 1, end: 5}, {version: "V2", start: 0, end: 6}}
	read := func(test probe, histories *historyspb.VersionHistories, saved []byte, next, stopBefore int64) ([]byte, error) {
		conn, err := historyConn(ctx)
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		host := historyservice.NewHistoryServiceClient(conn)
		index := histories.CurrentVersionHistoryIndex
		call := func(token []byte) (rawSwitchPage, error) {
			if test.version == "V1" {
				req := &adminservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Execution: execution, StartEventId: 1, MaximumPageSize: 1, NextPageToken: token}
				reply, err := host.GetWorkflowExecutionRawHistory(ctx, &historyservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: req})
				return reply.GetResponse(), err
			}
			req := &adminservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Execution: execution, MaximumPageSize: 1, NextPageToken: token}
			reply, err := host.GetWorkflowExecutionRawHistoryV2(ctx, &historyservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Request: req})
			return reply.GetResponse(), err
		}
		for page := 0; page < 8; page++ {
			response, err := call(saved)
			if err != nil || !proto.Equal(response.GetVersionHistory(), histories.Histories[index]) || len(response.GetHistoryBatches()) != len(response.GetHistoryNodeIds()) || len(response.GetHistoryBatches()) > 1 {
				return nil, fmt.Errorf("switch branch %d page %d: %v, %v", index, page, response, err)
			}
			for offset, node := range response.GetHistoryNodeIds() {
				want := fixture.nodes[node]
				if index == 1 && node == 4 {
					want = fixture.fork
				}
				blob := response.GetHistoryBatches()[offset]
				batch := &historypb.History{}
				if node != next || blob.EncodingType != enumspb.ENCODING_TYPE_PROTO3 || !bytes.Equal(blob.Data, want) || proto.Unmarshal(blob.Data, batch) != nil || len(batch.Events) == 0 {
					return nil, fmt.Errorf("switch wrong branch %d node %d at event %d", index, node, next)
				}
				for _, event := range batch.Events {
					if event.EventId != next {
						return nil, fmt.Errorf("switch expected event %d, got %d", next, event.EventId)
					}
					next++
				}
			}
			token := response.GetNextPageToken()
			if len(token) == 0 {
				terminal := int64(6)
				if test.missing {
					terminal = 4
				}
				if stopBefore != 0 || next != terminal {
					return nil, fmt.Errorf("switch unexpected terminal at %d", next)
				}
				return nil, nil
			}
			cursor := &tokenspb.RawHistoryContinuation{}
			if proto.Unmarshal(token, cursor) != nil || !proto.Equal(cursor.VersionHistories, histories) || cursor.NamespaceId != ns || cursor.WorkflowId != execution.WorkflowId || cursor.RunId != execution.RunId || cursor.StartEventId != test.start || cursor.StartEventVersion != 0 || cursor.EndEventId != test.end || cursor.EndEventVersion != int64(index)*10 || len(cursor.PersistenceToken) == 0 || bytes.Equal(saved, token) {
				return nil, fmt.Errorf("switch lost branch %d snapshot at %d", index, next)
			}
			if stopBefore != 0 && next == stopBefore {
				return token, nil
			}
			saved = token
		}
		return nil, fmt.Errorf("switch cursor did not terminate")
	}
	before := fixture.histories
	for index, test := range probes {
		saved, err := read(test, before, nil, 1, 3)
		if err != nil {
			return fmt.Errorf("%s first page: %w", test.version, err)
		}
		probes[index].saved = saved
	}
	if err := fixture.switchTo(1 - before.CurrentVersionHistoryIndex); err != nil {
		return err
	}
	if err := env.Cluster.SwapHistory(ctx, target); err != nil {
		return err
	}
	for _, test := range probes {
		if _, err := read(test, fixture.histories, nil, 1, 0); err != nil {
			return fmt.Errorf("%s fresh default on %s: %w", test.version, target, err)
		}
		if err := rejectRawSwitchCursors(ctx, ns, execution, alternate, test.version, test.saved, before); err != nil {
			return fmt.Errorf("%s rejection on %s: %w", test.version, target, err)
		}
		if err := rawTokenPrecedence(ctx, ns, execution, alternate, test.version, test.saved, before); err != nil {
			return fmt.Errorf("%s validation on %s: %w", test.version, target, err)
		}
		if test.version == "V2" {
			// Keep the saved tree/branch IDs, range and storage cursor. Simulate
			// outdated metadata for the branch that is no longer current.
			index := before.CurrentVersionHistoryIndex
			stale, err := staleRawBranch(test.saved, int(index))
			if err != nil {
				return err
			}
			if _, err := read(test, before, stale, 3, 0); err != nil {
				return fmt.Errorf("V2 metadata refresh on %s: %w", target, err)
			}
			fmt.Printf("V2 refresh on %s: saved branch %d restored, events 3..5 verified\n", target, index)
		}
		if _, err := read(test, before, test.saved, 3, 0); err != nil {
			return fmt.Errorf("%s saved cursor on %s: %w", test.version, target, err)
		}
		fmt.Printf("%s switch on %s: fresh branch %d events 1..5, saved branch %d events 3..5 exactly once\n", test.version, target, fixture.histories.CurrentVersionHistoryIndex, before.CurrentVersionHistoryIndex)
	}
	after := fixture.histories
	type reader struct {
		probe
		snapshot *historyspb.VersionHistories
	}
	var readers []reader
	var removed probe
	for _, test := range probes {
		readers = append(readers, reader{test, before})
		fresh, err := read(test, after, nil, 1, 3)
		if err != nil {
			return fmt.Errorf("%s concurrent first page: %w", test.version, err)
		}
		test.saved = fresh
		if test.version == "V2" {
			removed = test
		}
		readers = append(readers, reader{test, after})
	}
	advance := func(next, stopBefore int64, restore bool) error {
		start := make(chan struct{})
		results := make(chan error, len(readers))
		for index := range readers {
			go func(stream *reader) {
				<-start
				token, err := read(stream.probe, stream.snapshot, stream.saved, next, stopBefore)
				if err != nil {
					err = fmt.Errorf("%s concurrent %s branch %d event %d: %w", target, stream.version, stream.snapshot.CurrentVersionHistoryIndex, next, err)
				}
				stream.saved = token
				results <- err
			}(&readers[index])
		}
		close(start)
		var failure error
		if restore {
			failure = fixture.switchTo(after.CurrentVersionHistoryIndex)
		}
		for range readers {
			if err := <-results; err != nil && failure == nil {
				failure = err
			}
		}
		return failure
	}
	if err := advance(3, 4, false); err != nil {
		return err
	}
	if err := fixture.switchTo(before.CurrentVersionHistoryIndex); err != nil {
		return err
	}
	if err := advance(4, 0, true); err != nil {
		return err
	}
	fmt.Printf("concurrent raw on %s: V1/V2 branches %d and %d pinned across fork boundary and restore, four terminal streams\n", target, before.CurrentVersionHistoryIndex, after.CurrentVersionHistoryIndex)
	// Remove only the sibling's mutable-state entry. Its nodes still exist,
	// so Go can read them and Rust must enforce its live identity check.
	index := before.CurrentVersionHistoryIndex
	retained := &historyspb.VersionHistories{Histories: []*historyspb.VersionHistory{before.Histories[index]}}
	if err := fixture.replace(retained); err != nil {
		return err
	}
	check := func(target string, deleted int32) error {
		if err := env.Cluster.SwapHistory(ctx, target); err != nil {
			return err
		}
		conn, err := historyConn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		host := historyservice.NewHistoryServiceClient(conn)
		reject := func(saved []byte, start int64, want string) error {
			req := &adminservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Execution: execution, MaximumPageSize: 1, NextPageToken: saved, StartEventId: start, StartEventVersion: 10}
			reply, err := host.GetWorkflowExecutionRawHistoryV2(ctx, &historyservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Request: req})
			if reply.GetResponse() != nil || status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != want {
				return fmt.Errorf("%s after pruning want %q, got %v, %v", target, want, reply, err)
			}
			return nil
		}
		var cursor tokenspb.RawHistoryContinuation
		if err := proto.Unmarshal(removed.saved, &cursor); err != nil {
			return err
		}
		cursor.VersionHistories.Histories[after.CurrentVersionHistoryIndex].BranchToken = []byte{0x80}
		cursor.PersistenceToken = []byte("{")
		broken, err := proto.Marshal(&cursor)
		if err != nil {
			return err
		}
		if err := reject(broken, -1, "Invalid FirstEventId and NextEventId combination."); err != nil {
			return err
		}
		if err := reject(broken, 4, "Invalid pagination token."); err != nil {
			return err
		}
		if err := reject(broken, 0, "unable to parse branch token: error deserializing using Proto3 encoding: proto:\u00a0cannot parse invalid wire-format data"); err != nil {
			return err
		}
		sibling := removed
		sibling.missing = deleted == after.CurrentVersionHistoryIndex
		if target == cluster.Rust {
			if err := reject(removed.saved, 0, "Invalid pagination token."); err != nil {
				return err
			}
		} else if _, err := read(sibling, after, sibling.saved, 3, 0); err != nil {
			return fmt.Errorf("Go removed sibling: %w", err)
		}
		for _, test := range probes {
			if test.version != "V2" {
				continue
			}
			stale, err := staleRawBranch(test.saved, int(index))
			if err != nil {
				return err
			}
			test.missing = deleted == index
			for _, saved := range [][]byte{test.saved, stale} {
				if _, err := read(test, before, saved, 3, 0); err != nil {
					return fmt.Errorf("%s retained branch %d: %w", target, index, err)
				}
			}
		}
		fmt.Printf("V2 pruning on %s: retained %d exact and stale, removed %d, deleted tail %d and error precedence checked\n", target, index, after.CurrentVersionHistoryIndex, deleted)
		return nil
	}
	for _, deleted := range []int32{-1, after.CurrentVersionHistoryIndex, index} {
		var restore func() error
		if deleted >= 0 {
			var err error
			restore, err = fixture.dropTail(deleted)
			if err != nil {
				return err
			}
		}
		err := check(cluster.Go, deleted)
		if err == nil && original != cluster.Go {
			err = check(original, deleted)
		}
		if restore != nil {
			if restoreErr := restore(); restoreErr != nil {
				return fmt.Errorf("%w (read error: %v)", restoreErr, err)
			}
		}
		if err != nil {
			return fmt.Errorf("deleted tail %d: %w", deleted, err)
		}
	}
	if err := fixture.replace(after); err != nil {
		return err
	}
	return env.Cluster.SwapHistory(ctx, target)
}

var rawDiagnosticFields = regexp.MustCompile(`"([^"\\]|\\.)*"|  (histories|items|version):`)

func rawDiagnosticText(message string) string {
	return rawDiagnosticFields.ReplaceAllStringFunc(message, func(field string) string {
		if field[0] == ' ' {
			return field[1:]
		}
		return field
	})
}

func rejectRawSwitchCursors(ctx context.Context, ns string, execution, alternate *commonpb.WorkflowExecution, version string, saved []byte, before *historyspb.VersionHistories) error {
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	host := historyservice.NewHistoryServiceClient(conn)
	const mismatch = "Invalid pagination token."
	unknown := func(id int64) string {
		return fmt.Sprintf("version histories does not contains given item: %v, %v", &historyspb.VersionHistoryItem{EventId: id, Version: 9}, before)
	}
	endLookup := int64(4)
	if version == "V2" {
		endLookup--
	}
	for _, check := range []struct {
		name       string
		exec       *commonpb.WorkflowExecution
		start, end int64
		boundary   int64
		code       codes.Code
		message    string
	}{
		{"other execution", alternate, 1, 0, 0, codes.InvalidArgument, mismatch},
		{"other workflow", &commonpb.WorkflowExecution{WorkflowId: alternate.WorkflowId, RunId: execution.RunId}, 1, 0, 0, codes.InvalidArgument, mismatch},
		{"other run", &commonpb.WorkflowExecution{WorkflowId: execution.WorkflowId, RunId: alternate.RunId}, 1, 0, 0, codes.InvalidArgument, mismatch},
		{"changed start", execution, 4, 0, 10, codes.InvalidArgument, mismatch},
		{"changed end", execution, 0, 4, 10, codes.InvalidArgument, mismatch},
		{"negative start", execution, -1, 0, 10, codes.InvalidArgument, "Invalid FirstEventId and NextEventId combination."},
		{"unknown start version", execution, 4, 0, 9, codes.Internal, unknown(4)},
		{"unknown end version", execution, 0, 4, 9, codes.Internal, unknown(endLookup)},
	} {
		var response rawSwitchPage
		if version == "V1" {
			req := &adminservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Execution: check.exec, MaximumPageSize: 1, NextPageToken: saved, StartEventId: check.start, EndEventId: check.end, StartEventVersion: check.boundary, EndEventVersion: check.boundary}
			reply, callErr := host.GetWorkflowExecutionRawHistory(ctx, &historyservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: req})
			response, err = reply.GetResponse(), callErr
		} else {
			req := &adminservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Execution: check.exec, MaximumPageSize: 1, NextPageToken: saved, StartEventId: check.start, EndEventId: check.end, StartEventVersion: check.boundary, EndEventVersion: check.boundary}
			reply, callErr := host.GetWorkflowExecutionRawHistoryV2(ctx, &historyservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Request: req})
			response, err = reply.GetResponse(), callErr
		}
		actual, expected := status.Convert(err).Message(), check.message
		if check.code == codes.Internal {
			actual, expected = rawDiagnosticText(actual), rawDiagnosticText(expected)
		}
		if status.Code(err) != check.code || actual != expected || len(response.GetHistoryBatches())+len(response.GetHistoryNodeIds())+len(response.GetNextPageToken()) != 0 || response.GetVersionHistory() != nil {
			return fmt.Errorf("%s: expected %s %q without data, got %v, %v", check.name, check.code, check.message, response, err)
		}
	}
	fmt.Printf("%s rejected eight stale boundaries and cross-execution probes without data\n", version)
	return checkRawDiagnostic(ctx, host, ns, execution, version, saved, endLookup)
}

func checkRawDiagnostic(ctx context.Context, host historyservice.HistoryServiceClient, ns string, execution *commonpb.WorkflowExecution, version string, saved []byte, lookup int64) error {
	cursor := &tokenspb.RawHistoryContinuation{}
	if err := proto.Unmarshal(saved, cursor); err != nil {
		return err
	}
	branch := []byte("\"\\'  version:9  items:{event_id:42}  histories: café 雪\n\t\r")
	for value := range 256 {
		branch = append(branch, byte(value))
	}
	histories := cursor.VersionHistories
	histories.Histories = append(histories.Histories, &historyspb.VersionHistory{
		BranchToken: branch,
		Items: []*historyspb.VersionHistoryItem{
			{EventId: 3}, {EventId: 4, Version: 10}, {EventId: 5, Version: 10}, {EventId: 6, Version: 20},
		},
	})
	token, err := proto.Marshal(cursor)
	if err != nil {
		return err
	}
	var response rawSwitchPage
	if version == "V1" {
		req := &adminservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Execution: execution, MaximumPageSize: 1, NextPageToken: token, EndEventId: 4, EndEventVersion: 9}
		reply, callErr := host.GetWorkflowExecutionRawHistory(ctx, &historyservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: req})
		response, err = reply.GetResponse(), callErr
	} else {
		req := &adminservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Execution: execution, MaximumPageSize: 1, NextPageToken: token, EndEventId: 4, EndEventVersion: 9}
		reply, callErr := host.GetWorkflowExecutionRawHistoryV2(ctx, &historyservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Request: req})
		response, err = reply.GetResponse(), callErr
	}
	want := fmt.Sprintf("version histories does not contains given item: %v, %v", &historyspb.VersionHistoryItem{EventId: lookup, Version: 9}, histories)
	if status.Code(err) != codes.Internal || rawDiagnosticText(status.Convert(err).Message()) != rawDiagnosticText(want) || len(response.GetHistoryBatches())+len(response.GetHistoryNodeIds())+len(response.GetNextPageToken()) != 0 || response.GetVersionHistory() != nil {
		return fmt.Errorf("%s escaped diagnostic: want %q, got %v, %v", version, want, response, err)
	}
	fmt.Printf("%s verified escaped three-branch diagnostic with repeated versions and all byte values\n", version)
	return nil
}

func staleRawBranch(saved []byte, index int) ([]byte, error) {
	var cursor tokenspb.RawHistoryContinuation
	if err := proto.Unmarshal(saved, &cursor); err != nil {
		return nil, err
	}
	selected := cursor.VersionHistories.Histories[index]
	var branch persistencepb.HistoryBranch
	if err := proto.Unmarshal(selected.BranchToken, &branch); err != nil {
		return nil, err
	}
	if index == 1 {
		branch.Ancestors = nil // Event 3 requires the restored ancestor.
	} else {
		// The root has no ancestors. Add an unknown metadata field.
		branch.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	}
	metadata, err := proto.Marshal(&branch)
	if err != nil || bytes.Equal(metadata, selected.BranchToken) {
		return nil, fmt.Errorf("expected changed branch metadata: %v", err)
	}
	selected.BranchToken = metadata
	return proto.Marshal(&cursor)
}

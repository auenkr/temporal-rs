package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	errorpb "go.temporal.io/api/errordetails/v1"
	historypb "go.temporal.io/api/history/v1"
	op "go.temporal.io/api/operatorservice/v1"
	rep "go.temporal.io/api/replication/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	archiverpb "go.temporal.io/server/api/archiver/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/codec"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestS3DirectRestart(t *testing.T) {
	outage := os.Getenv("ARCHIVE_MODE") == "outage"
	transient := os.Getenv("ARCHIVE_MODE") == "transient"
	verification := os.Getenv("ARCHIVE_MODE") == "verify"
	inventory := os.Getenv("ARCHIVE_MODE") == "inventory"
	preflight := os.Getenv("ARCHIVE_MODE") == "preflight" || inventory
	handoff := os.Getenv("ARCHIVE_MODE") == "handoff" || preflight
	conflict := os.Getenv("ARCHIVE_MODE") == "conflict" || handoff
	backend := os.Getenv("ARCHIVE_MODE")
	planned := backend == "mysql" || backend == "postgres"
	reset := planned && os.Getenv("ARCHIVE_RESET") == "true"
	final := os.Getenv("ARCHIVE_MODE") == "final" || outage || transient || verification || conflict || planned
	failback := os.Getenv("ARCHIVE_MODE") == "failback" || (final && !planned)
	global := os.Getenv("ARCHIVE_MODE") == "global" || failback
	db := "archive_restart_" + os.Getenv("FIRST") + "_" + os.Getenv("SECOND")
	heldIndex := 1
	if final {
		heldIndex = 2
		db += "_" + os.Getenv("ARCHIVE_MODE")
	} else if failback {
		db += "_failback"
	} else if global {
		db += "_global"
	}
	if reset {
		db += "_reset"
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != db || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires disposable Actions database")
	}
	if planned && (os.Getenv("VISIBILITY_DBNAME") != strings.Replace(db, "archive_restart_", "archive_restart_visibility_", 1) ||
		os.Getenv("SQL_PORT") != map[string]string{"mysql": "33306", "postgres": "5432"}[backend]) {
		t.Fatal("unexpected service handoff database")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	wait := func(label string, condition func() bool) {
		t.Helper()
		deadline := time.Now().Add(100 * time.Second)
		for !condition() {
			if ctx.Err() != nil || time.Now().After(deadline) {
				t.Fatal("timeout: " + label)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	sql := func(statement string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", os.Getenv("DBNAME"), "-c", statement)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("psql: %v: %s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	first, second := os.Getenv("FIRST"), os.Getenv("SECOND")
	// Go trusts an existing key. Rust also checks the stored body against
	// live history, so fail only that GET and let all of its HEADs succeed.
	verifyMethod := "HEAD"
	if second == cluster.Rust {
		verifyMethod = "GET"
	}
	var verifying bool
	var verifyTimes []time.Time
	ready := make(chan struct{})
	release := make(chan struct{})
	var mu sync.Mutex
	objects := map[string][]byte{}
	var trace, puts []string
	var readFault string
	readingStore := make(chan struct{})
	changedVersion := make(chan struct{})
	var companionKey, outsideKey string
	var companionPuts int
	const sentinel = "out-of-scope fixture"
	const outageDuration = 30 * time.Second
	var outageStart time.Time
	var restorationLag time.Duration
	measuring, failures := false, 0
	var requests []string
	var groupSizes []int
	var attemptsInGroup int
	var lastHead time.Time
	var retryGaps []time.Duration
	var probeReads bool
	probeTimes := map[string][]time.Time{}
	payloads := map[string][]byte{}
	started := make(chan time.Time, 1)
	held := make(chan struct{})
	forks := &resetStore{objects: objects, mu: &mu, blocked: true}
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/fixture/")
		if strings.TrimRight(r.URL.Path, "/") == "/fixture" {
			if r.Method == "GET" {
				prefix := r.URL.Query().Get("prefix")
				w.Header().Set("Content-Type", "application/xml")
				if (inventory || planned) && r.URL.Query().Get("max-keys") == "1" && r.URL.Query().Get("delimiter") == "" {
					mu.Lock()
					defer mu.Unlock()
					var keys []string
					for name := range objects {
						if (readFault == "omit-run" && name == companionKey) || (reset && name == forks.omit) {
							continue
						}
						if strings.HasPrefix(name, prefix) {
							keys = append(keys, name)
						}
					}
					slices.Sort(keys)
					token := r.URL.Query().Get("continuation-token")
					for i, name := range keys {
						if (i == 0 && token == "") || (i > 0 && token == "after/"+keys[i-1]) {
							more := i+1 < len(keys) && !(i == 1 && readFault == "early-end")
							fmt.Fprintf(w, "<ListBucketResult><Contents><Key>%s</Key></Contents><IsTruncated>%t</IsTruncated>", name, more)
							if more && !(i == 1 && readFault == "no-token") {
								fmt.Fprintf(w, "<NextContinuationToken>after/%s</NextContinuationToken>", name)
							}
							fmt.Fprint(w, "</ListBucketResult>")
							return
						}
					}
					w.WriteHeader(400)
					return
				}
				fmt.Fprint(w, "<ListBucketResult>")
				mu.Lock()
				for name := range objects {
					if strings.HasPrefix(name, prefix) && strings.HasSuffix(name, "/0") {
						fmt.Fprintf(w, "<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>", strings.TrimSuffix(name, "0"))
					}
				}
				mu.Unlock()
				fmt.Fprint(w, "</ListBucketResult>")
			}
			return
		}
		if reset {
			forks.serve(w, r, key)
			return
		}
		index := filepath.Base(key)
		mu.Lock()
		if readFault == "version-change" && r.Method == "GET" {
			readFault = ""
			mu.Unlock()
			close(readingStore)
			select {
			case <-changedVersion:
			case <-r.Context().Done():
				return
			}
			mu.Lock()
		}
		if verifying && index == "2" && r.Method == verifyMethod {
			verifyTimes = append(verifyTimes, time.Now())
			// Exhaust the first pass. On the next pass fail twice, then
			// hold the successful response until we inspect durable state.
			if len(verifyTimes) <= 5 {
				trace = append(trace, r.Method+index+"-503")
				mu.Unlock()
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusServiceUnavailable)
				fmt.Fprint(w, "<Error><Code>ServiceUnavailable</Code></Error>")
				return
			}
			verifying = false
			mu.Unlock()
			close(ready)
			select {
			case <-release:
			case <-r.Context().Done():
				t.Error("verification canceled before release")
				return
			}
			mu.Lock()
		}
		var upload []byte
		if r.Method == "PUT" {
			var err error
			upload, err = io.ReadAll(r.Body)
			if err != nil {
				mu.Unlock()
				w.WriteHeader(400)
				return
			}
		}
		if transient && (r.Method == "PUT" || (probeReads && r.Method == "GET")) {
			op := r.Method + index
			probeTimes[op] = append(probeTimes[op], time.Now())
			if r.Method == "PUT" {
				if previous, ok := payloads[key]; ok && !bytes.Equal(previous, upload) {
					t.Errorf("%s changed payload on retry", op)
				}
				payloads[key] = upload
			}
			if len(probeTimes[op]) <= 2 {
				mu.Unlock()
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusServiceUnavailable)
				fmt.Fprint(w, "<Error><Code>ServiceUnavailable</Code></Error>")
				return
			}
		}
		if measuring {
			now := time.Now()
			if outageStart.IsZero() && index == "2" && r.Method == "HEAD" {
				outageStart = now
				started <- now
			}
			if !outageStart.IsZero() {
				elapsed := now.Sub(outageStart)
				requests = append(requests, fmt.Sprintf("%dms %s%s %s", elapsed.Milliseconds(), r.Method, index, r.Header.Get("Amz-Sdk-Request")))
				if index == "0" && r.Method == "HEAD" {
					groupSizes = append(groupSizes, attemptsInGroup)
					attemptsInGroup = 0
				}
				if index == "2" && r.Method == "HEAD" {
					if attemptsInGroup > 0 {
						retryGaps = append(retryGaps, now.Sub(lastHead).Round(time.Millisecond))
					}
					lastHead = now
					attemptsInGroup++
					if elapsed >= outageDuration {
						restorationLag = elapsed - outageDuration
						measuring = false
					}
				}
			}
		}
		if measuring && index == "2" && (r.Method == "HEAD" || r.Method == "GET") {
			trace = append(trace, r.Method+index+"-503")
			failures++
			mu.Unlock()
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if inventory && key == outsideKey {
			mu.Unlock()
			t.Error("access outside inventory scope")
			w.WriteHeader(403)
			return
		}
		if !inventory || key != companionKey {
			trace = append(trace, r.Method+index)
		}
		body, exists := objects[key]
		if r.Method == "GET" && index == "1" && (readFault == "missing" || readFault == "unavailable" || readFault == "malformed") {
			fault := readFault
			mu.Unlock()
			switch fault {
			case "missing":
				w.WriteHeader(http.StatusNotFound)
			case "unavailable":
				w.WriteHeader(http.StatusServiceUnavailable)
			case "malformed":
				fmt.Fprint(w, "{")
			}
			return
		}
		if r.Method == "PUT" {
			if inventory && key == companionKey {
				companionPuts++
			} else {
				puts = append(puts, index)
			}
			if exists {
				mu.Unlock()
				w.WriteHeader(409)
				return
			}
			objects[key] = upload
			mu.Unlock()
			if index == fmt.Sprint(heldIndex) {
				close(held)
				<-r.Context().Done()
			}
			return
		}
		mu.Unlock()
		if !exists {
			w.WriteHeader(404)
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(body)))
		if r.Method == "GET" {
			_, _ = w.Write(body)
		}
	}))
	defer store.Close()
	releaseVerification := sync.OnceFunc(func() { close(release) })
	defer releaseVerification()
	defer func() {
		mu.Lock()
		defer mu.Unlock()
		t.Logf("%s to %s requests %v", first, second, trace)
	}()
	template, err := os.ReadFile(filepath.Join(os.Getenv("GITHUB_WORKSPACE"), "go/common/config/config_template_embedded.yaml"))
	check(err)
	if global {
		template = bytes.Replace(template, []byte("enableGlobalNamespace: false"), []byte("enableGlobalNamespace: true"), 1)
	}
	config := filepath.Join(t.TempDir(), "s3.yaml")
	provider := fmt.Sprintf("      s3store:\n        endpoint: %q\n        region: us-east-1\n        s3ForcePathStyle: true\n", store.URL)
	check(os.WriteFile(config, []byte(strings.Replace(string(template), "      filestore:", provider+"      filestore:", 1)), 0600))
	environment, err := serverEnvironment()
	check(err)
	if backend == "mysql" {
		for i, entry := range environment {
			if entry == "DB=postgres12" {
				environment[i] = "DB=mysql8"
			} else if strings.HasPrefix(entry, "POSTGRES_") {
				environment[i] = strings.Replace(entry, "POSTGRES_", "MYSQL_", 1)
			}
		}
	}
	environment = append(environment, "TEMPORAL_SERVER_CONFIG_FILE_PATH="+config, "AWS_EC2_METADATA_DISABLED=true", "AWS_ACCESS_KEY_ID=fixture", "AWS_SECRET_ACCESS_KEY=fixture")
	impl := map[string]string{"matching": cluster.Go, "worker": cluster.Go, "frontend": cluster.Go, "history": first}
	if failback {
		// Both replication peers run Go until ownership returns to active.
		impl["history"] = cluster.Go
	}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	streamEpoch := time.Now()
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: impl, Env: environment, LogDir: os.Getenv("RESULTS")})
	check(err)
	defer servers.Kill()
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	service := wf.NewWorkflowServiceClient(conn)
	ns := "archive-" + uuid.NewString()
	register := &wf.RegisterNamespaceRequest{
		Namespace:                        ns,
		IsGlobalNamespace:                global,
		WorkflowExecutionRetentionPeriod: durationpb.New(12 * time.Second),
		HistoryArchivalState:             enumspb.ARCHIVAL_STATE_ENABLED,
		HistoryArchivalUri:               "s3://fixture/archive",
	}
	standby := &restoreCluster{name: "standby"}
	if failback {
		check(os.MkdirAll(filepath.Join(os.Getenv("RESULTS"), "namespace-logs"), 0755))
		defer standby.close()
		check(standby.startWithPeers(ctx, 1000, "go"))
		for client, address := range map[op.OperatorServiceClient]string{
			op.NewOperatorServiceClient(conn): standby.address,
			standby.operator:                  cluster.FrontendAddress,
		} {
			_, err := client.AddOrUpdateRemoteCluster(ctx, &op.AddOrUpdateRemoteClusterRequest{
				FrontendAddress: address, EnableRemoteClusterConnection: true, EnableReplication: true,
			})
			check(err)
		}
		register.ActiveClusterName = "active"
		register.Clusters = []*rep.ClusterReplicationConfig{{ClusterName: "active"}, {ClusterName: "standby"}}
	}
	wait("namespace registration", func() bool {
		_, err := service.RegisterNamespace(ctx, register)
		if err != nil && failback && strings.Contains(err.Error(), "Invalid cluster name") {
			return false
		}
		check(err)
		return true
	})
	if failback {
		check(standby.waitState(ctx, ns, enumspb.NAMESPACE_STATE_REGISTERED, ""))
		check(waitForReplicationAcks(ctx, "standby", streamEpoch, time.Time{}))
		check(waitForReplicationAcks(ctx, "active", streamEpoch, time.Time{}))
	}
	var version int64
	desc, err := service.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	check(err)
	namespaceID := desc.GetNamespaceInfo().GetId()
	if global {
		version = desc.FailoverVersion
		if !desc.IsGlobalNamespace || version != 1 || desc.GetReplicationConfig().GetActiveClusterName() != "active" {
			t.Fatalf("unexpected global namespace %v", desc)
		}
		t.Logf("registered global namespace %s version %d", ns, version)
	}
	id := uuid.NewString()
	if reset {
		testResetArchive(ctx, t, servers, impl, service, ns, namespaceID, backend, second, store.URL, forks, wait)
		return
	}
	if inventory {
		id = "later-" + id
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: id}
	wait("start", func() bool {
		resp, err := service.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
			Namespace: ns, WorkflowId: id, RequestId: id,
			WorkflowType: &commonpb.WorkflowType{Name: "archive"},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: "archive", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			Memo:         &commonpb.Memo{Fields: map[string]*commonpb.Payload{"fixture": {Data: []byte("restart")}}},
		})
		if err != nil {
			t.Log(err)
			return false
		}
		execution.RunId = resp.RunId
		return true
	})
	run := uuid.MustParse(execution.RunId).String()
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	move := func(address, owner string, next, count int64) {
		t.Helper()
		peer, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		check(err)
		defer peer.Close()
		client := hs.NewHistoryServiceClient(peer)
		var last string
		wait("replicated history on "+owner, func() bool {
			s, err := client.GetMutableState(ctx, &hs.GetMutableStateRequest{NamespaceId: namespaceID, Execution: execution})
			msg := fmt.Sprintf("%s next=%d err=%v", owner, s.GetNextEventId(), err)
			if msg != last {
				t.Log(msg)
				last = msg
			}
			if err != nil || s.NextEventId != count+1 {
				return false
			}
			v := s.GetVersionHistories()
			items := v.Histories[v.CurrentVersionHistoryIndex].Items
			if len(items) == 0 || items[len(items)-1].EventId != count || items[len(items)-1].Version != version {
				t.Fatalf("%s expected event %d at version %d, got %v", owner, count, version, items)
			}
			return true
		})
		_, err = service.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{
			Namespace: ns, ReplicationConfig: &rep.NamespaceReplicationConfig{ActiveClusterName: owner},
		})
		check(err)
		for _, client := range []wf.WorkflowServiceClient{service, standby.workflow} {
			wait("namespace ownership "+owner, func() bool {
				d, err := client.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
				return err == nil && d.FailoverVersion == next && d.GetReplicationConfig().GetActiveClusterName() == owner
			})
		}
		// DescribeNamespace can precede the local History ownership change.
		// Use a missing run on the same workflow shard and forbid forwarding.
		previous, current := service, standby.workflow
		if owner == "active" {
			previous, current = current, previous
		}
		probe := &wf.SignalWorkflowExecutionRequest{
			Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: uuid.NewString()},
			SignalName: "probe", RequestId: uuid.NewString(),
		}
		wait("local ownership on "+owner, func() bool {
			_, err := previous.SignalWorkflowExecution(local, probe)
			for _, detail := range status.Convert(err).Details() {
				if d, ok := detail.(*errorpb.NamespaceNotActiveFailure); ok && d.Namespace == ns && d.ActiveCluster == owner {
					_, err = current.SignalWorkflowExecution(local, probe)
					return status.Code(err) == codes.NotFound
				}
			}
			return false
		})
		version = next
		t.Logf("owner %s version %d after %d events", owner, next, count)
	}
	writer := service
	for i := range 4 {
		if failback && i == 2 {
			writer = standby.workflow
			move("127.0.0.1:8234", "standby", 2, 4)
		}
		signal := &wf.SignalWorkflowExecutionRequest{
			Namespace: ns, WorkflowExecution: execution, SignalName: fmt.Sprint("part", i), RequestId: uuid.NewString(),
			Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(strings.Repeat("x", 830000))}}},
		}
		wait("active signal", func() bool {
			_, err := writer.SignalWorkflowExecution(local, signal)
			return err == nil
		})
	}
	if failback {
		move("127.0.0.1:7234", "active", 11, 6)
		peerPID := servers.PIDs()["history"]
		if first == cluster.Rust {
			check(servers.StopService("history"))
			impl["history"] = first
			check(servers.StartService(ctx, "history"))
			if servers.PIDs()["history"] == peerPID {
				t.Fatal("replication peer was not replaced")
			}
		}
		t.Logf("Go replication peers, active PID %d, first archival writer %s PID %d", peerPID, first, servers.PIDs()["history"])
	}
	var companion *commonpb.WorkflowExecution
	var companionLive *historypb.History
	var companionBytes []byte
	companionRun := uuid.NewString()
	scope := fmt.Sprintf("archive/%s/history/", namespaceID)
	if inventory {
		companion = &commonpb.WorkflowExecution{WorkflowId: "earlier-" + uuid.NewString()}
		wait("start companion", func() bool {
			resp, err := service.StartWorkflowExecution(local, &wf.StartWorkflowExecutionRequest{
				Namespace: ns, WorkflowId: companion.WorkflowId, RequestId: companionRun,
				WorkflowType: &commonpb.WorkflowType{Name: "archive"},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: "archive"},
			})
			if err != nil {
				return false
			}
			companion.RunId = resp.RunId
			return true
		})
		companionRun = uuid.MustParse(companion.RunId).String()
		mu.Lock()
		companionKey = fmt.Sprintf("%s%s/%s/%d/0", scope, companion.WorkflowId, companionRun, version)
		outsideKey = strings.TrimSuffix(scope, "/") + "-neighbor/0"
		objects[outsideKey] = []byte(sentinel)
		mu.Unlock()
	}
	if !planned {
		sql(fmt.Sprintf(`CREATE SEQUENCE attempts;
CREATE TABLE gate (blocked boolean);
INSERT INTO gate VALUES (true);
CREATE FUNCTION reject_retention() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF position(convert_to('%s','UTF8') in NEW.data)>0 AND (SELECT blocked FROM gate) THEN
   RAISE EXCEPTION 'companion retention barrier';
 END IF;
 IF position(convert_to('%s','UTF8') in NEW.data)>0 THEN
   PERFORM nextval('attempts');
   IF (SELECT blocked FROM gate) THEN RAISE EXCEPTION 'archive restart barrier'; END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER archive_barrier BEFORE INSERT ON timer_tasks FOR EACH ROW EXECUTE FUNCTION reject_retention();`, companionRun, run))
	}
	if inventory {
		_, err := service.TerminateWorkflowExecution(local, &wf.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: companion, Reason: "companion"})
		check(err)
		wait("companion archive", func() bool {
			mu.Lock()
			defer mu.Unlock()
			companionBytes = bytes.Clone(objects[companionKey])
			return len(companionBytes) > 0
		})
	}
	wait("active termination", func() bool {
		_, err := service.TerminateWorkflowExecution(local, &wf.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: execution, Reason: "restart"})
		return err == nil
	})
	readRun := func(execution *commonpb.WorkflowExecution, skip bool) (*historypb.History, bool, error) {
		req := &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution, MaximumPageSize: 1, SkipArchival: skip}
		history := &historypb.History{}
		for page := 0; page < 20; page++ {
			resp, err := service.GetWorkflowExecutionHistory(ctx, req)
			if err != nil {
				return nil, false, err
			}
			history.Events = append(history.Events, resp.GetHistory().GetEvents()...)
			if len(resp.NextPageToken) == 0 {
				return history, resp.Archived, nil
			}
			req.NextPageToken = resp.NextPageToken
		}
		return nil, false, fmt.Errorf("pagination did not terminate")
	}
	read := func(skip bool) (*historypb.History, bool, error) { return readRun(execution, skip) }
	if inventory {
		var archived bool
		companionLive, archived, err = readRun(companion, true)
		check(err)
		if archived || len(companionLive.Events) != 3 {
			t.Fatal("missing trusted companion history")
		}
	}
	live, archived, err := read(true)
	check(err)
	if archived || len(live.Events) < 3 || live.Events[len(live.Events)-1].EventType != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED {
		t.Fatal("missing closed live history")
	}
	partVersions := [3]int64{version, version, version}
	if failback {
		partVersions = [3]int64{1, 2, 11}
	}
	if len(live.Events) != 7 {
		t.Fatalf("expected 7 live events, got %d", len(live.Events))
	}
	for i, event := range live.Events {
		want := partVersions[0]
		if i >= 4 {
			want = partVersions[1]
		}
		if i == 6 {
			want = partVersions[2]
		}
		if event.Version != want {
			t.Fatalf("live event %d version %d, expected %d", event.EventId, event.Version, want)
		}
	}
	pending := fmt.Sprintf(`SELECT t.task_id FROM executions e JOIN current_executions c USING (shard_id, namespace_id, workflow_id, run_id)
JOIN history_scheduled_tasks t ON t.shard_id=e.shard_id AND t.category_id=5
WHERE e.run_id=uuid_send('%s'::uuid) AND position(convert_to('%s','UTF8') in t.data)>0`, run, run)
	var successor *commonpb.WorkflowExecution
	var evidence func() string
	var deleted func() bool
	var task string
	if planned {
		resp, err := service.StartWorkflowExecution(local, &wf.StartWorkflowExecutionRequest{
			Namespace: ns, WorkflowId: id, RequestId: uuid.NewString(),
			WorkflowIdReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
			WorkflowType:          &commonpb.WorkflowType{Name: "successor"},
			TaskQueue:             &taskqueuepb.TaskQueue{Name: "archive"},
		})
		check(err)
		successor = &commonpb.WorkflowExecution{WorkflowId: id, RunId: resp.RunId}
		if successor.RunId == run || successor.RunId == "" {
			t.Fatal("missing distinct successor")
		}
		evidence, deleted, _ = serviceEvidence(ctx, t, backend, db, run, successor.RunId, len(live.Events))
		task = evidence()
	} else {
		task = sql(pending)
	}
	if task == "" || strings.Contains(task, "\n") {
		t.Fatalf("expected one durable archival task, got %q", task)
	}
	select {
	case <-held:
	case <-time.After(100 * time.Second):
		t.Fatalf("object %d never committed", heldIndex)
	}
	firstPID := servers.PIDs()["history"]
	if outage || planned {
		check(servers.StopService("history"))
	} else {
		check(servers.CrashService("history"))
	}
	if planned {
		if evidence() != task {
			t.Fatal("service task or execution changed during shutdown")
		}
	} else if sql(pending) != task || sql("SELECT is_called FROM attempts") != "f" {
		t.Fatal("lost execution, changed task or scheduled retention before publication")
	}
	prefix := fmt.Sprintf("archive/%s/history/%s/%s/", namespaceID, id, run)
	snapshot := func(count int) ([][]byte, string) {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if inventory {
			if len(objects) != count+2 || companionPuts != 1 || !bytes.Equal(objects[companionKey], companionBytes) || string(objects[outsideKey]) != sentinel {
				t.Fatal("companion or out-of-scope neighbor changed")
			}
		} else if len(objects) != count {
			t.Fatalf("expected %d committed objects, got %d", count, len(objects))
		}
		parts := make([][]byte, count)
		for i := range parts {
			parts[i] = bytes.Clone(objects[fmt.Sprintf("%s%d/%d", prefix, version, i)])
		}
		return parts, strings.Join(trace, " ")
	}
	compare := func(parts [][]byte, expected *historypb.History) ([]*historypb.History, error) {
		var pages []*historypb.History
		bounds := [...]int{0, 4, 6, 7}
		if len(parts) > 3 || len(expected.GetEvents()) != 7 {
			return nil, fmt.Errorf("unexpected part or event count")
		}
		for i, data := range parts {
			blob := &archiverpb.HistoryBlob{}
			if err := codec.NewJSONPBEncoder().Decode(data, blob); err != nil {
				return nil, fmt.Errorf("part %d decode: %w", i, err)
			}
			start, end := bounds[i], bounds[i+1]
			want := &archiverpb.HistoryBlobHeader{
				Namespace: ns, NamespaceId: namespaceID, WorkflowId: id, RunId: run,
				FirstFailoverVersion: partVersions[i], LastFailoverVersion: partVersions[i],
				FirstEventId: int64(start + 1), LastEventId: int64(end), EventCount: int64(end - start), IsLast: i == 2,
			}
			if !proto.Equal(blob.Header, want) {
				return nil, fmt.Errorf("part %d header %v, expected %v", i, blob.Header, want)
			}
			page := &historypb.History{}
			for _, batch := range blob.Body {
				if len(batch.GetEvents()) == 0 {
					return nil, fmt.Errorf("part %d empty batch", i)
				}
				page.Events = append(page.Events, batch.Events...)
			}
			if !proto.Equal(page, &historypb.History{Events: expected.Events[start:end]}) {
				return nil, fmt.Errorf("part %d differs from expected events %d through %d", i, start+1, end)
			}
			pages = append(pages, page)
		}
		return pages, nil
	}
	verify := func(parts [][]byte, expected *historypb.History) []*historypb.History {
		t.Helper()
		pages, err := compare(parts, expected)
		check(err)
		return pages
	}
	committed, boundary := snapshot(heldIndex + 1)
	verify(committed, live)
	wantBoundary := "HEAD0 PUT0 HEAD1 PUT1"
	if final {
		wantBoundary += " HEAD2 PUT2"
	}
	if boundary != wantBoundary {
		t.Fatalf("unexpected crash boundary %s", boundary)
	}
	t.Logf("task %s survived %s shutdown with execution", strings.Split(task, "/")[0], first)
	var altered *historypb.History
	var damaged []byte
	finalKey := fmt.Sprintf("%s%d/2", prefix, version)
	if conflict {
		altered = proto.Clone(live).(*historypb.History)
		attrs := altered.Events[6].GetWorkflowExecutionTerminatedEventAttributes()
		if attrs.GetReason() != "restart" {
			t.Fatal("unexpected original termination reason")
		}
		attrs.Reason = "fixture-conflict"
		blob := &archiverpb.HistoryBlob{}
		encoder := codec.NewJSONPBEncoder()
		check(encoder.Decode(committed[2], blob))
		blob.Body[0].Events[0].GetWorkflowExecutionTerminatedEventAttributes().Reason = attrs.Reason
		damaged, err = encoder.Encode(blob)
		check(err)
		mu.Lock()
		objects[finalKey] = damaged
		mu.Unlock()
		injected, _ := snapshot(3)
		verify(injected, altered)
	}
	restore := func() {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if !bytes.Equal(objects[finalKey], damaged) || strings.Join(puts, " ") != "0 1 2" {
			t.Fatal("conflicting part was overwritten or upload retried before fixture repair")
		}
		objects[finalKey] = bytes.Clone(committed[2])
	}
	switchReader := func(next string) {
		t.Helper()
		old := servers.PIDs()["frontend"]
		check(servers.StopService("frontend"))
		impl["frontend"] = next
		check(servers.StartService(ctx, "frontend"))
		if servers.PIDs()["frontend"] == old {
			t.Fatal("frontend process was not replaced")
		}
		fresh, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		check(err)
		t.Cleanup(func() { _ = fresh.Close() })
		service = wf.NewWorkflowServiceClient(fresh)
	}
	checkReaders := func() {
		t.Helper()
		for _, reader := range []string{cluster.Rust, cluster.Go} {
			switchReader(reader)
			wait(reader+" original live history", func() bool {
				primary, archived, err := read(true)
				return err == nil && !archived && proto.Equal(primary, live)
			})
			t.Logf("%s frontend read original seven live events before repair", reader)
		}
	}
	const rustPass = "HEAD0 GET0 HEAD1 GET1 HEAD2 GET2"
	waitForRejection := func() {
		t.Helper()
		wait("second verification of conflicting content", func() bool {
			_, requests := snapshot(3)
			return strings.Count(strings.TrimPrefix(requests, boundary), rustPass) >= 2
		})
	}
	rowQuery := strings.Replace(pending, "SELECT t.task_id", "SELECT row_to_json(t)::text", 1)
	var originalRow string
	var captured map[string]pendingArchive
	var copyMysql func()
	var changeMysql func()
	if inventory {
		loader, copyRows := mysqlFixture(ctx, t)
		copyMysql = copyRows
		changeMysql = func() {
			result, err := loader.ExecContext(ctx, "UPDATE executions SET db_record_version=db_record_version+1 WHERE run_id=UUID_TO_BIN(?)", run)
			check(err)
			count, err := result.RowsAffected()
			check(err)
			if count != 1 {
				t.Fatal("expected one MySQL version change")
			}
		}
	}
	runBackend := func(label, want, backend string) {
		t.Helper()
		if servers.PIDs()["history"] != 0 {
			t.Fatal("live preflight requires stopped History")
		}
		args := []string{strings.TrimPrefix(store.URL, "http://127.0.0.1:")}
		if backend == "mysql" {
			if inventory {
				copyMysql()
			}
			args = append(args, "--mysql")
		}
		cmd := exec.CommandContext(ctx, os.Getenv("ARCHIVE_PREFLIGHT"), append(args, "--live", ns, namespaceID)...)
		var output bytes.Buffer
		cmd.Stdout, cmd.Stderr = &output, &output
		check(cmd.Start())
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		var err error
		if label == "version-change" {
			select {
			case <-readingStore:
				if backend == "mysql" {
					changeMysql()
				} else {
					sql(fmt.Sprintf("UPDATE executions SET db_record_version=db_record_version+1 WHERE run_id=uuid_send('%s'::uuid)", run))
				}
				close(changedVersion)
				err = <-done
			case err = <-done:
				t.Fatalf("live reader did not reach storage: %v %s", err, output.String())
			}
		} else {
			err = <-done
		}
		result := strings.TrimSpace(output.String())
		if want == "" {
			expected := "verified 2 runs, 4 parts"
			if planned {
				expected = "verified 1 runs, 3 parts"
			}
			if err != nil || result != expected {
				t.Fatalf("live preflight failed: %v %s", err, result)
			}
		} else if cmd.ProcessState.ExitCode() != 1 || !strings.HasPrefix(result, "refused: "+want) {
			t.Fatalf("live %q expected %q, got %v %s", label, want, err, result)
		}
		t.Logf("Rust %s live %q %s", backend, label, result)
	}
	runLive := func(label, want string) {
		t.Helper()
		runBackend(label, want, "postgres")
		if label == "version-change" {
			mu.Lock()
			readingStore, changedVersion = make(chan struct{}), make(chan struct{})
			readFault = label
			mu.Unlock()
		}
		runBackend(label, want, "mysql")
	}
	trusted := map[string]*historypb.History{}
	runPreflight := func(fault string, allow bool) {
		t.Helper()
		if !inventory {
			return
		}
		type evidence struct {
			Shard   int    `json:"shard"`
			Task    []byte `json:"task"`
			History []byte `json:"history"`
		}
		rows := []evidence{}
		for key, p := range captured {
			if fault == "task-page" && p.task.RunId == companionRun {
				continue
			}
			data, err := proto.Marshal(p.task)
			check(err)
			h := trusted[key]
			if fault == "partial" && p.task.RunId == run {
				h = &historypb.History{Events: h.Events[:len(h.Events)-1]}
			}
			body, err := proto.Marshal(h)
			check(err)
			if fault == "no-live" && p.task.RunId == companionRun {
				body = []byte{}
			}
			rows = append(rows, evidence{p.shard, data, body})
		}
		input, err := json.Marshal(map[string]any{"namespace": ns, "namespace_id": namespaceID, "runs": rows})
		check(err)
		cmd := exec.CommandContext(ctx, os.Getenv("ARCHIVE_PREFLIGHT"), strings.TrimPrefix(store.URL, "http://127.0.0.1:"))
		cmd.Stdin = bytes.NewReader(input)
		out, err := cmd.CombinedOutput()
		result := strings.TrimSpace(string(out))
		if allow {
			if err != nil || result != "verified 2 runs, 4 parts" {
				t.Fatalf("Rust did not verify complete inventory: %v %s", err, result)
			}
		} else if err == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 1 || !strings.HasPrefix(result, "refused: ") || result == "refused: timeout" {
			t.Fatalf("expected explicit Rust refusal for %q, got %v %s", fault, err, result)
		}
		t.Logf("Rust preflight %q %s", fault, result)
		if allow {
			copyMysql()
			cmd := exec.CommandContext(ctx, os.Getenv("ARCHIVE_PREFLIGHT"), strings.TrimPrefix(store.URL, "http://127.0.0.1:"), "--mysql")
			cmd.Stdin = bytes.NewReader(input)
			out, err := cmd.CombinedOutput()
			if err != nil || strings.TrimSpace(string(out)) != result {
				t.Fatalf("MySQL trusted export failed: %v %s", err, out)
			}
			t.Logf("Rust MySQL trusted export %s", result)
		}
	}
	if planned {
		mu.Lock()
		readFault = "unavailable"
		mu.Unlock()
		runBackend("blocked-read", "service error", backend)
		mu.Lock()
		readFault = ""
		mu.Unlock()
		if evidence() != task {
			t.Fatal("service state changed on refusal")
		}
		_, before := snapshot(3)
		runBackend("planned", "", backend)
		_, boundary = snapshot(3)
		if boundary != before+" GET0 GET1 GET2" || evidence() != task {
			t.Fatal("incomplete preflight or changed service rows")
		}
	}
	if handoff {
		originalRow = sql(rowQuery)
		if originalRow == "" || first != cluster.Rust {
			t.Fatal("expected a pending task from Rust")
		}
		check(servers.StartService(ctx, "history"))
		detector := servers.PIDs()["history"]
		if detector == firstPID {
			t.Fatal("expected fresh Rust detector")
		}
		waitForRejection()
		checkReaders()
		if inventory {
			// The previous run still has an archival task but is no longer current.
			resp, err := service.StartWorkflowExecution(local, &wf.StartWorkflowExecutionRequest{
				Namespace: ns, WorkflowId: companion.WorkflowId, RequestId: uuid.NewString(),
				WorkflowIdReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
				WorkflowType:          &commonpb.WorkflowType{Name: "successor"},
				TaskQueue:             &taskqueuepb.TaskQueue{Name: "archive"},
			})
			check(err)
			successor = &commonpb.WorkflowExecution{WorkflowId: companion.WorkflowId, RunId: resp.RunId}
			if successor.RunId == companionRun || successor.RunId == "" {
				t.Fatal("expected distinct successor")
			}
			captured, err = pendingArchives(sql, namespaceID, false)
			check(err)
			for key, p := range captured {
				exact := &commonpb.WorkflowExecution{WorkflowId: p.task.WorkflowId, RunId: p.task.RunId}
				h, archived, err := readRun(exact, true)
				check(err)
				if archived {
					t.Fatal("expected primary evidence")
				}
				check(p.validate(sql, h))
				trusted[key] = h
			}
			t.Logf("captured %d pending runs from paginated tasks with distinct current successor", len(captured))
		}
		check(servers.StopService("history"))
		if sql(rowQuery) != originalRow || sql("SELECT is_called FROM attempts") != "f" {
			t.Fatal("durable task changed or retention attempted before graceful handoff")
		}
		stored, stopped := snapshot(3)
		verify(stored, altered)
		boundary = stopped
		firstPID = detector
		t.Logf("Rust detector PID %d stopped gracefully, task %s row unchanged without retention", detector, task)
	}
	if preflight {
		// Compare only this closed fixture's generation while History is stopped.
		// The reader has no repair or service-start capability.
		client := &http.Client{
			Transport: store.Client().Transport,
			Timeout:   5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
		inspectPending := func(client *http.Client, limit int) error {
			mu.Lock()
			fault := readFault
			mu.Unlock()
			current, err := pendingArchives(sql, namespaceID, fault == "task-page")
			if err != nil {
				return err
			}
			if len(current) != len(captured) {
				return fmt.Errorf("task inventory changed")
			}
			for key, p := range current {
				old, ok := captured[key]
				if !ok || old.shard != p.shard || !proto.Equal(old.task, p.task) {
					return fmt.Errorf("pending identity changed")
				}
				h := trusted[key]
				if fault == "no-live" && p.task.RunId == companionRun {
					h = nil
				}
				if err := p.validate(sql, h); err != nil {
					return err
				}
			}
			return compareInventory(client, store.URL+"/fixture", scope, ns, trusted, limit == 2)
		}
		inspect := func(limit int) error {
			if servers.PIDs()["history"] != 0 || second != cluster.Go {
				return fmt.Errorf("expected quiescent Go handoff")
			}
			if inventory {
				return inspectPending(client, limit)
			}
			var fetched [][]byte
			for i := 0; i < limit; i++ {
				url := fmt.Sprintf("%s/fixture/%s%d/%d", store.URL, prefix, version, i)
				resp, err := client.Get(url)
				if err != nil {
					return fmt.Errorf("part %d GET: %w", i, err)
				}
				data, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK || err != nil {
					return fmt.Errorf("part %d HTTP %d read error %v", i, resp.StatusCode, err)
				}
				fetched = append(fetched, data)
			}
			if len(fetched) != 3 {
				return fmt.Errorf("incomplete comparison of %d parts", len(fetched))
			}
			_, err := compare(fetched, live)
			return err
		}
		nodes := fmt.Sprintf(`SELECT row_to_json(h) FROM history_node h WHERE tree_id=uuid_send('%s'::uuid) ORDER BY branch_id,node_id,txn_id`, run)
		primary := sql(nodes)
		if primary == "" {
			t.Fatal("missing trusted history nodes")
		}
		var companionState, companionQuery string
		if inventory {
			oldRun := strings.Replace(rowQuery, "JOIN current_executions c USING (shard_id, namespace_id, workflow_id, run_id)", "", 1)
			companionQuery = strings.ReplaceAll(oldRun+";"+nodes, run, companionRun)
			companionState = sql(companionQuery)
			if !strings.Contains(companionState, "\"task_id\"") || !strings.Contains(companionState, "\"node_id\"") {
				t.Fatal("missing companion task or nodes")
			}
		}
		type refusal struct {
			fault string
			limit int
			want  string
		}
		cases := []refusal{
			{"", 3, "part 2 differs"},
			{"missing", 3, "part 1 HTTP 404"},
			{"unavailable", 3, "part 1 HTTP 503"},
			{"malformed", 3, "part 1 decode"},
			{"", 2, "incomplete comparison"},
		}
		if inventory {
			cases = append(cases,
				refusal{"no-token", 3, "invalid continuation after 2 keys"},
				refusal{"early-end", 3, "incomplete inventory after 2 keys"},
				refusal{"omit-run", 3, "missing entire pending run"},
				refusal{"task-page", 3, "incomplete task inventory"},
				refusal{"no-live", 3, "incomplete live evidence"},
			)
		}
		for index, test := range cases {
			// Repair only after proving the content refusal. Exercise all
			// remaining read failures against otherwise correct storage.
			if index == 1 {
				restore()
			}
			mu.Lock()
			readFault = test.fault
			mu.Unlock()
			err := inspect(test.limit)
			fault := test.fault
			if test.limit == 2 {
				fault = "partial"
			}
			runPreflight(fault, false)
			if inventory {
				switch fault {
				case "":
					runLive(fault, "event mismatch")
				case "missing", "unavailable":
					runLive(fault, "service error")
				case "malformed":
					runLive(fault, "EOF")
				case "no-token":
					runLive(fault, "incomplete pagination")
				case "early-end", "omit-run":
					runLive(fault, "missing run or part")
				}
			}
			mu.Lock()
			readFault = ""
			mu.Unlock()
			if err == nil || !strings.HasPrefix(err.Error(), test.want) {
				t.Fatalf("expected refusal %q, got %v", test.want, err)
			}
			stored, _ := snapshot(3)
			if inventory && sql(companionQuery) != companionState {
				t.Fatal("refused handoff changed companion task or history")
			}
			last := committed[2]
			if index == 0 {
				last = damaged
			}
			if !bytes.Equal(stored[0], committed[0]) || !bytes.Equal(stored[1], committed[1]) || !bytes.Equal(stored[2], last) ||
				servers.PIDs()["history"] != 0 || sql(rowQuery) != originalRow || sql(nodes) != primary || sql("SELECT is_called FROM attempts") != "f" {
				t.Fatal("refused handoff changed storage, task, ownership or retention")
			}
			t.Logf("refused Go handoff: %v, primary and task intact", err)
		}
		// Never reuse a partial comparison when granting the handoff.
		if inventory {
			// Modify only the disposable fixture with the owner stopped. The
			// verifier connects separately and uses read-only transactions.
			sql(fmt.Sprintf(`CREATE TABLE saved_tail AS SELECT * FROM history_node
WHERE tree_id=uuid_send('%s'::uuid) ORDER BY node_id DESC LIMIT 1;
DELETE FROM history_node h USING saved_tail s WHERE h.tree_id=s.tree_id AND h.branch_id=s.branch_id AND h.node_id=s.node_id AND h.txn_id=s.txn_id`, run))
			runLive("missing-tail", "truncated history")
			sql("INSERT INTO history_node SELECT * FROM saved_tail; DROP TABLE saved_tail")
			mu.Lock()
			readFault = "version-change"
			mu.Unlock()
			runLive("version-change", "live evidence changed during comparison")
			if sql(nodes) != primary || sql(rowQuery) != originalRow || sql(companionQuery) != companionState || sql("SELECT is_called FROM attempts") != "f" {
				t.Fatal("live evidence tests changed primary history or allowed retention")
			}
			runLive("stable", "")
			compareForks(ctx, t, sql, run, live, altered, runLive, func(other bool) {
				mu.Lock()
				defer mu.Unlock()
				if other {
					objects[finalKey] = damaged
				} else {
					objects[finalKey] = committed[2]
				}
			})
		}
		runPreflight("repaired", true)
		_, before := snapshot(3)
		check(inspect(3))
		if inventory && sql(companionQuery) != companionState {
			t.Fatal("companion state changed during verification")
		}
		_, boundary = snapshot(3)
		if boundary != before+" GET0 GET1 GET2" || sql(nodes) != primary || sql(rowQuery) != originalRow || sql("SELECT is_called FROM attempts") != "f" {
			t.Fatal("incomplete verification or changed primary before Go start")
		}
		t.Log("authorized Go handoff after fresh comparison of all three repaired parts and seven events")
	}
	mu.Lock()
	measuring = outage
	verifying = verification
	mu.Unlock()
	impl["history"] = second
	check(servers.StartService(ctx, "history"))
	if servers.PIDs()["history"] == firstPID {
		t.Fatal("archival writer was not replaced")
	}
	t.Logf("verified %d %s parts before %s recovery PID %d", len(committed), first, second, servers.PIDs()["history"])
	if conflict && second == cluster.Rust {
		waitForRejection()
		if handoff {
			checkReaders()
			if sql(rowQuery) != originalRow {
				t.Fatal("Rust replacement changed the conflicting task")
			}
		}
		primary, archived, err := read(true)
		check(err)
		if archived || !proto.Equal(primary, live) || sql(pending) != task || sql("SELECT is_called FROM attempts") != "f" {
			t.Fatal("Rust failed to preserve live history and task during content conflict")
		}
		t.Log("Rust rejected mismatched body, seven live events intact without retention before repair")
		restore()
	}
	if verification {
		select {
		case <-ready:
		case <-time.After(100 * time.Second):
			t.Fatal("did not retry verification after exhaustion")
		}
		if sql(pending) != task || sql("SELECT is_called FROM attempts") != "f" {
			t.Fatal("task or live execution lost, or retention attempted before verification")
		}
		_, blocked := snapshot(3)
		pass := "HEAD0 HEAD1 "
		if second == cluster.Rust {
			pass = "HEAD0 GET0 HEAD1 GET1 HEAD2 "
		}
		failure := verifyMethod + "2-503 "
		want := boundary + " " + pass + strings.Repeat(failure, 3) + pass + strings.Repeat(failure, 2)
		if blocked+" " != want {
			t.Fatalf("unexpected verification attempts before release %s", blocked)
		}
		releaseVerification()
		var gaps []time.Duration
		for _, i := range []int{1, 2, 4, 5} {
			gaps = append(gaps, verifyTimes[i].Sub(verifyTimes[i-1]).Round(time.Millisecond))
		}
		t.Logf("%s to %s %s2 exhausted 3, retried 2, task intact without retention, within-pass gaps %v", first, second, verifyMethod, gaps)
		boundary = blocked
	}
	if outage {
		var start time.Time
		select {
		case start = <-started:
		case <-time.After(100 * time.Second):
			t.Fatal("no final object verification")
		}
		time.Sleep(time.Until(start.Add(outageDuration / 2)))
		primary, archived, err := read(true)
		check(err)
		if archived || !proto.Equal(primary, live) || sql(pending) != task || sql("SELECT is_called FROM attempts") != "f" {
			t.Fatal("primary history or task changed, or retention attempted during S3 outage")
		}
		time.Sleep(time.Until(start.Add(outageDuration - time.Second)))
		if sql(pending) != task || sql("SELECT is_called FROM attempts") != "f" || time.Since(start) >= outageDuration {
			t.Fatal("could not confirm intact task and no retention before restoration")
		}
	}
	if planned {
		wait("replacement final probe", func() bool {
			_, requests := snapshot(3)
			return strings.Contains(strings.TrimPrefix(requests, boundary), map[string]string{cluster.Go: "HEAD2", cluster.Rust: "GET2"}[second])
		})
	} else {
		wait("replacement retention transaction", func() bool { return sql("SELECT is_called FROM attempts") == "t" })
		if sql(pending) != task {
			t.Fatal("execution or task lost before retention transaction could commit")
		}
	}
	if handoff {
		if sql(rowQuery) != originalRow {
			t.Fatal("scheduled task changed at retention barrier")
		}
		t.Logf("%s replacement reached retention barrier with unchanged task %s", second, task)
	}
	parts, retry := snapshot(3)
	goConflict := conflict && second == cluster.Go && !preflight
	for i, original := range committed {
		if goConflict && i == 2 {
			original = damaged
		}
		if !bytes.Equal(original, parts[i]) {
			t.Fatalf("recovery changed part %d", i)
		}
	}
	want := "HEAD0 HEAD1 HEAD2"
	if second == cluster.Rust {
		want = "HEAD0 GET0 HEAD1 GET1 HEAD2"
		if final {
			want += " GET2"
		}
	}
	if !final {
		want += " PUT2"
	}
	if verification {
		want = verifyMethod + "2"
	}
	if outage {
		mu.Lock()
		groups := append(groupSizes, attemptsInGroup)
		t.Logf("%s to %s outage %s failures %d HEAD2 attempts per pass %v", first, second, outageDuration, failures, groups)
		t.Logf("verification timeline %s", strings.Join(requests, " | "))
		t.Logf("within-pass HEAD2 retry gaps %v", retryGaps)
		t.Logf("first successful HEAD2 after restoration %v", restorationLag.Round(time.Millisecond))
		incomplete := measuring || failures < 2
		mu.Unlock()
		if incomplete {
			t.Fatal("retention before successful final HEAD retry")
		}
		// Full jitter permits individual immediate retries. Detect sustained
		// 50/100ms windows across passes without requiring equal random draws.
		var paced int
		for _, gap := range retryGaps {
			if gap > 250*time.Millisecond {
				paced++
			}
		}
		if len(retryGaps) < 6 || paced < 2 {
			t.Fatalf("insufficient evidence of Go-scale retry pacing: %v", retryGaps)
		}
		for _, count := range groups {
			if count < 1 || count > 3 {
				t.Fatalf("unexpected HEAD2 attempts per verification pass %v", groups)
			}
		}
		// SDK retries can resume at HEAD2 or restart verification from part 0.
		before, _, _ := strings.Cut(want, "HEAD2")
		failed := boundary + " " + before + "HEAD2-503 "
		restored, found := strings.CutPrefix(retry, failed)
		if !found || !strings.Contains(restored+" ", strings.TrimPrefix(want, before)+" ") {
			t.Fatalf("missing final verification after restoration %s", retry)
		}
	} else if !strings.HasPrefix(retry, boundary+" "+want) {
		t.Fatalf("unexpected direct retry %s", retry)
	}
	expected := live
	if goConflict {
		if strings.Contains(strings.TrimPrefix(retry, boundary), "GET") {
			t.Fatal("Go verification now reads content, revisit conflict control")
		}
		expected = altered
		t.Log("Go scheduled retention after HEAD-only checks with conflicting body still stored")
	}
	pages := verify(parts, expected)
	t.Logf("verified object close version %d and part versions %v before retention", version, partVersions)
	if !planned {
		sql("UPDATE gate SET blocked=false")
	}
	wait("live retention", func() bool {
		_, _, err := read(true)
		if planned {
			return status.Code(err) == codes.NotFound && deleted()
		}
		return status.Code(err) == codes.NotFound && sql(fmt.Sprintf("SELECT count(*) FROM executions WHERE run_id=uuid_send('%s'::uuid)", run)) == "0"
	})
	if handoff {
		remaining := sql(fmt.Sprintf(`SELECT count(*) FROM history_scheduled_tasks WHERE category_id=5 AND task_id=%s AND position(convert_to('%s','UTF8') in data)>0`, task, run))
		t.Logf("task %s physical rows immediately after execution deletion %s", task, remaining)
	}
	// Reconnect after each replacement. Keep the original cursor bytes from
	// both page boundaries and exercise each independently on the next reader.
	replace := func(next string) {
		switchReader(next)
		wait(next+" live history absent", func() bool {
			_, _, err := read(true)
			return status.Code(err) == codes.NotFound
		})
	}
	if goConflict {
		for _, reader := range []string{cluster.Go, cluster.Rust} {
			if reader != impl["frontend"] {
				replace(reader)
			}
			after, archived, err := read(false)
			check(err)
			if !archived || !proto.Equal(after, altered) {
				t.Fatalf("%s did not return the exact stored conflict", reader)
			}
			t.Logf("%s frontend returned altered reason after Go cleanup", reader)
		}
		restore()
		parts, _ = snapshot(3)
		pages = verify(parts, live)
		replace(cluster.Go)
	}
	wait("archived read", func() bool {
		after, archived, err := read(false)
		return err == nil && archived && proto.Equal(live, after)
	})
	// Add separate immutable generations only after deletion. Expected pages
	// come from the verified live events, independently of the S3 encoding.
	versions := map[int64][]*historypb.History{version: pages}
	seed := func(version int64, eventVersions [3]int64) {
		t.Helper()
		if !strings.HasSuffix(prefix, "/"+run+"/") || eventVersions[2] != version {
			t.Fatalf("unexpected archive prefix %q or close version %d", prefix, version)
		}
		encoder := codec.NewJSONPBEncoder()
		for i, data := range parts {
			want := proto.Clone(pages[i]).(*historypb.History)
			for _, event := range want.Events {
				event.Version = eventVersions[i]
			}
			versions[version] = append(versions[version], want)
			blob := &archiverpb.HistoryBlob{}
			check(encoder.Decode(data, blob))
			blob.Header.FirstFailoverVersion = eventVersions[i]
			blob.Header.LastFailoverVersion = eventVersions[i]
			for _, batch := range blob.Body {
				for _, event := range batch.Events {
					event.Version = eventVersions[i]
				}
			}
			encoded, err := encoder.Encode(blob)
			check(err)
			mu.Lock()
			objects[fmt.Sprintf("%s%d/%d", prefix, version, i)] = encoded
			mu.Unlock()
		}
	}
	page := func(version int64, index int, token []byte) []byte {
		t.Helper()
		resp, err := service.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{
			Namespace: ns, Execution: execution, MaximumPageSize: 1, NextPageToken: bytes.Clone(token),
		})
		check(err)
		if !resp.Archived || !proto.Equal(resp.History, versions[version][index]) || (len(resp.NextPageToken) == 0) != (index == len(pages)-1) {
			t.Fatalf("%s version %d page %d archived=%t events=%d token=%q", impl["frontend"], version, index, resp.Archived, len(resp.GetHistory().GetEvents()), resp.NextPageToken)
		}
		if index < len(pages)-1 {
			want := fmt.Sprintf(`{"CloseFailoverVersion":%d,"BatchIdx":%d}`, version, index+1)
			if string(resp.NextPageToken) != want {
				t.Fatalf("%s expected %s, got %s", impl["frontend"], want, resp.NextPageToken)
			}
		}
		return bytes.Clone(resp.NextPageToken)
	}
	traverse := func(version int64) [][]byte {
		t.Helper()
		mu.Lock()
		probeReads = transient && impl["frontend"] == first
		mu.Unlock()
		tokens := [][]byte{nil}
		for i := range pages {
			tokens = append(tokens, page(version, i, tokens[i]))
		}
		mu.Lock()
		probeReads = false
		mu.Unlock()
		t.Logf("%s frontend PID %d page lengths %d %d %d cursors %q", impl["frontend"], servers.PIDs()["frontend"], len(pages[0].Events), len(pages[1].Events), len(pages[2].Events), tokens[1:3])
		return tokens
	}
	resume := func(from string, version int64, tokens [][]byte) {
		t.Helper()
		for start := 1; start < len(pages); start++ {
			token := tokens[start]
			for i := start; i < len(pages); i++ {
				token = page(version, i, token)
				if !bytes.Equal(token, tokens[i+1]) {
					t.Fatalf("%s cursor mismatch after page %d", impl["frontend"], i)
				}
			}
		}
		t.Logf("%s to %s resumed both archived cursors at version %d", from, impl["frontend"], version)
	}
	checkCompanion := func() {
		if planned {
			current, archived, err := readRun(&commonpb.WorkflowExecution{WorkflowId: id}, true)
			check(err)
			exact, exactArchived, err := readRun(successor, true)
			check(err)
			if archived || exactArchived || len(exact.Events) == 0 || !proto.Equal(current, exact) || exact.Events[0].GetWorkflowExecutionStartedEventAttributes().GetWorkflowType().GetName() != "successor" {
				t.Fatal("retention changed current run of reused ID")
			}
			t.Logf("%s %s confirmed live successor and exact old-run deletion", backend, impl["frontend"])
			return
		}
		if !inventory {
			return
		}
		wait("companion cleanup", func() bool {
			_, _, err := readRun(companion, true)
			return status.Code(err) == codes.NotFound && sql(fmt.Sprintf("SELECT count(*) FROM executions WHERE run_id=uuid_send('%s'::uuid)", companionRun)) == "0"
		})
		after, archived, err := readRun(companion, false)
		check(err)
		if !archived || !proto.Equal(after, companionLive) {
			t.Fatal("companion archived history changed")
		}
		newRun, archived, err := readRun(successor, true)
		check(err)
		if archived || len(newRun.Events) == 0 || newRun.Events[0].GetWorkflowExecutionStartedEventAttributes().GetWorkflowType().GetName() != "successor" {
			t.Fatal("reused workflow lost its current execution")
		}
		for key, p := range captured {
			if p.task.RunId != companionRun {
				continue
			}
			err := p.validate(sql, trusted[key])
			if err == nil || err.Error() != "stale task without exact execution" {
				t.Fatalf("accepted stale task after cleanup: %v", err)
			}
			remaining := sql(fmt.Sprintf("SELECT count(*) FROM history_scheduled_tasks WHERE category_id=5 AND shard_id=%d AND task_id=%d", p.shard, p.task.TaskId))
			t.Logf("rejected captured stale task after retention, physical rows %s, successor still live", remaining)
		}
		snapshot(3)
		t.Logf("%s read exact companion archive after cleanup, neighbor unchanged", impl["frontend"])
	}
	checkCompanion()
	goOriginal := traverse(version)
	replace(cluster.Rust)
	checkCompanion()
	resume(cluster.Go, version, goOriginal)
	rustOriginal := traverse(version)
	replace(cluster.Go)
	resume(cluster.Rust, version, rustOriginal)
	if inventory {
		check(servers.StopService("history"))
		if sql("SELECT count(*) FROM history_scheduled_tasks WHERE category_id=5") == "0" {
			runLive("post-retention", "empty inventory")
		} else {
			runLive("post-retention", "missing exact execution")
		}
	}
	if !global && !planned {
		seed(9, [3]int64{9, 9, 9})
		goNine := traverse(9)
		seed(10, [3]int64{7, 10, 10})
		goTen := traverse(10)
		replace(cluster.Rust)
		resume(cluster.Go, 0, goOriginal)
		resume(cluster.Go, 9, goNine)
		resume(cluster.Go, 10, goTen)
		rustTen := traverse(10)
		if !bytes.Equal(goTen[1], rustTen[1]) || !bytes.Equal(goTen[2], rustTen[2]) {
			t.Fatal("independent frontend cursor bytes differ")
		}
		seed(101, [3]int64{7, 10, 101})
		rustLatest := traverse(101)
		replace(cluster.Go)
		resume(cluster.Rust, 10, rustTen)
		resume(cluster.Rust, 101, rustLatest)
		traverse(101)
	}
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(puts, " ") != "0 1 2" {
		t.Fatalf("duplicate or missing PUTs %v", puts)
	}
	if transient {
		for _, method := range []string{"PUT", "GET"} {
			var gaps []time.Duration
			for i := range parts {
				op := method + fmt.Sprint(i)
				times := probeTimes[op]
				if len(times) != 3 {
					t.Fatalf("%s expected two 503s then success, got %d attempts", op, len(times))
				}
				for j := 1; j < len(times); j++ {
					gaps = append(gaps, times[j].Sub(times[j-1]).Round(time.Millisecond))
				}
			}
			t.Logf("%s transient %s gaps %v", first, method, gaps)
			// Individual retries can be immediate under full jitter. Flag a
			// sustained return to the SDK's short windows across all parts.
			if slices.Max(gaps) <= 250*time.Millisecond {
				t.Errorf("%s transient %s retries all within 250ms", first, method)
			}
		}
	}
	t.Logf("read %d archived events after deletion, PUTs %v, recovery PUTs %d", len(live.Events), puts, len(puts)-len(committed))
}

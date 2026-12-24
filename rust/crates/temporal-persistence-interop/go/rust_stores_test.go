// Package tests is Go's own common/persistence/tests, extended with `go test -overlay`: the files in
// this directory make its suites run against the Rust stores.
package tests

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
)

// routing decides which implementation serves a call. Both use the same database.
type routing string

const (
	allRust    routing = "rust"
	goWrites   routing = "go-writes-rust-reads"
	rustWrites routing = "rust-writes-go-reads"
	mixed      routing = "random"
)

var routings = []routing{allRust, goWrites, rustWrites, mixed}

func (r routing) goes(method string) bool {
	read := false
	method = strings.TrimPrefix(method, "Admin")
	for _, prefix := range []string{"Get", "List", "Read", "Is", "Count"} {
		read = read || strings.HasPrefix(method, prefix) && method != "GetOrCreateShard"
	}
	switch r {
	case goWrites:
		return !read
	case rustWrites:
		return read
	case mixed:
		return rand.Intn(2) == 0
	default:
		return false
	}
}

// rustServer is a running temporal-persistence-interop process.
type rustServer struct {
	routing routing
	process *exec.Cmd
	dir     string

	mu   sync.Mutex
	idle []*rustConn
}

type rustConn struct {
	net.Conn
	reader *bufio.Reader
}

func startRustServer(cfg *config.SQL, clusterName string, routing routing) (*rustServer, error) {
	binary := os.Getenv("RUST_STORE_SERVER")
	if binary == "" {
		return nil, errors.New("RUST_STORE_SERVER is not set")
	}
	configJSON, err := json.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "rust-stores")
	if err != nil {
		return nil, err
	}
	s := &rustServer{routing: routing, dir: dir}
	s.process = exec.Command(binary, s.socket(), string(configJSON), clusterName)
	s.process.Stderr = os.Stderr
	stdout, err := s.process.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := s.process.Start(); err != nil {
		return nil, err
	}
	if _, err := bufio.NewReader(stdout).ReadString('\n'); err != nil {
		return nil, fmt.Errorf("the Rust store server did not start: %w", errors.Join(err, s.process.Wait()))
	}
	return s, nil
}

func (s *rustServer) socket() string { return filepath.Join(s.dir, "socket") }

func (s *rustServer) stop() {
	_ = s.process.Process.Kill()
	_ = s.process.Wait()
	_ = os.RemoveAll(s.dir)
}

func (s *rustServer) conn() (*rustConn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n := len(s.idle); n > 0 {
		c := s.idle[n-1]
		s.idle = s.idle[:n-1]
		return c, nil
	}
	c, err := net.Dial("unix", s.socket())
	if err != nil {
		return nil, err
	}
	return &rustConn{Conn: c, reader: bufio.NewReader(c)}, nil
}

type traceRun struct{}

// call sends args and decodes the answer into result, which may be nil.
func (s *rustServer) call(ctx context.Context, method string, args any, result any) error {
	start := time.Now().UnixNano()
	request, err := json.Marshal(map[string]any{"method": method, "args": args})
	marshaled := time.Now().UnixNano()
	if err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}
	conn, err := s.conn()
	if err != nil {
		return err
	}
	// Closing the connection makes the server drop the call.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	connected := time.Now().UnixNano()
	_, err = conn.Write(append(request, '\n'))
	if run, ok := ctx.Value(traceRun{}).(string); ok {
		defer fmt.Printf("TRACE %s bridge %d %d %d %d\n", run, start, marshaled, connected, time.Now().UnixNano())
	}
	var line []byte
	if err == nil {
		line, err = conn.reader.ReadBytes('\n')
	}
	if !stop() {
		return ctx.Err()
	}
	if err != nil {
		_ = conn.Close()
		if errors.Is(err, io.EOF) {
			err = errors.New("the Rust store server dropped the connection, see its stderr")
		}
		return fmt.Errorf("%s: %w", method, err)
	}
	s.mu.Lock()
	s.idle = append(s.idle, conn)
	s.mu.Unlock()

	var response struct {
		Result json.RawMessage `json:"result"`
		Error  *rustError      `json:"error"`
	}
	if err := json.Unmarshal(line, &response); err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}
	if response.Error != nil {
		return response.Error.toGo()
	}
	if result == nil {
		return nil
	}
	if err := json.Unmarshal(response.Result, result); err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}
	return nil
}

func fetch[T any](ctx context.Context, s *rustServer, method string, args any) (*T, error) {
	var result *T
	if err := s.call(ctx, method, args, &result); err != nil {
		return nil, err
	}
	return result, nil
}

func fetchValue[T any](ctx context.Context, s *rustServer, method string, args any) (T, error) {
	var result T
	err := s.call(ctx, method, args, &result)
	return result, err
}

// rustError carries the fields of every error type a store returns.
type rustError struct {
	Kind                string `json:"kind"`
	Msg                 string
	RequestIDs          map[string][]byte
	RunID               string
	FirstExecutionRunID string
	State               enumsspb.WorkflowExecutionState
	Status              enumspb.WorkflowExecutionStatus
	LastWriteVersion    int64
	StartTime           *time.Time
	NextEventID         int64
	DBRecordVersion     int64
	ShardID             int32
	Cause               enumspb.ResourceExhaustedCause
	Scope               enumspb.ResourceExhaustedScope
}

// detailedError has the message from Rust and matches a Go sentinel.
type detailedError struct {
	msg      string
	sentinel error
}

func (e *detailedError) Error() string { return e.msg }
func (e *detailedError) Unwrap() error { return e.sentinel }

var rustSentinels = []error{
	p.ErrInvalidReadQueueMessagesNextPageToken,
	p.ErrInvalidListQueuesNextPageToken,
	p.ErrNonPositiveReadQueueMessagesPageSize,
	p.ErrInvalidQueueRangeDeleteMaxMessageID,
	p.ErrNonPositiveListQueuesPageSize,
	p.ErrNegativeListQueuesOffset,
	p.ErrNexusTableVersionConflict,
	p.ErrNexusEndpointVersionConflict,
	p.ErrQueueAlreadyExists,
	p.ErrInvalidMembershipExpiry,
	p.ErrIncompleteMembershipUpsert,
}

func (e *rustError) toGo() error {
	for _, sentinel := range rustSentinels {
		if strings.HasPrefix(e.Msg, sentinel.Error()) {
			return &detailedError{msg: e.Msg, sentinel: sentinel}
		}
	}
	switch e.Kind {
	case "InvalidPersistenceRequest":
		return &p.InvalidPersistenceRequestError{Msg: e.Msg}
	case "AppendHistoryTimeout":
		return &p.AppendHistoryTimeoutError{Msg: e.Msg}
	case "CurrentWorkflowConditionFailed":
		requestIDs := make(map[string]*persistencespb.RequestIDInfo, len(e.RequestIDs))
		for id, data := range e.RequestIDs {
			info := &persistencespb.RequestIDInfo{}
			if err := info.Unmarshal(data); err != nil {
				return err
			}
			requestIDs[id] = info
		}
		return &p.CurrentWorkflowConditionFailedError{
			Msg:                 e.Msg,
			RequestIDs:          requestIDs,
			RunID:               e.RunID,
			FirstExecutionRunID: e.FirstExecutionRunID,
			State:               e.State,
			Status:              e.Status,
			LastWriteVersion:    e.LastWriteVersion,
			StartTime:           e.StartTime,
		}
	case "WorkflowConditionFailed":
		return &p.WorkflowConditionFailedError{Msg: e.Msg, NextEventID: e.NextEventID, DBRecordVersion: e.DBRecordVersion}
	case "WorkflowRunAlreadyExists":
		return &p.WorkflowRunAlreadyExistsError{Msg: e.Msg, RunID: e.RunID, Status: e.Status}
	case "ConditionFailed":
		return &p.ConditionFailedError{Msg: e.Msg}
	case "ShardAlreadyExist":
		return &p.ShardAlreadyExistError{Msg: e.Msg}
	case "ShardOwnershipLost":
		return &p.ShardOwnershipLostError{ShardID: e.ShardID, Msg: e.Msg}
	case "Timeout":
		return &p.TimeoutError{Msg: e.Msg}
	case "TransactionSizeLimit":
		return &p.TransactionSizeLimitError{Msg: e.Msg}
	case "Unavailable":
		return serviceerror.NewUnavailable(e.Msg)
	case "NotFound":
		return serviceerror.NewNotFound(e.Msg)
	case "NamespaceNotFound":
		return serviceerror.NewNamespaceNotFound(e.Msg)
	case "NamespaceAlreadyExists":
		return serviceerror.NewNamespaceAlreadyExists(e.Msg)
	case "Internal":
		return serviceerror.NewInternal(e.Msg)
	case "InvalidArgument":
		return serviceerror.NewInvalidArgument(e.Msg)
	case "FailedPrecondition":
		return serviceerror.NewFailedPrecondition(e.Msg)
	case "Unimplemented":
		return serviceerror.NewUnimplemented(e.Msg)
	case "DataLoss":
		return serviceerror.NewDataLoss(e.Msg)
	case "ResourceExhausted":
		return &serviceerror.ResourceExhausted{Cause: e.Cause, Scope: e.Scope, Message: e.Msg}
	case "Deserialization":
		if strings.Contains(e.Msg, "unknown or unsupported encoding type") {
			return serialization.NewUnknownEncodingTypeError(e.Msg)
		}
		return serialization.NewDeserializationError(enumspb.ENCODING_TYPE_PROTO3, errors.New(e.Msg))
	default:
		return fmt.Errorf("%s: %s", e.Kind, e.Msg)
	}
}

// rustFactory implements persistence.DataStoreFactory. goFactory is unused with allRust.
type rustFactory struct {
	*rustServer
	goFactory p.DataStoreFactory
}

var _ p.DataStoreFactory = (*rustFactory)(nil)

func newRustFactory(cfg *config.SQL, clusterName string, routing routing, goFactory p.DataStoreFactory) (*rustFactory, error) {
	server, err := startRustServer(cfg, clusterName, routing)
	if err != nil {
		return nil, err
	}
	return &rustFactory{rustServer: server, goFactory: goFactory}, nil
}

func (f *rustFactory) Close() {
	f.stop()
	f.goFactory.Close()
}

// goStore returns a nil store with allRust, so a method missing below panics instead of using Go.
func goStore[T any](f *rustFactory, open func() (T, error)) (T, error) {
	if f.routing == allRust {
		var none T
		return none, nil
	}
	return open()
}

func (f *rustFactory) NewTaskStore() (p.TaskStore, error) {
	store, err := goStore(f, f.goFactory.NewTaskStore)
	return &rustTaskStore{store, f.rustServer, "Task."}, err
}

func (f *rustFactory) NewFairTaskStore() (p.TaskStore, error) {
	store, err := goStore(f, f.goFactory.NewFairTaskStore)
	return &rustTaskStore{store, f.rustServer, "FairTask."}, err
}

func (f *rustFactory) NewShardStore() (p.ShardStore, error) {
	store, err := goStore(f, f.goFactory.NewShardStore)
	return &rustShardStore{store, f.rustServer}, err
}

func (f *rustFactory) NewMetadataStore() (p.MetadataStore, error) {
	store, err := goStore(f, f.goFactory.NewMetadataStore)
	return &rustMetadataStore{store, f.rustServer}, err
}

func (f *rustFactory) NewExecutionStore() (p.ExecutionStore, error) {
	store, err := goStore(f, f.goFactory.NewExecutionStore)
	return &rustExecutionStore{store, f.rustServer}, err
}

func (f *rustFactory) NewQueue(queueType p.QueueType) (p.Queue, error) {
	if queueType != p.NamespaceReplicationQueueType {
		return nil, fmt.Errorf("the Rust server has no queue of type %v", queueType)
	}
	store, err := goStore(f, func() (p.Queue, error) { return f.goFactory.NewQueue(queueType) })
	return &rustQueue{store, f.rustServer}, err
}

func (f *rustFactory) NewQueueV2() (p.QueueV2, error) {
	store, err := goStore(f, f.goFactory.NewQueueV2)
	return &rustQueueV2{store, f.rustServer}, err
}

func (f *rustFactory) NewClusterMetadataStore() (p.ClusterMetadataStore, error) {
	store, err := goStore(f, f.goFactory.NewClusterMetadataStore)
	return &rustClusterMetadataStore{store, f.rustServer}, err
}

func (f *rustFactory) NewNexusEndpointStore() (p.NexusEndpointStore, error) {
	store, err := goStore(f, f.goFactory.NewNexusEndpointStore)
	return &rustNexusStore{store, f.rustServer}, err
}

// Shards

type rustShardStore struct {
	p.ShardStore
	*rustServer
}

func (s *rustShardStore) Close()                 {}
func (s *rustShardStore) GetName() string        { return "rust" }
func (s *rustShardStore) GetClusterName() string { return "rust" }

func (s *rustShardStore) GetOrCreateShard(ctx context.Context, r *p.InternalGetOrCreateShardRequest) (*p.InternalGetOrCreateShardResponse, error) {
	if s.routing.goes("GetOrCreateShard") {
		return s.ShardStore.GetOrCreateShard(ctx, r)
	}
	args := map[string]any{"ShardID": r.ShardID}
	response, err := fetch[p.InternalGetOrCreateShardResponse](ctx, s.rustServer, "Shard.GetOrCreateShard", args)
	if !isError[*serviceerror.NotFound](err) || r.CreateShardInfo == nil {
		return response, err
	}
	// CreateShardInfo modifies the caller's shard info, so it may only be called for a missing shard.
	rangeID, info, err := r.CreateShardInfo()
	if err != nil {
		return nil, err
	}
	args["RangeID"], args["ShardInfo"] = rangeID, info
	return fetch[p.InternalGetOrCreateShardResponse](ctx, s.rustServer, "Shard.GetOrCreateShard", args)
}

func (s *rustShardStore) UpdateShard(ctx context.Context, r *p.InternalUpdateShardRequest) error {
	if s.routing.goes("UpdateShard") {
		return s.ShardStore.UpdateShard(ctx, r)
	}
	return s.call(ctx, "Shard.UpdateShard", r, nil)
}

func (s *rustShardStore) AssertShardOwnership(ctx context.Context, r *p.AssertShardOwnershipRequest) error {
	if s.routing.goes("AssertShardOwnership") {
		return s.ShardStore.AssertShardOwnership(ctx, r)
	}
	return s.call(ctx, "Shard.AssertShardOwnership", r, nil)
}

// Matching tasks

type rustTaskStore struct {
	p.TaskStore
	*rustServer
	prefix string
}

func (s *rustTaskStore) Close()          {}
func (s *rustTaskStore) GetName() string { return "rust" }

func (s *rustTaskStore) CreateTaskQueue(ctx context.Context, r *p.InternalCreateTaskQueueRequest) error {
	if s.routing.goes("CreateTaskQueue") {
		return s.TaskStore.CreateTaskQueue(ctx, r)
	}
	return s.call(ctx, s.prefix+"CreateTaskQueue", r, nil)
}

func (s *rustTaskStore) GetTaskQueue(ctx context.Context, r *p.InternalGetTaskQueueRequest) (*p.InternalGetTaskQueueResponse, error) {
	if s.routing.goes("GetTaskQueue") {
		return s.TaskStore.GetTaskQueue(ctx, r)
	}
	return fetch[p.InternalGetTaskQueueResponse](ctx, s.rustServer, s.prefix+"GetTaskQueue", r)
}

func (s *rustTaskStore) UpdateTaskQueue(ctx context.Context, r *p.InternalUpdateTaskQueueRequest) (*p.UpdateTaskQueueResponse, error) {
	if s.routing.goes("UpdateTaskQueue") {
		return s.TaskStore.UpdateTaskQueue(ctx, r)
	}
	return fetch[p.UpdateTaskQueueResponse](ctx, s.rustServer, s.prefix+"UpdateTaskQueue", r)
}

func (s *rustTaskStore) ListTaskQueue(ctx context.Context, r *p.ListTaskQueueRequest) (*p.InternalListTaskQueueResponse, error) {
	if s.routing.goes("ListTaskQueue") {
		return s.TaskStore.ListTaskQueue(ctx, r)
	}
	return fetch[p.InternalListTaskQueueResponse](ctx, s.rustServer, s.prefix+"ListTaskQueue", r)
}

func (s *rustTaskStore) DeleteTaskQueue(ctx context.Context, r *p.DeleteTaskQueueRequest) error {
	if s.routing.goes("DeleteTaskQueue") {
		return s.TaskStore.DeleteTaskQueue(ctx, r)
	}
	return s.call(ctx, s.prefix+"DeleteTaskQueue", r, nil)
}

func (s *rustTaskStore) CreateTasks(ctx context.Context, r *p.InternalCreateTasksRequest) (*p.CreateTasksResponse, error) {
	if s.routing.goes("CreateTasks") {
		return s.TaskStore.CreateTasks(ctx, r)
	}
	return fetch[p.CreateTasksResponse](ctx, s.rustServer, s.prefix+"CreateTasks", r)
}

func (s *rustTaskStore) GetTasks(ctx context.Context, r *p.GetTasksRequest) (*p.InternalGetTasksResponse, error) {
	if s.routing.goes("GetTasks") {
		return s.TaskStore.GetTasks(ctx, r)
	}
	return fetch[p.InternalGetTasksResponse](ctx, s.rustServer, s.prefix+"GetTasks", r)
}

func (s *rustTaskStore) CompleteTasksLessThan(ctx context.Context, r *p.CompleteTasksLessThanRequest) (int, error) {
	if s.routing.goes("CompleteTasksLessThan") {
		return s.TaskStore.CompleteTasksLessThan(ctx, r)
	}
	return fetchValue[int](ctx, s.rustServer, s.prefix+"CompleteTasksLessThan", r)
}

func (s *rustTaskStore) GetTaskQueueUserData(ctx context.Context, r *p.GetTaskQueueUserDataRequest) (*p.InternalGetTaskQueueUserDataResponse, error) {
	if s.routing.goes("GetTaskQueueUserData") {
		return s.TaskStore.GetTaskQueueUserData(ctx, r)
	}
	return fetch[p.InternalGetTaskQueueUserDataResponse](ctx, s.rustServer, s.prefix+"GetTaskQueueUserData", r)
}

func (s *rustTaskStore) UpdateTaskQueueUserData(ctx context.Context, r *p.InternalUpdateTaskQueueUserDataRequest) error {
	if s.routing.goes("UpdateTaskQueueUserData") {
		return s.TaskStore.UpdateTaskQueueUserData(ctx, r)
	}
	var result struct {
		Updates map[string]struct {
			Applied, Conflicting bool
			ConflictVersion      int64
		}
		Error *rustError
	}
	if err := s.call(ctx, s.prefix+"UpdateTaskQueueUserData", r, &result); err != nil {
		return err
	}
	for name, output := range result.Updates {
		update := r.Updates[name]
		if update.Applied != nil {
			*update.Applied = output.Applied
		}
		if update.Conflicting != nil {
			*update.Conflicting = output.Conflicting
		}
		if update.ConflictVersion != nil {
			*update.ConflictVersion = output.ConflictVersion
		}
	}
	if result.Error != nil {
		return result.Error.toGo()
	}
	return nil
}

func (s *rustTaskStore) ListTaskQueueUserDataEntries(ctx context.Context, r *p.ListTaskQueueUserDataEntriesRequest) (*p.InternalListTaskQueueUserDataEntriesResponse, error) {
	if s.routing.goes("ListTaskQueueUserDataEntries") {
		return s.TaskStore.ListTaskQueueUserDataEntries(ctx, r)
	}
	return fetch[p.InternalListTaskQueueUserDataEntriesResponse](ctx, s.rustServer, s.prefix+"ListTaskQueueUserDataEntries", r)
}

func (s *rustTaskStore) GetTaskQueuesByBuildId(ctx context.Context, r *p.GetTaskQueuesByBuildIdRequest) ([]string, error) {
	if s.routing.goes("GetTaskQueuesByBuildId") {
		return s.TaskStore.GetTaskQueuesByBuildId(ctx, r)
	}
	return fetchValue[[]string](ctx, s.rustServer, s.prefix+"GetTaskQueuesByBuildId", r)
}

func (s *rustTaskStore) CountTaskQueuesByBuildId(ctx context.Context, r *p.CountTaskQueuesByBuildIdRequest) (int, error) {
	if s.routing.goes("CountTaskQueuesByBuildId") {
		return s.TaskStore.CountTaskQueuesByBuildId(ctx, r)
	}
	return fetchValue[int](ctx, s.rustServer, s.prefix+"CountTaskQueuesByBuildId", r)
}

// Namespaces

type rustMetadataStore struct {
	p.MetadataStore
	*rustServer
}

func (s *rustMetadataStore) Close()          {}
func (s *rustMetadataStore) GetName() string { return "rust" }

func (s *rustMetadataStore) CreateNamespace(ctx context.Context, r *p.InternalCreateNamespaceRequest) (*p.CreateNamespaceResponse, error) {
	if s.routing.goes("CreateNamespace") {
		return s.MetadataStore.CreateNamespace(ctx, r)
	}
	return fetch[p.CreateNamespaceResponse](ctx, s.rustServer, "Metadata.CreateNamespace", r)
}

func (s *rustMetadataStore) GetNamespace(ctx context.Context, r *p.GetNamespaceRequest) (*p.InternalGetNamespaceResponse, error) {
	if s.routing.goes("GetNamespace") {
		return s.MetadataStore.GetNamespace(ctx, r)
	}
	return fetch[p.InternalGetNamespaceResponse](ctx, s.rustServer, "Metadata.GetNamespace", r)
}

func (s *rustMetadataStore) UpdateNamespace(ctx context.Context, r *p.InternalUpdateNamespaceRequest) error {
	if s.routing.goes("UpdateNamespace") {
		return s.MetadataStore.UpdateNamespace(ctx, r)
	}
	return s.call(ctx, "Metadata.UpdateNamespace", r, nil)
}

func (s *rustMetadataStore) RenameNamespace(ctx context.Context, r *p.InternalRenameNamespaceRequest) error {
	if s.routing.goes("RenameNamespace") {
		return s.MetadataStore.RenameNamespace(ctx, r)
	}
	return s.call(ctx, "Metadata.RenameNamespace", r, nil)
}

func (s *rustMetadataStore) DeleteNamespace(ctx context.Context, r *p.DeleteNamespaceRequest) error {
	if s.routing.goes("DeleteNamespace") {
		return s.MetadataStore.DeleteNamespace(ctx, r)
	}
	return s.call(ctx, "Metadata.DeleteNamespace", r, nil)
}

func (s *rustMetadataStore) DeleteNamespaceByName(ctx context.Context, r *p.DeleteNamespaceByNameRequest) error {
	if s.routing.goes("DeleteNamespaceByName") {
		return s.MetadataStore.DeleteNamespaceByName(ctx, r)
	}
	return s.call(ctx, "Metadata.DeleteNamespaceByName", r, nil)
}

func (s *rustMetadataStore) ListNamespaces(ctx context.Context, r *p.InternalListNamespacesRequest) (*p.InternalListNamespacesResponse, error) {
	if s.routing.goes("ListNamespaces") {
		return s.MetadataStore.ListNamespaces(ctx, r)
	}
	return fetch[p.InternalListNamespacesResponse](ctx, s.rustServer, "Metadata.ListNamespaces", r)
}

func (s *rustMetadataStore) GetMetadata(ctx context.Context) (*p.GetMetadataResponse, error) {
	if s.routing.goes("GetMetadata") {
		return s.MetadataStore.GetMetadata(ctx)
	}
	return fetch[p.GetMetadataResponse](ctx, s.rustServer, "Metadata.GetMetadata", nil)
}

// Cluster metadata and membership

type rustClusterMetadataStore struct {
	p.ClusterMetadataStore
	*rustServer
}

func (s *rustClusterMetadataStore) Close()          {}
func (s *rustClusterMetadataStore) GetName() string { return "rust" }

func (s *rustClusterMetadataStore) ListClusterMetadata(ctx context.Context, r *p.InternalListClusterMetadataRequest) (*p.InternalListClusterMetadataResponse, error) {
	if s.routing.goes("ListClusterMetadata") {
		return s.ClusterMetadataStore.ListClusterMetadata(ctx, r)
	}
	return fetch[p.InternalListClusterMetadataResponse](ctx, s.rustServer, "ClusterMetadata.ListClusterMetadata", r)
}

func (s *rustClusterMetadataStore) GetClusterMetadata(ctx context.Context, r *p.InternalGetClusterMetadataRequest) (*p.InternalGetClusterMetadataResponse, error) {
	if s.routing.goes("GetClusterMetadata") {
		return s.ClusterMetadataStore.GetClusterMetadata(ctx, r)
	}
	return fetch[p.InternalGetClusterMetadataResponse](ctx, s.rustServer, "ClusterMetadata.GetClusterMetadata", r)
}

func (s *rustClusterMetadataStore) SaveClusterMetadata(ctx context.Context, r *p.InternalSaveClusterMetadataRequest) (bool, error) {
	if s.routing.goes("SaveClusterMetadata") {
		return s.ClusterMetadataStore.SaveClusterMetadata(ctx, r)
	}
	return fetchValue[bool](ctx, s.rustServer, "ClusterMetadata.SaveClusterMetadata", r)
}

func (s *rustClusterMetadataStore) DeleteClusterMetadata(ctx context.Context, r *p.InternalDeleteClusterMetadataRequest) error {
	if s.routing.goes("DeleteClusterMetadata") {
		return s.ClusterMetadataStore.DeleteClusterMetadata(ctx, r)
	}
	return s.call(ctx, "ClusterMetadata.DeleteClusterMetadata", r, nil)
}

func (s *rustClusterMetadataStore) GetClusterMembers(ctx context.Context, r *p.GetClusterMembersRequest) (*p.GetClusterMembersResponse, error) {
	if s.routing.goes("GetClusterMembers") {
		return s.ClusterMetadataStore.GetClusterMembers(ctx, r)
	}
	return fetch[p.GetClusterMembersResponse](ctx, s.rustServer, "ClusterMetadata.GetClusterMembers", r)
}

func (s *rustClusterMetadataStore) UpsertClusterMembership(ctx context.Context, r *p.UpsertClusterMembershipRequest) error {
	if s.routing.goes("UpsertClusterMembership") {
		return s.ClusterMetadataStore.UpsertClusterMembership(ctx, r)
	}
	return s.call(ctx, "ClusterMetadata.UpsertClusterMembership", r, nil)
}

func (s *rustClusterMetadataStore) PruneClusterMembership(ctx context.Context, r *p.PruneClusterMembershipRequest) error {
	if s.routing.goes("PruneClusterMembership") {
		return s.ClusterMetadataStore.PruneClusterMembership(ctx, r)
	}
	return s.call(ctx, "ClusterMetadata.PruneClusterMembership", r, nil)
}

// Executions, history tasks and history nodes

type rustExecutionStore struct {
	p.ExecutionStore
	*rustServer
}

func (s *rustExecutionStore) Close()          {}
func (s *rustExecutionStore) GetName() string { return "rust" }
func (s *rustExecutionStore) GetHistoryBranchUtil() p.HistoryBranchUtil {
	return p.NewHistoryBranchUtil(serialization.NewSerializer())
}

// The blobs are not part of Go's JSON, and the decoded copies are not needed.

type snapshotJSON struct {
	*p.InternalWorkflowSnapshot
	ExecutionInfo, ExecutionState *struct{}
	InfoBlob, StateBlob           *commonpb.DataBlob
}

func encodeSnapshot(s *p.InternalWorkflowSnapshot) *snapshotJSON {
	if s == nil {
		return nil
	}
	return &snapshotJSON{InternalWorkflowSnapshot: s, InfoBlob: s.ExecutionInfoBlob, StateBlob: s.ExecutionStateBlob}
}

type mutationJSON struct {
	*p.InternalWorkflowMutation
	ExecutionInfo, ExecutionState *struct{}
	InfoBlob, StateBlob           *commonpb.DataBlob
}

func encodeMutation(m *p.InternalWorkflowMutation) *mutationJSON {
	if m == nil {
		return nil
	}
	return &mutationJSON{InternalWorkflowMutation: m, InfoBlob: m.ExecutionInfoBlob, StateBlob: m.ExecutionStateBlob}
}

func (s *rustExecutionStore) CreateWorkflowExecution(ctx context.Context, r *p.InternalCreateWorkflowExecutionRequest) (*p.InternalCreateWorkflowExecutionResponse, error) {
	if s.routing.goes("CreateWorkflowExecution") {
		return s.ExecutionStore.CreateWorkflowExecution(ctx, r)
	}
	ctx = context.WithValue(ctx, traceRun{}, r.NewWorkflowSnapshot.RunID)
	args := struct {
		*p.InternalCreateWorkflowExecutionRequest
		NewWorkflowSnapshot *snapshotJSON
	}{r, encodeSnapshot(&r.NewWorkflowSnapshot)}
	return fetch[p.InternalCreateWorkflowExecutionResponse](ctx, s.rustServer, "Execution.CreateWorkflowExecution", args)
}

func (s *rustExecutionStore) UpdateWorkflowExecution(ctx context.Context, r *p.InternalUpdateWorkflowExecutionRequest) error {
	if s.routing.goes("UpdateWorkflowExecution") {
		return s.ExecutionStore.UpdateWorkflowExecution(ctx, r)
	}
	args := struct {
		*p.InternalUpdateWorkflowExecutionRequest
		UpdateWorkflowMutation *mutationJSON
		NewWorkflowSnapshot    *snapshotJSON
	}{r, encodeMutation(&r.UpdateWorkflowMutation), encodeSnapshot(r.NewWorkflowSnapshot)}
	return s.call(ctx, "Execution.UpdateWorkflowExecution", args, nil)
}

func (s *rustExecutionStore) ConflictResolveWorkflowExecution(ctx context.Context, r *p.InternalConflictResolveWorkflowExecutionRequest) error {
	if s.routing.goes("ConflictResolveWorkflowExecution") {
		return s.ExecutionStore.ConflictResolveWorkflowExecution(ctx, r)
	}
	args := struct {
		*p.InternalConflictResolveWorkflowExecutionRequest
		ResetWorkflowSnapshot   *snapshotJSON
		NewWorkflowSnapshot     *snapshotJSON
		CurrentWorkflowMutation *mutationJSON
	}{r, encodeSnapshot(&r.ResetWorkflowSnapshot), encodeSnapshot(r.NewWorkflowSnapshot), encodeMutation(r.CurrentWorkflowMutation)}
	return s.call(ctx, "Execution.ConflictResolveWorkflowExecution", args, nil)
}

func (s *rustExecutionStore) SetWorkflowExecution(ctx context.Context, r *p.InternalSetWorkflowExecutionRequest) error {
	if s.routing.goes("SetWorkflowExecution") {
		return s.ExecutionStore.SetWorkflowExecution(ctx, r)
	}
	args := struct {
		*p.InternalSetWorkflowExecutionRequest
		SetWorkflowSnapshot *snapshotJSON
	}{r, encodeSnapshot(&r.SetWorkflowSnapshot)}
	return s.call(ctx, "Execution.SetWorkflowExecution", args, nil)
}

func (s *rustExecutionStore) DeleteWorkflowExecution(ctx context.Context, r *p.DeleteWorkflowExecutionRequest) error {
	if s.routing.goes("DeleteWorkflowExecution") {
		return s.ExecutionStore.DeleteWorkflowExecution(ctx, r)
	}
	return s.call(ctx, "Execution.DeleteWorkflowExecution", r, nil)
}

func (s *rustExecutionStore) DeleteCurrentWorkflowExecution(ctx context.Context, r *p.DeleteCurrentWorkflowExecutionRequest) error {
	if s.routing.goes("DeleteCurrentWorkflowExecution") {
		return s.ExecutionStore.DeleteCurrentWorkflowExecution(ctx, r)
	}
	return s.call(ctx, "Execution.DeleteCurrentWorkflowExecution", r, nil)
}

func (s *rustExecutionStore) GetCurrentExecution(ctx context.Context, r *p.GetCurrentExecutionRequest) (*p.InternalGetCurrentExecutionResponse, error) {
	if s.routing.goes("GetCurrentExecution") {
		return s.ExecutionStore.GetCurrentExecution(ctx, r)
	}
	var result struct {
		RunID string
		State *commonpb.DataBlob
	}
	if err := s.call(ctx, "Execution.GetCurrentExecution", r, &result); err != nil {
		return nil, err
	}
	state := &persistencespb.WorkflowExecutionState{}
	if err := state.Unmarshal(result.State.Data); err != nil {
		return nil, err
	}
	return &p.InternalGetCurrentExecutionResponse{RunID: result.RunID, ExecutionState: state}, nil
}

func (s *rustExecutionStore) GetWorkflowExecution(ctx context.Context, r *p.GetWorkflowExecutionRequest) (*p.InternalGetWorkflowExecutionResponse, error) {
	if s.routing.goes("GetWorkflowExecution") {
		return s.ExecutionStore.GetWorkflowExecution(ctx, r)
	}
	return fetch[p.InternalGetWorkflowExecutionResponse](ctx, s.rustServer, "Execution.GetWorkflowExecution", r)
}

func (s *rustExecutionStore) ListConcreteExecutions(ctx context.Context, r *p.ListConcreteExecutionsRequest) (*p.InternalListConcreteExecutionsResponse, error) {
	if s.routing.goes("ListConcreteExecutions") {
		return s.ExecutionStore.ListConcreteExecutions(ctx, r)
	}
	return fetch[p.InternalListConcreteExecutionsResponse](ctx, s.rustServer, "Execution.ListConcreteExecutions", r)
}

func (s *rustExecutionStore) AddHistoryTasks(ctx context.Context, r *p.InternalAddHistoryTasksRequest) error {
	if s.routing.goes("AddHistoryTasks") {
		return s.ExecutionStore.AddHistoryTasks(ctx, r)
	}
	return s.call(ctx, "Execution.AddHistoryTasks", r, nil)
}

func (s *rustExecutionStore) GetHistoryTasks(ctx context.Context, r *p.GetHistoryTasksRequest) (*p.InternalGetHistoryTasksResponse, error) {
	if s.routing.goes("GetHistoryTasks") {
		return s.ExecutionStore.GetHistoryTasks(ctx, r)
	}
	return fetch[p.InternalGetHistoryTasksResponse](ctx, s.rustServer, "Execution.GetHistoryTasks", r)
}

func (s *rustExecutionStore) CompleteHistoryTask(ctx context.Context, r *p.CompleteHistoryTaskRequest) error {
	if s.routing.goes("CompleteHistoryTask") {
		return s.ExecutionStore.CompleteHistoryTask(ctx, r)
	}
	return s.call(ctx, "Execution.CompleteHistoryTask", r, nil)
}

func (s *rustExecutionStore) RangeCompleteHistoryTasks(ctx context.Context, r *p.RangeCompleteHistoryTasksRequest) error {
	if s.routing.goes("RangeCompleteHistoryTasks") {
		return s.ExecutionStore.RangeCompleteHistoryTasks(ctx, r)
	}
	return s.call(ctx, "Execution.RangeCompleteHistoryTasks", r, nil)
}

func (s *rustExecutionStore) PutReplicationTaskToDLQ(ctx context.Context, r *p.PutReplicationTaskToDLQRequest) error {
	if s.routing.goes("PutReplicationTaskToDLQ") {
		return s.ExecutionStore.PutReplicationTaskToDLQ(ctx, r)
	}
	blob, err := serialization.NewSerializer().ReplicationTaskInfoToBlob(r.TaskInfo)
	if err != nil {
		return err
	}
	return s.call(ctx, "Execution.PutReplicationTaskToDLQ", map[string]any{
		"ShardID":           r.ShardID,
		"SourceClusterName": r.SourceClusterName,
		"TaskID":            r.TaskInfo.GetTaskId(),
		"TaskInfoBlob":      blob,
	}, nil)
}

func (s *rustExecutionStore) GetReplicationTasksFromDLQ(ctx context.Context, r *p.GetReplicationTasksFromDLQRequest) (*p.InternalGetReplicationTasksFromDLQResponse, error) {
	if s.routing.goes("GetReplicationTasksFromDLQ") {
		return s.ExecutionStore.GetReplicationTasksFromDLQ(ctx, r)
	}
	return fetch[p.InternalGetReplicationTasksFromDLQResponse](ctx, s.rustServer, "Execution.GetReplicationTasksFromDLQ", r)
}

func (s *rustExecutionStore) DeleteReplicationTaskFromDLQ(ctx context.Context, r *p.DeleteReplicationTaskFromDLQRequest) error {
	if s.routing.goes("DeleteReplicationTaskFromDLQ") {
		return s.ExecutionStore.DeleteReplicationTaskFromDLQ(ctx, r)
	}
	return s.call(ctx, "Execution.DeleteReplicationTaskFromDLQ", r, nil)
}

func (s *rustExecutionStore) RangeDeleteReplicationTaskFromDLQ(ctx context.Context, r *p.RangeDeleteReplicationTaskFromDLQRequest) error {
	if s.routing.goes("RangeDeleteReplicationTaskFromDLQ") {
		return s.ExecutionStore.RangeDeleteReplicationTaskFromDLQ(ctx, r)
	}
	return s.call(ctx, "Execution.RangeDeleteReplicationTaskFromDLQ", r, nil)
}

func (s *rustExecutionStore) IsReplicationDLQEmpty(ctx context.Context, r *p.GetReplicationTasksFromDLQRequest) (bool, error) {
	if s.routing.goes("IsReplicationDLQEmpty") {
		return s.ExecutionStore.IsReplicationDLQEmpty(ctx, r)
	}
	return fetchValue[bool](ctx, s.rustServer, "Execution.IsReplicationDLQEmpty", r)
}

func (s *rustExecutionStore) AppendHistoryNodes(ctx context.Context, r *p.InternalAppendHistoryNodesRequest) error {
	if s.routing.goes("AppendHistoryNodes") {
		return s.ExecutionStore.AppendHistoryNodes(ctx, r)
	}
	return s.call(ctx, "History.AppendHistoryNodes", r, nil)
}

func (s *rustExecutionStore) DeleteHistoryNodes(ctx context.Context, r *p.InternalDeleteHistoryNodesRequest) error {
	if s.routing.goes("DeleteHistoryNodes") {
		return s.ExecutionStore.DeleteHistoryNodes(ctx, r)
	}
	return s.call(ctx, "History.DeleteHistoryNodes", r, nil)
}

func (s *rustExecutionStore) ReadHistoryBranch(ctx context.Context, r *p.InternalReadHistoryBranchRequest) (*p.InternalReadHistoryBranchResponse, error) {
	if s.routing.goes("ReadHistoryBranch") {
		return s.ExecutionStore.ReadHistoryBranch(ctx, r)
	}
	return fetch[p.InternalReadHistoryBranchResponse](ctx, s.rustServer, "History.ReadHistoryBranch", r)
}

func (s *rustExecutionStore) ForkHistoryBranch(ctx context.Context, r *p.InternalForkHistoryBranchRequest) error {
	if s.routing.goes("ForkHistoryBranch") {
		return s.ExecutionStore.ForkHistoryBranch(ctx, r)
	}
	return s.call(ctx, "History.ForkHistoryBranch", r, nil)
}

func (s *rustExecutionStore) DeleteHistoryBranch(ctx context.Context, r *p.InternalDeleteHistoryBranchRequest) error {
	if s.routing.goes("DeleteHistoryBranch") {
		return s.ExecutionStore.DeleteHistoryBranch(ctx, r)
	}
	return s.call(ctx, "History.DeleteHistoryBranch", r, nil)
}

func (s *rustExecutionStore) GetHistoryTreeContainingBranch(ctx context.Context, r *p.InternalGetHistoryTreeContainingBranchRequest) (*p.InternalGetHistoryTreeContainingBranchResponse, error) {
	if s.routing.goes("GetHistoryTreeContainingBranch") {
		return s.ExecutionStore.GetHistoryTreeContainingBranch(ctx, r)
	}
	return fetch[p.InternalGetHistoryTreeContainingBranchResponse](ctx, s.rustServer, "History.GetHistoryTreeContainingBranch", r)
}

func (s *rustExecutionStore) GetAllHistoryTreeBranches(ctx context.Context, r *p.GetAllHistoryTreeBranchesRequest) (*p.InternalGetAllHistoryTreeBranchesResponse, error) {
	if s.routing.goes("GetAllHistoryTreeBranches") {
		return s.ExecutionStore.GetAllHistoryTreeBranches(ctx, r)
	}
	return fetch[p.InternalGetAllHistoryTreeBranchesResponse](ctx, s.rustServer, "History.GetAllHistoryTreeBranches", r)
}

// Namespace replication queue

type rustQueue struct {
	p.Queue
	*rustServer
}

func (s *rustQueue) Close() {}

func (s *rustQueue) Init(ctx context.Context, blob *commonpb.DataBlob) error {
	if s.routing.goes("Init") {
		return s.Queue.Init(ctx, blob)
	}
	return s.call(ctx, "Queue.Init", map[string]any{"Blob": blob}, nil)
}

func (s *rustQueue) EnqueueMessage(ctx context.Context, blob *commonpb.DataBlob) error {
	if s.routing.goes("EnqueueMessage") {
		return s.Queue.EnqueueMessage(ctx, blob)
	}
	return s.call(ctx, "Queue.EnqueueMessage", map[string]any{"Blob": blob}, nil)
}

func (s *rustQueue) ReadMessages(ctx context.Context, lastMessageID int64, maxCount int) ([]*p.QueueMessage, error) {
	if s.routing.goes("ReadMessages") {
		return s.Queue.ReadMessages(ctx, lastMessageID, maxCount)
	}
	args := map[string]any{"LastMessageID": lastMessageID, "MaxCount": maxCount}
	return fetchValue[[]*p.QueueMessage](ctx, s.rustServer, "Queue.ReadMessages", args)
}

func (s *rustQueue) DeleteMessagesBefore(ctx context.Context, messageID int64) error {
	if s.routing.goes("DeleteMessagesBefore") {
		return s.Queue.DeleteMessagesBefore(ctx, messageID)
	}
	return s.call(ctx, "Queue.DeleteMessagesBefore", map[string]any{"MessageID": messageID}, nil)
}

func (s *rustQueue) UpdateAckLevel(ctx context.Context, metadata *p.InternalQueueMetadata) error {
	if s.routing.goes("UpdateAckLevel") {
		return s.Queue.UpdateAckLevel(ctx, metadata)
	}
	return s.call(ctx, "Queue.UpdateAckLevel", metadata, nil)
}

func (s *rustQueue) GetAckLevels(ctx context.Context) (*p.InternalQueueMetadata, error) {
	if s.routing.goes("GetAckLevels") {
		return s.Queue.GetAckLevels(ctx)
	}
	return fetch[p.InternalQueueMetadata](ctx, s.rustServer, "Queue.GetAckLevels", nil)
}

func (s *rustQueue) EnqueueMessageToDLQ(ctx context.Context, blob *commonpb.DataBlob) (int64, error) {
	if s.routing.goes("EnqueueMessageToDLQ") {
		return s.Queue.EnqueueMessageToDLQ(ctx, blob)
	}
	return fetchValue[int64](ctx, s.rustServer, "Queue.EnqueueMessageToDLQ", map[string]any{"Blob": blob})
}

func (s *rustQueue) ReadMessagesFromDLQ(ctx context.Context, firstMessageID int64, lastMessageID int64, pageSize int, pageToken []byte) ([]*p.QueueMessage, []byte, error) {
	if s.routing.goes("ReadMessagesFromDLQ") {
		return s.Queue.ReadMessagesFromDLQ(ctx, firstMessageID, lastMessageID, pageSize, pageToken)
	}
	var result struct {
		Messages []*p.QueueMessage
		Token    []byte
	}
	err := s.call(ctx, "Queue.ReadMessagesFromDLQ", map[string]any{
		"FirstMessageID": firstMessageID,
		"LastMessageID":  lastMessageID,
		"PageSize":       pageSize,
		"PageToken":      pageToken,
	}, &result)
	return result.Messages, result.Token, err
}

func (s *rustQueue) DeleteMessageFromDLQ(ctx context.Context, messageID int64) error {
	if s.routing.goes("DeleteMessageFromDLQ") {
		return s.Queue.DeleteMessageFromDLQ(ctx, messageID)
	}
	return s.call(ctx, "Queue.DeleteMessageFromDLQ", map[string]any{"MessageID": messageID}, nil)
}

func (s *rustQueue) RangeDeleteMessagesFromDLQ(ctx context.Context, firstMessageID int64, lastMessageID int64) error {
	if s.routing.goes("RangeDeleteMessagesFromDLQ") {
		return s.Queue.RangeDeleteMessagesFromDLQ(ctx, firstMessageID, lastMessageID)
	}
	args := map[string]any{"FirstMessageID": firstMessageID, "LastMessageID": lastMessageID}
	return s.call(ctx, "Queue.RangeDeleteMessagesFromDLQ", args, nil)
}

func (s *rustQueue) UpdateDLQAckLevel(ctx context.Context, metadata *p.InternalQueueMetadata) error {
	if s.routing.goes("UpdateDLQAckLevel") {
		return s.Queue.UpdateDLQAckLevel(ctx, metadata)
	}
	return s.call(ctx, "Queue.UpdateDLQAckLevel", metadata, nil)
}

func (s *rustQueue) GetDLQAckLevels(ctx context.Context) (*p.InternalQueueMetadata, error) {
	if s.routing.goes("GetDLQAckLevels") {
		return s.Queue.GetDLQAckLevels(ctx)
	}
	return fetch[p.InternalQueueMetadata](ctx, s.rustServer, "Queue.GetDLQAckLevels", nil)
}

// Queues v2

type rustQueueV2 struct {
	p.QueueV2
	*rustServer
}

func (s *rustQueueV2) EnqueueMessage(ctx context.Context, r *p.InternalEnqueueMessageRequest) (*p.InternalEnqueueMessageResponse, error) {
	if s.routing.goes("EnqueueMessage") {
		return s.QueueV2.EnqueueMessage(ctx, r)
	}
	return fetch[p.InternalEnqueueMessageResponse](ctx, s.rustServer, "QueueV2.EnqueueMessage", r)
}

func (s *rustQueueV2) ReadMessages(ctx context.Context, r *p.InternalReadMessagesRequest) (*p.InternalReadMessagesResponse, error) {
	if s.routing.goes("ReadMessages") {
		return s.QueueV2.ReadMessages(ctx, r)
	}
	return fetch[p.InternalReadMessagesResponse](ctx, s.rustServer, "QueueV2.ReadMessages", r)
}

func (s *rustQueueV2) CreateQueue(ctx context.Context, r *p.InternalCreateQueueRequest) (*p.InternalCreateQueueResponse, error) {
	if s.routing.goes("CreateQueue") {
		return s.QueueV2.CreateQueue(ctx, r)
	}
	return fetch[p.InternalCreateQueueResponse](ctx, s.rustServer, "QueueV2.CreateQueue", r)
}

func (s *rustQueueV2) RangeDeleteMessages(ctx context.Context, r *p.InternalRangeDeleteMessagesRequest) (*p.InternalRangeDeleteMessagesResponse, error) {
	if s.routing.goes("RangeDeleteMessages") {
		return s.QueueV2.RangeDeleteMessages(ctx, r)
	}
	return fetch[p.InternalRangeDeleteMessagesResponse](ctx, s.rustServer, "QueueV2.RangeDeleteMessages", r)
}

func (s *rustQueueV2) ListQueues(ctx context.Context, r *p.InternalListQueuesRequest) (*p.InternalListQueuesResponse, error) {
	if s.routing.goes("ListQueues") {
		return s.QueueV2.ListQueues(ctx, r)
	}
	return fetch[p.InternalListQueuesResponse](ctx, s.rustServer, "QueueV2.ListQueues", r)
}

// Nexus endpoints

type rustNexusStore struct {
	p.NexusEndpointStore
	*rustServer
}

func (s *rustNexusStore) Close()          {}
func (s *rustNexusStore) GetName() string { return "rust" }

func (s *rustNexusStore) CreateOrUpdateNexusEndpoint(ctx context.Context, r *p.InternalCreateOrUpdateNexusEndpointRequest) error {
	if s.routing.goes("CreateOrUpdateNexusEndpoint") {
		return s.NexusEndpointStore.CreateOrUpdateNexusEndpoint(ctx, r)
	}
	return s.call(ctx, "Nexus.CreateOrUpdateNexusEndpoint", r, nil)
}

func (s *rustNexusStore) DeleteNexusEndpoint(ctx context.Context, r *p.DeleteNexusEndpointRequest) error {
	if s.routing.goes("DeleteNexusEndpoint") {
		return s.NexusEndpointStore.DeleteNexusEndpoint(ctx, r)
	}
	return s.call(ctx, "Nexus.DeleteNexusEndpoint", r, nil)
}

func (s *rustNexusStore) GetNexusEndpoint(ctx context.Context, r *p.GetNexusEndpointRequest) (*p.InternalNexusEndpoint, error) {
	if s.routing.goes("GetNexusEndpoint") {
		return s.NexusEndpointStore.GetNexusEndpoint(ctx, r)
	}
	return fetch[p.InternalNexusEndpoint](ctx, s.rustServer, "Nexus.GetNexusEndpoint", r)
}

func (s *rustNexusStore) ListNexusEndpoints(ctx context.Context, r *p.ListNexusEndpointsRequest) (*p.InternalListNexusEndpointsResponse, error) {
	if s.routing.goes("ListNexusEndpoints") {
		return s.NexusEndpointStore.ListNexusEndpoints(ctx, r)
	}
	return fetch[p.InternalListNexusEndpointsResponse](ctx, s.rustServer, "Nexus.ListNexusEndpoints", r)
}

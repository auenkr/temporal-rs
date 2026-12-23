package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"reflect"
	"strconv"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/protobuf/proto"
)

// The Rust managers behind Go's manager interfaces. Requests and responses are Go's own types, as
// JSON with these changes: messages are base64 of their protobuf encoding, tasks are their key and
// blob, categories are their name, and embedded structs are flattened.

type taskJSON struct {
	Key  tasks.Key
	Blob []byte
}

func encodeRequest(v reflect.Value, serializer serialization.Serializer) (any, error) {
	if !v.IsValid() {
		return nil, nil
	}
	if (v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer) && v.IsNil() {
		return nil, nil
	}
	// A struct that embeds a message has its methods, but is not one.
	if x, ok := v.Interface().(proto.Message); ok && any(x.ProtoReflect().Interface()) == any(x) {
		data, err := proto.Marshal(x)
		return append([]byte{}, data...), err
	}
	switch x := v.Interface().(type) {
	case tasks.Task:
		blob, err := serializer.SerializeTask(x)
		if err != nil {
			return nil, err
		}
		return map[string]any{"Key": x.GetKey(), "Blob": blob}, nil
	case tasks.Category:
		return x.Name(), nil
	case net.IP:
		if len(x) == 0 {
			return "", nil
		}
		return x.String(), nil
	case context.Context:
		return nil, nil
	case time.Time, []byte:
		return x, nil
	}
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		return encodeRequest(v.Elem(), serializer)
	case reflect.Struct:
		result := map[string]any{}
		for i := range v.NumField() {
			field := v.Type().Field(i)
			value, err := encodeRequest(v.Field(i), serializer)
			if err != nil {
				return nil, err
			}
			if embedded, ok := value.(map[string]any); ok && field.Anonymous {
				for name, value := range embedded {
					result[name] = value
				}
			} else {
				result[field.Name] = value
			}
		}
		return result, nil
	case reflect.Map:
		result := map[string]any{}
		for iter := v.MapRange(); iter.Next(); {
			key := fmt.Sprint(iter.Key())
			if category, ok := iter.Key().Interface().(tasks.Category); ok {
				key = category.Name()
			}
			value, err := encodeRequest(iter.Value(), serializer)
			if err != nil {
				return nil, err
			}
			result[key] = value
		}
		return result, nil
	case reflect.Slice:
		result := make([]any, v.Len())
		for i := range result {
			var err error
			if result[i], err = encodeRequest(v.Index(i), serializer); err != nil {
				return nil, err
			}
		}
		return result, nil
	default:
		return v.Interface(), nil
	}
}

func decodeResponse(raw json.RawMessage, v reflect.Value) error {
	if string(raw) == "null" {
		return nil
	}
	switch v.Interface().(type) {
	case time.Time, []byte, json.RawMessage, net.IP:
		return json.Unmarshal(raw, v.Addr().Interface())
	}
	switch v.Kind() {
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		if message, ok := v.Interface().(proto.Message); ok && raw[0] == '"' {
			var data []byte
			if err := json.Unmarshal(raw, &data); err != nil {
				return err
			}
			return proto.Unmarshal(data, message)
		}
		return decodeResponse(raw, v.Elem())
	case reflect.Struct:
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &fields); err != nil {
			return err
		}
		for name, raw := range fields {
			field := v.FieldByName(name)
			if !field.IsValid() {
				return fmt.Errorf("%v has no field %s", v.Type(), name)
			}
			if err := decodeResponse(raw, field); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
		return nil
	case reflect.Map:
		var entries map[string]json.RawMessage
		if err := json.Unmarshal(raw, &entries); err != nil {
			return err
		}
		v.Set(reflect.MakeMap(v.Type()))
		for name, raw := range entries {
			key := reflect.New(v.Type().Key()).Elem()
			if key.Kind() == reflect.Int64 {
				id, err := strconv.ParseInt(name, 10, 64)
				if err != nil {
					return err
				}
				key.SetInt(id)
			} else {
				key.SetString(name)
			}
			value := reflect.New(v.Type().Elem()).Elem()
			if err := decodeResponse(raw, value); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			v.SetMapIndex(key, value)
		}
		return nil
	case reflect.Slice:
		var items []json.RawMessage
		if err := json.Unmarshal(raw, &items); err != nil {
			return err
		}
		v.Set(reflect.MakeSlice(v.Type(), len(items), len(items)))
		for i, raw := range items {
			if err := decodeResponse(raw, v.Index(i)); err != nil {
				return err
			}
		}
		return nil
	default:
		return json.Unmarshal(raw, v.Addr().Interface())
	}
}

// rustManager calls the Rust manager with the given name. goManager is nil with allRust.
type rustManager[M any] struct {
	*rustServer
	name       string
	goManager  M
	serializer serialization.Serializer
}

func newRustManager[M any](f *rustFactory, name string, serializer serialization.Serializer, open func() (M, error)) (rustManager[M], error) {
	manager, err := goStore(f, open)
	return rustManager[M]{f.rustServer, name, manager, serializer}, err
}

// rust calls Rust and decodes its answer, whatever the routing.
func rust[Response any, M any](ctx context.Context, m rustManager[M], method string, request any) (Response, error) {
	var response Response
	args, err := encodeRequest(reflect.ValueOf(request), m.serializer)
	if err != nil {
		return response, err
	}
	var raw json.RawMessage
	if err := m.call(ctx, m.name+"."+method, args, &raw); err != nil {
		return response, err
	}
	if len(raw) > 0 {
		err = decodeResponse(raw, reflect.ValueOf(&response).Elem())
	}
	return response, err
}

func routed[M any, Request any, Response any](
	ctx context.Context,
	m rustManager[M],
	method string,
	request Request,
	viaGo func(M, context.Context, Request) (Response, error),
) (Response, error) {
	if m.routing.goes(method) {
		return viaGo(m.goManager, ctx, request)
	}
	return rust[Response](ctx, m, method, request)
}

func routedError[M any, Request any](
	ctx context.Context,
	m rustManager[M],
	method string,
	request Request,
	viaGo func(M, context.Context, Request) error,
) error {
	if m.routing.goes(method) {
		return viaGo(m.goManager, ctx, request)
	}
	_, err := rust[struct{}](ctx, m, method, request)
	return err
}

// replace writes what Rust changed in a request back to the caller's message, as Go's managers
// change the request in place.
func replace[T proto.Message](message T, data []byte) error {
	proto.Reset(message)
	return proto.Unmarshal(data, message)
}

// Shards

type rustShardManager struct {
	p.ShardManager
	m rustManager[p.ShardManager]
}

func (f *rustFactory) shardManager() (p.ShardManager, error) {
	serializer := serialization.NewSerializer()
	m, err := newRustManager(f, "ShardManager", serializer, func() (p.ShardManager, error) {
		store, err := f.goFactory.NewShardStore()
		return p.NewShardManager(store, serializer), err
	})
	return &rustShardManager{m: m}, err
}

func (s *rustShardManager) Close()          {}
func (s *rustShardManager) GetName() string { return "rust" }

func (s *rustShardManager) GetOrCreateShard(ctx context.Context, r *p.GetOrCreateShardRequest) (*p.GetOrCreateShardResponse, error) {
	response, err := routed(ctx, s.m, "GetOrCreateShard", r, p.ShardManager.GetOrCreateShard)
	// When Go's manager creates the shard, it sets these fields in the request.
	if initial := r.InitialShardInfo; err == nil && initial != nil && initial.RangeId == response.ShardInfo.RangeId {
		initial.ShardId = response.ShardInfo.ShardId
		initial.UpdateTime = response.ShardInfo.UpdateTime
	}
	return response, err
}

func (s *rustShardManager) UpdateShard(ctx context.Context, r *p.UpdateShardRequest) error {
	if s.m.routing.goes("UpdateShard") {
		return s.m.goManager.UpdateShard(ctx, r)
	}
	info, err := rust[[]byte](ctx, s.m, "UpdateShard", r)
	if err != nil {
		return err
	}
	return replace(r.ShardInfo, info)
}

func (s *rustShardManager) AssertShardOwnership(ctx context.Context, r *p.AssertShardOwnershipRequest) error {
	return routedError(ctx, s.m, "AssertShardOwnership", r, p.ShardManager.AssertShardOwnership)
}

// Matching tasks

type rustTaskManager struct {
	p.TaskManager
	m rustManager[p.TaskManager]
}

func (f *rustFactory) taskManager(fair bool) (p.TaskManager, error) {
	serializer := serialization.NewSerializer()
	name, open := "TaskManager", f.goFactory.NewTaskStore
	if fair {
		name, open = "FairTaskManager", f.goFactory.NewFairTaskStore
	}
	m, err := newRustManager(f, name, serializer, func() (p.TaskManager, error) {
		store, err := open()
		return p.NewTaskManager(store, serializer), err
	})
	return &rustTaskManager{m: m}, err
}

func (s *rustTaskManager) Close()          {}
func (s *rustTaskManager) GetName() string { return "rust" }

func (s *rustTaskManager) CreateTaskQueue(ctx context.Context, r *p.CreateTaskQueueRequest) (*p.CreateTaskQueueResponse, error) {
	return routed(ctx, s.m, "CreateTaskQueue", r, p.TaskManager.CreateTaskQueue)
}

func (s *rustTaskManager) UpdateTaskQueue(ctx context.Context, r *p.UpdateTaskQueueRequest) (*p.UpdateTaskQueueResponse, error) {
	return routed(ctx, s.m, "UpdateTaskQueue", r, p.TaskManager.UpdateTaskQueue)
}

func (s *rustTaskManager) GetTaskQueue(ctx context.Context, r *p.GetTaskQueueRequest) (*p.GetTaskQueueResponse, error) {
	return routed(ctx, s.m, "GetTaskQueue", r, p.TaskManager.GetTaskQueue)
}

func (s *rustTaskManager) ListTaskQueue(ctx context.Context, r *p.ListTaskQueueRequest) (*p.ListTaskQueueResponse, error) {
	return routed(ctx, s.m, "ListTaskQueue", r, p.TaskManager.ListTaskQueue)
}

func (s *rustTaskManager) DeleteTaskQueue(ctx context.Context, r *p.DeleteTaskQueueRequest) error {
	return routedError(ctx, s.m, "DeleteTaskQueue", r, p.TaskManager.DeleteTaskQueue)
}

func (s *rustTaskManager) CreateTasks(ctx context.Context, r *p.CreateTasksRequest) (*p.CreateTasksResponse, error) {
	if s.m.routing.goes("CreateTasks") {
		return s.m.goManager.CreateTasks(ctx, r)
	}
	response, err := rust[struct {
		UpdatedMetadata bool
		Info            []byte
	}](ctx, s.m, "CreateTasks", r)
	if err != nil {
		return nil, err
	}
	return &p.CreateTasksResponse{UpdatedMetadata: response.UpdatedMetadata}, replace(r.TaskQueueInfo.Data, response.Info)
}

func (s *rustTaskManager) GetTasks(ctx context.Context, r *p.GetTasksRequest) (*p.GetTasksResponse, error) {
	return routed(ctx, s.m, "GetTasks", r, p.TaskManager.GetTasks)
}

func (s *rustTaskManager) CompleteTasksLessThan(ctx context.Context, r *p.CompleteTasksLessThanRequest) (int, error) {
	return routed(ctx, s.m, "CompleteTasksLessThan", r, p.TaskManager.CompleteTasksLessThan)
}

func (s *rustTaskManager) GetTaskQueueUserData(ctx context.Context, r *p.GetTaskQueueUserDataRequest) (*p.GetTaskQueueUserDataResponse, error) {
	return routed(ctx, s.m, "GetTaskQueueUserData", r, p.TaskManager.GetTaskQueueUserData)
}

func (s *rustTaskManager) UpdateTaskQueueUserData(ctx context.Context, r *p.UpdateTaskQueueUserDataRequest) error {
	if s.m.routing.goes("UpdateTaskQueueUserData") {
		return s.m.goManager.UpdateTaskQueueUserData(ctx, r)
	}
	response, err := rust[struct {
		Updates map[string]struct {
			Applied         bool
			Conflicting     bool
			ConflictVersion *int64
		}
		Error json.RawMessage
	}](ctx, s.m, "UpdateTaskQueueUserData", r)
	if err != nil {
		return err
	}
	for name, outcome := range response.Updates {
		update := r.Updates[name]
		if update.Applied != nil {
			*update.Applied = outcome.Applied
		}
		if update.Conflicting != nil {
			*update.Conflicting = outcome.Conflicting
		}
		if update.ConflictVersion != nil && outcome.ConflictVersion != nil {
			*update.ConflictVersion = *outcome.ConflictVersion
		}
	}
	if len(response.Error) == 0 {
		return nil
	}
	failure := &rustError{}
	if err := json.Unmarshal(response.Error, failure); err != nil {
		return err
	}
	return failure.toGo()
}

func (s *rustTaskManager) ListTaskQueueUserDataEntries(ctx context.Context, r *p.ListTaskQueueUserDataEntriesRequest) (*p.ListTaskQueueUserDataEntriesResponse, error) {
	return routed(ctx, s.m, "ListTaskQueueUserDataEntries", r, p.TaskManager.ListTaskQueueUserDataEntries)
}

func (s *rustTaskManager) GetTaskQueuesByBuildId(ctx context.Context, r *p.GetTaskQueuesByBuildIdRequest) ([]string, error) {
	return routed(ctx, s.m, "GetTaskQueuesByBuildId", r, p.TaskManager.GetTaskQueuesByBuildId)
}

func (s *rustTaskManager) CountTaskQueuesByBuildId(ctx context.Context, r *p.CountTaskQueuesByBuildIdRequest) (int, error) {
	return routed(ctx, s.m, "CountTaskQueuesByBuildId", r, p.TaskManager.CountTaskQueuesByBuildId)
}

// Namespaces

type rustMetadataManager struct {
	p.MetadataManager
	m rustManager[p.MetadataManager]
}

func (s *rustMetadataManager) Close()          {}
func (s *rustMetadataManager) GetName() string { return "rust" }

func (s *rustMetadataManager) CreateNamespace(ctx context.Context, r *p.CreateNamespaceRequest) (*p.CreateNamespaceResponse, error) {
	return routed(ctx, s.m, "CreateNamespace", r, p.MetadataManager.CreateNamespace)
}

func (s *rustMetadataManager) GetNamespace(ctx context.Context, r *p.GetNamespaceRequest) (*p.GetNamespaceResponse, error) {
	return routed(ctx, s.m, "GetNamespace", r, p.MetadataManager.GetNamespace)
}

func (s *rustMetadataManager) UpdateNamespace(ctx context.Context, r *p.UpdateNamespaceRequest) error {
	return routedError(ctx, s.m, "UpdateNamespace", r, p.MetadataManager.UpdateNamespace)
}

func (s *rustMetadataManager) RenameNamespace(ctx context.Context, r *p.RenameNamespaceRequest) error {
	return routedError(ctx, s.m, "RenameNamespace", r, p.MetadataManager.RenameNamespace)
}

func (s *rustMetadataManager) DeleteNamespace(ctx context.Context, r *p.DeleteNamespaceRequest) error {
	return routedError(ctx, s.m, "DeleteNamespace", r, p.MetadataManager.DeleteNamespace)
}

func (s *rustMetadataManager) DeleteNamespaceByName(ctx context.Context, r *p.DeleteNamespaceByNameRequest) error {
	return routedError(ctx, s.m, "DeleteNamespaceByName", r, p.MetadataManager.DeleteNamespaceByName)
}

func (s *rustMetadataManager) ListNamespaces(ctx context.Context, r *p.ListNamespacesRequest) (*p.ListNamespacesResponse, error) {
	return routed(ctx, s.m, "ListNamespaces", r, p.MetadataManager.ListNamespaces)
}

func (s *rustMetadataManager) GetMetadata(ctx context.Context) (*p.GetMetadataResponse, error) {
	if s.m.routing.goes("GetMetadata") {
		return s.m.goManager.GetMetadata(ctx)
	}
	return rust[*p.GetMetadataResponse](ctx, s.m, "GetMetadata", nil)
}

func (s *rustMetadataManager) InitializeSystemNamespaces(ctx context.Context, clusterName string) error {
	if s.m.routing.goes("InitializeSystemNamespaces") {
		return s.m.goManager.InitializeSystemNamespaces(ctx, clusterName)
	}
	_, err := rust[struct{}](ctx, s.m, "InitializeSystemNamespaces", map[string]string{"ClusterName": clusterName})
	return err
}

// Cluster metadata

type rustClusterMetadataManager struct {
	p.ClusterMetadataManager
	m rustManager[p.ClusterMetadataManager]
}

func (s *rustClusterMetadataManager) Close()          {}
func (s *rustClusterMetadataManager) GetName() string { return "rust" }

func (s *rustClusterMetadataManager) GetClusterMembers(ctx context.Context, r *p.GetClusterMembersRequest) (*p.GetClusterMembersResponse, error) {
	return routed(ctx, s.m, "GetClusterMembers", r, p.ClusterMetadataManager.GetClusterMembers)
}

func (s *rustClusterMetadataManager) UpsertClusterMembership(ctx context.Context, r *p.UpsertClusterMembershipRequest) error {
	return routedError(ctx, s.m, "UpsertClusterMembership", r, p.ClusterMetadataManager.UpsertClusterMembership)
}

func (s *rustClusterMetadataManager) PruneClusterMembership(ctx context.Context, r *p.PruneClusterMembershipRequest) error {
	return routedError(ctx, s.m, "PruneClusterMembership", r, p.ClusterMetadataManager.PruneClusterMembership)
}

func (s *rustClusterMetadataManager) ListClusterMetadata(ctx context.Context, r *p.ListClusterMetadataRequest) (*p.ListClusterMetadataResponse, error) {
	return routed(ctx, s.m, "ListClusterMetadata", r, p.ClusterMetadataManager.ListClusterMetadata)
}

func (s *rustClusterMetadataManager) GetCurrentClusterMetadata(ctx context.Context) (*p.GetClusterMetadataResponse, error) {
	if s.m.routing.goes("GetCurrentClusterMetadata") {
		return s.m.goManager.GetCurrentClusterMetadata(ctx)
	}
	return rust[*p.GetClusterMetadataResponse](ctx, s.m, "GetCurrentClusterMetadata", nil)
}

func (s *rustClusterMetadataManager) GetClusterMetadata(ctx context.Context, r *p.GetClusterMetadataRequest) (*p.GetClusterMetadataResponse, error) {
	return routed(ctx, s.m, "GetClusterMetadata", r, p.ClusterMetadataManager.GetClusterMetadata)
}

func (s *rustClusterMetadataManager) SaveClusterMetadata(ctx context.Context, r *p.SaveClusterMetadataRequest) (bool, error) {
	return routed(ctx, s.m, "SaveClusterMetadata", r, p.ClusterMetadataManager.SaveClusterMetadata)
}

func (s *rustClusterMetadataManager) DeleteClusterMetadata(ctx context.Context, r *p.DeleteClusterMetadataRequest) error {
	return routedError(ctx, s.m, "DeleteClusterMetadata", r, p.ClusterMetadataManager.DeleteClusterMetadata)
}

// Executions and history

type rustExecutionManager struct {
	p.ExecutionManager
	m rustManager[p.ExecutionManager]
}

func newRustExecutionManager(server *rustServer, goManager p.ExecutionManager, serializer serialization.Serializer) *rustExecutionManager {
	return &rustExecutionManager{m: rustManager[p.ExecutionManager]{server, "ExecutionManager", goManager, serializer}}
}

func (s *rustExecutionManager) Close()          {}
func (s *rustExecutionManager) GetName() string { return "rust" }
func (s *rustExecutionManager) GetHistoryBranchUtil() p.HistoryBranchUtil {
	return p.NewHistoryBranchUtil(s.m.serializer)
}

// writeExecution sets the execution infos of the request, whose history sizes change.
func writeExecution[Response any](
	ctx context.Context,
	s *rustExecutionManager,
	method string,
	request any,
	infos ...*persistencespb.WorkflowExecutionInfo,
) (*Response, error) {
	response, err := rust[struct {
		Response *Response
		Infos    [][]byte
	}](ctx, s.m, method, request)
	if err != nil {
		return nil, err
	}
	if len(response.Infos) != len(infos) {
		return nil, fmt.Errorf("%s returned %d execution infos, want %d", method, len(response.Infos), len(infos))
	}
	for i, info := range infos {
		if err := replace(info, response.Infos[i]); err != nil {
			return nil, err
		}
	}
	return response.Response, nil
}

func (s *rustExecutionManager) CreateWorkflowExecution(ctx context.Context, r *p.CreateWorkflowExecutionRequest) (*p.CreateWorkflowExecutionResponse, error) {
	if s.m.routing.goes("CreateWorkflowExecution") {
		return s.m.goManager.CreateWorkflowExecution(ctx, r)
	}
	return writeExecution[p.CreateWorkflowExecutionResponse](ctx, s, "CreateWorkflowExecution", r, r.NewWorkflowSnapshot.ExecutionInfo)
}

func (s *rustExecutionManager) UpdateWorkflowExecution(ctx context.Context, r *p.UpdateWorkflowExecutionRequest) (*p.UpdateWorkflowExecutionResponse, error) {
	if s.m.routing.goes("UpdateWorkflowExecution") {
		return s.m.goManager.UpdateWorkflowExecution(ctx, r)
	}
	infos := []*persistencespb.WorkflowExecutionInfo{r.UpdateWorkflowMutation.ExecutionInfo}
	if r.NewWorkflowSnapshot != nil {
		infos = append(infos, r.NewWorkflowSnapshot.ExecutionInfo)
	}
	return writeExecution[p.UpdateWorkflowExecutionResponse](ctx, s, "UpdateWorkflowExecution", r, infos...)
}

func (s *rustExecutionManager) ConflictResolveWorkflowExecution(ctx context.Context, r *p.ConflictResolveWorkflowExecutionRequest) (*p.ConflictResolveWorkflowExecutionResponse, error) {
	if s.m.routing.goes("ConflictResolveWorkflowExecution") {
		return s.m.goManager.ConflictResolveWorkflowExecution(ctx, r)
	}
	infos := []*persistencespb.WorkflowExecutionInfo{r.ResetWorkflowSnapshot.ExecutionInfo}
	if r.NewWorkflowSnapshot != nil {
		infos = append(infos, r.NewWorkflowSnapshot.ExecutionInfo)
	}
	if r.CurrentWorkflowMutation != nil {
		infos = append(infos, r.CurrentWorkflowMutation.ExecutionInfo)
	}
	return writeExecution[p.ConflictResolveWorkflowExecutionResponse](ctx, s, "ConflictResolveWorkflowExecution", r, infos...)
}

func (s *rustExecutionManager) DeleteWorkflowExecution(ctx context.Context, r *p.DeleteWorkflowExecutionRequest) error {
	return routedError(ctx, s.m, "DeleteWorkflowExecution", r, p.ExecutionManager.DeleteWorkflowExecution)
}

func (s *rustExecutionManager) DeleteCurrentWorkflowExecution(ctx context.Context, r *p.DeleteCurrentWorkflowExecutionRequest) error {
	return routedError(ctx, s.m, "DeleteCurrentWorkflowExecution", r, p.ExecutionManager.DeleteCurrentWorkflowExecution)
}

func (s *rustExecutionManager) GetCurrentExecution(ctx context.Context, r *p.GetCurrentExecutionRequest) (*p.GetCurrentExecutionResponse, error) {
	return routed(ctx, s.m, "GetCurrentExecution", r, p.ExecutionManager.GetCurrentExecution)
}

func (s *rustExecutionManager) GetWorkflowExecution(ctx context.Context, r *p.GetWorkflowExecutionRequest) (*p.GetWorkflowExecutionResponse, error) {
	return routed(ctx, s.m, "GetWorkflowExecution", r, p.ExecutionManager.GetWorkflowExecution)
}

func (s *rustExecutionManager) SetWorkflowExecution(ctx context.Context, r *p.SetWorkflowExecutionRequest) (*p.SetWorkflowExecutionResponse, error) {
	return routed(ctx, s.m, "SetWorkflowExecution", r, p.ExecutionManager.SetWorkflowExecution)
}

func (s *rustExecutionManager) ListConcreteExecutions(ctx context.Context, r *p.ListConcreteExecutionsRequest) (*p.ListConcreteExecutionsResponse, error) {
	return routed(ctx, s.m, "ListConcreteExecutions", r, p.ExecutionManager.ListConcreteExecutions)
}

func (s *rustExecutionManager) AddHistoryTasks(ctx context.Context, r *p.AddHistoryTasksRequest) error {
	return routedError(ctx, s.m, "AddHistoryTasks", r, p.ExecutionManager.AddHistoryTasks)
}

type taskPage struct {
	Tasks         []taskJSON
	NextPageToken []byte
}

// getTasks sets the fields that readers have to take from the key.
func (s *rustExecutionManager) getTasks(ctx context.Context, method string, category tasks.Category, request any) (*p.GetHistoryTasksResponse, error) {
	page, err := rust[taskPage](ctx, s.m, method, request)
	if err != nil {
		return nil, err
	}
	response := &p.GetHistoryTasksResponse{Tasks: make([]tasks.Task, 0, len(page.Tasks)), NextPageToken: page.NextPageToken}
	for _, item := range page.Tasks {
		blob := &commonpb.DataBlob{}
		if err := proto.Unmarshal(item.Blob, blob); err != nil {
			return nil, err
		}
		task, err := s.m.serializer.DeserializeTask(category, blob)
		if err != nil {
			return nil, err
		}
		if !item.Key.FireTime.Equal(tasks.DefaultFireTime) {
			task.SetVisibilityTime(item.Key.FireTime)
		}
		task.SetTaskID(item.Key.TaskID)
		response.Tasks = append(response.Tasks, task)
	}
	return response, nil
}

func (s *rustExecutionManager) GetHistoryTasks(ctx context.Context, r *p.GetHistoryTasksRequest) (*p.GetHistoryTasksResponse, error) {
	if s.m.routing.goes("GetHistoryTasks") {
		return s.m.goManager.GetHistoryTasks(ctx, r)
	}
	return s.getTasks(ctx, "GetHistoryTasks", r.TaskCategory, r)
}

func (s *rustExecutionManager) CompleteHistoryTask(ctx context.Context, r *p.CompleteHistoryTaskRequest) error {
	return routedError(ctx, s.m, "CompleteHistoryTask", r, p.ExecutionManager.CompleteHistoryTask)
}

func (s *rustExecutionManager) RangeCompleteHistoryTasks(ctx context.Context, r *p.RangeCompleteHistoryTasksRequest) error {
	return routedError(ctx, s.m, "RangeCompleteHistoryTasks", r, p.ExecutionManager.RangeCompleteHistoryTasks)
}

func (s *rustExecutionManager) PutReplicationTaskToDLQ(ctx context.Context, r *p.PutReplicationTaskToDLQRequest) error {
	return routedError(ctx, s.m, "PutReplicationTaskToDLQ", r, p.ExecutionManager.PutReplicationTaskToDLQ)
}

func (s *rustExecutionManager) GetReplicationTasksFromDLQ(ctx context.Context, r *p.GetReplicationTasksFromDLQRequest) (*p.GetHistoryTasksResponse, error) {
	if s.m.routing.goes("GetReplicationTasksFromDLQ") {
		return s.m.goManager.GetReplicationTasksFromDLQ(ctx, r)
	}
	return s.getTasks(ctx, "GetReplicationTasksFromDLQ", tasks.CategoryReplication, r)
}

func (s *rustExecutionManager) DeleteReplicationTaskFromDLQ(ctx context.Context, r *p.DeleteReplicationTaskFromDLQRequest) error {
	return routedError(ctx, s.m, "DeleteReplicationTaskFromDLQ", r, p.ExecutionManager.DeleteReplicationTaskFromDLQ)
}

func (s *rustExecutionManager) RangeDeleteReplicationTaskFromDLQ(ctx context.Context, r *p.RangeDeleteReplicationTaskFromDLQRequest) error {
	return routedError(ctx, s.m, "RangeDeleteReplicationTaskFromDLQ", r, p.ExecutionManager.RangeDeleteReplicationTaskFromDLQ)
}

func (s *rustExecutionManager) IsReplicationDLQEmpty(ctx context.Context, r *p.GetReplicationTasksFromDLQRequest) (bool, error) {
	return routed(ctx, s.m, "IsReplicationDLQEmpty", r, p.ExecutionManager.IsReplicationDLQEmpty)
}

func (s *rustExecutionManager) AppendHistoryNodes(ctx context.Context, r *p.AppendHistoryNodesRequest) (*p.AppendHistoryNodesResponse, error) {
	return routed(ctx, s.m, "AppendHistoryNodes", r, p.ExecutionManager.AppendHistoryNodes)
}

func (s *rustExecutionManager) AppendRawHistoryNodes(ctx context.Context, r *p.AppendRawHistoryNodesRequest) (*p.AppendHistoryNodesResponse, error) {
	return routed(ctx, s.m, "AppendRawHistoryNodes", r, p.ExecutionManager.AppendRawHistoryNodes)
}

func (s *rustExecutionManager) ReadHistoryBranch(ctx context.Context, r *p.ReadHistoryBranchRequest) (*p.ReadHistoryBranchResponse, error) {
	return routed(ctx, s.m, "ReadHistoryBranch", r, p.ExecutionManager.ReadHistoryBranch)
}

func (s *rustExecutionManager) ReadHistoryBranchByBatch(ctx context.Context, r *p.ReadHistoryBranchRequest) (*p.ReadHistoryBranchByBatchResponse, error) {
	return routed(ctx, s.m, "ReadHistoryBranchByBatch", r, p.ExecutionManager.ReadHistoryBranchByBatch)
}

func (s *rustExecutionManager) ReadHistoryBranchReverse(ctx context.Context, r *p.ReadHistoryBranchReverseRequest) (*p.ReadHistoryBranchReverseResponse, error) {
	return routed(ctx, s.m, "ReadHistoryBranchReverse", r, p.ExecutionManager.ReadHistoryBranchReverse)
}

func (s *rustExecutionManager) ReadRawHistoryBranch(ctx context.Context, r *p.ReadHistoryBranchRequest) (*p.ReadRawHistoryBranchResponse, error) {
	return routed(ctx, s.m, "ReadRawHistoryBranch", r, p.ExecutionManager.ReadRawHistoryBranch)
}

func (s *rustExecutionManager) ForkHistoryBranch(ctx context.Context, r *p.ForkHistoryBranchRequest) (*p.ForkHistoryBranchResponse, error) {
	return routed(ctx, s.m, "ForkHistoryBranch", r, p.ExecutionManager.ForkHistoryBranch)
}

func (s *rustExecutionManager) DeleteHistoryBranch(ctx context.Context, r *p.DeleteHistoryBranchRequest) error {
	return routedError(ctx, s.m, "DeleteHistoryBranch", r, p.ExecutionManager.DeleteHistoryBranch)
}

func (s *rustExecutionManager) TrimHistoryBranch(ctx context.Context, r *p.TrimHistoryBranchRequest) (*p.TrimHistoryBranchResponse, error) {
	return routed(ctx, s.m, "TrimHistoryBranch", r, p.ExecutionManager.TrimHistoryBranch)
}

func (s *rustExecutionManager) GetAllHistoryTreeBranches(ctx context.Context, r *p.GetAllHistoryTreeBranchesRequest) (*p.GetAllHistoryTreeBranchesResponse, error) {
	return routed(ctx, s.m, "GetAllHistoryTreeBranches", r, p.ExecutionManager.GetAllHistoryTreeBranches)
}

// Queues of history tasks

type rustHistoryTaskQueueManager struct {
	p.HistoryTaskQueueManager
	m rustManager[p.HistoryTaskQueueManager]
}

func (f *rustFactory) historyTaskQueueManager() (p.HistoryTaskQueueManager, error) {
	serializer := serialization.NewSerializer()
	m, err := newRustManager(f, "HistoryTaskQueueManager", serializer, func() (p.HistoryTaskQueueManager, error) {
		queue, err := f.goFactory.NewQueueV2()
		return p.NewHistoryTaskQueueManager(queue, serializer), err
	})
	return &rustHistoryTaskQueueManager{m: m}, err
}

func (s *rustHistoryTaskQueueManager) Close() {}

func (s *rustHistoryTaskQueueManager) EnqueueTask(ctx context.Context, r *p.EnqueueTaskRequest) (*p.EnqueueTaskResponse, error) {
	if s.m.routing.goes("EnqueueTask") {
		return s.m.goManager.EnqueueTask(ctx, r)
	}
	blob, err := s.m.serializer.SerializeTask(r.Task)
	if err != nil {
		return nil, err
	}
	return rust[*p.EnqueueTaskResponse](ctx, s.m, "EnqueueTask", map[string]any{
		"QueueKey": p.QueueKey{
			QueueType:     r.QueueType,
			Category:      r.Task.GetCategory(),
			SourceCluster: r.SourceCluster,
			TargetCluster: r.TargetCluster,
		},
		"SourceShardID": r.SourceShardID,
		"Blob":          blob,
	})
}

func (s *rustHistoryTaskQueueManager) ReadRawTasks(ctx context.Context, r *p.ReadRawTasksRequest) (*p.ReadRawTasksResponse, error) {
	return routed(ctx, s.m, "ReadRawTasks", r, p.HistoryTaskQueueManager.ReadRawTasks)
}

// ReadTasks decodes the tasks here, because the Rust manager leaves that to the history service.
func (s *rustHistoryTaskQueueManager) ReadTasks(ctx context.Context, r *p.ReadTasksRequest) (*p.ReadTasksResponse, error) {
	raw, err := s.ReadRawTasks(ctx, r)
	if err != nil {
		return nil, err
	}
	response := &p.ReadTasksResponse{NextPageToken: raw.NextPageToken}
	for _, item := range raw.Tasks {
		task, err := s.m.serializer.DeserializeTask(r.QueueKey.Category, item.Payload.Blob)
		if err != nil {
			return nil, err
		}
		response.Tasks = append(response.Tasks, p.HistoryTask{MessageMetadata: item.MessageMetadata, Task: task})
	}
	return response, nil
}

func (s *rustHistoryTaskQueueManager) CreateQueue(ctx context.Context, r *p.CreateQueueRequest) (*p.CreateQueueResponse, error) {
	return routed(ctx, s.m, "CreateQueue", r, p.HistoryTaskQueueManager.CreateQueue)
}

func (s *rustHistoryTaskQueueManager) DeleteTasks(ctx context.Context, r *p.DeleteTasksRequest) (*p.DeleteTasksResponse, error) {
	return routed(ctx, s.m, "DeleteTasks", r, p.HistoryTaskQueueManager.DeleteTasks)
}

func (s *rustHistoryTaskQueueManager) ListQueues(ctx context.Context, r *p.ListQueuesRequest) (*p.ListQueuesResponse, error) {
	return routed(ctx, s.m, "ListQueues", r, p.HistoryTaskQueueManager.ListQueues)
}

// Namespace replication queue

type rustReplicationQueue struct {
	p.NamespaceReplicationQueue
	m rustManager[p.NamespaceReplicationQueue]
}

func (f *rustFactory) replicationQueue(clusterName string, logger log.Logger) (p.NamespaceReplicationQueue, error) {
	serializer := serialization.NewSerializer()
	m, err := newRustManager(f, "NamespaceReplicationQueue", serializer, func() (p.NamespaceReplicationQueue, error) {
		queue, err := f.goFactory.NewQueue(p.NamespaceReplicationQueueType)
		if err != nil {
			return nil, err
		}
		return p.NewNamespaceReplicationQueue(queue, serializer, clusterName, metrics.NoopMetricsHandler, logger)
	})
	return &rustReplicationQueue{m: m}, err
}

func (s *rustReplicationQueue) Close() {}

func (s *rustReplicationQueue) Publish(ctx context.Context, task *replicationspb.ReplicationTask) error {
	if s.m.routing.goes("Publish") {
		return s.m.goManager.Publish(ctx, task)
	}
	published, err := rust[[]byte](ctx, s.m, "Publish", map[string]any{"Task": task})
	if err != nil {
		return err
	}
	return replace(task, published)
}

type replicationTaskPage struct {
	Tasks         []*replicationspb.ReplicationTask
	LastMessageID int64
	NextPageToken []byte
}

func (s *rustReplicationQueue) GetReplicationMessages(ctx context.Context, lastMessageID int64, maxCount int) ([]*replicationspb.ReplicationTask, int64, error) {
	if s.m.routing.goes("GetReplicationMessages") {
		return s.m.goManager.GetReplicationMessages(ctx, lastMessageID, maxCount)
	}
	page, err := rust[replicationTaskPage](ctx, s.m, "GetReplicationMessages", map[string]any{"LastMessageID": lastMessageID, "PageSize": maxCount})
	if err != nil {
		return nil, lastMessageID, err
	}
	return page.Tasks, page.LastMessageID, nil
}

func (s *rustReplicationQueue) UpdateAckLevel(ctx context.Context, lastProcessedMessageID int64, clusterName string) error {
	if s.m.routing.goes("UpdateAckLevel") {
		return s.m.goManager.UpdateAckLevel(ctx, lastProcessedMessageID, clusterName)
	}
	_, err := rust[struct{}](ctx, s.m, "UpdateAckLevel", map[string]any{"LastMessageID": lastProcessedMessageID, "ClusterName": clusterName})
	return err
}

func (s *rustReplicationQueue) GetAckLevels(ctx context.Context) (map[string]int64, error) {
	if s.m.routing.goes("GetAckLevels") {
		return s.m.goManager.GetAckLevels(ctx)
	}
	return rust[map[string]int64](ctx, s.m, "GetAckLevels", nil)
}

func (s *rustReplicationQueue) DeleteMessagesBefore(ctx context.Context, exclusiveMessageID int64) error {
	if s.m.routing.goes("DeleteMessagesBefore") {
		return s.m.goManager.DeleteMessagesBefore(ctx, exclusiveMessageID)
	}
	_, err := rust[struct{}](ctx, s.m, "DeleteMessagesBefore", map[string]any{"LastMessageID": exclusiveMessageID})
	return err
}

func (s *rustReplicationQueue) PublishToDLQ(ctx context.Context, task *replicationspb.ReplicationTask) error {
	if s.m.routing.goes("PublishToDLQ") {
		return s.m.goManager.PublishToDLQ(ctx, task)
	}
	_, err := rust[int64](ctx, s.m, "PublishToDLQ", map[string]any{"Task": task})
	return err
}

func (s *rustReplicationQueue) GetMessagesFromDLQ(ctx context.Context, firstMessageID int64, lastMessageID int64, pageSize int, pageToken []byte) ([]*replicationspb.ReplicationTask, []byte, error) {
	if s.m.routing.goes("GetMessagesFromDLQ") {
		return s.m.goManager.GetMessagesFromDLQ(ctx, firstMessageID, lastMessageID, pageSize, pageToken)
	}
	page, err := rust[replicationTaskPage](ctx, s.m, "GetMessagesFromDLQ", map[string]any{
		"FirstMessageID": firstMessageID, "LastMessageID": lastMessageID, "PageSize": pageSize, "PageToken": pageToken,
	})
	return page.Tasks, page.NextPageToken, err
}

func (s *rustReplicationQueue) UpdateDLQAckLevel(ctx context.Context, lastProcessedMessageID int64) error {
	if s.m.routing.goes("UpdateDLQAckLevel") {
		return s.m.goManager.UpdateDLQAckLevel(ctx, lastProcessedMessageID)
	}
	_, err := rust[struct{}](ctx, s.m, "UpdateDLQAckLevel", map[string]any{"LastMessageID": lastProcessedMessageID})
	return err
}

func (s *rustReplicationQueue) GetDLQAckLevel(ctx context.Context) (int64, error) {
	if s.m.routing.goes("GetDLQAckLevel") {
		return s.m.goManager.GetDLQAckLevel(ctx)
	}
	return rust[int64](ctx, s.m, "GetDLQAckLevel", nil)
}

func (s *rustReplicationQueue) RangeDeleteMessagesFromDLQ(ctx context.Context, firstMessageID int64, lastMessageID int64) error {
	if s.m.routing.goes("RangeDeleteMessagesFromDLQ") {
		return s.m.goManager.RangeDeleteMessagesFromDLQ(ctx, firstMessageID, lastMessageID)
	}
	_, err := rust[struct{}](ctx, s.m, "RangeDeleteMessagesFromDLQ", map[string]any{"FirstMessageID": firstMessageID, "LastMessageID": lastMessageID})
	return err
}

func (s *rustReplicationQueue) DeleteMessageFromDLQ(ctx context.Context, messageID int64) error {
	if s.m.routing.goes("DeleteMessageFromDLQ") {
		return s.m.goManager.DeleteMessageFromDLQ(ctx, messageID)
	}
	_, err := rust[struct{}](ctx, s.m, "DeleteMessageFromDLQ", map[string]any{"LastMessageID": messageID})
	return err
}

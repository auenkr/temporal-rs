package tests

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	rulespb "go.temporal.io/api/rules/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/namespace/nsregistry"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/searchattribute"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const rustVersionIncrement = 1000

// namespaceClusters are the clusters that views answer questions about.
var namespaceClusters = []string{rustTestCluster, "standby", "elsewhere"}

type archivalView struct {
	State enumspb.ArchivalState
	URI   string
}

// namespaceView is everything that a service can ask about a namespace.
type namespaceView struct {
	ID, Name                                    string
	State                                       enumspb.NamespaceState
	ConfigVersion, FailoverVersion              int64
	FailoverNotificationVersion                 int64
	NotificationVersion                         int64
	IsGlobal, IsReplicated                      bool
	ActiveCluster                               string
	ClusterNames                                []string
	ReplicationState                            enumspb.ReplicationState
	ActiveIn, IsOn, CanDeleteFrom               map[string]bool
	HistoryArchival, VisibilityArchival         archivalView
	Retention                                   time.Duration
	FieldToAlias, AliasToField                  map[string]string
	InfoText, ConfigText, ReplicationConfigText string
}

// messageText leaves out unknown fields, which the registry may lose because nobody writes its copy back.
func messageText(message proto.Message) string {
	text, err := prototext.MarshalOptions{Multiline: true}.Marshal(message)
	if err != nil {
		return err.Error()
	}
	return string(text)
}

func viewNamespace(t *testing.T, ns *namespace.Namespace) namespaceView {
	perCluster := func(f func(string) bool) map[string]bool {
		result := map[string]bool{}
		for _, name := range namespaceClusters {
			result[name] = f(name)
		}
		return result
	}
	mapper := ns.CustomSearchAttributesMapper()
	fieldToAlias, aliasToField := map[string]string{}, map[string]string{}
	for field, alias := range mapper.FieldToAliasMap() {
		fieldToAlias[field] = alias
		name, err := mapper.GetFieldName(alias, ns.Name().String())
		require.NoError(t, err)
		aliasToField[alias] = name
	}
	history, visibility := ns.HistoryArchivalState(), ns.VisibilityArchivalState()
	return namespaceView{
		ID:                          ns.ID().String(),
		Name:                        ns.Name().String(),
		State:                       ns.State(),
		ConfigVersion:               ns.ConfigVersion(),
		FailoverVersion:             ns.FailoverVersion(namespace.EmptyBusinessID),
		FailoverNotificationVersion: ns.FailoverNotificationVersion(),
		NotificationVersion:         ns.NotificationVersion(),
		IsGlobal:                    ns.IsGlobalNamespace(),
		IsReplicated:                ns.ReplicationPolicy() == namespace.ReplicationPolicyMultiCluster,
		ActiveCluster:               ns.ActiveClusterName(namespace.RoutingKey{}),
		ClusterNames:                ns.ClusterNames(namespace.EmptyBusinessID),
		ReplicationState:            ns.ReplicationState(namespace.EmptyBusinessID),
		ActiveIn:                    perCluster(ns.ActiveInCluster),
		IsOn:                        perCluster(ns.IsOnCluster),
		CanDeleteFrom:               perCluster(ns.ReplicationResolver().CanDeleteNamespaceFromCluster),
		HistoryArchival:             archivalView(history),
		VisibilityArchival:          archivalView(visibility),
		Retention:                   ns.Retention(),
		FieldToAlias:                fieldToAlias,
		AliasToField:                aliasToField,
		InfoText:                    messageText(ns.Info()),
		ConfigText:                  messageText(ns.Config()),
		ReplicationConfigText:       messageText(ns.ReplicationConfig()),
	}
}

// rustNamespace is a view from Rust, with the messages encoded.
type rustNamespace struct {
	namespaceView
	Messages [][]byte
}

func (r rustNamespace) view(t *testing.T) namespaceView {
	info, config, replication := &persistencespb.NamespaceInfo{}, &persistencespb.NamespaceConfig{}, &persistencespb.NamespaceReplicationConfig{}
	require.Len(t, r.Messages, 3)
	for i, message := range []proto.Message{info, config, replication} {
		require.NoError(t, proto.Unmarshal(r.Messages[i], message))
	}
	r.InfoText = messageText(info)
	r.ConfigText = messageText(config)
	r.ReplicationConfigText = messageText(replication)
	return r.namespaceView
}

func fullNamespace(name string, active string) *persistencespb.NamespaceDetail {
	at := timestamppb.New(time.Date(2026, 3, 4, 5, 6, 7, 8000, time.UTC))
	return &persistencespb.NamespaceDetail{
		Info: &persistencespb.NamespaceInfo{
			Id:          uuid.NewString(),
			State:       enumspb.NAMESPACE_STATE_REGISTERED,
			Name:        name,
			Description: "a namespace written by Go",
			Owner:       "owner",
			Data:        map[string]string{"key": "value", "other": ""},
		},
		Config: &persistencespb.NamespaceConfig{
			Retention: durationpb.New(73*time.Hour + 5*time.Nanosecond),
			BadBinaries: &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{
				"checksum": {Reason: "broken", Operator: "someone", CreateTime: at},
			}},
			HistoryArchivalState:         enumspb.ARCHIVAL_STATE_ENABLED,
			HistoryArchivalUri:           "file:///history",
			VisibilityArchivalState:      enumspb.ARCHIVAL_STATE_DISABLED,
			VisibilityArchivalUri:        "file:///visibility",
			CustomSearchAttributeAliases: map[string]string{"Keyword01": "Customer", "Int01": "Amount"},
			WorkflowRules: map[string]*rulespb.WorkflowRule{
				"rule": {CreateTime: at, Spec: &rulespb.WorkflowRuleSpec{Id: "rule"}},
			},
		},
		ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: active,
			Clusters:          []string{rustTestCluster, "standby"},
			State:             enumspb.REPLICATION_STATE_NORMAL,
			FailoverHistory:   []*persistencespb.FailoverStatus{{FailoverTime: at, FailoverVersion: 2}},
		},
		ConfigVersion:               7,
		FailoverNotificationVersion: 3,
		FailoverVersion:             1002,
		FailoverEndTime:             at,
	}
}

// TestRustNamespaceRegistry lets Go write namespaces, and compares what the Rust and the Go registry
// say about them, on the same database.
func TestRustNamespaceRegistry(t *testing.T) {
	env := selectedDatabase(t).start(t, allRust)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	store := open(t, env.factory.goFactory.NewMetadataStore)
	manager := p.NewMetadataManagerImpl(store, serialization.NewSerializer(), env.logger, rustTestCluster)

	// A new registry for each comparison, so that Go's answers never come from its cache.
	goRegistry := func() namespace.Registry {
		return nsregistry.NewRegistry(
			manager, true, rustTestCluster,
			dynamicconfig.GetDurationPropertyFn(time.Hour), dynamicconfig.GetBoolPropertyFn(false),
			metrics.NoopMetricsHandler, env.logger,
			namespace.NewDefaultReplicationResolverFactory(), nsregistry.DefaultNamespaceStateChanged,
		)
	}
	get := func(id string, name string) (namespaceView, error) {
		args := map[string]any{"ID": id, "Name": name, "Clusters": namespaceClusters}
		answer, err := fetchValue[rustNamespace](ctx, env.factory.rustServer, "NamespaceRegistry.Get", args)
		if err != nil {
			return namespaceView{}, err
		}
		return answer.view(t), nil
	}
	requireSameGet := func(id string, name string) {
		t.Helper()
		var ns *namespace.Namespace
		var goErr error
		if id != "" {
			ns, goErr = goRegistry().GetNamespaceByID(namespace.ID(id))
		} else {
			ns, goErr = goRegistry().GetNamespace(namespace.Name(name))
		}
		got, err := get(id, name)
		if goErr != nil {
			require.IsType(t, goErr, err)
			require.Equal(t, goErr.Error(), err.Error())
			return
		}
		require.NoError(t, err)
		require.Equal(t, viewNamespace(t, ns), got)
	}
	requireSameList := func(count int) {
		t.Helper()
		registry := goRegistry()
		registry.Start()
		defer registry.Stop()
		var want, got []namespaceView
		for _, ns := range registry.GetAllNamespaces() {
			want = append(want, viewNamespace(t, ns))
		}
		args := map[string]any{"Clusters": namespaceClusters}
		answer, err := fetchValue[[]rustNamespace](ctx, env.factory.rustServer, "NamespaceRegistry.Refresh", args)
		require.NoError(t, err)
		for _, ns := range answer {
			got = append(got, ns.view(t))
		}
		byID := func(a, b namespaceView) int { return cmp.Compare(a.ID, b.ID) }
		slices.SortFunc(want, byID)
		slices.SortFunc(got, byID)
		require.Len(t, want, count)
		require.Equal(t, want, got)
	}

	require.NoError(t, manager.InitializeSystemNamespaces(ctx, rustTestCluster))
	active := fullNamespace("active-here", rustTestCluster)
	standby := fullNamespace("active-there", "standby")
	newer := withUnknownFields(fullNamespace("from-a-newer-server", rustTestCluster))
	local := &persistencespb.NamespaceDetail{
		Info:   &persistencespb.NamespaceInfo{Id: uuid.NewString(), Name: "local", State: enumspb.NAMESPACE_STATE_DEPRECATED},
		Config: &persistencespb.NamespaceConfig{},
		ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
			ActiveClusterName: rustTestCluster, Clusters: []string{rustTestCluster},
		},
	}
	deleted := fullNamespace("deleted-state", rustTestCluster)
	deleted.Info.State = enumspb.NAMESPACE_STATE_DELETED
	written := []*persistencespb.NamespaceDetail{active, standby, newer, local, deleted}
	for _, detail := range written {
		_, err := manager.CreateNamespace(ctx, &p.CreateNamespaceRequest{Namespace: detail, IsGlobalNamespace: detail != local})
		require.NoError(t, err)
	}

	// Reading through to the database, before the first refresh.
	for i, detail := range written {
		if i%2 == 0 {
			requireSameGet(detail.Info.Id, "")
		}
		requireSameGet("", detail.Info.Name)
	}
	requireSameGet(uuid.NewString(), "")
	requireSameGet("", "missing")
	requireSameGet("", "")
	count := len(written) + 1
	requireSameList(count)

	// More than two pages.
	for i := range 210 {
		detail := fullNamespace(fmt.Sprintf("page-%03d", i), rustTestCluster)
		_, err := manager.CreateNamespace(ctx, &p.CreateNamespaceRequest{Namespace: detail, IsGlobalNamespace: true})
		require.NoError(t, err)
	}
	count += 210
	requireSameList(count)

	// A failover, a new name and a deletion by Go reach the registry with the next refresh.
	metadata, err := manager.GetMetadata(ctx)
	require.NoError(t, err)
	active.ReplicationConfig.ActiveClusterName = "standby"
	active.FailoverVersion = 2002
	active.FailoverNotificationVersion = metadata.NotificationVersion
	require.NoError(t, manager.UpdateNamespace(ctx, &p.UpdateNamespaceRequest{
		Namespace: active, IsGlobalNamespace: true, NotificationVersion: metadata.NotificationVersion,
	}))
	require.NoError(t, manager.RenameNamespace(ctx, &p.RenameNamespaceRequest{PreviousName: "active-there", NewName: "renamed"}))
	require.NoError(t, manager.DeleteNamespace(ctx, &p.DeleteNamespaceRequest{ID: local.Info.Id}))
	stale, err := get(active.Info.Id, "")
	require.NoError(t, err)
	require.Equal(t, rustTestCluster, stale.ActiveCluster)
	requireSameList(count - 1)
	requireSameGet(active.Info.Id, "")
	requireSameGet("", "renamed")
	requireSameGet("", "active-there")
	requireSameGet(local.Info.Id, "")
	_, err = get(local.Info.Id, "")
	var notFound *serviceerror.NamespaceNotFound
	require.ErrorAs(t, err, &notFound)
}

type clusterView struct {
	Enabled                bool
	InitialFailoverVersion int64
	RPCAddress             string
	HTTPAddress            string
	ClusterID              string
	ShardCount             int32
	Tags                   map[string]string
	ReplicationEnabled     bool
	NameOfVersion          string
	NextVersion            int64
}

// TestRustClusterMetadata does the same for the connected clusters. It stays below Go's page size of
// 100, because Go's SQL stores return the first page forever.
func TestRustClusterMetadata(t *testing.T) {
	env := selectedDatabase(t).start(t, allRust)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	store := open(t, env.factory.goFactory.NewClusterMetadataStore)
	manager := p.NewClusterMetadataManagerImpl(store, serialization.NewSerializer(), rustTestCluster, env.logger)

	requireSame := func(names ...string) {
		t.Helper()
		config := map[string]cluster.ClusterInformation{rustTestCluster: {Enabled: true, InitialFailoverVersion: 1, RPCAddress: "127.0.0.1:1"}}
		metadata := cluster.NewMetadata(true, rustVersionIncrement, rustTestCluster, rustTestCluster, config, manager, dynamicconfig.GetDurationPropertyFn(time.Hour), env.logger)
		metadata.Start()
		defer metadata.Stop()
		want := map[string]clusterView{}
		for name, info := range metadata.GetAllClusterInfo() {
			tags := map[string]string{}
			for key, value := range info.Tags {
				tags[key] = value
			}
			want[name] = clusterView{
				Enabled:                info.Enabled,
				InitialFailoverVersion: info.InitialFailoverVersion,
				RPCAddress:             info.RPCAddress,
				HTTPAddress:            info.HTTPAddress,
				ClusterID:              info.ClusterID,
				ShardCount:             info.ShardCount,
				Tags:                   tags,
				ReplicationEnabled:     info.ReplicationEnabled,
				NameOfVersion:          metadata.ClusterNameForFailoverVersion(true, info.InitialFailoverVersion+3*rustVersionIncrement),
				NextVersion:            metadata.GetNextFailoverVersion(name, 1002),
			}
		}
		require.Len(t, want, len(names))
		for _, name := range names {
			require.Contains(t, want, name)
		}
		got, err := fetchValue[map[string]clusterView](ctx, env.factory.rustServer, "ClusterRegistry.Refresh", map[string]any{})
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	save := func(metadata *persistencespb.ClusterMetadata, version int64) {
		t.Helper()
		applied, err := manager.SaveClusterMetadata(ctx, &p.SaveClusterMetadataRequest{ClusterMetadata: metadata, Version: version})
		require.NoError(t, err)
		require.True(t, applied)
	}
	newCluster := func(name string, initialVersion int64) *persistencespb.ClusterMetadata {
		return &persistencespb.ClusterMetadata{
			ClusterName:              name,
			HistoryShardCount:        4,
			ClusterId:                uuid.NewString(),
			ClusterAddress:           name + ":7233",
			HttpAddress:              name + ":7243",
			FailoverVersionIncrement: rustVersionIncrement,
			InitialFailoverVersion:   initialVersion,
			IsGlobalNamespaceEnabled: true,
			IsConnectionEnabled:      true,
			IsReplicationEnabled:     true,
			Tags:                     map[string]string{"region": name},
		}
	}

	save(newCluster(rustTestCluster, 1), 0)
	save(newCluster("standby", 2), 0)
	plain := newCluster("plain", 3)
	plain.Tags, plain.IsConnectionEnabled, plain.IsReplicationEnabled = nil, false, false
	save(plain, 0)
	save(withUnknownFields(newCluster("newer", 4)), 0)
	requireSame(rustTestCluster, "standby", "plain", "newer")

	stored, err := manager.GetClusterMetadata(ctx, &p.GetClusterMetadataRequest{ClusterName: "standby"})
	require.NoError(t, err)
	stored.ClusterAddress = "moved:7233"
	stored.IsReplicationEnabled = false
	save(stored.ClusterMetadata, stored.Version)
	require.NoError(t, manager.DeleteClusterMetadata(ctx, &p.DeleteClusterMetadataRequest{ClusterName: "plain"}))
	requireSame(rustTestCluster, "standby", "newer")
}

type searchAttributesView struct {
	Custom, All map[string]enumspb.IndexedValueType
}

// TestRustSearchAttributes lets both servers save custom search attributes, and each reads those of
// the other. When both save at once, the version of the metadata must keep them from losing a change.
func TestRustSearchAttributes(t *testing.T) {
	env := selectedDatabase(t).start(t, allRust)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	store := open(t, env.factory.goFactory.NewClusterMetadataStore)
	metadata := p.NewClusterMetadataManagerImpl(store, serialization.NewSerializer(), rustTestCluster, env.logger)
	goManager := func() searchattribute.Manager {
		return searchattribute.NewManager(clock.NewRealTimeSource(), metadata, env.logger, dynamicconfig.GetBoolPropertyFn(false))
	}
	rustGet := func(index string, force bool) searchAttributesView {
		t.Helper()
		args := map[string]any{"Index": index, "Force": force}
		view, err := fetchValue[searchAttributesView](ctx, env.factory.rustServer, "SearchAttributes.Get", args)
		require.NoError(t, err)
		return view
	}
	rustSave := func(index string, custom map[string]enumspb.IndexedValueType) error {
		// As numbers, because the enum has names in JSON.
		numbers := map[string]int32{}
		for name, valueType := range custom {
			numbers[name] = int32(valueType)
		}
		return env.factory.rustServer.call(ctx, "SearchAttributes.Save", map[string]any{"Index": index, "Custom": numbers}, nil)
	}
	requireSame := func(index string, custom map[string]enumspb.IndexedValueType) {
		t.Helper()
		types, err := goManager().GetSearchAttributes(index, true)
		require.NoError(t, err)
		got := rustGet(index, true)
		require.Equal(t, types.All(), got.All)
		require.Len(t, types.Custom(), len(custom))
		require.Len(t, got.Custom, len(custom))
		for name, valueType := range custom {
			require.Equal(t, valueType, types.Custom()[name], name)
			require.Equal(t, valueType, got.Custom[name], name)
		}
	}
	requireSameError := func(want, got error) {
		t.Helper()
		require.Error(t, want)
		require.Error(t, got)
		require.IsType(t, want, got)
		require.Equal(t, want.Error(), got.Error())
	}
	current := func() *p.GetClusterMetadataResponse {
		t.Helper()
		response, err := metadata.GetCurrentClusterMetadata(ctx)
		require.NoError(t, err)
		return response
	}
	byGo := map[string]enumspb.IndexedValueType{
		"GoText":        enumspb.INDEXED_VALUE_TYPE_TEXT,
		"GoKeyword":     enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		"GoInt":         enumspb.INDEXED_VALUE_TYPE_INT,
		"GoDouble":      enumspb.INDEXED_VALUE_TYPE_DOUBLE,
		"GoBool":        enumspb.INDEXED_VALUE_TYPE_BOOL,
		"GoDatetime":    enumspb.INDEXED_VALUE_TYPE_DATETIME,
		"GoKeywordList": enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST,
	}
	byRust := map[string]enumspb.IndexedValueType{
		"RustKeyword": enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		"RustInt":     enumspb.INDEXED_VALUE_TYPE_INT,
	}

	// Before the cluster has metadata.
	requireSame("", nil)
	requireSameError(goManager().SaveSearchAttributes(ctx, "", byGo), rustSave("", byRust))

	cluster := withUnknownFields(&persistencespb.ClusterMetadata{
		ClusterName:       rustTestCluster,
		HistoryShardCount: 4,
		ClusterId:         uuid.NewString(),
	})
	_, err := metadata.SaveClusterMetadata(ctx, &p.SaveClusterMetadataRequest{ClusterMetadata: cluster})
	require.NoError(t, err)
	requireSame("", nil)

	require.NoError(t, goManager().SaveSearchAttributes(ctx, "by-go", byGo))
	require.Empty(t, rustGet("by-go", false).Custom, "from the cache")
	requireSame("by-go", byGo)

	// Rust keeps everything else, also what it does not know.
	want := current()
	want.IndexSearchAttributes["by-rust"] = &persistencespb.IndexSearchAttributes{CustomSearchAttributes: byRust}
	require.NoError(t, rustSave("by-rust", byRust))
	got := current()
	requireSameMessage(t, want.ClusterMetadata, got.ClusterMetadata)
	require.Equal(t, want.Version+1, got.Version)
	requireSame("by-rust", byRust)
	requireSame("by-go", byGo)
	requireSame("missing", nil)
	require.NoError(t, rustSave("by-go", byRust))
	requireSame("by-go", byRust)
	require.NoError(t, rustSave("by-go", nil))
	requireSame("by-go", nil)

	// Each server refuses to save what the other changed in the meantime.
	stale := current()
	require.NoError(t, goManager().SaveSearchAttributes(ctx, "by-go", byGo))
	encoded, err := proto.Marshal(stale.ClusterMetadata)
	require.NoError(t, err)
	staleArgs := map[string]any{"ClusterMetadata": encoded, "Version": stale.Version}
	rustErr := env.factory.rustServer.call(ctx, "SearchAttributes.SaveVersion", staleArgs, nil)
	_, goErr := metadata.SaveClusterMetadata(ctx, &p.SaveClusterMetadataRequest{ClusterMetadata: stale.ClusterMetadata, Version: stale.Version})
	requireSameError(goErr, rustErr)
	var unavailable *serviceerror.Unavailable
	require.ErrorAs(t, rustErr, &unavailable)
	stale = current()
	require.NoError(t, rustSave("by-rust", byGo))
	_, goErr = metadata.SaveClusterMetadata(ctx, &p.SaveClusterMetadataRequest{ClusterMetadata: stale.ClusterMetadata, Version: stale.Version})
	require.ErrorAs(t, goErr, &unavailable)
	requireSame("by-go", byGo)
	requireSame("by-rust", byGo)

	// Concurrent changes of different indexes, each repeated until it succeeds.
	before := current().Version
	const writers, saves = 4, 5
	var wg sync.WaitGroup
	errs := make(chan error, writers*saves)
	for writer := range writers {
		save := rustSave
		if writer%2 == 0 {
			save = func(index string, custom map[string]enumspb.IndexedValueType) error {
				return goManager().SaveSearchAttributes(ctx, index, custom)
			}
		}
		wg.Go(func() {
			for i := range saves {
				for {
					err := save(fmt.Sprintf("index-%d-%d", writer, i), byRust)
					if err == nil {
						break
					}
					// Also when a database reports a conflict of transactions.
					var conflict *serviceerror.Unavailable
					if !errors.As(err, &conflict) || ctx.Err() != nil {
						errs <- err
						return
					}
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	for writer := range writers {
		for i := range saves {
			requireSame(fmt.Sprintf("index-%d-%d", writer, i), byRust)
		}
	}
	require.Equal(t, before+writers*saves, current().Version)
}

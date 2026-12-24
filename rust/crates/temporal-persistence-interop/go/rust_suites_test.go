package tests

import (
	"context"
	"encoding/base64"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	persistencetests "go.temporal.io/server/common/persistence/persistence-tests"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/resolver"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// rustDatabase is the database selected with RUST_STORE_DB.
type rustDatabase struct {
	setUp   func(t *testing.T) (*config.SQL, *sql.Factory, func())
	options func() *persistencetests.TestBaseOptions
}

var rustDatabases = map[string]rustDatabase{
	"postgresql": {
		setUp: func(t *testing.T) (*config.SQL, *sql.Factory, func()) {
			data, tearDown := setUpPostgreSQLTest(t, postgresql.PluginName, nil)
			return data.Cfg, data.Factory, tearDown
		},
		options: func() *persistencetests.TestBaseOptions {
			return persistencetests.GetPostgreSQLTestClusterOption(postgresql.PluginName, nil)
		},
	},
	"mysql": {
		setUp: func(t *testing.T) (*config.SQL, *sql.Factory, func()) {
			data, tearDown := setUpMySQLTest(t)
			return data.Cfg, data.Factory, tearDown
		},
		options: persistencetests.GetMySQLTestClusterOption,
	},
	"sqlite": {
		setUp:   setUpSQLiteFile,
		options: persistencetests.GetSQLiteFileTestClusterOption,
	},
}

func setUpSQLiteFile(t *testing.T) (*config.SQL, *sql.Factory, func()) {
	cfg := NewSQLiteFileConfig()
	cfg.DatabaseName = filepath.Join(t.TempDir(), cfg.DatabaseName)
	cfg.ConnectAttributes = persistencetests.GetSQLiteFileTestClusterOption().ConnectAttributes
	SetupSQLiteDatabase(t, cfg)
	factory := sql.NewFactory(*cfg, resolver.NewNoopResolver(), testSQLiteClusterName, log.NewNoopLogger(), metrics.NoopMetricsHandler, serialization.NewSerializer())
	return cfg, factory, factory.Close
}

func selectedDatabase(t *testing.T) rustDatabase {
	name := os.Getenv("RUST_STORE_DB")
	db, ok := rustDatabases[name]
	require.True(t, ok, "RUST_STORE_DB is %q", name)
	return db
}

// rustEnv is a new database with the schema from Go, and both implementations connected to it.
type rustEnv struct {
	cfg     *config.SQL
	factory *rustFactory
	logger  log.Logger
}

func (db rustDatabase) start(t *testing.T, routing routing) *rustEnv {
	cfg, goFactory, tearDown := db.setUp(t)
	t.Cleanup(tearDown)
	server, err := startRustServer(cfg, rustTestCluster, routing)
	require.NoError(t, err)
	t.Cleanup(server.stop)
	return &rustEnv{cfg, &rustFactory{server, goFactory}, log.NewNoopLogger()}
}

func open[T any](t *testing.T, newStore func() (T, error)) T {
	store, err := newStore()
	require.NoError(t, err)
	return store
}

// TestRustStores runs Go's store suites with each routing.
func TestRustStores(t *testing.T) {
	db := selectedDatabase(t)
	suites := map[string]func(t *testing.T, env *rustEnv){
		"Shard": func(t *testing.T, env *rustEnv) {
			suite.Run(t, NewShardSuite(t, open(t, env.factory.NewShardStore), serialization.NewSerializer(), env.logger))
		},
		"ExecutionMutableState": func(t *testing.T, env *rustEnv) {
			sqlDB, err := sql.NewSQLDB(sqlplugin.DbKindMain, env.cfg, resolver.NewNoopResolver(), env.logger, metrics.NoopMetricsHandler)
			require.NoError(t, err)
			defer func() { _ = sqlDB.Close() }()
			s := NewExecutionMutableStateSuite(t, open(t, env.factory.NewShardStore), open(t, env.factory.NewExecutionStore), serialization.NewSerializer(), env.logger)
			s.MutableStateTableCounts = sqlMutableStateTableCounts(sqlDB)
			suite.Run(t, s)
		},
		"ExecutionMutableStateTask": func(t *testing.T, env *rustEnv) {
			suite.Run(t, NewExecutionMutableStateTaskSuite(t, open(t, env.factory.NewShardStore), open(t, env.factory.NewExecutionStore), serialization.NewSerializer(), env.logger))
		},
		"HistoryEvents": func(t *testing.T, env *rustEnv) {
			suite.Run(t, NewHistoryEventsSuite(t, open(t, env.factory.NewExecutionStore), env.logger))
		},
		"TaskQueue": func(t *testing.T, env *rustEnv) {
			suite.Run(t, NewTaskQueueSuite(t, open(t, env.factory.NewTaskStore), env.logger))
		},
		"FairTaskQueue": func(t *testing.T, env *rustEnv) {
			suite.Run(t, NewTaskQueueSuite(t, open(t, env.factory.NewFairTaskStore), env.logger))
		},
		"TaskQueueTask": func(t *testing.T, env *rustEnv) {
			suite.Run(t, NewTaskQueueTaskSuite(t, open(t, env.factory.NewTaskStore), env.logger))
		},
		"TaskQueueFairTask": func(t *testing.T, env *rustEnv) {
			suite.Run(t, NewTaskQueueFairTaskSuite(t, open(t, env.factory.NewFairTaskStore), env.logger))
		},
		"TaskQueueUserData": func(t *testing.T, env *rustEnv) {
			suite.Run(t, NewTaskQueueUserDataSuite(t, open(t, env.factory.NewTaskStore), env.logger))
		},
		"QueueV2": func(t *testing.T, env *rustEnv) {
			RunQueueV2TestSuite(t, open(t, env.factory.NewQueueV2))
		},
		"NexusEndpoint": func(t *testing.T, env *rustEnv) {
			RunNexusEndpointTestSuite(t, open(t, env.factory.NewNexusEndpointStore), &atomic.Int64{})
		},
	}
	for _, routing := range routings {
		for name, run := range suites {
			t.Run(string(routing)+"/"+name, func(t *testing.T) { run(t, db.start(t, routing)) })
		}
	}
}

// rustCluster makes a TestBase open its stores through rustDataStores.
type rustCluster struct {
	persistencetests.PersistenceTestCluster
}

func (c rustCluster) Config() config.Persistence {
	cfg := c.PersistenceTestCluster.Config()
	custom := &config.CustomDatastoreConfig{Name: "rust", Options: map[string]any{"sql": cfg.DataStores[cfg.DefaultStore].SQL}}
	cfg.DataStores = map[string]config.DataStore{cfg.DefaultStore: {CustomDataStoreConfig: custom}}
	return cfg
}

// rustDataStores implements client.AbstractDataStoreFactory.
type rustDataStores struct {
	routing routing
	// created, if set, gets the new factory and its cluster name.
	created func(*rustFactory, string)
}

func (s rustDataStores) NewFactory(
	cfg config.CustomDatastoreConfig,
	r resolver.ServiceResolver,
	clusterName string,
	logger log.Logger,
	metricsHandler metrics.Handler,
	serializer serialization.Serializer,
) p.DataStoreFactory {
	sqlConfig := cfg.Options["sql"].(*config.SQL)
	goFactory := sql.NewFactory(*sqlConfig, r, clusterName, logger, metricsHandler, serializer)
	factory, err := newRustFactory(sqlConfig, clusterName, s.routing, goFactory)
	if err != nil {
		panic(err)
	}
	if s.created != nil {
		s.created(factory, clusterName)
	}
	return factory
}

// TestRustManagers runs the older suites, which open the stores through Go's client factory.
func TestRustManagers(t *testing.T) {
	db := selectedDatabase(t)
	base := func(routing routing) *persistencetests.TestBase {
		b := persistencetests.NewTestBaseWithSQL(db.options())
		b.AbstractDataStoreFactory = rustDataStores{routing: routing}
		cluster := b.DefaultTestCluster
		b.DefaultTestCluster = rustCluster{cluster}
		b.Setup(nil)
		// The suites check for the SQL type to select tests.
		b.DefaultTestCluster = cluster
		return b
	}
	for _, routing := range routings {
		t.Run(string(routing), func(t *testing.T) {
			t.Run("HistoryV2", func(t *testing.T) {
				suite.Run(t, &persistencetests.HistoryV2PersistenceSuite{TestBase: base(routing)})
			})
			t.Run("Metadata", func(t *testing.T) {
				suite.Run(t, &persistencetests.MetadataPersistenceSuiteV2{TestBase: base(routing)})
			})
			t.Run("ClusterMetadata", func(t *testing.T) {
				suite.Run(t, &persistencetests.ClusterMetadataManagerSuite{TestBase: base(routing)})
			})
			t.Run("Queue", func(t *testing.T) {
				suite.Run(t, &persistencetests.QueuePersistenceSuite{TestBase: base(routing)})
			})
		})
	}
}

const (
	contentionRounds  = 50
	writersPerBackend = 4
)

// contend runs attempt concurrently from Go and Rust. In every round exactly one attempt must
// succeed and the others must fail with an error that lost accepts.
func contend(t *testing.T, round func(round int) (attempt func(useGo bool, writer int) error), lost func(error) bool) {
	wins := map[bool]int{}
	var simultaneous int
	for i := range contentionRounds {
		attempt := round(i)
		var mu sync.Mutex
		var wg sync.WaitGroup
		var ready sync.WaitGroup
		ready.Add(2 * writersPerBackend)
		start := make(chan struct{})
		winners := 0
		for writer := range 2 * writersPerBackend {
			useGo := writer%2 == 0
			wg.Go(func() {
				ready.Done()
				<-start
				if useGo && i%2 == 1 {
					// The Rust bridge serializes the request and crosses a process boundary.
					// Use one delay per round. Independent delays let the fastest of four
					// Go writers start much earlier than the chosen range suggests.
					time.Sleep(time.Duration(1+(i/2)%5) * time.Millisecond)
				}
				err := attempt(useGo, writer)
				mu.Lock()
				defer mu.Unlock()
				if err == nil {
					winners++
					wins[useGo]++
					if !useGo && i%2 == 0 {
						simultaneous++
					}
				} else if !lost(err) {
					t.Errorf("round %d, go=%v: unexpected error %T: %v", i, useGo, err, err)
				}
			})
		}
		ready.Wait()
		close(start)
		wg.Wait()
		require.Equal(t, 1, winners, "winners in round %d", i)
	}
	t.Logf("%d rounds: Go won %d, Rust won %d", contentionRounds, wins[true], wins[false])
	t.Logf("Rust wins by start: simultaneous=%d staggered=%d", simultaneous, wins[false]-simultaneous)
	require.Positive(t, wins[true])
	require.Positive(t, wins[false])
}

func probeCreate(t *testing.T, round func(round int) (attempt func(useGo bool, writer int) error), lost func(error) bool) {
	wins := map[bool]int{}
	var simultaneous int
	// Preserve the original fifty races. Two additional controls each let one
	// designated writer commit before releasing all seven losing writers.
	for i := range contentionRounds + 2 {
		leader := i - contentionRounds
		committed := make(chan struct{})
		attempt := round(i)
		var mu sync.Mutex
		var wg sync.WaitGroup
		var ready sync.WaitGroup
		ready.Add(2 * writersPerBackend)
		start := make(chan struct{})
		winners := 0
		for writer := range 2 * writersPerBackend {
			useGo := writer%2 == 0
			wg.Go(func() {
				ready.Done()
				<-start
				if leader >= 0 && writer != leader {
					<-committed
				}
				if leader < 0 && useGo && i%2 == 1 {
					// The Rust bridge serializes the request and crosses a process boundary.
					// Use one delay per round. Independent delays let the fastest of four
					// Go writers start much earlier than the chosen range suggests.
					time.Sleep(time.Duration(1+(i/2)%5) * time.Millisecond)
				}
				err := attempt(useGo, writer)
				if writer == leader {
					close(committed)
					if err != nil {
						t.Errorf("designated writer %d failed: %v", writer, err)
					}
				}
				mu.Lock()
				defer mu.Unlock()
				if err == nil {
					winners++
					wins[useGo]++
					if leader<0 && !useGo && i%2 == 0 {
						simultaneous++
					}
				} else if !lost(err) {
					t.Errorf("round %d, go=%v: unexpected error %T: %v", i, useGo, err, err)
				}
			})
		}
		ready.Wait()
		close(start)
		wg.Wait()
		require.Equal(t, 1, winners, "winners in round %d", i)
	}
	t.Logf("50 races + 2 controls: Go won %d, Rust won %d", wins[true], wins[false])
	t.Logf("Rust wins by start: simultaneous=%d staggered=%d", simultaneous, wins[false]-simultaneous-1)
	require.Positive(t, wins[true])
	require.Positive(t, wins[false])
}

func isError[T error](err error) bool {
	var target T
	return errors.As(err, &target)
}

// TestRustContention lets Go and Rust compete for the same rows.
func TestRustContention(t *testing.T) {
	env := selectedDatabase(t).start(t, allRust)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	serializer := serialization.NewSerializer()
	goFactory := env.factory.goFactory

	shards := map[bool]p.ShardManager{
		true:  p.NewShardManager(open(t, goFactory.NewShardStore), serializer),
		false: p.NewShardManager(open(t, env.factory.NewShardStore), serializer),
	}
	const shardID = 1
	_, err := shards[true].GetOrCreateShard(ctx, &p.GetOrCreateShardRequest{
		ShardID:          shardID,
		InitialShardInfo: &persistencespb.ShardInfo{ShardId: shardID, RangeId: 1},
	})
	require.NoError(t, err)

	t.Run("ShardRangeID", func(t *testing.T) {
		contend(t, func(round int) func(bool, int) error {
			return func(useGo bool, _ int) error {
				return shards[useGo].UpdateShard(ctx, &p.UpdateShardRequest{
					ShardInfo:       &persistencespb.ShardInfo{ShardId: shardID, RangeId: int64(round) + 2},
					PreviousRangeID: int64(round) + 1,
				})
			}
		}, isError[*p.ShardOwnershipLostError])
	})
	rangeID := int64(contentionRounds + 1)

	for name, newStore := range map[string][2]func() (p.TaskStore, error){
		"TaskQueueLease":     {goFactory.NewTaskStore, env.factory.NewTaskStore},
		"FairTaskQueueLease": {goFactory.NewFairTaskStore, env.factory.NewFairTaskStore},
	} {
		t.Run(name, func(t *testing.T) {
			managers := map[bool]p.TaskManager{
				true:  p.NewTaskManager(open(t, newStore[0]), serializer),
				false: p.NewTaskManager(open(t, newStore[1]), serializer),
			}
			info := func() *persistencespb.TaskQueueInfo {
				return &persistencespb.TaskQueueInfo{
					NamespaceId:    "2f0cbf5c-6f29-4b5e-9d4b-0c5f3a0f4a11",
					Name:           "contended",
					TaskType:       enumspb.TASK_QUEUE_TYPE_WORKFLOW,
					Kind:           enumspb.TASK_QUEUE_KIND_NORMAL,
					LastUpdateTime: timestamppb.Now(),
				}
			}
			// The first round creates the task queue.
			contend(t, func(round int) func(bool, int) error {
				return func(useGo bool, _ int) error {
					if round == 0 {
						_, err := managers[useGo].CreateTaskQueue(ctx, &p.CreateTaskQueueRequest{RangeID: 1, TaskQueueInfo: info()})
						return err
					}
					_, err := managers[useGo].UpdateTaskQueue(ctx, &p.UpdateTaskQueueRequest{
						RangeID:       int64(round) + 1,
						TaskQueueInfo: info(),
						PrevRangeID:   int64(round),
					})
					return err
				}
			}, isError[*p.ConditionFailedError])
		})
	}

	newExecutionManager := func(store p.ExecutionStore) p.ExecutionManager {
		return p.NewExecutionManager(store, serializer, nil, env.logger, dynamicconfig.GetIntPropertyFn(4*1024*1024), dynamicconfig.GetBoolPropertyFn(false))
	}
	executions := map[bool]p.ExecutionManager{
		true:  newExecutionManager(open(t, goFactory.NewExecutionStore)),
		false: newExecutionManager(open(t, env.factory.NewExecutionStore)),
	}
	namespaceID := uuid.NewString()
	create := func(manager p.ExecutionManager, workflowID, runID string) error {
		branchToken := RandomBranchToken(namespaceID, workflowID, runID, manager.GetHistoryBranchUtil())
		snapshot, events := RandomSnapshot(t, namespaceID, workflowID, runID, common.FirstEventID, 1,
			enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, 1, branchToken)
		_, err := manager.CreateWorkflowExecution(ctx, &p.CreateWorkflowExecutionRequest{
			ShardID:             shardID,
			RangeID:             rangeID,
			Mode:                p.CreateWorkflowModeBrandNew,
			ArchetypeID:         chasm.WorkflowArchetypeID,
			NewWorkflowSnapshot: *snapshot,
			NewWorkflowEvents:   events,
		})
		return err
	}

	t.Run("CreateWorkflow", func(t *testing.T) {
		probeCreate(t, func(i int) func(bool, int) error {
			workflowID := uuid.NewString()
			return func(useGo bool, writer int) error {
				run := uuid.NewString()
				start := time.Now().UnixNano()
				err := create(executions[useGo], workflowID, run)
				t.Logf("TRACE %s client %d %d %d %d %t", run, start, time.Now().UnixNano(), i, writer, err == nil)
				return err
			}
		}, func(err error) bool {
			// A writer that finds no current execution, and then loses the race to insert it, gets the
			// database's duplicate key error as Unavailable. Go's store does not translate it.
			return isError[*p.CurrentWorkflowConditionFailedError](err) ||
				isError[*serviceerror.Unavailable](err) &&
					strings.Contains(err.Error(), "Failed to insert into current_executions table") &&
					strings.Contains(strings.ToLower(err.Error()), "duplicate")
		})
	})

	t.Run("UpdateWorkflow", func(t *testing.T) {
		workflowID, runID := uuid.NewString(), uuid.NewString()
		require.NoError(t, create(executions[true], workflowID, runID))
		contend(t, func(round int) func(bool, int) error {
			return func(useGo bool, _ int) error {
				mutation, _ := RandomMutation(t, namespaceID, workflowID, runID, common.FirstEventID, 1,
					enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, int64(round)+2, nil)
				_, err := executions[useGo].UpdateWorkflowExecution(ctx, &p.UpdateWorkflowExecutionRequest{
					ShardID:                shardID,
					RangeID:                rangeID,
					Mode:                   p.UpdateWorkflowModeUpdateCurrent,
					ArchetypeID:            chasm.WorkflowArchetypeID,
					UpdateWorkflowMutation: *mutation,
				})
				return err
			}
		}, isError[*p.WorkflowConditionFailedError])
	})
}

// TestRustTaskQueueKeys checks that both servers derive the same row key, the task queue id and its
// hash, from a task queue: each must find what the other wrote.
func TestRustTaskQueueKeys(t *testing.T) {
	env := selectedDatabase(t).start(t, allRust)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	var names []string
	// The hash treats the lengths up to 24 separately and works on longer ids in blocks of 20.
	for length := 1; length <= 230; length++ {
		names = append(names, strings.Repeat("q", length))
	}
	// Whether an addition overflows depends on the namespace id, which is new for each name.
	for range 50 {
		names = append(names, "a", "Z9", "é", "任务", "\u007f\U0010ffff")
	}
	for _, base := range []string{"q", "é", "任务队列", "a/b|c#d:e", strings.Repeat("long", 30)} {
		// The formats of PhysicalTaskQueueKey.PersistenceName in service/matching.
		buildID := base64.URLEncoding.EncodeToString([]byte("build 1é"))
		rawBuildID := base64.RawURLEncoding.EncodeToString([]byte("build 1é"))
		deployment := base64.RawURLEncoding.EncodeToString([]byte("deployment?"))
		names = append(names,
			base+":"+uuid.NewString(), // sticky
			"/temporal-sys/worker-commands/"+base+"/"+uuid.NewString(),
			"/_sys/"+base+"/1",
			"/_sys/"+base+"/4095",
			"/_sys/"+base+"/set-id:0",
			"/_sys/"+base+"/"+buildID+"#3",
			"/_sys/"+base+"/"+deployment+"|"+rawBuildID+"#12",
		)
	}
	// Subqueue ids are varints of one or two bytes.
	subqueues := []int{0, 1, 127, 128, 300}
	blob := func(data string) *commonpb.DataBlob {
		return &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte(data)}
	}

	for _, version := range []struct {
		name     string
		pass     int64
		newStore [2]func() (p.TaskStore, error)
	}{
		{"V1", 0, [2]func() (p.TaskStore, error){env.factory.goFactory.NewTaskStore, env.factory.NewTaskStore}},
		{"V2", 1, [2]func() (p.TaskStore, error){env.factory.goFactory.NewFairTaskStore, env.factory.NewFairTaskStore}},
	} {
		goStore, rustStore := open(t, version.newStore[0]), open(t, version.newStore[1])
		for _, direction := range []struct {
			name           string
			writer, reader p.TaskStore
		}{
			{"GoWrites", goStore, rustStore},
			{"RustWrites", rustStore, goStore},
		} {
			t.Run(version.name+"/"+direction.name, func(t *testing.T) {
				for i, name := range names {
					namespaceID, taskType := uuid.NewString(), enumspb.TaskQueueType(i%3+1)
					require.NoError(t, direction.writer.CreateTaskQueue(ctx, &p.InternalCreateTaskQueueRequest{
						NamespaceID:   namespaceID,
						TaskQueue:     name,
						TaskType:      taskType,
						RangeID:       7,
						TaskQueueInfo: blob("info"),
						TaskQueueKind: enumspb.TASK_QUEUE_KIND_NORMAL,
					}), "%q", name)
					queue, err := direction.reader.GetTaskQueue(ctx, &p.InternalGetTaskQueueRequest{
						NamespaceID: namespaceID,
						TaskQueue:   name,
						TaskType:    taskType,
					})
					require.NoError(t, err, "%q in namespace %s", name, namespaceID)
					require.Equal(t, int64(7), queue.RangeID)

					var tasks []*p.InternalCreateTask
					for _, subqueue := range subqueues {
						tasks = append(tasks, &p.InternalCreateTask{
							TaskPass: version.pass,
							TaskId:   10,
							Task:     blob(strconv.Itoa(subqueue)),
							Subqueue: subqueue,
						})
					}
					_, err = direction.writer.CreateTasks(ctx, &p.InternalCreateTasksRequest{
						NamespaceID:   namespaceID,
						TaskQueue:     name,
						TaskType:      taskType,
						RangeID:       7,
						TaskQueueInfo: blob("info"),
						Tasks:         tasks,
					})
					require.NoError(t, err, "%q", name)
					for _, subqueue := range subqueues {
						found, err := direction.reader.GetTasks(ctx, &p.GetTasksRequest{
							NamespaceID:        namespaceID,
							TaskQueue:          name,
							TaskType:           taskType,
							InclusiveMinPass:   version.pass,
							InclusiveMinTaskID: 1,
							ExclusiveMaxTaskID: math.MaxInt64,
							Subqueue:           subqueue,
							PageSize:           10,
						})
						require.NoError(t, err)
						require.Len(t, found.Tasks, 1, "%q in namespace %s, subqueue %d", name, namespaceID, subqueue)
						require.Equal(t, strconv.Itoa(subqueue), string(found.Tasks[0].Data))
					}
				}
			})
		}
	}
}

// TestRustUnknownEncoding replaces two QueueV2 subtests that write an encoding the Rust types
// cannot hold: here Go writes it and Rust must refuse to read it.
func TestRustUnknownEncoding(t *testing.T) {
	env := selectedDatabase(t).start(t, allRust)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	goQueue, rustQueue := open(t, env.factory.goFactory.NewQueueV2), open(t, env.factory.NewQueueV2)
	const queueType, queueName = p.QueueTypeHistoryNormal, "unknown-encoding"
	_, err := goQueue.CreateQueue(ctx, &p.InternalCreateQueueRequest{QueueType: queueType, QueueName: queueName})
	require.NoError(t, err)
	_, err = goQueue.EnqueueMessage(ctx, &p.InternalEnqueueMessageRequest{
		QueueType: queueType,
		QueueName: queueName,
		Blob:      &commonpb.DataBlob{EncodingType: -1, Data: []byte("1")},
	})
	require.NoError(t, err)
	for _, queue := range []p.QueueV2{goQueue, rustQueue} {
		_, err = queue.ReadMessages(ctx, &p.InternalReadMessagesRequest{QueueType: queueType, QueueName: queueName, PageSize: 10})
		require.ErrorAs(t, err, new(*serialization.UnknownEncodingTypeError))
	}
}

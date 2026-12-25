package tests

import (
	"context"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace/nsreplication"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/testing/testhooks"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The IDs of the namespace dead letter queue start at 0 again when the SQL queue is empty, while its
// ack level stays. These tests show what that does to unapplied tasks with every mix of Go and Rust,
// and what two changes that need no new Go code would do about it. Both exist only here:
//
//   - high-water: a database trigger that gives every message a new ID.
//   - anchor: a row at the ack level that neither implementation shows or deletes, and Rust merges that
//     leave the last row they applied there, as queues v2 do.

type implementation string

const (
	inGo   implementation = "Go"
	inRust implementation = "Rust"
)

func (i implementation) other() implementation {
	if i == inGo {
		return inRust
	}
	return inGo
}

// What became of a task.
const (
	applied = "applied"
	// Go and Rust show and merge it.
	visible = "visible"
	// It is stored at or below the ack level.
	hidden = "hidden"
	// It was deleted, but never applied.
	lost = "lost"
)

type dlqProtection string

const (
	unprotected dlqProtection = "current"
	highWater   dlqProtection = "high-water"
	anchor      dlqProtection = "anchor"
)

var highWaterSQL = map[string][]string{
	"postgresql": {
		`CREATE TABLE queue_high_water (queue_type INTEGER PRIMARY KEY, message_id BIGINT NOT NULL)`,
		`CREATE FUNCTION next_dead_letter() RETURNS trigger AS $$
		BEGIN
			INSERT INTO queue_high_water AS h VALUES (NEW.queue_type, GREATEST(NEW.message_id, 1))
			ON CONFLICT (queue_type) DO UPDATE SET message_id = GREATEST(h.message_id + 1, EXCLUDED.message_id)
			RETURNING h.message_id INTO NEW.message_id;
			RETURN NEW;
		END $$ LANGUAGE plpgsql`,
		`CREATE TRIGGER queue_high_water BEFORE INSERT ON queue
		FOR EACH ROW WHEN (NEW.queue_type = -1) EXECUTE FUNCTION next_dead_letter()`,
	},
	"mysql": {
		`CREATE TABLE queue_high_water (queue_type INT PRIMARY KEY, message_id BIGINT NOT NULL)`,
		// Servers with a binary log otherwise let only administrators create triggers.
		`SET GLOBAL log_bin_trust_function_creators = 1`,
		`CREATE TRIGGER queue_high_water BEFORE INSERT ON queue FOR EACH ROW
		BEGIN
			IF NEW.queue_type = -1 THEN
				INSERT INTO queue_high_water VALUES (NEW.queue_type, GREATEST(NEW.message_id, 1))
				ON DUPLICATE KEY UPDATE message_id = GREATEST(message_id + 1, NEW.message_id);
				SET NEW.message_id = (SELECT message_id FROM queue_high_water WHERE queue_type = NEW.queue_type);
			END IF;
		END`,
	},
	// A trigger of SQLite cannot change the new row before it is inserted.
	"sqlite": {
		`CREATE TABLE queue_high_water (queue_type INT PRIMARY KEY, message_id BIGINT NOT NULL)`,
		`CREATE TRIGGER queue_high_water AFTER INSERT ON queue WHEN NEW.queue_type = -1
		BEGIN
			INSERT INTO queue_high_water VALUES (NEW.queue_type, MAX(NEW.message_id, 1))
			ON CONFLICT (queue_type) DO UPDATE SET message_id = MAX(message_id + 1, excluded.message_id);
			UPDATE queue SET message_id = (SELECT message_id FROM queue_high_water WHERE queue_type = -1)
			WHERE queue_type = -1 AND message_id = NEW.message_id;
		END`,
	},
}

type dlqFixture struct {
	*testing.T
	ctx        context.Context
	env        *rustEnv
	protection dlqProtection
	admin      sqlplugin.AdminDB
	queues     map[implementation]p.NamespaceReplicationQueue
	store      *rustQueue
	namespaces p.MetadataManager
	executor   nsreplication.TaskExecutor
	// The namespace IDs of the published tasks by name.
	published map[string]string
}

func newDLQFixture(t *testing.T, protection dlqProtection) *dlqFixture {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	t.Cleanup(cancel)
	env := selectedDatabase(t).start(t, allRust)
	serializer := serialization.NewSerializer()
	admin, err := sql.NewSQLAdminDB(sqlplugin.DbKindMain, env.cfg, resolver.NewNoopResolver(), env.logger, metrics.NoopMetricsHandler)
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })
	stores := env.factory.goFactory
	goStore, err := stores.NewQueue(p.NamespaceReplicationQueueType)
	require.NoError(t, err)
	goQueue, err := p.NewNamespaceReplicationQueue(goStore, serializer, rustTestCluster, metrics.NoopMetricsHandler, env.logger)
	require.NoError(t, err)
	store, err := env.factory.NewQueue(p.NamespaceReplicationQueueType)
	require.NoError(t, err)
	namespaces := p.NewMetadataManagerImpl(open(t, stores.NewMetadataStore), serializer, env.logger, rustTestCluster)
	f := &dlqFixture{
		T: t, ctx: ctx, env: env, protection: protection, admin: admin,
		queues: map[implementation]p.NamespaceReplicationQueue{
			inGo: goQueue,
			inRust: open(t, func() (p.NamespaceReplicationQueue, error) {
				return env.factory.replicationQueue(rustTestCluster, env.logger)
			}),
		},
		store:      store.(*rustQueue),
		namespaces: namespaces,
		executor: nsreplication.NewTaskExecutor(rustTestCluster, namespaces, nsreplication.NewNoopDataMerger(),
			nsreplication.NewDefaultAdmitter(), env.logger, testhooks.TestHooks{}),
	}
	if protection == highWater {
		for _, statement := range highWaterSQL[os.Getenv("RUST_STORE_DB")] {
			require.NoError(t, admin.Exec(statement))
		}
	}
	return f
}

// reset starts with a queue that was never used, as far as the protection allows.
func (f *dlqFixture) reset(t *testing.T) *dlqFixture {
	c := *f
	c.T, c.published = t, map[string]string{}
	require.NoError(t, c.admin.Exec(`DELETE FROM queue`))
	require.NoError(t, c.admin.Exec(`DELETE FROM queue_metadata`))
	metadata, err := serialization.NewSerializer().QueueMetadataToBlob(&persistencespb.QueueMetadata{})
	require.NoError(t, err)
	require.NoError(t, c.store.Init(c.ctx, metadata))
	switch c.protection {
	case highWater:
		require.NoError(t, c.admin.Exec(`DELETE FROM queue_high_water`))
	case anchor:
		c.publish(inRust, "anchor")
		require.NoError(t, c.queues[inRust].UpdateDLQAckLevel(c.ctx, 0))
	}
	return &c
}

func (f *dlqFixture) task(name, id string) *replicationspb.ReplicationTask {
	return &replicationspb.ReplicationTask{
		TaskType:       enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK,
		VisibilityTime: timestamppb.Now(),
		Attributes: &replicationspb.ReplicationTask_NamespaceTaskAttributes{
			NamespaceTaskAttributes: &replicationspb.NamespaceTaskAttributes{
				NamespaceOperation: enumsspb.NAMESPACE_OPERATION_CREATE,
				Id:                 id,
				Info:               &namespacepb.NamespaceInfo{Name: id, State: enumspb.NAMESPACE_STATE_REGISTERED, Description: name},
				Config:             &namespacepb.NamespaceConfig{WorkflowExecutionRetentionTtl: durationpb.New(24 * time.Hour)},
				ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
					ActiveClusterName: "active",
					Clusters:          []*replicationpb.ClusterReplicationConfig{{ClusterName: "active"}, {ClusterName: rustTestCluster}},
				},
				ConfigVersion: 1, FailoverVersion: 1,
			},
		},
	}
}

func (f *dlqFixture) publish(writer implementation, names ...string) {
	for _, name := range names {
		f.published[name] = uuid.NewString()
		require.NoError(f, f.queues[writer].PublishToDLQ(f.ctx, f.task(name, f.published[name])))
	}
}

// interrupted does something after the next page is read, like another member of the cluster.
type interrupted struct {
	p.NamespaceReplicationQueue
	afterRead func()
}

func (q *interrupted) GetMessagesFromDLQ(ctx context.Context, first, last int64, pageSize int, token []byte) ([]*replicationspb.ReplicationTask, []byte, error) {
	tasks, next, err := q.NamespaceReplicationQueue.GetMessagesFromDLQ(ctx, first, last, pageSize, token)
	if q.afterRead != nil {
		q.afterRead()
	}
	return tasks, next, err
}

// merge applies all tasks after the token. With `during`, that happens between reading and applying.
func (f *dlqFixture) merge(by implementation, token []byte, during func()) error {
	if by == inGo {
		queue := &interrupted{f.queues[inGo], during}
		_, err := nsreplication.NewDLQMessageHandler(f.executor, queue, f.env.logger).Merge(f.ctx, math.MaxInt64, 100, token)
		return err
	}
	if f.protection != anchor {
		return f.rustMerge(token, "read", during)
	}
	// What a merge that keeps the anchor could do.
	ack, err := f.queues[inRust].GetDLQAckLevel(f.ctx)
	if err != nil {
		return err
	}
	rows, _, err := f.store.ReadMessagesFromDLQ(f.ctx, ack, math.MaxInt64, 100, token)
	if err != nil {
		return err
	}
	if during != nil {
		during()
	}
	for _, row := range rows {
		task, err := serialization.NewSerializer().ReplicationTaskFromBlob(p.NewDataBlob(row.Data, row.Encoding))
		if err != nil {
			return err
		}
		if err := f.executor.Execute(f.ctx, task.GetNamespaceTaskAttributes()); err != nil {
			return err
		}
	}
	if len(rows) == 0 {
		return nil
	}
	last := rows[len(rows)-1]
	if _, err = f.deleteUnchanged(rows[:len(rows)-1]); err != nil || len(token) > 0 {
		return err
	}
	// Not atomic, unlike what a real implementation needs.
	stored, _, err := f.store.ReadMessagesFromDLQ(f.ctx, last.ID-1, last.ID, 1, nil)
	if err != nil || len(stored) == 0 || string(stored[0].Data) != string(last.Data) {
		return err
	}
	return f.queues[inRust].UpdateDLQAckLevel(f.ctx, last.ID)
}

// rustMerge runs merge_dlq in the Rust process. If `during` is set, the merge waits for it either after it
// has read the page (`read`), or after it has applied the tasks (`delete`).
func (f *dlqFixture) rustMerge(token []byte, at string, during func()) error {
	args := map[string]any{
		"ClusterName": rustTestCluster, "LastMessageID": int64(math.MaxInt64), "PageSize": 100, "PageToken": token,
	}
	merge := func() error {
		_, err := rust[replicationTaskPage](f.ctx, f.queues[inRust].(*rustReplicationQueue).m, "MergeDLQ", args)
		return err
	}
	if during == nil {
		return merge()
	}
	dir, err := os.MkdirTemp("", "dlq")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	socket := filepath.Join(dir, "s")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	args["InterruptAt"], args["Socket"] = at, socket
	merged := make(chan error, 1)
	go func() {
		err := merge()
		merged <- err
		_ = listener.Close()
	}()
	conn, err := listener.Accept()
	if err != nil {
		return fmt.Errorf("the merge was not interrupted, its error is %v", <-merged)
	}
	defer func() { _ = conn.Close() }()
	during()
	_ = conn.Close()
	return <-merged
}

func (f *dlqFixture) deleteUnchanged(rows []*p.QueueMessage) (int64, error) {
	return fetchValue[int64](f.ctx, f.store.rustServer, "Queue.DeleteUnchangedMessagesFromDLQ", map[string]any{"Messages": rows})
}

// purge goes through Go's handler. The Rust admin service makes the same three calls.
func (f *dlqFixture) purge(by implementation, last int64) {
	require.NoError(f, nsreplication.NewDLQMessageHandler(f.executor, f.queues[by], f.env.logger).Purge(f.ctx, last))
}

func (f *dlqFixture) ackLevel() int64 {
	level, err := f.queues[inGo].GetDLQAckLevel(f.ctx)
	require.NoError(f, err)
	fromRust, err := f.queues[inRust].GetDLQAckLevel(f.ctx)
	require.NoError(f, err)
	require.Equal(f, level, fromRust)
	return level
}

// stored returns the IDs of all stored tasks by namespace ID.
func (f *dlqFixture) stored() map[string]int64 {
	tasks, _, err := f.queues[inGo].GetMessagesFromDLQ(f.ctx, -1, math.MaxInt64, 1000, nil)
	require.NoError(f, err)
	ids := map[string]int64{}
	for _, task := range tasks {
		ids[task.GetNamespaceTaskAttributes().Id] = task.SourceTaskId
	}
	return ids
}

func (f *dlqFixture) state(name string) string {
	id := f.published[name]
	_, err := f.namespaces.GetNamespace(f.ctx, &p.GetNamespaceRequest{ID: id})
	if err == nil {
		return applied
	}
	require.IsType(f, &serviceerror.NamespaceNotFound{}, err)
	messageID, ok := f.stored()[id]
	switch {
	case !ok:
		return lost
	case messageID <= f.ackLevel():
		return hidden
	default:
		// Both must show it.
		for by, queue := range f.queues {
			tasks, _, err := nsreplication.NewDLQMessageHandler(f.executor, queue, f.env.logger).Read(f.ctx, math.MaxInt64, 1000, nil)
			require.NoError(f, err)
			found := false
			for _, task := range tasks {
				found = found || task.GetNamespaceTaskAttributes().Id == id
			}
			require.True(f, found, "%s does not show %s", by, name)
		}
		return visible
	}
}

// token is that of the first page, as an operator would get it from the owner.
func (f *dlqFixture) token(by implementation, pageSize int) []byte {
	_, token, err := nsreplication.NewDLQMessageHandler(f.executor, f.queues[by], f.env.logger).Read(f.ctx, math.MaxInt64, pageSize, nil)
	require.NoError(f, err)
	require.NotEmpty(f, token)
	return token
}

// TestRustNamespaceDLQIDReuse expects the state of the last task that was published but should not have
// been touched yet. The expectations that are not `visible` or `applied` are the known defects.
func TestRustNamespaceDLQIDReuse(t *testing.T) {
	type states map[dlqProtection]string
	type scenario struct {
		name string
		run  func(f *dlqFixture, writer implementation) (task string)
		want states
	}
	all := func(state string) states {
		return states{unprotected: state, highWater: state, anchor: state}
	}
	var scenarios []scenario
	add := func(name string, want states, run func(*dlqFixture, implementation) string) {
		scenarios = append(scenarios, scenario{name, run, want})
	}
	both := []implementation{inGo, inRust}
	pick := func(by implementation, ifGo, ifRust states) states {
		if by == inGo {
			return ifGo
		}
		return ifRust
	}

	for _, by := range both {
		// No ID is reused here: Go deletes from the ack level instead of the start of the page.
		add(fmt.Sprintf("%s merges with the token of a page nobody applied", by),
			pick(by, all(lost), all(visible)),
			func(f *dlqFixture, writer implementation) string {
				f.publish(writer, "skipped 1", "skipped 2", "merged")
				require.NoError(f, f.merge(by, f.token(by, 2), nil))
				require.Equal(f, applied, f.state("merged"))
				require.Equal(f, f.state("skipped 1"), f.state("skipped 2"))
				return "skipped 1"
			})
		add(fmt.Sprintf("%s merges an empty queue, then a task arrives", by),
			pick(by, states{unprotected: hidden, highWater: visible, anchor: visible}, all(visible)),
			func(f *dlqFixture, writer implementation) string {
				require.NoError(f, f.merge(by, nil, nil))
				f.publish(writer, "new")
				return "new"
			})
		add(fmt.Sprintf("%s merges an empty queue while a task arrives", by),
			pick(by, states{unprotected: lost, highWater: visible, anchor: visible}, all(visible)),
			func(f *dlqFixture, writer implementation) string {
				require.NoError(f, f.merge(by, nil, func() { f.publish(writer, "new") }))
				return "new"
			})
		add(fmt.Sprintf("%s merges everything, then a task arrives", by),
			pick(by, states{unprotected: hidden, highWater: visible, anchor: visible}, all(visible)),
			func(f *dlqFixture, writer implementation) string {
				f.publish(writer, "old")
				require.NoError(f, f.merge(by, nil, nil))
				require.Equal(f, applied, f.state("old"))
				f.publish(writer, "new")
				return "new"
			})
		// Go cannot raise the ack level again once it has a version, which the anchor gives it.
		add(fmt.Sprintf("%s purges without an end, then a task arrives", by),
			pick(by, states{unprotected: hidden, highWater: hidden, anchor: visible}, all(hidden)),
			func(f *dlqFixture, writer implementation) string {
				f.publish(writer, "old")
				f.purge(by, math.MaxInt64)
				require.Equal(f, lost, f.state("old"), "a purge without an end deletes everything")
				f.publish(writer, "new")
				return "new"
			})

		for _, first := range both {
			add(fmt.Sprintf("%s merges with an old token after %s emptied the queue and it was refilled", by, first),
				map[implementation]map[implementation]states{
					inGo: {
						inGo:   {unprotected: hidden, highWater: applied, anchor: lost},
						inRust: {unprotected: lost, highWater: applied, anchor: applied},
					},
					inRust: {
						inGo:   {unprotected: hidden, highWater: applied, anchor: visible},
						inRust: {unprotected: visible, highWater: applied, anchor: applied},
					},
				}[by][first],
				func(f *dlqFixture, writer implementation) string {
					f.publish(writer, "old 1", "old 2")
					token := f.token(by, 1)
					require.NoError(f, f.merge(first, nil, nil))
					f.publish(writer.other(), "new 1", "new 2")
					require.NoError(f, f.merge(by, token, nil))
					require.Equal(f, applied, f.state("new 2"))
					return "new 1"
				})
			add(fmt.Sprintf("%s merges while %s merges the same tasks and the queue is refilled", by, first),
				map[implementation]map[implementation]states{
					inGo: {
						inGo:   {unprotected: lost, highWater: visible, anchor: lost},
						inRust: {unprotected: lost, highWater: visible, anchor: visible},
					},
					inRust: {
						inGo:   {unprotected: hidden, highWater: visible, anchor: visible},
						inRust: all(visible),
					},
				}[by][first],
				func(f *dlqFixture, writer implementation) string {
					f.publish(writer, "old")
					require.NoError(f, f.merge(by, nil, func() {
						require.NoError(f, f.merge(first, nil, nil))
						f.publish(writer.other(), "new")
					}))
					require.Equal(f, applied, f.state("old"))
					return "new"
				})
			// The request has only an ID, so neither implementation can tell that it means another task.
			add(fmt.Sprintf("%s purges to an old ID after %s emptied the queue and it was refilled", by, first),
				map[implementation]states{
					inGo:   {unprotected: hidden, highWater: visible, anchor: lost},
					inRust: {unprotected: lost, highWater: visible, anchor: visible},
				}[first],
				func(f *dlqFixture, writer implementation) string {
					f.publish(writer, "old 1", "old 2")
					last := f.stored()[f.published["old 2"]]
					require.NoError(f, f.merge(first, nil, nil))
					f.publish(writer.other(), "new")
					f.purge(by, last)
					return "new"
				})
		}
	}

	for _, protection := range []dlqProtection{unprotected, highWater, anchor} {
		t.Run(string(protection), func(t *testing.T) {
			fixture := newDLQFixture(t, protection)
			for _, writer := range both {
				for _, scenario := range scenarios {
					t.Run(fmt.Sprintf("%s writes/%s", writer, scenario.name), func(t *testing.T) {
						f := fixture.reset(t)
						task := scenario.run(f, writer)
						got := f.state(task)
						t.Logf("DLQ outcome: %s | %s writes | %s | %s", protection, writer, scenario.name, got)
						require.Equal(t, scenario.want[protection], got)
					})
				}
			}
		})
	}
}

// TestRustNamespaceDLQInterruptedMerge interrupts merge_dlq while another merge removes the same task and
// a new one takes its ID.
func TestRustNamespaceDLQInterruptedMerge(t *testing.T) {
	fixture := newDLQFixture(t, unprotected)
	both := []implementation{inGo, inRust}
	rows := func(f *dlqFixture) []*p.QueueMessage {
		rows, _, err := f.store.ReadMessagesFromDLQ(f.ctx, -1, math.MaxInt64, 100, nil)
		require.NoError(f, err)
		return rows
	}
	for _, at := range []string{"read", "delete"} {
		for _, other := range both {
			for _, writer := range both {
				name := fmt.Sprintf("at %s/%s merges/%s writes", at, other, writer)
				t.Run(name+"/another task", func(t *testing.T) {
					f := fixture.reset(t)
					f.publish(writer, "old")
					require.NoError(t, f.rustMerge(nil, at, func() {
						old := rows(f)
						require.NoError(t, f.merge(other, nil, nil))
						f.publish(writer.other(), "new")
						require.Len(t, rows(f), 1)
						require.Equal(t, old[0].ID, rows(f)[0].ID)
					}))
					require.Equal(t, applied, f.state("old"))
					want := visible
					if other == inGo {
						want = hidden
					}
					require.Equal(t, want, f.state("new"))
				})

				// The source delivers at least once, so the same task can come again. If the same
				// implementation writes it, nothing tells the two rows apart, and the second is deleted too.
				// Go and Rust order the fields differently, so the row of the other one is kept.
				for _, second := range both {
					kept := second != writer
					repeated := func(t *testing.T, change func(f *dlqFixture, id string)) *dlqFixture {
						f := fixture.reset(t)
						id := uuid.NewString()
						f.published["task"] = id
						task := f.task("task", id)
						require.NoError(t, f.queues[writer].PublishToDLQ(f.ctx, task))
						var repetition []*p.QueueMessage
						require.NoError(t, f.rustMerge(nil, at, func() {
							old := rows(f)
							require.Len(t, old, 1)
							require.NoError(t, f.merge(other, nil, nil))
							require.Empty(t, rows(f))
							change(f, id)
							require.NoError(t, f.queues[second].PublishToDLQ(f.ctx, task))
							repetition = rows(f)
							require.Len(t, repetition, 1)
							require.Equal(t, old[0].ID, repetition[0].ID)
							if kept {
								require.NotEqual(t, old[0].Data, repetition[0].Data)
							} else {
								require.Equal(t, old, repetition)
							}
						}))
						if kept {
							require.Equal(t, repetition, rows(f))
						} else {
							require.Empty(t, rows(f))
						}
						return f
					}
					name := fmt.Sprintf("%s/the same task from %s", name, second)
					t.Run(name, func(t *testing.T) {
						f := repeated(t, func(*dlqFixture, string) {})
						require.Equal(t, applied, f.state("task"))
					})
					// The known limitation: the repeated task would have created the namespace again.
					t.Run(name+" after its namespace was deleted", func(t *testing.T) {
						f := repeated(t, func(f *dlqFixture, id string) {
							require.NoError(f, f.namespaces.DeleteNamespace(f.ctx, &p.DeleteNamespaceRequest{ID: id}))
						})
						want := lost
						switch {
						case at == "read":
							// The interrupted merge applies its copy afterwards.
							want = applied
						case kept && other == inGo:
							want = hidden
						case kept:
							want = visible
						}
						require.Equal(t, want, f.state("task"))
					})
				}
			}
		}
	}
}

// TestRustNamespaceDLQHidden lists what the ack level hides, and checks that this changes nothing.
func TestRustNamespaceDLQHidden(t *testing.T) {
	fixture := newDLQFixture(t, unprotected)
	list := func(f *dlqFixture, pageSize int) (names []string) {
		var token []byte
		for {
			page, err := rust[replicationTaskPage](f.ctx, f.queues[inRust].(*rustReplicationQueue).m, "GetHiddenMessagesFromDLQ",
				map[string]any{"PageSize": pageSize, "PageToken": token})
			require.NoError(f, err)
			for _, task := range page.Tasks {
				names = append(names, task.GetNamespaceTaskAttributes().Info.Description)
			}
			if token = page.NextPageToken; len(token) == 0 {
				return names
			}
		}
	}
	snapshot := func(f *dlqFixture) any {
		goStore, err := f.env.factory.goFactory.NewQueue(p.NamespaceReplicationQueueType)
		require.NoError(f, err)
		rows, _, err := goStore.ReadMessagesFromDLQ(f.ctx, -1, math.MaxInt64, 1000, nil)
		require.NoError(f, err)
		metadata, err := goStore.GetDLQAckLevels(f.ctx)
		require.NoError(f, err)
		return []any{rows, metadata.Version, string(metadata.Blob.Data)}
	}
	check := func(f *dlqFixture, want ...string) {
		before := snapshot(f)
		for _, pageSize := range []int{1, 2, 100} {
			require.Equal(f, want, list(f, pageSize))
		}
		require.Equal(f, before, snapshot(f))
	}

	t.Run("after a Go merge", func(t *testing.T) {
		f := fixture.reset(t)
		check(f)
		f.publish(inGo, "old 1", "old 2", "old 3")
		check(f)
		require.NoError(t, f.merge(inGo, nil, nil))
		check(f)
		f.publish(inGo, "new 1")
		f.publish(inRust, "new 2", "new 3", "new 4")
		check(f, "new 1", "new 2", "new 3")
		require.Equal(t, visible, f.state("new 4"))
		// A merge does not touch them, whoever does it.
		for _, by := range []implementation{inRust, inGo} {
			require.NoError(t, f.merge(by, nil, nil))
			check(f, "new 1", "new 2", "new 3")
		}
		require.Equal(t, applied, f.state("new 4"))
		require.Equal(t, hidden, f.state("new 1"))
	})
	for _, by := range []implementation{inGo, inRust} {
		t.Run(fmt.Sprintf("after a purge by %s without an end", by), func(t *testing.T) {
			f := fixture.reset(t)
			f.purge(by, math.MaxInt64)
			f.publish(inGo, "new 1")
			f.publish(inRust, "new 2")
			check(f, "new 1", "new 2")
		})
	}
}

// TestRustNamespaceDLQConcurrent has real races between writers and merges. Nothing may be lost if only
// Rust merges, or with the high-water trigger whoever merges.
func TestRustNamespaceDLQConcurrent(t *testing.T) {
	if os.Getenv("RUST_STORE_DB") == "sqlite" {
		t.Skip("SQLite has one writer at a time and is for one process")
	}
	const tasksPerWriter = 40
	for _, test := range []struct {
		protection dlqProtection
		mergers    []implementation
	}{
		{unprotected, []implementation{inRust, inRust, inRust}},
		{highWater, []implementation{inGo, inRust, inGo, inRust}},
	} {
		t.Run(string(test.protection), func(t *testing.T) {
			f := newDLQFixture(t, test.protection).reset(t)
			type job struct {
				writer implementation
				task   *replicationspb.ReplicationTask
			}
			var jobs [2][]job
			for i, writer := range []implementation{inGo, inRust} {
				for n := range tasksPerWriter {
					name := fmt.Sprintf("%s %d", writer, n)
					f.published[name] = uuid.NewString()
					jobs[i] = append(jobs[i], job{writer, f.task(name, f.published[name])})
				}
			}
			var writers, mergers sync.WaitGroup
			errs := make(chan error, len(jobs)+len(test.mergers))
			for _, jobs := range jobs {
				writers.Go(func() {
					for _, job := range jobs {
						// Two first messages of an empty queue get the same ID, and one of them fails.
						var err error
						for range 50 {
							if err = f.queues[job.writer].PublishToDLQ(f.ctx, job.task); err == nil {
								break
							}
							time.Sleep(5 * time.Millisecond)
						}
						if err != nil {
							errs <- err
							return
						}
					}
				})
			}
			done := make(chan struct{})
			for _, by := range test.mergers {
				mergers.Go(func() {
					merges, failed := 0, 0
					for {
						select {
						case <-done:
							t.Logf("%s: %d merges, %d failed", by, merges, failed)
							if merges == failed {
								errs <- fmt.Errorf("no merge by %s succeeded", by)
							}
							return
						default:
							merges++
							// For example a deadlock, or another merge that creates the same namespace.
							if f.merge(by, nil, nil) != nil {
								failed++
							}
						}
					}
				})
			}
			writers.Wait()
			close(done)
			mergers.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err)
			}
			require.NoError(t, f.merge(inRust, nil, nil))
			for name := range f.published {
				require.Equal(t, applied, f.state(name), name)
			}
			require.Empty(t, f.stored())
		})
	}
}

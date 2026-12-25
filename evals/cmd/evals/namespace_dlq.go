package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	op "go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
)

// The queue_type of the namespace replication queue. Its DLQ has the negative one.
const (
	sourceQueue = "1"
	deadQueue   = "-1"
)

// noAck is the ack level of a DLQ that Go has never merged or purged.
const noAck = int64(-1)

// purgedAck is what a purge without an end stores.
const purgedAck = int64(1<<63 - 1)

func (c *workerCluster) sql(ctx context.Context, query string) (string, error) {
	var cmd *exec.Cmd
	if c.mysqlFixture {
		cmd = exec.CommandContext(ctx, "mysql", "--no-defaults", "--protocol=TCP", "-h", "127.0.0.1", "-P", "33306", "-u", os.Getenv("SQL_USER"),
			"--batch", "--raw", "--skip-column-names", "global_"+c.name, "-e", query)
		cmd.Env = append(os.Environ(), "MYSQL_PWD="+os.Getenv("SQL_PASSWORD"))
	} else {
		cmd = exec.CommandContext(ctx, "psql", "-X", "-At", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"),
			"-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", "global_"+c.name, "-c", query)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	}
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s: %w", query, err)
	}
	return strings.TrimSpace(string(out)), nil
}

func (c *workerCluster) saveAcks(ctx context.Context, queue string) (string, error) {
	if c.mysqlFixture {
		return c.sql(ctx, "SELECT HEX(data) FROM queue_metadata WHERE queue_type = "+queue)
	}
	return c.sql(ctx, "SELECT encode(data, 'hex') FROM queue_metadata WHERE queue_type = "+queue)
}

// restoreAcks also resets the version of a DLQ, because Go updates its ack level only at version 0.
func (c *workerCluster) restoreAcks(ctx context.Context, queue, saved string) error {
	version := "version + 1"
	if queue == deadQueue {
		version = "0"
	}
	value := "decode('" + saved + "', 'hex')"
	if c.mysqlFixture {
		value = "UNHEX('" + saved + "')"
	}
	_, err := c.sql(ctx, "UPDATE queue_metadata SET data = "+value+", version = "+version+" WHERE queue_type = "+queue)
	return err
}

// stored returns the IDs and the ack level of the DLQ in the database.
func (c *workerCluster) stored(ctx context.Context) (string, int64, error) {
	aggregate, payload := "string_agg(message_id::text, ',' ORDER BY message_id)", "convert_from(data, 'UTF8')"
	if c.mysqlFixture {
		aggregate, payload = "GROUP_CONCAT(message_id ORDER BY message_id)", "CONVERT(data USING utf8mb4)"
	}
	ids, err := c.sql(ctx, "SELECT coalesce("+aggregate+", '') FROM queue WHERE queue_type = "+deadQueue)
	if err != nil {
		return "", 0, err
	}
	data, err := c.sql(ctx, "SELECT "+payload+" FROM queue_metadata WHERE queue_type = "+deadQueue)
	if err != nil {
		return "", 0, err
	}
	var metadata persistencespb.QueueMetadata
	if err := protojson.Unmarshal([]byte(data), &metadata); err != nil {
		return "", 0, fmt.Errorf("ack level %s: %w", data, err)
	}
	for _, ack := range metadata.ClusterAckLevels {
		return ids, ack, nil
	}
	return ids, noAck, nil
}

// deadLetterProbe has a Go and a Rust frontend on the standby cluster at the same time.
type deadLetterProbe struct {
	replicationPair
	frontends map[string]*grpc.ClientConn
}

// expect waits for the rows of the DLQ, then compares its ack level and what both frontends show.
func (p deadLetterProbe) expect(ctx context.Context, step, ids string, ack int64, visible ...string) error {
	var last string
	return awaitRestore(ctx, fmt.Sprintf("%s: rows [%s], ack %d, %d visible", step, ids, ack, len(visible)), func(ctx context.Context) (err error) {
		defer func() {
			if err != nil && err.Error() != last {
				last = err.Error()
				fmt.Printf("%s waiting: %s\n", step, last)
			}
		}()
		gotIDs, gotAck, err := p.standby.stored(ctx)
		if err != nil {
			return err
		}
		if gotIDs != ids || gotAck != ack {
			return fmt.Errorf("rows [%s], ack %d", gotIDs, gotAck)
		}
		for version, conn := range p.frontends {
			tasks, err := deadLetters(ctx, conn)
			if err != nil {
				return fmt.Errorf("%s: %w", version, err)
			}
			var names []string
			for _, task := range tasks {
				names = append(names, task.GetNamespaceTaskAttributes().GetInfo().GetName())
			}
			if !slices.Equal(names, visible) {
				return fmt.Errorf("%s shows %v instead of %v", version, names, visible)
			}
		}
		return nil
	})
}

func (p deadLetterProbe) worker(ctx context.Context, version, label string) error {
	if err := p.standby.stopWorker(); err != nil {
		return err
	}
	var err error
	p.standby.worker, err = p.standby.launch(ctx, os.Getenv(version+"_SERVER"), "worker-dlq-"+label, "worker")
	return err
}

// free removes local namespaces, so that their tasks can be applied. Without the deletion workflow,
// because that needs a Go Worker.
func (p deadLetterProbe) free(ctx context.Context, names ...string) error {
	for _, name := range names {
		if _, err := p.standby.sql(ctx, "DELETE FROM namespaces WHERE name = '"+name+"'"); err != nil {
			return err
		}
	}
	return nil
}

func (p deadLetterProbe) merge(ctx context.Context, version string) error {
	// Go stores only the ack level of the first page.
	pageSize := map[string]int32{"GO": 10, "RUST": 1}[version]
	if err := mergeDeadLetters(ctx, p.frontends[version], pageSize); err != nil {
		return fmt.Errorf("merge through %s: %w", version, err)
	}
	return nil
}

func (p deadLetterProbe) applied(ctx context.Context, names ...string) error {
	for _, name := range names {
		if _, err := p.same(ctx, name, "applied "+name, 1); err != nil {
			return err
		}
	}
	return nil
}

func (p deadLetterProbe) missing(ctx context.Context, name string) error {
	if _, err := p.standby.describe(ctx, name); status.Code(err) != codes.NotFound {
		return fmt.Errorf("%s was applied although it was hidden: %v", name, err)
	}
	return nil
}

// redeliver makes the source forget that the standby read the task of a collision, as if the Worker
// had crashed after its write to the DLQ, and lets another Worker take over.
func (p deadLetterProbe) redeliver(ctx context.Context, next, label, first string, ack int64) (string, error) {
	// The Worker acknowledges earlier tasks with its next poll, about a second later.
	time.Sleep(5 * time.Second)
	acks, err := p.active.saveAcks(ctx, sourceQueue)
	if err != nil {
		return "", err
	}
	name, _, err := p.collide(ctx)
	if err != nil {
		return "", err
	}
	if err := awaitRestore(ctx, label+": first delivery", func(ctx context.Context) error {
		ids, got, err := p.standby.stored(ctx)
		if err != nil || ids != first || got != ack {
			return fmt.Errorf("rows [%s], ack %d, %v", ids, got, err)
		}
		return nil
	}); err != nil {
		return "", err
	}
	if err := p.standby.stopWorker(); err != nil {
		return "", err
	}
	if err := p.active.restoreAcks(ctx, sourceQueue, acks); err != nil {
		return "", err
	}
	return name, p.worker(ctx, next, label)
}

// deadLetterTakeover merges, empties and refills the DLQ with Go and Rust in both orders. SQL
// queues number messages from the highest stored ID, so the IDs start again when the DLQ is empty,
// while the ack level that Go stores remains.
func (r replicationPair) deadLetterTakeover(ctx context.Context, clashes []string) error {
	extra := *r.standby.restoreCluster
	extra.env = append(slices.Clone(extra.env), "FRONTEND_GRPC_PORT=9233", "FRONTEND_MEMBERSHIP_PORT=9933", "FRONTEND_HTTP_PORT=9243")
	rust, err := extra.launch(ctx, os.Getenv("RUST_SERVER"), "frontend-rust", "frontend")
	if err != nil {
		return err
	}
	r.standby.peers = append(r.standby.peers, rust)
	conn, err := grpc.NewClient("127.0.0.1:9233", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	p := deadLetterProbe{r, map[string]*grpc.ClientConn{"GO": r.standby.conn, "RUST": conn}}

	unacked, err := p.standby.saveAcks(ctx, deadQueue)
	if err != nil {
		return err
	}
	initial := "0,1,2"
	if p.standby.mysqlFixture {
		// Two reverse user-data writes and the preceding DLQ fill leave
		// the standby source high watermark at 2 before Go returns.
		initial = "0,1,3"
	}
	if err := p.expect(ctx, "messages of Go, Rust and Go Workers", initial, noAck, clashes...); err != nil {
		return err
	}
	// Keep the inclusive bound from the original listing across several refills.
	original, err := deadLetters(ctx, p.frontends["GO"])
	if err != nil {
		return err
	}
	if len(original) != 3 || original[1].SourceTaskId != 1 {
		return fmt.Errorf("unexpected initial DLQ listing: %v", original)
	}
	for _, name := range clashes {
		wait, cancel := context.WithTimeout(ctx, time.Minute)
		_, err := p.standby.operator.DeleteNamespace(wait, &op.DeleteNamespaceRequest{Namespace: name})
		cancel()
		if err != nil {
			return fmt.Errorf("delete %s: %w", name, err)
		}
	}
	if err := errors.Join(p.merge(ctx, "RUST"), p.applied(ctx, clashes...), p.expect(ctx, "Rust emptied the DLQ", "", noAck)); err != nil {
		return err
	}

	end := original[1].SourceTaskId
	if p.standby.mysqlFixture {
		end, err = p.mysqlBound(ctx)
		if err != nil {
			return err
		}
	}
	pair, triple := fmt.Sprintf("0,%d", end), fmt.Sprintf("0,%d,%d", end, end+1)
	if os.Getenv("NAMESPACE_DLQ_DISPOSABLE") == "1" {
		for _, operation := range []string{"purge", "merge"} {
			for _, version := range []string{"RUST", "GO"} {
				if err := p.boundedRefill(ctx, operation, version, end, unacked); err != nil {
					return fmt.Errorf("%s bounded %s: %w", version, operation, err)
				}
			}
		}
	}

	// Rust Worker, crash, Go Worker, Go merge.
	if err := p.worker(ctx, "RUST", "rust"); err != nil {
		return err
	}
	a, err := p.redeliver(ctx, "GO", "rust-to-go", "0", noAck)
	if err != nil {
		return err
	}
	if err := p.expect(ctx, "refill after a Rust merge, delivered twice", pair, noAck, a, a); err != nil {
		return err
	}
	if err := errors.Join(p.free(ctx, a), p.merge(ctx, "GO"), p.applied(ctx, a), p.expect(ctx, "Go emptied the DLQ", "", end)); err != nil {
		return err
	}

	// The ack level of Go hides the next messages from both. Go Worker, crash, Rust Worker, Rust merge.
	b, _, err := p.collide(ctx)
	if err != nil {
		return err
	}
	if err := p.expect(ctx, "refill after a Go merge is hidden", "0", end); err != nil {
		return err
	}
	c, err := p.redeliver(ctx, "RUST", "go-to-rust", pair, end)
	if err != nil {
		return err
	}
	if err := p.expect(ctx, "delivered twice, first one hidden", triple, end, c); err != nil {
		return err
	}
	if err := errors.Join(p.free(ctx, b, c), p.merge(ctx, "RUST"), p.applied(ctx, c)); err != nil {
		return err
	}
	for _, version := range []string{"GO", "RUST"} {
		if err := errors.Join(p.merge(ctx, version), p.missing(ctx, b), p.expect(ctx, "hidden messages stay after a merge", pair, end)); err != nil {
			return err
		}
	}
	d, _, err := p.collide(ctx)
	if err != nil {
		return err
	}
	if err := p.expect(ctx, "the first ID above the ack level", triple, end, d); err != nil {
		return err
	}
	if err := errors.Join(p.free(ctx, d), p.merge(ctx, "GO"), p.applied(ctx, d), p.expect(ctx, "Go cannot store a second ack level", pair, end)); err != nil {
		return err
	}
	e, _, err := p.collide(ctx)
	if err != nil {
		return err
	}
	if err := p.expect(ctx, "messages above the first ack level stay visible", triple, end, e); err != nil {
		return err
	}

	// All stored messages are unmerged, so a lower ack level recovers them.
	if err := errors.Join(p.standby.restoreAcks(ctx, deadQueue, unacked), p.free(ctx, e)); err != nil {
		return err
	}
	if err := p.expect(ctx, "ack level reset", triple, noAck, b, c, e); err != nil {
		return err
	}
	if err := errors.Join(p.merge(ctx, "RUST"), p.applied(ctx, a, b, c, d, e), p.expect(ctx, "Rust merged the recovered messages", "", noAck)); err != nil {
		return err
	}

	// A merge of an empty DLQ.
	if err := errors.Join(p.merge(ctx, "RUST"), p.expect(ctx, "empty Rust merge", "", noAck)); err != nil {
		return err
	}
	if err := errors.Join(p.merge(ctx, "GO"), p.expect(ctx, "empty Go merge", "", 0)); err != nil {
		return err
	}
	last, _, err := p.collide(ctx)
	if err != nil {
		return err
	}
	if err := p.expect(ctx, "refill after an empty Go merge is hidden", "0", 0); err != nil {
		return err
	}
	for _, version := range []string{"GO", "RUST"} {
		if err := errors.Join(p.standby.restoreAcks(ctx, deadQueue, unacked), p.expect(ctx, "before a purge", "0", noAck, last)); err != nil {
			return err
		}
		if _, err := adminservice.NewAdminServiceClient(p.frontends[version]).PurgeDLQMessages(ctx, &adminservice.PurgeDLQMessagesRequest{
			Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE,
		}); err != nil {
			return fmt.Errorf("purge through %s: %w", version, err)
		}
		if err := p.expect(ctx, version+" purge", "", purgedAck); err != nil {
			return err
		}
		if last, _, err = p.collide(ctx); err != nil {
			return err
		}
		if err := p.expect(ctx, "refill after a "+version+" purge is hidden", "0", purgedAck); err != nil {
			return err
		}
	}
	return nil
}

// boundedRefill runs after the previous writer's queue was emptied. The admin
// request still names an ID from that first listing, without a generation.
func (p deadLetterProbe) boundedRefill(ctx context.Context, operation, version string, end int64, unacked string) error {
	label := version + "-bounded-" + operation
	if err := p.sourceCommitted(ctx, label); err != nil {
		return err
	}
	if err := p.worker(ctx, version, label); err != nil {
		return err
	}
	var names []string
	for _, ids := range []string{"0", fmt.Sprintf("0,%d", end), fmt.Sprintf("0,%d,%d", end, end+1)} {
		name, _, err := p.collide(ctx)
		if err != nil {
			return err
		}
		names = append(names, name)
		if err := p.expect(ctx, label+" refill", ids, noAck, names...); err != nil {
			return err
		}
	}
	payload := "encode(message_payload, 'hex')"
	if p.standby.mysqlFixture {
		payload = "HEX(message_payload)"
	}
	retained := "SELECT concat(message_encoding, ':', " + payload + ") FROM queue WHERE queue_type = -1 AND message_id = " + strconv.FormatInt(end+1, 10)
	before, err := p.standby.sql(ctx, retained)
	if err != nil || before == "" {
		return fmt.Errorf("missing replacement before request: %v", err)
	}
	if err := p.free(ctx, names...); err != nil {
		return err
	}
	admin := adminservice.NewAdminServiceClient(p.frontends[version])
	ack := end
	if operation == "purge" {
		if _, err := admin.PurgeDLQMessages(ctx, &adminservice.PurgeDLQMessagesRequest{
			Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE, InclusiveEndMessageId: end,
		}); err != nil {
			return err
		}
		if err := errors.Join(p.missing(ctx, names[0]), p.missing(ctx, names[1])); err != nil {
			return err
		}
	} else {
		page, err := admin.MergeDLQMessages(ctx, &adminservice.MergeDLQMessagesRequest{
			Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE, InclusiveEndMessageId: end, MaximumPageSize: 10,
		})
		if err != nil {
			return err
		}
		if len(page.NextPageToken) != 0 {
			return errors.New("unexpected continuation for two bounded messages")
		}
		if err := p.applied(ctx, names[:2]...); err != nil {
			return err
		}
		if version == "RUST" {
			ack = noAck
		}
	}
	if err := p.expect(ctx, label+" retained", strconv.FormatInt(end+1, 10), ack, names[2]); err != nil {
		return err
	}
	after, err := p.standby.sql(ctx, retained)
	if err != nil || before != after {
		return fmt.Errorf("replacement above bound changed: %v", err)
	}
	if err := p.missing(ctx, names[2]); err != nil {
		return err
	}
	if err := errors.Join(p.merge(ctx, "RUST"), p.applied(ctx, names[2]), p.expect(ctx, label+" drained", "", ack)); err != nil {
		return err
	}
	return p.restartRefill(ctx, label, version, end, ack, unacked)
}

// A DLQ write precedes the source acknowledgement by one poll. Wait for
// that poll at orderly boundaries, unlike the intentional redelivery test.
func (p deadLetterProbe) sourceCommitted(ctx context.Context, label string) error {
	high, err := p.active.sql(ctx, "SELECT MAX(message_id) FROM queue WHERE queue_type = "+sourceQueue)
	if err != nil {
		return err
	}
	id, err := strconv.ParseInt(high, 10, 64)
	if err != nil {
		return err
	}
	return awaitRestore(ctx, label+" source acknowledged through "+high, func(ctx context.Context) error {
		payload := "convert_from(data, 'UTF8')"
		if p.active.mysqlFixture {
			payload = "CONVERT(data USING utf8mb4)"
		}
		data, err := p.active.sql(ctx, "SELECT "+payload+" FROM queue_metadata WHERE queue_type = "+sourceQueue)
		if err != nil {
			return err
		}
		var metadata persistencespb.QueueMetadata
		if err := protojson.Unmarshal([]byte(data), &metadata); err != nil {
			return fmt.Errorf("source ack %q: %w", data, err)
		}
		if ack, ok := metadata.ClusterAckLevels[p.standby.name]; !ok || ack < id {
			return fmt.Errorf("source acks %v, need %d", metadata.ClusterAckLevels, id)
		}
		return nil
	})
}

// Keep the persisted ack across both process boundaries. A second collision
// proves the restarted Worker actually consumed a new source task.
func (p deadLetterProbe) restartRefill(ctx context.Context, label, previous string, end, ack int64, unacked string) error {
	next := map[string]string{"GO": "RUST", "RUST": "GO"}[previous]
	var names []string
	for i, phase := range []string{"replacement", "restart"} {
		step := label + "-" + next + "-" + phase
		if err := p.sourceCommitted(ctx, step); err != nil {
			return err
		}
		if err := p.worker(ctx, next, step); err != nil {
			return err
		}
		name, _, err := p.collide(ctx)
		if err != nil {
			return err
		}
		names = append(names, name)
		visible := names
		if ack >= 1 {
			visible = nil
		}
		if err := p.expect(ctx, step, []string{"0", fmt.Sprintf("0,%d", end)}[i], ack, visible...); err != nil {
			return err
		}
	}
	if err := p.sourceCommitted(ctx, label+" final"); err != nil {
		return err
	}
	if err := p.free(ctx, names...); err != nil {
		return err
	}
	if ack >= 1 {
		if err := errors.Join(p.merge(ctx, next), p.missing(ctx, names[0]), p.missing(ctx, names[1]), p.expect(ctx, label+" still hidden", fmt.Sprintf("0,%d", end), ack)); err != nil {
			return err
		}
	}
	if err := p.standby.restoreAcks(ctx, deadQueue, unacked); err != nil {
		return err
	}
	if err := p.expect(ctx, label+" recoverable", fmt.Sprintf("0,%d", end), noAck, names...); err != nil {
		return err
	}
	return errors.Join(p.merge(ctx, "RUST"), p.applied(ctx, names...), p.expect(ctx, label+" recovered", "", noAck))
}

// Go and Rust MySQL both take MAX across queue types once the DLQ is
// nonempty. List a fresh pair after reverse traffic has finished so the
// saved bound really is reused, without altering the source queue.
func (p deadLetterProbe) mysqlBound(ctx context.Context) (int64, error) {
	high, err := p.standby.sql(ctx, "SELECT MAX(message_id) FROM queue WHERE queue_type = "+sourceQueue)
	if err != nil {
		return 0, err
	}
	id, err := strconv.ParseInt(high, 10, 64)
	if err != nil {
		return 0, err
	}
	var names []string
	for _, ids := range []string{"0", fmt.Sprintf("0,%d", id+1)} {
		name, _, err := p.collide(ctx)
		if err != nil {
			return 0, err
		}
		names = append(names, name)
		if err := p.expect(ctx, "MySQL bound listing", ids, noAck, names...); err != nil {
			return 0, err
		}
	}
	listed, err := deadLetters(ctx, p.frontends["GO"])
	if err != nil {
		return 0, err
	}
	if len(listed) != 2 || listed[1].SourceTaskId != id+1 {
		return 0, fmt.Errorf("expected MySQL bound %d, got %v", id+1, listed)
	}
	if err := errors.Join(p.free(ctx, names...), p.merge(ctx, "RUST"), p.applied(ctx, names...), p.expect(ctx, "MySQL bound drained", "", noAck)); err != nil {
		return 0, err
	}
	return listed[1].SourceTaskId, nil
}

package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/jackc/pgx/v5"
)

// Disposable loopback PostgreSQL only. Forward client bytes unchanged.
// A trigger marks exactly the second signal's mutable-state transaction.
var heldCommit = make(chan struct{})

func appendProxy() (net.Listener, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			go relayAppend(client)
		}
	}()
	return ln, nil
}

func relayAppend(client net.Conn) {
	defer client.Close()
	db, err := net.DialTimeout("tcp", "127.0.0.1:5432", 3*time.Second)
	if err != nil {
		return
	}
	defer db.Close()
	done := make(chan struct{})
	go func() {
		_, _ = io.Copy(db, client)
		_ = db.Close()
		close(done)
	}()
	marked := false
	for first := true; ; first = false {
		var header [5]byte
		if _, err := io.ReadFull(db, header[:1]); err != nil {
			return
		}
		if first && header[0] == 'N' { // SSL negotiation declined
			if _, err := client.Write(header[:1]); err != nil {
				return
			}
			continue
		}
		if _, err := io.ReadFull(db, header[1:]); err != nil {
			return
		}
		size := binary.BigEndian.Uint32(header[1:])
		if size < 4 || size > 64<<20 {
			return
		}
		body := make([]byte, size-4)
		if _, err := io.ReadFull(db, body); err != nil {
			return
		}
		switch header[0] {
		case 'N':
			if bytes.Contains(body, []byte("canary-hold-append-2")) {
				marked = true
			}
		case 'Z':
			if string(body) == "I" {
				marked = false
			}
		case 'C':
			if marked && string(body) == "COMMIT\x00" {
				select {
				case heldCommit <- struct{}{}:
				case <-time.After(20 * time.Second):
					return
				}
				select {
				case <-done:
				case <-time.After(20 * time.Second):
				}
				return
			}
		}
		if _, err := client.Write(append(header[:], body...)); err != nil {
			return
		}
	}
}

func interruptAppend(parent context.Context, c *cluster.Cluster, dir, name, run string, step int) (int, error) {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	db, err := pgx.Connect(ctx, "host=127.0.0.1 port=5432 dbname=canary_history user=temporal password=temporal sslmode=disable")
	if err != nil {
		return 0, err
	}
	defer db.Close(parent)
	request := fmt.Sprintf("%s-append-%d", run, step)
	var next int64
	if err := db.QueryRow(ctx, "SELECT next_event_id FROM executions WHERE workflow_id='canary-01' AND run_id=uuid_send($1::text::uuid)", run).Scan(&next); err != nil {
		return 0, err
	}
	if next != int64(329+4*(step-1)) {
		return 0, fmt.Errorf("unexpected append start %d", next)
	}
	split := os.Getenv("CANARY_SPLIT_APPEND") == "true"
	if split {
		_, err = db.Exec(ctx, fmt.Sprintf(`SELECT pg_advisory_lock(72199);
CREATE OR REPLACE FUNCTION hold_state() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.workflow_id='canary-01' AND NEW.signal_id=encode(NEW.run_id,'hex')::uuid::text || '-append-%d' THEN
   PERFORM pg_advisory_xact_lock(72199);
   RAISE EXCEPTION 'abandon interrupted mutable state';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER hold_state BEFORE INSERT ON signals_requested_sets FOR EACH ROW EXECUTE FUNCTION hold_state()`, step))
	} else if step == 1 {
		_, err = db.Exec(ctx, `SELECT pg_advisory_lock(72199);
CREATE FUNCTION hold_node() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.node_id=329 AND EXISTS (SELECT FROM executions WHERE run_id=NEW.tree_id AND workflow_id='canary-01') THEN
   PERFORM pg_advisory_xact_lock(72199);
   RAISE EXCEPTION 'abandon interrupted append';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER hold_node BEFORE INSERT ON history_node FOR EACH ROW EXECUTE FUNCTION hold_node()`)
	} else {
		_, err = db.Exec(ctx, `CREATE FUNCTION tag_signal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.workflow_id='canary-01' AND NEW.signal_id=encode(NEW.run_id,'hex')::uuid::text || '-append-2' THEN
   RAISE WARNING 'canary-hold-append-2';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER tag_signal AFTER INSERT ON signals_requested_sets FOR EACH ROW EXECUTE FUNCTION tag_signal()`)
	}
	if err != nil {
		return 0, err
	}
	file := filepath.Join(dir, name)
	if err := os.WriteFile(file+".send", nil, 0600); err != nil {
		return 0, err
	}
	waiter := 0
	phase := "commit-response-held"
	if split || step == 1 {
		phase = "node-insert-blocked"
		if split {
			phase = "state-write-blocked"
		}
		for waiter == 0 {
			err = db.QueryRow(ctx, `SELECT coalesce(max(pid),0) FROM pg_locks WHERE locktype='advisory' AND objid=72199 AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`).Scan(&waiter)
			if err != nil {
				return 0, err
			}
			time.Sleep(20 * time.Millisecond)
		}
	} else {
		select {
		case <-heldCommit:
		case <-ctx.Done():
			return 0, fmt.Errorf("missing marked COMMIT response")
		}
	}
	observe := func(stage string) error {
		var signals, nodes int
		var boundary int64
		err := db.QueryRow(ctx, `SELECT next_event_id,
 (SELECT count(*) FROM signals_requested_sets WHERE run_id=e.run_id AND signal_id=$2),
 (SELECT count(*) FROM history_node WHERE tree_id=e.run_id AND node_id=$3)
 FROM executions e WHERE workflow_id='canary-01' AND run_id=uuid_send($1::text::uuid)`, run, request, next).Scan(&boundary, &signals, &nodes)
		if err != nil {
			return err
		}
		fmt.Printf("%s %s request=%s next=%d signal=%d node=%d waiter=%d\n", stage, phase, request, boundary, signals, nodes, waiter)
		if split {
			if signals != 0 || nodes != 1 || boundary != next {
				return fmt.Errorf("expected only the history node to be committed")
			}
			var tx int64
			var data []byte
			if err := db.QueryRow(ctx, "SELECT -txn_id,data FROM history_node WHERE tree_id=uuid_send($1::text::uuid) AND node_id=$2", run, next).Scan(&tx, &data); err != nil {
				return err
			}
			evidence, err := json.Marshal(map[string]any{"Tx": tx, "Data": data})
			if err != nil {
				return err
			}
			if err := os.WriteFile(file+"-"+stage+"-node.json", evidence, 0600); err != nil {
				return err
			}
		} else if signals != step-1 || nodes != step-1 || (step == 1 && boundary != next) || (step == 2 && boundary <= next) {
			return fmt.Errorf("unexpected commit evidence")
		}
		raw, err := json.Marshal([]any{phase, request, next, boundary, signals, nodes, waiter})
		if err != nil {
			return err
		}
		return os.WriteFile(file+"-"+stage+".json", raw, 0600)
	}
	if err := observe("inflight"); err != nil {
		return 0, err
	}
	pid, err := c.CrashCanaryService("history")
	if err != nil {
		return 0, err
	}
	if err := os.WriteFile(file+".killed", nil, 0600); err != nil {
		return 0, err
	}
	if split {
		_, err = db.Exec(ctx, "SELECT pg_advisory_unlock(72199); DROP TRIGGER hold_state ON signals_requested_sets")
	} else if step == 1 {
		_, err = db.Exec(ctx, "SELECT pg_advisory_unlock(72199); DROP TRIGGER hold_node ON history_node")
	} else {
		_, err = db.Exec(ctx, "DROP TRIGGER tag_signal ON signals_requested_sets")
	}
	if err != nil {
		return 0, err
	}
	for {
		if _, err := os.Stat(file + ".ended"); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("original call did not end")
		case <-time.After(25 * time.Millisecond):
		}
	}
	return pid, observe("stopped")
}

func acceptedAppend(parent context.Context, file string, step int) error {
	ctx, cancel := context.WithTimeout(parent, 40*time.Second)
	defer cancel()
	for {
		if _, err := os.Stat(file + ".settled"); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("missing settled retry")
		case <-time.After(50 * time.Millisecond):
		}
	}
	raw, err := os.ReadFile(file + ".resume")
	if err != nil {
		return err
	}
	var barrier []any
	if err := json.Unmarshal(raw, &barrier); err != nil {
		return err
	}
	run := barrier[1].(string)
	request := fmt.Sprintf("%s-append-%d", run, step)
	db, err := pgx.Connect(ctx, "host=127.0.0.1 port=5432 dbname=canary_history user=temporal password=temporal sslmode=disable")
	if err != nil {
		return err
	}
	defer db.Close(parent)
	var next int64
	var signals int
	err = db.QueryRow(ctx, `SELECT next_event_id,
 (SELECT count(*) FROM signals_requested_sets WHERE run_id=e.run_id AND signal_id=$2)
 FROM executions e WHERE workflow_id='canary-01' AND run_id=uuid_send($1::text::uuid)`, run, request).Scan(&next, &signals)
	if err != nil {
		return err
	}
	if next != int64(329+4*step) || signals != 1 {
		return fmt.Errorf("retry mismatch next=%d signals=%d", next, signals)
	}
	fmt.Printf("settled request=%s next=%d signals=%d\n", request, next, signals)
	data, err := json.Marshal([]any{request, next, signals})
	if err != nil {
		return err
	}
	return os.WriteFile(file+"-accepted.json", data, 0600)
}

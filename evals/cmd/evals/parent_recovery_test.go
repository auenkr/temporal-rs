package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
	pcp "go.temporal.io/server/service/worker/parentclosepolicy"
)

// Only the SQL fixture uses this process. No Temporal schema objects are changed.
func parentDB(t *testing.T) *sql.DB {
	t.Helper()
	name := os.Getenv("DBNAME")
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "parent_routing", os.Getenv("EVALS_SCENARIO"))
	require.Regexp(t, `^temporal_parent_(rh_)?(go_go|go_rust|rust_go)$`, name)
	db, err := sql.Open("pgx", "postgres://temporal:temporal@127.0.0.1:5432/"+name+"?sslmode=disable")
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return db
}

type routeDecision struct {
	epoch          int64
	handoff, proof string
	pid            int
}
type recoveryGate struct {
	db         *sql.DB
	cmd        *exec.Cmd
	addr, path string
	decision   routeDecision
}

// A fresh process must revoke any prior readiness before listening. Only the
// batch and process identities survive takeover. Never resume a ready grant.
func TestParentController(t *testing.T) {
	addr := os.Getenv("PARENT_CONTROLLER_ADDR")
	if addr == "" {
		t.Skip("child process only")
	}
	require.Regexp(t, regexp.MustCompile(`^127\.0\.0\.1:[0-9]+$`), addr)
	path := os.Getenv("PARENT_CONTROLLER_PATH")
	require.NoError(t, uuid.Validate(path))
	db := parentDB(t)
	var epoch int64
	require.NoError(t, db.QueryRow(`UPDATE eval_parent_handoff SET epoch=epoch+1, phase='uncertain', proof='', denied=0 RETURNING epoch`).Scan(&epoch))
	listener, err := net.Listen("tcp", addr)
	require.NoError(t, err)
	t.Logf("controller pid=%d epoch=%d", os.Getpid(), epoch)
	server := http.Server{ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request pcp.Request
		if r.URL.Path != "/"+path || r.Method != http.MethodPost || json.NewDecoder(http.MaxBytesReader(w, r.Body, 16384)).Decode(&request) != nil {
			w.WriteHeader(400)
			return
		}
		ctx := r.Context()
		var g parentGate
		var raw []byte
		var phase, handoff string
		err := db.QueryRowContext(ctx, `SELECT parent_id,run_id,expected,previous_pid,next_pid,phase,handoff FROM eval_parent_handoff WHERE epoch=$1`, epoch).Scan(&g.parent, &g.run, &raw, &g.previous, &g.next, &phase, &handoff)
		if err != nil {
			w.WriteHeader(503)
			return
		}
		if json.Unmarshal(raw, &g.expected) != nil || !g.matches(request) {
			w.WriteHeader(403)
			return
		}
		if phase == "receipted" || phase == "closed" {
			if updateOne(ctx, db, `UPDATE eval_parent_handoff SET acknowledgements=acknowledgements+1 WHERE epoch=$1 AND handoff=$2 AND phase IN ('receipted','closed') AND issued=1 AND receipt_run<>'' AND receipt_event>0`, epoch, handoff) {
				w.WriteHeader(http.StatusAlreadyReported)
				return
			}
		}
		g.exited = phase == "authorized" || phase == "resuming" || phase == "retrying"
		if g.exclusive() {
			// The first controller dies after claim commit, before a send permit
			// can leave the process. Only the new epoch can resume this claim.
			if phase == "authorized" && updateOne(ctx, db, `UPDATE eval_parent_handoff SET phase='claimed',claims=1 WHERE epoch=$1 AND handoff=$2 AND phase='authorized' AND next_pid=$3 AND proof<>'' AND claims=0`, epoch, handoff, g.next) {
				<-ctx.Done()
				return
			}
			if phase == "resuming" && updateOne(ctx, db, `UPDATE eval_parent_handoff SET phase='issued',issued=1,denied=0 WHERE epoch=$1 AND handoff=$2 AND phase='resuming' AND next_pid=$3 AND proof<>'' AND claims=1 AND issued=0`, epoch, handoff, g.next) {
				w.Header().Set("X-Parent-Request-Id", handoff)
				w.Header().Set("X-Parent-Attempt", "1")
				w.WriteHeader(http.StatusNoContent)
				return
			}
			if phase == "retrying" && !g.vacant(ctx, request) {
				updateOne(context.WithoutCancel(ctx), db, `UPDATE eval_parent_handoff SET phase='withheld' WHERE epoch=$1 AND handoff=$2 AND phase='retrying' AND replays=0`, epoch, handoff)
				w.WriteHeader(http.StatusConflict)
				return
			}
			if phase == "retrying" && replayVerified(os.Getenv("PARENT_REPLAY_PROOF")) && updateOne(ctx, db, `UPDATE eval_parent_handoff SET phase='issued',replays=1 WHERE epoch=$1 AND handoff=$2 AND phase='retrying' AND next_pid=$3 AND proof<>'' AND claims=1 AND issued=1 AND replays=0 AND receipt_run='' AND revision=$4`, epoch, handoff, g.next, os.Getenv("GITHUB_SHA")) {
				w.Header().Set("X-Parent-Request-Id", handoff)
				w.Header().Set("X-Parent-Attempt", "2")
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		_, _ = db.ExecContext(ctx, `UPDATE eval_parent_handoff SET denied=denied+1 WHERE epoch=$1 AND handoff=$2`, epoch, handoff)
		w.WriteHeader(409)
	})}
	require.NoError(t, server.Serve(listener))
}

func (g *recoveryGate) listen(t *testing.T) string {
	g.db = parentDB(t)
	_, err := g.db.Exec(`CREATE TABLE eval_parent_handoff (
 singleton boolean PRIMARY KEY CHECK(singleton), epoch bigint NOT NULL DEFAULT 0, handoff text NOT NULL DEFAULT '',
 parent_id text NOT NULL DEFAULT '',run_id text NOT NULL DEFAULT '',expected jsonb NOT NULL DEFAULT '{}',
 previous_pid int NOT NULL DEFAULT 0,next_pid int NOT NULL DEFAULT 0,phase text NOT NULL DEFAULT 'uncertain',
 proof text NOT NULL DEFAULT '',denied int NOT NULL DEFAULT 0,claims int NOT NULL DEFAULT 0 CHECK(claims BETWEEN 0 AND 1),
 issued int NOT NULL DEFAULT 0 CHECK(issued BETWEEN 0 AND claims), receipt_run text NOT NULL DEFAULT '',
 replays int NOT NULL DEFAULT 0 CHECK(replays BETWEEN 0 AND issued), revision text NOT NULL DEFAULT '',
 receipt_event bigint NOT NULL DEFAULT 0, acknowledgements int NOT NULL DEFAULT 0)`)
	require.NoError(t, err)
	_, err = g.db.Exec(`INSERT INTO eval_parent_handoff(singleton) VALUES(true)`)
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	g.addr = listener.Addr().String()
	require.NoError(t, listener.Close())
	g.path = uuid.NewString()
	t.Cleanup(func() {
		if g.cmd != nil {
			g.cmd.Process.Kill()
			g.cmd.Wait()
		}
	})
	g.launch(t, 1)
	return "http://" + g.addr + "/" + g.path
}
func (g *recoveryGate) launch(t *testing.T, epoch int64) {
	require.Nil(t, g.cmd)
	log, e := os.Create(filepath.Join(os.Getenv("RESULTS"), "controller-"+strconv.FormatInt(epoch, 10)+".log"))
	require.NoError(t, e)
	defer log.Close()
	exe, e := os.Executable()
	require.NoError(t, e)
	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestParentController$", "-test.v")
	cmd.Env = append(os.Environ(), "PARENT_CONTROLLER_ADDR="+g.addr, "PARENT_CONTROLLER_PATH="+g.path)
	cmd.Stdout, cmd.Stderr = log, log
	require.NoError(t, cmd.Start())
	g.cmd = cmd
	require.Eventually(t, func() bool {
		var ok bool
		return g.db.QueryRow(`SELECT epoch=$1 AND phase='uncertain' AND proof='' FROM eval_parent_handoff`, epoch).Scan(&ok) == nil && ok
	}, 10*time.Second, 50*time.Millisecond)
	t.Logf("controller started pid=%d epoch=%d", cmd.Process.Pid, epoch)
	g.decision.epoch = epoch
}
func (g *recoveryGate) change(t *testing.T, query string, args ...any) {
	t.Helper()
	res, e := g.db.Exec(query, args...)
	require.NoError(t, e)
	n, e := res.RowsAffected()
	require.NoError(t, e)
	require.EqualValues(t, 1, n)
}
func (g *recoveryGate) bind(t *testing.T, ns, id string, parent client.WorkflowRun, children []workflow.Execution, pid int) {
	var batch parentGate
	batch.bind(ns, id, parent, children, pid)
	raw, e := json.Marshal(batch.expected)
	require.NoError(t, e)
	g.decision.handoff = uuid.NewString()
	g.change(t, `UPDATE eval_parent_handoff SET parent_id=$1,run_id=$2,expected=$3,previous_pid=$4,handoff=$5,phase='draining' WHERE phase='uncertain' AND epoch=1 AND parent_id=''`, batch.parent, batch.run, string(raw), pid, g.decision.handoff)
}
func (g *recoveryGate) reaped(t *testing.T, pid int) {
	_, e := os.Stat("/proc/" + strconv.Itoa(pid))
	require.ErrorIs(t, e, os.ErrNotExist)
	d := g.decision
	g.change(t, `UPDATE eval_parent_handoff SET phase='vacant' WHERE epoch=$1 AND handoff=$2 AND previous_pid=$3 AND phase='draining'`, d.epoch, d.handoff, pid)
}
func (g *recoveryGate) started(t *testing.T, pid int) {
	d := g.decision
	g.change(t, `UPDATE eval_parent_handoff SET phase='starting',next_pid=$3 WHERE epoch=$1 AND handoff=$2 AND phase='vacant' AND previous_pid<>$3`, d.epoch, d.handoff, pid)
	g.decision.pid = pid
}
func (g *recoveryGate) stage(t *testing.T, proof string) {
	d := g.decision
	require.NoError(t, uuid.Validate(proof))
	g.change(t, `UPDATE eval_parent_handoff SET phase='verified',proof=$4 WHERE epoch=$1 AND handoff=$2 AND next_pid=$3 AND phase='starting'`, d.epoch, d.handoff, d.pid, proof)
	g.decision.proof = proof
}
func (g *recoveryGate) grant(t *testing.T, d routeDecision) bool {
	tag, e := g.db.Exec(`UPDATE eval_parent_handoff SET phase='authorized' WHERE epoch=$1 AND handoff=$2 AND next_pid=$3 AND proof=$4 AND phase='verified' AND claims=0`, d.epoch, d.handoff, d.pid, d.proof)
	require.NoError(t, e)
	n, e := tag.RowsAffected()
	require.NoError(t, e)
	return n == 1
}
func (g *recoveryGate) restart(t *testing.T, ctx context.Context, cli client.Client) {
	require.NoError(t, g.cmd.Process.Kill())
	require.Error(t, g.cmd.Wait())
	t.Logf("controller reaped pid=%d", g.cmd.Process.Pid)
	g.cmd = nil
	require.Never(t, func() bool {
		_, err := cli.DescribeWorkflowExecution(ctx, routeID, "")
		var missing *serviceerror.NotFound
		return !errors.As(err, &missing)
	}, 650*time.Millisecond, 100*time.Millisecond)
	t.Log("TRACE history held controller offline")
	g.launch(t, 2)
	g.blocked(t, ctx, cli, "recovered uncertain")
	old := g.decision
	g.decision = routeDecision{epoch: 2, handoff: uuid.NewString()}
	g.change(t, `UPDATE eval_parent_handoff SET handoff=$1,previous_pid=next_pid,next_pid=0,phase='draining' WHERE epoch=2 AND handoff=$2 AND next_pid=$3 AND phase='uncertain' AND proof=''`, g.decision.handoff, old.handoff, old.pid)
}
func (g *recoveryGate) blocked(t *testing.T, ctx context.Context, cli client.Client, phase string) {
	var baseline int
	require.NoError(t, g.db.QueryRow(`SELECT denied FROM eval_parent_handoff`).Scan(&baseline))
	require.Eventually(t, func() bool {
		var n int
		return g.db.QueryRow(`SELECT denied FROM eval_parent_handoff WHERE epoch=$1 AND issued=0`, g.decision.epoch).Scan(&n) == nil && n > baseline
	}, 45*time.Second, 50*time.Millisecond, phase)
	_, err := cli.DescribeWorkflowExecution(ctx, routeID, "")
	var missing *serviceerror.NotFound
	require.ErrorAs(t, err, &missing)
	t.Logf("TRACE history held %s", phase)
}
func (g *recoveryGate) finish(t *testing.T) {
	g.change(t, `UPDATE eval_parent_handoff SET phase='closed' WHERE phase='receipted' AND claims=1 AND issued=1 AND replays=1 AND epoch=5 AND acknowledgements>0`)
	var raw string
	require.NoError(t, g.db.QueryRow(`SELECT row_to_json(h)::text FROM eval_parent_handoff h`).Scan(&raw))
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "handoff.json"), []byte(raw), 0600))
	t.Log("TRACE single durable claim")
}

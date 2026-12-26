package scenarios

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/google/uuid"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

// Each queue has one unconditional v2 assignment rule. Either concurrent writer can win.
type assignmentRace struct {
	queue, winner, loser string
	stale                []byte
	retryToken           []byte
	committed            *wf.UpdateWorkerVersioningRulesResponse
}

func (r *assignmentRace) write(ctx context.Context, e *Env, token []byte, target string, insert bool) (*wf.UpdateWorkerVersioningRulesResponse, error) {
	return e.Client.WorkflowService().UpdateWorkerVersioningRules(ctx, r.request(e, token, target, insert))
}

func (r *assignmentRace) request(e *Env, token []byte, target string, insert bool) *wf.UpdateWorkerVersioningRulesRequest {
	req := &wf.UpdateWorkerVersioningRulesRequest{Namespace: e.Namespace, TaskQueue: r.queue, ConflictToken: token}
	rule := &tq.BuildIdAssignmentRule{TargetBuildId: target}
	if insert {
		req.Operation = &wf.UpdateWorkerVersioningRulesRequest_InsertAssignmentRule{InsertAssignmentRule: &wf.UpdateWorkerVersioningRulesRequest_InsertBuildIdAssignmentRule{Rule: rule}}
	} else {
		req.Operation = &wf.UpdateWorkerVersioningRulesRequest_ReplaceAssignmentRule{ReplaceAssignmentRule: &wf.UpdateWorkerVersioningRulesRequest_ReplaceBuildIdAssignmentRule{Rule: rule}}
	}
	return req
}

func (r *assignmentRace) read(ctx context.Context, e *Env) (*wf.GetWorkerVersioningRulesResponse, error) {
	return e.Client.WorkflowService().GetWorkerVersioningRules(ctx, &wf.GetWorkerVersioningRulesRequest{Namespace: e.Namespace, TaskQueue: r.queue})
}

func (r *assignmentRace) verify(ctx context.Context, e *Env, target string) error {
	got, err := r.read(ctx, e)
	if err != nil {
		return err
	}
	want := r.committed
	if len(got.GetAssignmentRules()) != 1 || len(want.GetAssignmentRules()) != 1 || len(got.GetCompatibleRedirectRules()) != 0 || got.AssignmentRules[0].GetRule().GetTargetBuildId() != target || !proto.Equal(got.AssignmentRules[0], want.AssignmentRules[0]) || !bytes.Equal(got.ConflictToken, want.ConflictToken) {
		return fmt.Errorf("expected durable target %s and committed rule %v, read %v", target, want, got)
	}
	return nil
}

func staleAssignment(err error, stale, current []byte) error {
	var conflict *serviceerror.FailedPrecondition
	want := fmt.Sprintf("provided conflict token '%v' does not match existing one '%v'", stale, current)
	if !errors.As(err, &conflict) || conflict.Error() != want {
		return fmt.Errorf("expected FailedPrecondition %q, got %v", want, err)
	}
	return nil
}

func raceAssignment(ctx context.Context, e *Env) (*assignmentRace, error) {
	r := &assignmentRace{queue: "assignment-" + uuid.NewString()}
	initial, err := r.read(ctx, e)
	if err != nil {
		return nil, fmt.Errorf("read empty rules: %w", err)
	}
	seed, err := r.write(ctx, e, initial.ConflictToken, "seed", true)
	if err != nil {
		return nil, fmt.Errorf("insert seed: %w", err)
	}
	r.stale = seed.ConflictToken
	type result struct {
		target   string
		response *wf.UpdateWorkerVersioningRulesResponse
		err      error
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	var ready sync.WaitGroup
	ready.Add(2)
	for _, id := range []string{"left", "right"} {
		go func() {
			ready.Done()
			<-start
			resp, err := r.write(ctx, e, r.stale, id, false)
			results <- result{id, resp, err}
		}()
	}
	ready.Wait()
	close(start)
	win, lose := <-results, <-results
	if win.err != nil {
		win, lose = lose, win
	}
	if win.err != nil || lose.err == nil || win.response == nil || lose.response != nil {
		return nil, fmt.Errorf("expected one successful write, got %s=%v %s=%v", win.target, win.err, lose.target, lose.err)
	}
	r.winner, r.loser, r.committed = win.target, lose.target, win.response
	if bytes.Equal(r.stale, r.committed.ConflictToken) {
		return nil, errors.New("winning write did not advance token")
	}
	if err := staleAssignment(lose.err, r.stale, r.committed.ConflictToken); err != nil {
		return nil, err
	}
	return r, r.verify(ctx, e, r.winner)
}

func (r *assignmentRace) afterRestart(ctx context.Context, e *Env) error {
	if err := r.verify(ctx, e, r.winner); err != nil {
		return err
	}
	_, err := r.write(ctx, e, r.stale, r.loser, false)
	if err := staleAssignment(err, r.stale, r.committed.ConflictToken); err != nil {
		return err
	}
	if err := r.verify(ctx, e, r.winner); err != nil {
		return err
	}
	// The surviving token must be accepted by the new owner, including across languages.
	previous := r.committed.ConflictToken
	r.retryToken = previous
	updated, err := r.write(ctx, e, previous, r.loser, false)
	if err != nil {
		return fmt.Errorf("replace with surviving token: %w", err)
	}
	if bytes.Equal(previous, updated.ConflictToken) {
		return errors.New("replacement did not advance token")
	}
	r.committed = updated
	return r.verify(ctx, e, r.loser)
}

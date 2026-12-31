package scenarios

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

func (r *assignmentRace) redirect(ctx context.Context, e *Env, source, target string) (*wf.UpdateWorkerVersioningRulesResponse, error) {
	req := &wf.UpdateWorkerVersioningRulesRequest{Namespace: e.Namespace, TaskQueue: r.queue, ConflictToken: r.committed.ConflictToken}
	if target == "" {
		req.Operation = &wf.UpdateWorkerVersioningRulesRequest_DeleteCompatibleRedirectRule{DeleteCompatibleRedirectRule: &wf.UpdateWorkerVersioningRulesRequest_DeleteCompatibleBuildIdRedirectRule{SourceBuildId: source}}
	} else {
		req.Operation = &wf.UpdateWorkerVersioningRulesRequest_AddCompatibleRedirectRule{AddCompatibleRedirectRule: &wf.UpdateWorkerVersioningRulesRequest_AddCompatibleBuildIdRedirectRule{Rule: &tq.CompatibleBuildIdRedirectRule{SourceBuildId: source, TargetBuildId: target}}}
	}
	return e.Client.WorkflowService().UpdateWorkerVersioningRules(ctx, req)
}

func (r *assignmentRace) installChain(ctx context.Context, e *Env) error {
	// The source task is already on disk. Only the dispatch target should move.
	for _, edge := range [][2]string{{r.winner, "bridge"}, {"bridge", "terminal"}} {
		next, err := r.redirect(ctx, e, edge[0], edge[1])
		if err != nil {
			return fmt.Errorf("add redirect %v: %w", edge, err)
		}
		if len(next.GetConflictToken()) == 0 || bytes.Equal(next.ConflictToken, r.committed.ConflictToken) {
			return errors.New("redirect did not advance token")
		}
		r.committed = next
	}
	return r.checkEdges(ctx, e, map[string]string{r.winner: "bridge", "bridge": "terminal"})
}

func (r *assignmentRace) checkEdges(ctx context.Context, e *Env, edges map[string]string) error {
	got, err := r.read(ctx, e)
	if err != nil {
		return err
	}
	if !bytes.Equal(got.ConflictToken, r.committed.ConflictToken) || len(got.AssignmentRules) != 1 || got.AssignmentRules[0].GetRule().GetTargetBuildId() != r.winner || len(got.CompatibleRedirectRules) != len(edges) || len(r.committed.CompatibleRedirectRules) != len(edges) {
		return fmt.Errorf("unexpected redirect state %v", got)
	}
	for i, entry := range got.CompatibleRedirectRules {
		rule := entry.GetRule()
		source := rule.GetSourceBuildId()
		if target, ok := edges[source]; !ok || target != rule.GetTargetBuildId() || !proto.Equal(entry, r.committed.CompatibleRedirectRules[i]) {
			return fmt.Errorf("unexpected redirect %v", entry)
		}
		delete(edges, source)
	}
	return nil
}

func (r *assignmentRace) verifyChain(ctx context.Context, e *Env) error {
	if err := r.checkEdges(ctx, e, map[string]string{r.winner: "bridge", "bridge": "terminal"}); err != nil {
		return err
	}
	before, _, err := r.snapshot(ctx)
	if err != nil {
		return err
	}
	resp, err := r.redirect(ctx, e, "terminal", r.winner)
	var cycle *serviceerror.FailedPrecondition
	if resp != nil || !errors.As(err, &cycle) || cycle.Error() != "update would break acyclic requirement" {
		return fmt.Errorf("expected cycle rejection, got %v, %v", resp, err)
	}
	after, _, err := r.snapshot(ctx)
	if err != nil {
		return err
	}
	if before != after {
		return errors.New("rejected cycle changed persisted rule data")
	}
	return r.checkEdges(ctx, e, map[string]string{r.winner: "bridge", "bridge": "terminal"})
}

func (r *assignmentRace) replaceBridge(ctx context.Context, e *Env, target string, token []byte) (*wf.UpdateWorkerVersioningRulesResponse, error) {
	return e.Client.WorkflowService().UpdateWorkerVersioningRules(ctx, &wf.UpdateWorkerVersioningRulesRequest{
		Namespace: e.Namespace, TaskQueue: r.queue, ConflictToken: token,
		Operation: &wf.UpdateWorkerVersioningRulesRequest_ReplaceCompatibleRedirectRule{
			ReplaceCompatibleRedirectRule: &wf.UpdateWorkerVersioningRulesRequest_ReplaceCompatibleBuildIdRedirectRule{
				Rule: &tq.CompatibleBuildIdRedirectRule{SourceBuildId: "bridge", TargetBuildId: target},
			},
		},
	})
}

func (c *redirectChild) retarget(ctx context.Context, e *Env, target string, version int64) error {
	r := c.race
	next, err := r.replaceBridge(ctx, e, target, r.committed.ConflictToken)
	if err != nil {
		return fmt.Errorf("replace bridge target with %s: %w", target, err)
	}
	if len(next.GetConflictToken()) == 0 || bytes.Equal(next.ConflictToken, r.committed.ConflictToken) {
		return errors.New("replacement did not advance token")
	}
	r.committed = next
	if err := r.checkEdges(ctx, e, map[string]string{r.winner: "bridge", "bridge": target}); err != nil {
		return err
	}
	return c.propagated(ctx, version, true)
}

func (r *assignmentRace) removeBridge(ctx context.Context, e *Env) error {
	previous := r.committed.ConflictToken
	next, err := r.redirect(ctx, e, "bridge", "")
	if err != nil {
		return err
	}
	if len(next.GetConflictToken()) == 0 || bytes.Equal(next.ConflictToken, previous) {
		return errors.New("delete did not advance token")
	}
	r.committed = next
	_, err = r.write(ctx, e, previous, r.loser, false)
	if err := staleAssignment(err, previous, next.ConflictToken); err != nil {
		return err
	}
	return r.checkEdges(ctx, e, map[string]string{r.winner: "bridge"})
}

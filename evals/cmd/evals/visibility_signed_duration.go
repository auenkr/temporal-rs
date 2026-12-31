package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Model wall-clock skew only in the two disposable visibility projections.
// The normal terminal checks must have passed before changing either row.
func (p *terminalProjection) checkSignedDuration(ctx context.Context, api wf.WorkflowServiceClient, ns, impl string) (err error) {
	if os.Getenv("EVALS_SIGNED_DURATION") != "true" {
		return nil
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" ||
		os.Getenv("DBNAME") != "temporal_business_ids" || os.Getenv("VISIBILITY_DBNAME") != "temporal_visibility_business_ids" {
		return fmt.Errorf("signed duration requires disposable Actions visibility")
	}
	desc, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	if err != nil {
		return err
	}
	nsID := desc.GetNamespaceInfo().GetId()
	cfg, err := pgx.ParseConfig("host=127.0.0.1 port=5432 dbname=temporal_visibility_business_ids sslmode=disable")
	if err != nil {
		return err
	}
	cfg.User, cfg.Password = os.Getenv("SQL_USER"), os.Getenv("SQL_PASSWORD")
	db, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	want := &terminalProjection{activity: proto.CloneOf(p.activity), nexus: proto.CloneOf(p.nexus)}
	a, n := want.activity.Executions[0], want.nexus.Operations[0]
	const skew = -1250001 * time.Microsecond
	for _, row := range []struct {
		run          string
		start, close *timestamppb.Timestamp
	}{
		{a.RunId, a.ScheduleTime, a.CloseTime},
		{n.RunId, n.ScheduleTime, n.CloseTime},
	} {
		update := func(ctx context.Context, old, next time.Time) error {
			tag, err := db.Exec(ctx, `UPDATE executions_visibility SET close_time=$1
				WHERE namespace_id=$2 AND run_id=$3 AND close_time=$4 AND start_time=$5`,
				next, nsID, row.run, old, row.start.AsTime())
			if err != nil || tag.RowsAffected() != 1 {
				return fmt.Errorf("adjust %s close time: %v %v", row.run, tag, err)
			}
			return nil
		}
		old, next := row.close.AsTime(), row.start.AsTime().Add(skew)
		if err := update(ctx, old, next); err != nil {
			return err
		}
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			err = errors.Join(err, update(cleanup, next, old))
		}()
	}
	a.CloseTime, n.CloseTime = timestamppb.New(a.ScheduleTime.AsTime().Add(skew)), timestamppb.New(n.ScheduleTime.AsTime().Add(skew))
	a.ExecutionDuration, n.ExecutionDuration = durationpb.New(skew), durationpb.New(skew)
	const query = "CloseTime is not null"
	activities, err := api.ListActivityExecutions(ctx, &wf.ListActivityExecutionsRequest{Namespace: ns, Query: query, PageSize: 5})
	if err != nil {
		return err
	}
	operations, err := api.ListNexusOperationExecutions(ctx, &wf.ListNexusOperationExecutionsRequest{Namespace: ns, Query: query, PageSize: 5})
	if err != nil {
		return err
	}
	if err := want.compare(&terminalProjection{activity: activities, nexus: operations}); err != nil {
		return fmt.Errorf("%s signed durations: %w", impl, err)
	}
	// Describe reads History. The visibility-only skew must not leak into it.
	act, err := api.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{
		Namespace: ns, ActivityId: a.ActivityId, RunId: a.RunId,
	})
	if err != nil || act.GetRunId() != a.RunId || !historyDuration(act.GetInfo()) {
		return fmt.Errorf("%s activity History duration: %v %v", impl, act, err)
	}
	op, err := api.DescribeNexusOperationExecution(ctx, &wf.DescribeNexusOperationExecutionRequest{
		Namespace: ns, OperationId: n.OperationId, RunId: n.RunId,
	})
	if err != nil || op.GetRunId() != n.RunId || !historyDuration(op.GetInfo()) {
		return fmt.Errorf("%s Nexus History duration: %v %v", impl, op, err)
	}
	fmt.Printf("Signed visibility frontend=%s activity=%s nexus=%s\n", impl, a.ExecutionDuration.AsDuration(), n.ExecutionDuration.AsDuration())
	return nil
}

func historyDuration(info interface {
	GetScheduleTime() *timestamppb.Timestamp
	GetCloseTime() *timestamppb.Timestamp
	GetExecutionDuration() *durationpb.Duration
}) bool {
	if info.GetScheduleTime() == nil || info.GetCloseTime() == nil {
		return false
	}
	delta := info.GetCloseTime().AsTime().Sub(info.GetScheduleTime().AsTime())
	return delta >= 0 && proto.Equal(info.GetExecutionDuration(), durationpb.New(delta))
}

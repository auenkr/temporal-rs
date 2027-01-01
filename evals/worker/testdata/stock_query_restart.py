"""Extend the pinned membership fixture only in the disposable Actions checkout."""
import os
from pathlib import Path

if os.environ.get('GITHUB_ACTIONS') != 'true' or os.environ.get('SQL_HOST') != '127.0.0.1':
    raise SystemExit('requires disposable Actions PostgreSQL')


def edit(name, old, new):
    path = Path('producer/evals') / name
    source = path.read_text()
    if source.count(old) != 1:
        raise SystemExit(f'unexpected producer source in {name}: {old}')
    path.write_text(source.replace(old, new))


# The producer already chooses and checks replacement identity using RESTART.
# Permit that switch for the membership barrier without altering count checks.
edit('cmd/canary-cluster/main.go', 'aligned && (!swap || os.Getenv("CANARY_BATCH_RESTART") == "true")',
     'aligned && (!swap || (!membership && os.Getenv("CANARY_BATCH_RESTART") == "true"))')
edit('scripts/check-batch-cancel.py', 'not aligned or (swap and not restart)',
     'not aligned or (swap and (membership or not restart))')
edit('cmd/sdk-canary/batch_query.go', 'stopped.Visible = visible.Count', '''stopped.Visible = visible.Count
			public, err := c.WorkflowService().DescribeBatchOperation(ctx, &api.DescribeBatchOperationRequest{Namespace: ns, JobId: ns + "-cancel-job"})
			if err != nil {
				return err
			}
			if public.State != enum.BATCH_OPERATION_STATE_RUNNING || public.CompleteOperationCount != int64(stopped.SuccessCount) || public.TotalOperationCount != int64(count) || public.FailureOperationCount != 0 || public.Query != query || len(public.Executions) != 0 {
				return fmt.Errorf("running Describe disagrees with checkpoint: %v", public)
			}
			fmt.Printf("running complete=%d total=%d failures=%d visible=%d\\n", public.CompleteOperationCount, public.TotalOperationCount, public.FailureOperationCount, stopped.Visible)''')

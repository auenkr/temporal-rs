"""Actions-only cut after target success and before source acknowledgment."""
import os
from pathlib import Path

if os.environ.get('GITHUB_ACTIONS') != 'true':
    raise SystemExit('requires disposable Actions checkout')


def edit(path, needle, replacement):
    data = path.read_text()
    if data.count(needle) != 1:
        raise ValueError(needle)
    path.write_text(data.replace(needle, replacement))


go = Path('go/service/history/transfer_queue_active_task_executor.go')
edit(go, '"fmt"', '"fmt"\n\t"os"')
send = '_, err := t.historyRawClient.RequestCancelWorkflowExecution(ctx, request)'
edit(go, send, send + '''
    if dir := os.Getenv("RECEIPT_DIR"); err == nil && dir != "" && task.WorkflowID == "source" {
        name := fmt.Sprintf("%s/%s-%d", dir, task.RunID, os.Getpid())
        body := fmt.Sprintf("%d %d %s %s", task.GetTaskID(), task.InitiatedEventID,
            request.CancelRequest.RequestId, request.CancelRequest.WorkflowExecution.RunId)
        if e := os.WriteFile(name+".tmp", []byte(body), 0600); e != nil { panic(e) }
        if e := os.Rename(name+".tmp", name); e != nil { panic(e) }
        if _, e := os.Stat(dir+"/hold"); e == nil {
            <-ctx.Done()
            return ctx.Err()
        }
    }''')
rust = Path('rust/crates/temporal-server/src/services/history/transfer.rs')
finish = 'api.finish_cancel(task, transfer, answer).await?;'
edit(rust, finish, '''
                if let Ok(dir) = std::env::var("RECEIPT_DIR")
                    && answer.is_ok() && task.workflow_key.workflow_id == "source"
                {
                    let name = format!("{}/{}-{}", dir, task.workflow_key.run_id, std::process::id());
                    let cancel = transfer.request.cancel_request.as_ref().unwrap();
                    let body = format!("{} {} {} {}", task.task_id, transfer.request.external_initiated_event_id,
                        cancel.request_id, cancel.workflow_execution.as_ref().unwrap().run_id);
                    std::fs::write(format!("{name}.tmp"), body).unwrap();
                    std::fs::rename(format!("{name}.tmp"), &name).unwrap();
                    if std::path::Path::new(&dir).join("hold").exists() {
                        std::future::pending::<()>().await;
                    }
                }
                ''' + finish)

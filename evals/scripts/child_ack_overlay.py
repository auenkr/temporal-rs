"""Disposable paired control. Pin Go History writes and observe FIFO acknowledgements."""
import os


def install(root, tmp, replacements):
    assert os.environ['GITHUB_ACTIONS'] == 'true' and os.environ['CHILD_CRASH_CLEANUP'] == 'true'

    def overlay(path, source):
        dest = tmp / path.name
        dest.write_text(source)
        replacements[str(path)] = str(dest)

    client = root / 'go/client/matching/client_gen.go'
    source = client.read_text().replace('import (', 'import (\n "strings"', 1)
    start = source.index('func (c *clientImpl) doAddWorkflowTask(')
    pos = source.index('p = targetPartition', start)
    source = source[:pos] + '''
        if strings.HasPrefix(p.TaskQueue().Name(), "unpolled-") {
            n := 1
            if strings.HasPrefix(request.Execution.GetWorkflowId(), "probe-") && !strings.HasPrefix(p.TaskQueue().Name(), "unpolled-same-") {
                n = 2
            }
            targetPartition, estimatedTasksAllPartitions = p.TaskQueue().NormalPartition(n), 0
        }
        ''' + source[pos:]
    anchor = 'return client.AddWorkflowTask(ctx, request, opts...)'
    assert source.count(anchor) == 1
    if os.getenv('CHILD_ACK_FIRST') == 'true':
        source = source.replace('n = 2\n            }', 'n = 1\n            }')
    overlay(client, source.replace(anchor, '''
        result, addErr := client.AddWorkflowTask(ctx, request, opts...)
        if addErr == nil && strings.Contains(request.GetTaskQueue().GetName(), "unpolled-") {
            println("child-route", request.Execution.GetWorkflowId(), request.Execution.GetRunId(), request.GetTaskQueue().GetName())
        }
        return result, addErr'''))

    reader = root / 'go/service/matching/pri_task_reader.go'
    source = reader.read_text().replace('import (', 'import (\n "strings"', 1)
    anchor = 'tr.maybeGCLocked()'
    assert source.count(anchor) == 1
    if os.getenv('CHILD_ACK_FIRST') == 'true':
        gap = 'tr.setReadLevelAfterGap(batch.readLevel)'
        assert source.count(gap) == 1
        source = source.replace(gap, '''
            if batch.readLevel == 100000 && strings.Contains(tr.backlogMgr.db.queue.PersistenceName(), "unpolled-") {
                for i := 0; i < 300; i++ {
                    read, ack := tr.getLevels()
                    if read != 1 || ack >= 1 { break }
                    time.Sleep(10 * time.Millisecond)
                }
            }
            ''' + gap)
    overlay(reader, source.replace(anchor, anchor + '''
        if strings.Contains(task.event.Data.WorkflowId, "unpolled-") {
            println("child-ack", task.event.Data.RunId, tr.backlogMgr.db.queue.PersistenceName(), task.event.TaskId, numAcked, tr.ackLevel, tr.inGC)
        }'''))

    # Only the disposable Actions checkout is instrumented. Keep the decision before the log.
    reader = root / 'rust/crates/temporal-matching/src/backlog/fifo_reader.rs'
    source = reader.read_text()
    anchor = 'self.maybe_delete(&mut state);'
    assert source.count(anchor) == 1
    if os.getenv('CHILD_ACK_FIRST') == 'true':
        gap = 'self.skip_to(read_level);'
        assert source.count(gap) == 1
        source = source.replace(gap, '''
                if read_level == 100000 && self.core.db.queue().persistence_name().contains("unpolled-") {
                    for _ in 0..300 {
                        if self.levels() != (1, 0) { break; }
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                }
                ''' + gap)
    reader.write_text(source.replace(anchor, anchor + '''
        if let Some(data) = &task.info.data {
            if data.workflow_id.contains("unpolled-") {
                eprintln!("child-ack {} {} {} {} {} {}", data.run_id, self.core.db.queue().persistence_name(), task.info.task_id, passed, state.ack_level, state.is_deleting);
            }
        }'''))

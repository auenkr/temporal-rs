"""Observe existing Rust Matching calls only in an isolated Actions checkout."""
import os
from pathlib import Path

if os.environ.get('GITHUB_ACTIONS') != 'true' or os.environ.get('SCHEDULER_MATCHING_PAIR') != 'true':
    raise RuntimeError('requires the disposable scheduler Matching pair')


def patch(path, before, after):
    source = Path('rust/crates') / path
    text = source.read_text()
    if text.count(before) != 1:
        raise RuntimeError(f'unexpected source in {source}')
    source.write_text(text.replace(before, after))


link = 'temporal-rpc/src/client/link.rs'
patch(link, 'let Some(tls) = &self.tls else {', '''if address.ends_with(":7234") {
            eprintln!("matching-dial at={:?} target={} peer={:?}", std::time::SystemTime::now(), address, stream.peer_addr());
        }
        let Some(tls) = &self.tls else {''')
for phase in ['Ready(id)', 'Failing(error.into())']:
    anchor = f'link.phase.send_replace(Phase::{phase});'
    patch(link, anchor, anchor + '''
                if link.address.ends_with(":7234") {
                    eprintln!("matching-link at={:?} link={:p} target={} state=''' + phase.split('(')[0] + '''", std::time::SystemTime::now(), &*link, link.address);
                }''')
patch('temporal-matching/src/client/workflow.rs', '''let started = call(request, Some(deadline.map_or(end, |d| d.min(end))), |r| {
            self.0.record_workflow_task_started(r)
        })
        .await?
        .into_inner();''', '''let before = std::time::SystemTime::now();
        let reply = call(request, Some(deadline.map_or(end, |d| d.min(end))), |r| {
            self.0.record_workflow_task_started(r)
        }).await;
        eprintln!("target-record start={:?} end={:?} run={} event={} sync={} result={:?}",
            before, std::time::SystemTime::now(), data.run_id, data.scheduled_event_id,
            task.is_sync_match(), reply.as_ref().err().map(|s| (s.code(), s.message())));
        let started = reply?.into_inner();''')
if os.getenv('SCHEDULER_TARGET_START_FAULT') == 'true':
    workflow = 'temporal-matching/src/client/workflow.rs'
    patch(workflow, 'let before = std::time::SystemTime::now();', '''let logical_id = request.request_id.clone();
        let before = std::time::SystemTime::now();''')
    patch(workflow, 'let started = reply?.into_inner();', '''eprintln!("target-logical run={} request={} failed={} err={:?}",
            data.run_id, logical_id, reply.is_err(), reply.as_ref().err().map(|s| s.code()));
        let started = reply?.into_inner();''')

"""Apply the Worker-only canary to the disposable pinned producer."""
from stock_query_restart import edit, Path

import os

mode = os.environ['JOURNAL_CASE']
if mode not in ('clean', 'race', 'missing', 'client-first', 'worker-first'):
    raise ValueError(mode)
failures = int(mode not in ('clean', 'worker-first'))
launcher = 'cmd/canary-cluster/main.go'
(Path('producer/evals/cmd/canary-cluster/competitor.go')).write_bytes(
    Path(__file__).with_name('journal_competitor.go.inc').read_bytes())
if mode in ('client-first', 'worker-first'):
    edit(launcher, 'err = <-done\n\tif after := check("after")',
         'if err := contest(ctx, cmd.Args[1], dir); err != nil {return err}\nerr = <-done\n\tif after := check("after")')
else:
    edit(launcher, 'next := cluster.Rust', 'if err := contest(ctx, cmd.Args[1], dir); err != nil {return err}\nnext := cluster.Rust')
edit('cmd/sdk-canary/batch_cancel.go',
     'desc.CompleteOperationCount != int64(count) || desc.FailureOperationCount != 0',
     f'desc.CompleteOperationCount != int64(count)-{failures} || desc.FailureOperationCount != {failures}')
edit(launcher, '"BATCH_GATE_DIR="+dir, "BATCH_GATE_NS="+ns', '"EVAL_BATCH_JOURNAL="+ns, "EVAL_DISPATCH_ORDER="+os.Getenv("JOURNAL_CASE")')
edit(launcher, 'pid, err := c.CrashCanaryService("worker")', '''deadline := time.Now().Add(15*time.Second)
for {
    if time.Now().After(deadline) {return fmt.Errorf("missing PostgreSQL barrier")}
    probe := exec.CommandContext(ctx,"psql","-h","127.0.0.1","-U","temporal","-d","canary_gggr","-Atc","SELECT count(*) FROM barrier")
    probe.Env = append(os.Environ(),"PGPASSWORD=temporal")
    result, err := probe.Output()
    if err != nil {return err}
    if string(bytes.TrimSpace(result)) == "1" {break}
    time.Sleep(100*time.Millisecond)
}
pid, err := c.CrashCanaryService("worker")''')
sdk = 'cmd/sdk-canary/batch_query.go'
edit(sdk, 'if _, err := os.Stat(filepath.Join(dir, "held-4")); err != nil || resp.Count != 3 {', 'if resp.Count != 3 {')
source = (Path('producer/evals') / sdk).read_text()
start = source.index('if err := poll(', source.index('func stoppedLedger('))
edit(sdk, source[start:source.index('out := filepath.Join(dir, "outage")', start)], '')

crate = Path('rust/crates/temporal-worker')
manifest = crate / 'Cargo.toml'
manifest.write_text(manifest.read_text().replace('[dependencies]', '''[dependencies]
sqlx = { version = "0.8.6", default-features = false, features = ["runtime-tokio", "postgres"] }'''))
lock = Path('rust/Cargo.lock')
a, b = lock.read_text().split('name = "temporal-worker"\n')
lock.write_text(a + 'name = "temporal-worker"\n' + b.replace(' "serde_json",', ' "serde_json",\n "sqlx",', 1))
activity = crate / 'src/batcher/activity.rs'
module = activity.with_suffix('') / 'journal.rs'
module.parent.mkdir(exist_ok=True)
module.write_bytes(Path('rust/evals/batch_journal.rs').read_bytes())
text = activity.read_text()
for old, new in [
    ('use std::sync::Arc;', 'mod journal;\nuse std::sync::Arc;'),
    ('struct Selection {', 'struct Selection {\n    durable: bool,'),
    ('let selection = Selection {', '''let selection = Selection {
            durable: admin.is_none() && !query.is_empty() && input.request.as_ref().is_some_and(|req|
                journal::enabled(&namespace, &req.job_id) && matches!(req.operation.as_ref(),
                    Some(temporal_proto::temporal::api::workflowservice::v1::start_batch_operation_request::Operation::CancellationOperation(_)))),'''),
    ('let list = async {', '''let incoming = token.clone();
        if selection.durable {
            if let Some(page) = journal::lookup(context, selection, number, &token).await? {return Ok(page)}
        }
        let list = async {'''),
    ('Ok(Page::new(number, targets, next_token))', '''if selection.durable {journal::save(context, selection, number, incoming, &targets, &next_token).await?;}
        Ok(Page::new(number, targets, next_token))'''),
    ('struct Processor {', 'struct Processor {\n    job_run:String, attempt_no:i32, durable:bool,'),
    ('let processor = Arc::new(Processor {', '''let processor = Arc::new(Processor {
            job_run:context.info.workflow_execution.run_id.clone(), attempt_no:context.info.attempt, durable:selection.durable,'''),
    ('caller.apply(target).await', '''if self.durable {journal::reconcile(self,&caller,target).await} else {caller.apply(target).await}'''),
]:
    if text.count(old) != 1:
        raise ValueError(old)
    text = text.replace(old, new)
activity.write_text(text)

# Keep the pinned process, SDK, snapshot and outage checks. Replace only the
# Frontend trace and held-file observations with durable database evidence.
checker = 'scripts/check-batch-cancel.py'
text = (Path('producer/evals') / checker).read_text()
text = text[:text.index('    held = ')] + '\n\n' + text[text.index('def membership_proof'):]
text = text[:text.index('    saved = set(rows')] + '\n\n' + text[text.index('def handoff'):]
text = text[:text.index('    if explicit:\n        require(not any')] + '''    expected = {f'{ns}-{t}/{data["runs.json"][t]}' for t in targets}
    aligned_ledger(data, ns, [], expected)
    membership_proof(data, ns, expected, [], 0)
    data['second'] = identity(new)


''' + text[text.index('def check(data'):]
text = text.replace("        if not explicit:\n            data['before_fetch'] = verify_pages(arm, ns, query, ids, data)", '')
text = text[:text.index('root = Path(sys.argv[1])')]
text = text.replace("int(job['completeOperationCount']) == count and int(job.get('failureOperationCount', 0)) == 0",
                    f"int(job['completeOperationCount']) == count - {failures} and int(job.get('failureOperationCount', 0)) == {failures}")
text = text.replace("require(cancels[0]['identity'] == job['identity'] and cancels[0]['cause'] == job['reason'], 'cancel source')",
                    """source = ('outage-client', 'competing cancellation') if run == foreign else (job['identity'], job['reason'])
            require((cancels[0]['identity'], cancels[0]['cause']) == source, 'cancel source')""")
(Path('producer/evals') / checker).write_text(text + Path(__file__).with_name('journal_checks.py').read_text())

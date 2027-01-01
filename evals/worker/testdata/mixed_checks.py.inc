root = Path(sys.argv[1])
scenario = os.environ['MIXED_CASE']
arm = 'gggg' if scenario == 'go-source' else 'gggr'
data = sdk['read'](root / arm)
hostname = (root / 'hostname.txt').read_text().strip()
handoff(data, arm, hostname)
ns = data['before.json']['worker']['namespace']
ids = data['runs.json']
job_run = ids['cancel-job']
requested = set(data['requested.json'])
pages, intents, barrier, denied, trace = [json.loads(line) if line else None for line in (root / 'journal.txt').read_text().splitlines()]
require(not denied and not trace, 'unexpected journal decisions')
for name in targets + controls:
    run = ids[name]
    events = data[run+'.json']['events']
    calls = [e['workflowExecutionCancelRequestedEventAttributes'] for e in events if 'workflowExecutionCancelRequestedEventAttributes' in e]
    affected = f'{ns}-{name}/{run}' in requested if arm == 'gggg' else name in targets
    require(len(calls) == int(affected), 'duplicate or missing cancellation')
    if affected:
        require(calls[0]['identity'] == 'batch-canceler' and calls[0]['cause'] == 'scoped cancellation', 'wrong caller')
        require(events[-1]['eventType'] == 'EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED', 'not canceled')
    elif arm == 'gggg':
        require(not any(e['eventType'].startswith('EVENT_TYPE_WORKFLOW_EXECUTION_') and e['eventType'] != 'EVENT_TYPE_WORKFLOW_EXECUTION_STARTED' for e in events), 'unselected closure')
job = data[job_run+'.json']['events']
started, = [e['activityTaskStartedEventAttributes'] for e in job if 'activityTaskStartedEventAttributes' in e]
require(started['identity'] == data['second'] and started['attempt'] == 2, 'replacement attempt')
if arm == 'gggg':
    require(data['batch.json']['state'] == 'BATCH_OPERATION_STATE_FAILED', 'public failure')
    require(not pages and not intents and not barrier, 'unexpected first-dispatch evidence')
    failed, = [e['activityTaskFailedEventAttributes']['failure'] for e in job if 'activityTaskFailedEventAttributes' in e]
    require(failed['applicationFailureInfo']['type'] == 'BatchJournalError' and
            failed['message'] == 'missing or mismatched first-dispatch page' and
            job[-1]['eventType'] == 'EVENT_TYPE_WORKFLOW_EXECUTION_FAILED', 'missing evidence did not fail closed')
    print('Go to Rust unsupported, saved=2 visible=3 attempt=2 no first-dispatch page, zero additional cancellations, ten open including both controls')
else:
    foreign = None
    checkpoint = data['stopped.json']
    page = checkpoint['CurrentPage']
    require(pages[page-1]['outgoing'] == pages[page]['incoming'] == base64.b64decode(checkpoint['PageToken']).hex(), 'cursor mismatch')
    members = [pair for p in pages for pair in p['members']]
    require({w+'/'+r for w,r in members[:3]} == requested and len(intents) == 3, 'source membership')
    require(all(p['job_run'] == job_run and p['attempt'] == 1 and not p['replayed'] for p in pages), 'Go cannot consume journal')
    for workflow, target in members[:3]:
        row, = [i for i in intents if i['target'] == target]
        expected = str(uuid.uuid5(uuid.UUID(int=0), f'{ns}-cancel-job:cancel:{workflow}:{target}'))
        require(row['job_run'] == job_run and row['confirmed'] and row['winner'] == row['request'] == expected, 'source intent')
    result = data['batch.json']
    print(scenario, 'saved=', checkpoint['SuccessCount'], 'visible=3 confirmed=3 attempt=2 exact cancellation histories=11 exclusions=2 reported=', result['completeOperationCount'], 'total=', result['totalOperationCount'], flush=True)
    check(data, arm, hostname)

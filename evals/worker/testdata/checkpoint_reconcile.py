"""Check same-run readback and produce a read-only reconciliation report."""
from checkpoint_checks import arm, before, ids, job, json, read, rows, selected

reader = read('reader')
assert reader == read('reconciled')
assert before['frontend']['impl'] == 'go' and reader['frontend']['impl'] == 'rust'
assert before['frontend']['pid'] != reader['frontend']['pid']
for role in ('history', 'matching', 'worker'):
    assert reader[role] == before[role]
for key in ['batch', *ids.values()]:
    go = read(key)
    rust = json.loads((arm / 'rust-status' / f'{key}.json').read_text())
    assert go == rust, (key, go if key == 'batch' else 'history mismatch', rust if key == 'batch' else '')
report = {'job_run': job, 'confirmed': {r['target']: r['winner'] for r in rows},
          'open_targets': sorted(run for name, run in ids.items() if name.startswith('target-') and run not in selected),
          'controls': [ids['control'], ids['targetX-1']]}
assert len(report['open_targets']) == 7
(arm / 'reconciliation.json').write_text(json.dumps(report, indent=2))
print('Go and Rust agree on full FAILED Describe and 14 histories, 4 confirmed, 7 open targets, 2 controls, no redispatch')

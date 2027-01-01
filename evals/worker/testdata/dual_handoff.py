"""Fault injection for the disposable second PostgreSQL instance only."""
import json
import os
from pathlib import Path
import subprocess as sp

order = os.environ['RESTORE_ORDER']
assert order in ('claims-first', 'journal-first')
tmp = Path(os.environ['RUNNER_TEMP'])
data = tmp / 'journal-pg'
url = os.environ['TEMPORAL_WORKER_BATCH_JOURNAL_URL']
assert os.environ['GITHUB_ACTIONS'] == 'true' and os.environ['JOURNAL_DATA'] == str(data)
assert url == 'postgres://temporal:temporal@127.0.0.1:55440/postgres'


def snapshot():
    return sp.check_output(['psql', '-XAt', '-v', 'ON_ERROR_STOP=1', url, '-c', '''
        SELECT row_to_json(s) FROM batch_journal.selection s ORDER BY job_run,page;
        SELECT row_to_json(i) FROM batch_journal.intent i ORDER BY job_run,target;
        SELECT row_to_json(d) FROM batch_journal.denied d ORDER BY job_run,target;
    '''])


def stop():
    saved = snapshot()
    sp.run(['pg_ctl', '-D', data, '-m', 'fast', '-w', 'stop'], check=True)
    return saved


def restore(saved):
    sp.run(['pg_ctl', '-D', data, '-l', tmp / 'journal.log', '-w', '-o',
            f'-h 127.0.0.1 -p 55440 -k {tmp}', 'start'], check=True)
    assert snapshot() == saved
    print('journal restored unchanged', flush=True)


def refuse(plan, offline):
    value = json.loads(plan.read_text())
    if not offline:
        value['admission_fenced'] = False
    result = sp.run([os.environ['HANDOFF']], input=json.dumps(value), text=True,
                    capture_output=True, timeout=5)
    errors = ('Connection refused', 'handoff timeout') if offline else ('missing external admission fence',)
    assert result.returncode == 1 and not result.stdout and any(e in result.stderr for e in errors), result
    print('journal unavailable' if offline else 'journal online, admission fence missing', flush=True)

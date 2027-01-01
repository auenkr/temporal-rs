"""Compare isolated History owners using the same pending rows and one ES store each."""
import gzip
import http.client
import http.server
import json
import os
from pathlib import Path
import subprocess
import threading
import time

if os.environ.get('GITHUB_ACTIONS') != 'true':
    raise SystemExit('disposable runner only')

results = Path(os.environ['NODE_RESULTS'])
tmp = Path(os.environ['RUNNER_TEMP'])
items = []


class Recorder(http.server.BaseHTTPRequestHandler):
    """Loopback-only pass-through. Record returned bulk items without changing requests."""
    def forward(self):
        if self.headers.get('Transfer-Encoding') == 'chunked':
            chunks = []
            while True:
                size = int(self.rfile.readline().split(b';')[0], 16)
                if not size:
                    self.rfile.readline()
                    break
                chunks.append(self.rfile.read(size))
                self.rfile.read(2)
            body = b''.join(chunks)
        else:
            body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        omit = {'connection', 'transfer-encoding', 'content-length', 'host'}
        headers = {k: v for k, v in self.headers.items() if k.lower() not in omit}
        conn = http.client.HTTPConnection('127.0.0.1', 19200, timeout=15)
        try:
            conn.request(self.command, self.path, body, headers)
            res = conn.getresponse()
            payload = res.read()
            if '_bulk' in self.path:
                decoded = gzip.decompress(payload) if res.getheader('Content-Encoding') == 'gzip' else payload
                for op in json.loads(decoded)['items']:
                    item = next(iter(op.values()))
                    items.append((item['_id'], item['status'], item.get('error', {}).get('type')))
            self.send_response(res.status)
            for name, value in res.getheaders():
                if name.lower() not in omit:
                    self.send_header(name, value)
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        finally:
            conn.close()

    do_HEAD = do_GET = do_POST = do_PUT = forward


def sql(db, statement):
    return subprocess.check_output(['psql', '-XAt', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1',
                                    '-U', 'postgres', '-d', db, '-c', statement],
                                   env=dict(os.environ, PGPASSWORD='disposable'), text=True).strip()


def clone(source, name):
    sql('postgres', f'CREATE DATABASE {name} TEMPLATE {source}')
    sql(name, f"UPDATE schema_version SET db_name='{name}'")


def es(path, body=None):
    conn = http.client.HTTPConnection('127.0.0.1', 19200, timeout=15)
    try:
        conn.request('GET' if body is None else 'PUT', path, None if body is None else json.dumps(body),
                     {'Content-Type': 'application/json'})
        response = conn.getresponse()
        data = json.loads(response.read())
        assert response.status == 200, data
        return data
    finally:
        conn.close()


def mapping(repaired):
    return {'properties': {'WorkflowId': {'type': 'keyword', 'fields': {
        'numeric': {'type': 'long', 'ignore_malformed': repaired}}}}}


def state(db):
    return tuple(map(int, sql(db, """SELECT range_id,
      (SELECT count(*) FROM visibility_tasks),
      (SELECT count(*) FROM queue_messages WHERE left(queue_name,2)='4_')
      FROM shards WHERE shard_id=1""").split('|')))


def go_owner(db, index, phase, log, previous, expected):
    dynamic = tmp / 'single-dynamic.yaml'
    settings = {'history.shardFirstUpdateInterval': '0s', 'history.shardUpdateMinInterval': '0s',
                'history.visibilityProcessorUpdateAckInterval': '100ms',
                'worker.ESProcessorFlushInterval': '250ms', 'worker.ESProcessorBulkActions': 2}
    if db.endswith('_dlq'):
        settings['history.TaskDLQUnexpectedErrorAttempts'] = 2
    dynamic.write_text(json.dumps({key: [{'value': value}] for key, value in settings.items()}))
    config = tmp / 'single.yaml'
    template = Path('go/config/development-postgres-es.yaml').read_text().split('\narchival:')[0]
    template = (template.replace('numHistoryShards: 4', 'numHistoryShards: 1')
                .replace('databaseName: "temporal"', f'databaseName: "{db}"')
                .replace('user: "temporal"', 'user: "postgres"')
                .replace('password: "temporal"', 'password: "disposable"')
                .replace('127.0.0.1:9200', '127.0.0.1:19201').replace('"v7"', '"v8"')
                .replace('temporal_visibility_v1_dev', index))
    config.write_text(template + f'\ndynamicConfigClient:\n  filepath: "{dynamic}"\n  pollInterval: "10s"\n')
    proc = subprocess.Popen([tmp / 'visibility-go-server', '--config-file', config, '--allow-no-auth',
                             'start', '--service', 'history'], stdout=log, stderr=subprocess.STDOUT)
    try:
        deadline = time.monotonic() + 75
        while time.monotonic() < deadline:
            assert proc.poll() is None, f'Go History exited, see {log.name}'
            owner, pending, dlq = state(db)
            if owner > previous and (pending, dlq) == expected and (phase != 'reject' or len(items) >= 3):
                # Allow further queue scans, including after a settled restart.
                time.sleep(1.5)
                break
            time.sleep(.25)
        else:
            raise AssertionError((phase, state(db), items, log.name))
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(45)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
    assert proc.returncode == 0, (proc.returncode, log.name)


def run(language, index, phase, expected):
    db = 'single_' + language + ('_dlq' if phase.startswith('dlq') else '')
    before = state(db)[0]
    items.clear()
    with (results / f'single-{language}-{phase}.log').open('w') as log:
        if language == 'go':
            go_owner(db, index, phase, log, before, expected)
        else:
            env = dict(os.environ, SINGLE_HISTORY='1', RUST_MIN_STACK='16777216')
            if phase == 'reject':
                env['MAPPING_REJECT'] = '1'
            if phase.startswith('dlq'):
                env['MAPPING_DLQ'] = '1'
            test = 'settled' if phase.endswith('settled') else 'recover'
            subprocess.run(['cargo', 'test', '--locked', '-p', 'temporal-server', '--test', 'startup',
                            'elasticsearch_service::' + test, '--', '--exact', '--nocapture'],
                           cwd='rust', env=env, stdout=log, stderr=subprocess.STDOUT, timeout=100, check=True)
    owner, pending, dlq = state(db)
    print(language, phase, before, owner, pending, dlq, items)
    assert owner > before and (pending, dlq) == expected
    if phase.endswith('settled'):
        assert not items
    elif phase == 'repair':
        assert items == [(bad, 201, None)]
    else:
        peer = (good, 201, None)
        rejected = (bad, 400, 'mapper_parsing_exception')
        assert items.count(peer) == int(phase == 'reject')
        assert all(item in (peer, rejected) for item in items)
        assert items.count(rejected) >= 2
        if phase == 'dlq':
            assert items.count(rejected) == 2
        else:
            assert sql(db, 'SELECT task_id FROM visibility_tasks') == bad_version
    return phase, pending, dlq


def compare(language):
    db = 'single_' + language
    index = 'temporal_visibility_v1_eval_' + db
    clone('history_eval', db)
    # The source host never joins either disposable single-store ring.
    sql(db, 'TRUNCATE cluster_membership')
    es('/' + index, {'mappings': mapping(False)})
    trace = [run(language, index, 'reject', (1, 0))]
    peer = es(f'/{index}/_doc/{good}')
    assert str(peer['_version']) == good_version
    clone(db, db + '_dlq')
    trace.append(run(language, index, 'dlq', (0, 1)))
    trace.append(run(language, index, 'dlq-settled', (0, 1)))
    es('/' + index + '/_mapping', mapping(True))
    trace.append(run(language, index, 'repair', (0, 0)))
    trace.append(run(language, index, 'settled', (0, 0)))
    assert es(f'/{index}/_doc/{good}') == peer
    assert str(es(f'/{index}/_doc/{bad}')['_version']) == bad_version
    return trace


good_version, bad_version = (results / 'pending.ids').read_text().splitlines()
good, bad = sql('visibility_eval', "SELECT workflow_id || '~' || trim(run_id) FROM executions_visibility ORDER BY _version").splitlines()
with http.server.ThreadingHTTPServer(('127.0.0.1', 19201), Recorder) as recorder:
    threading.Thread(target=recorder.serve_forever, daemon=True).start()
    try:
        go = compare('go')
        rust = compare('rust')
        assert go == rust
        print('Single-store History restart parity', go)
    finally:
        recorder.shutdown()

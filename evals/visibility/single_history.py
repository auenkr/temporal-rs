"""Compare isolated History owners using the same pending rows and one ES store each."""
from contextlib import ExitStack, contextmanager, nullcontext
import base64
import gzip
import http.client
import http.server
import json
import os
import select
from pathlib import Path
import ssl
import subprocess
import threading
import time
import traceback

if os.environ.get('GITHUB_ACTIONS') != 'true':
    raise SystemExit('disposable runner only')

results = Path(os.environ['NODE_RESULTS'])
tmp = Path(os.environ['RUNNER_TEMP'])
items = []
routes = {}
mirror = False


class Hold:
    """Keeps the bulk requests to one store until it is released, then forwards or rejects them.

    Later requests are forwarded, or rejected as well if `always` is set."""
    def __init__(self, reject=False, always=False):
        self.reject = reject
        self.always = always
        self.arrived = threading.Event()
        self.released = threading.Event()
        self.rejected = []


class Cut:
    """Closes the connections of the bulk requests to one store until it is restored.

    The store never sees them, or applies them if `deliver` is set and only the response is lost.
    With a `status` they are answered instead. `match` selects them by their actions, by default all."""
    def __init__(self, deliver=False, status=None, match=lambda actions: True):
        self.deliver = deliver
        self.status = status
        self.match = match
        self.count = 0
        # The actions and the plain size of each of them.
        self.bulks = []
        self.restored = threading.Event()
        # A request that would have been cut reached the store.
        self.passed = threading.Event()


def bulk_actions(body):
    """The operation and target of every action in a bulk request."""
    actions = []
    lines = iter(body.splitlines())
    for line in lines:
        if line.strip():
            (operation, target), = json.loads(line).items()
            actions.append((operation, target))
            if operation != 'delete':
                next(lines)
    return actions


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
        port = self.server.server_port
        route = routes.get(port)
        operation = self.path.split('?')[0].split('/')[-1]
        if route and operation in ('_search', '_count'):
            if route['target'] == operation and not route['down']:
                route['down'] = port
            if port == route['down']:
                route['events'].append((operation, port, 'disconnect'))
                self.close_connection = True
                return
        if route and operation == '_search' and port == route.get('stall'):
            # Hold this read until its client gives up, for at most 33 s.
            route['stall'] = None
            start = time.monotonic()
            gone = bool(self.connection.pending() or select.select([self.connection], [], [], 33)[0])
            route['held'] = (gone, time.monotonic() - start)
            if gone:
                self.close_connection = True
                return
        hold = (route or {}).get('holds', {}).get(port) if operation == '_bulk' else None
        matched = False
        if isinstance(hold, Cut):
            plain = gzip.decompress(body) if self.headers.get('Content-Encoding') == 'gzip' else body
            actions = bulk_actions(plain)
            matched = hold.match(actions)
        cut = matched and not hold.restored.is_set()
        if cut:
            hold.bulks.append((actions, len(plain)))
            hold.count += 1
            if hold.status:
                payload = json.dumps({'error': {'type': 'fixture', 'reason': 'by the fixture'}, 'status': hold.status}).encode()
                self.send_response(hold.status)
                self.send_header('Content-Type', 'application/json')
                self.send_header('X-Elastic-Product', 'Elasticsearch')
                self.send_header('Content-Length', str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return
            if not hold.deliver:
                self.close_connection = True
                return
        if isinstance(hold, Hold):
            # Shorter than the 30 s that both servers wait for an acknowledgement.
            late = hold.released.is_set()
            hold.arrived.set()
            assert hold.released.wait(25), 'held bulk request was not released'
            if hold.always or (hold.reject and not late):
                plain = gzip.decompress(body) if self.headers.get('Content-Encoding') == 'gzip' else body
                actions = bulk_actions(plain)
                hold.rejected += [target['_id'] for _, target in actions]
                error = {'type': 'mapper_parsing_exception', 'reason': 'rejected by the fixture'}
                payload = json.dumps({'took': 1, 'errors': True, 'items': [
                    {name: {'_index': target['_index'], '_id': target['_id'], 'status': 400, 'error': error}}
                    for name, target in actions]}).encode()
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('X-Elastic-Product', 'Elasticsearch')
                self.send_header('Content-Length', str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return
        omit = {'connection', 'transfer-encoding', 'content-length', 'host'}
        headers = {k: v for k, v in self.headers.items() if k.lower() not in omit}
        if mirror and operation == '_bulk':
            other = http.client.HTTPConnection('127.0.0.1', 19202, timeout=15)
            try:
                other.request(self.command, self.path, body, headers)
                copy = other.getresponse()
                data = copy.read()
                if copy.getheader('Content-Encoding') == 'gzip':
                    data = gzip.decompress(data)
                assert copy.status == 200 and not json.loads(data)['errors'], data
            finally:
                other.close()
        backend = 19202 if route and port % 2 and (route.get('dual') or operation in ('_search', '_count')) else 19200
        conn = http.client.HTTPConnection('127.0.0.1', backend, timeout=15)
        try:
            conn.request(self.command, self.path, body, headers)
            res = conn.getresponse()
            payload = res.read()
            if route and operation in ('_search', '_count'):
                route['events'].append((operation, port, res.status))
                if route.get('dual'):
                    route.setdefault('paths', []).append((port, self.path.split('?')[0]))
            if '_bulk' in self.path:
                decoded = gzip.decompress(payload) if res.getheader('Content-Encoding') == 'gzip' else payload
                for op in json.loads(decoded)['items']:
                    item = next(iter(op.values()))
                    items.append((item['_id'], item['status'], item.get('error', {}).get('type')))
            if cut:
                self.close_connection = True
                return
            self.send_response(res.status)
            for name, value in res.getheaders():
                if name.lower() not in omit:
                    self.send_header(name, value)
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            if matched:
                hold.passed.set()
        finally:
            conn.close()

    do_HEAD = do_GET = do_POST = do_PUT = forward


def endpoints(template, first):
    # The single URL must be ignored when the list is present.
    template = template.replace('        url:\n', f'''        tls:
          enabled: true
          enableHostVerification: true
          serverName: "visibility.test"
          certFile: "{tmp / 'client.pem'}"
          keyFile: "{tmp / 'client.key'}"
          caFile: "{tmp / 'ca.pem'}"
        urls:
          - scheme: "https"
            host: "127.0.0.1:{first}"
          - scheme: "https"
            host: "127.0.0.2:{first+1}"
        url:
''').replace('127.0.0.1:19201', '127.0.0.1:19299')
    if '_live_remove_' in template:
        for kind, file in [('cert', 'client.pem'), ('key', 'client.key'), ('ca', 'ca.pem')]:
            encoded = base64.b64encode((tmp / file).read_bytes()).decode()
            template = template.replace(f'{kind}File: "{tmp / file}"', f'{kind}Data: "{encoded}"')
    return template


class TLSRoute(http.server.ThreadingHTTPServer):
    def get_request(self):
        sock, addr = super().get_request()
        route = routes[self.server_port]
        try:
            secure = route['context'].wrap_socket(sock, server_side=True)
            assert secure.getpeercert(binary_form=True) == route['client']
            return secure, addr
        except ssl.SSLError as error:
            route['rejected'].append(str(error))
            sock.close()
            raise


def identity(name):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_verify_locations(cafile=tmp / 'ca.pem')
    context.load_cert_chain(tmp / f'{name}.pem', tmp / f'{name}.key')
    return context


@contextmanager
def frontend_routes(index=None):
    global mirror
    with ExitStack() as stack:
        for first in (19210, 19212, 19214):
            client = ssl.PEM_cert_to_DER_cert((tmp / 'client.pem').read_text())
            route = dict(client=client, target=None, down=None, events=[], context=identity('trusted'), rejected=[])
            for port in (first, first+1):
                routes[port] = route
                host = '127.0.0.2' if port % 2 else '127.0.0.1'
                server = stack.enter_context(TLSRoute((host, port), Recorder))
                threading.Thread(target=server.serve_forever, daemon=True).start()
                stack.callback(server.shutdown)
        if index:
            es('/' + index, {'mappings': mapping(True)}, port=19202)
            mirror = True
        try:
            yield
        finally:
            mirror = False


def verify_failover(language, first, operation):
    route = routes[first]
    events = route['events']
    print('Frontend failover', language, operation, events)
    assert {port for _, port, status in events if status == 200} == {first, first+1}
    cut = events.index((operation, route['down'], 'disconnect'))
    assert events[cut+1] == (operation, 2*first+1-route['down'], 200)
    return [(op, port-first, status) for op, port, status in events]


def sql(db, statement):
    return subprocess.check_output(['psql', '-XAt', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1',
                                    '-U', 'postgres', '-d', db, '-c', statement],
                                   env=dict(os.environ, PGPASSWORD='disposable'), text=True).strip()


def clone(source, name):
    sql('postgres', f'CREATE DATABASE {name} TEMPLATE {source}')
    sql(name, f"UPDATE schema_version SET db_name='{name}'")


def es(path, body=None, missing=False, port=19200):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=15)
    try:
        conn.request('GET' if body is None else 'PUT', path, None if body is None else json.dumps(body),
                     {'Content-Type': 'application/json'})
        response = conn.getresponse()
        data = json.loads(response.read())
        assert response.status == (404 if missing else 200), data
        return data
    finally:
        conn.close()


def mapping(repaired):
    return {'properties': {'WorkflowId': {'type': 'keyword', 'fields': {
        'numeric': {'type': 'long', 'ignore_malformed': repaired}}}}}


def state(db):
    owner, pending, metadata, last = sql(db, """SELECT range_id,
      (SELECT count(*) FROM visibility_tasks),
      (SELECT encode(metadata_payload,'hex') FROM queues WHERE left(queue_name,2)='4_'),
      (SELECT max(message_id) FROM queue_messages WHERE left(queue_name,2)='4_')
      FROM shards WHERE shard_id=1""").split('|')
    depth = 0
    if last:
        if db.startswith("partial_") and last != "0":
            assert last == "1", (db, last)
        depth = int(subprocess.check_output([tmp / 'visibility-redrive', 'depth', metadata, last]))
    return int(owner), int(pending), depth


def go_config(db, index, phase):
    dynamic = tmp / 'single-dynamic.yaml'
    settings = {'history.shardFirstUpdateInterval': '0s', 'history.shardUpdateMinInterval': '0s',
                'history.visibilityProcessorUpdateAckInterval': '100ms',
                'worker.ESProcessorFlushInterval': '250ms', 'worker.ESProcessorBulkActions': 2}
    if db.endswith('_dlq') or phase == 'dlq':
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
    return config


@contextmanager
def services(config, log, *names, gate=None, rust=False):
    args = [arg for name in names for arg in ('--service', name)]
    binary = 'visibility-companions' if gate else 'visibility-go-server'
    env = dict(os.environ, VISIBILITY_GATE=str(gate)) if gate else None
    if gate and gate.name.startswith('partial_active_delete_'):
        env['BEFORE_DELETE'] = '1'
    if gate and gate.name.startswith('partial_active_delete_lost_'):
        env['LOSE_ADD'] = '1'
    executable = Path("rust/target/debug/temporal-server") if rust else tmp / binary
    proc = subprocess.Popen([executable, '--config-file', config, '--allow-no-auth',
                             'start', *args], env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        yield proc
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


def merge_env(db, phase):
    env = dict(ADMIN_MERGE='1' if db.startswith(('admin_', 'partial_')) else '0')
    if db.startswith('partial_'):
        env.update(PARTIAL_PATH=str(results / db), PARTIAL_TASKS=json.dumps(failures),
                   PARTIAL_START='0' if phase == 'redrive' else '1')
    if db.startswith('partial_active_'):
        env['ACTIVE_JOB'] = '1'
    if db.startswith('partial_active_delete_'):
        env['BEFORE_DELETE'] = '1'
    if db.startswith('partial_active_delete_lost_'):
        env['LOSE_ADD'] = '1'
    if db.startswith('partial_active_delete_lost_live_'):
        env['LIVE_UPSERT'] = '1'
    if db.startswith(('partial_active_delete_lost_close_', 'partial_active_delete_lost_live_')):
        env['UPDATE_INDEX'] = 'temporal_visibility_v1_eval_' + db
    if db.startswith('partial_active_delete_lost_live_remove_'):
        env['REMOVE_FIELD'] = '1'
    return env


def binary_owner(db, index, phase, log, previous, expected, language):
    config = go_config(db, index, phase)
    admin = phase in ('redrive', 'remaining') and db.startswith(('admin_', 'partial_'))
    if db.startswith('partial_active_delete_lost_live_remove_') and phase == 'remaining':
        config.write_text(endpoints(config.read_text(), 19214))
    with services(config, log, 'history', rust=language == 'rust') as proc:
        redriven = False
        deadline = time.monotonic() + 125
        while time.monotonic() < deadline:
            assert proc.poll() is None, f'{language} History exited, see {log.name}'
            owner, pending, dlq = state(db)
            if phase in ('redrive', 'remaining') and owner > previous and not redriven:
                initial_depth = 2 if db.startswith('partial_active_delete_') else expected[1] + 1
                assert dlq == initial_depth and not (fixture_items() if admin else items)
                assert admin or pending == 0
                subprocess.run([tmp / 'visibility-redrive', bad_version, bad.split('~')[1]],
                               stdout=log, stderr=subprocess.STDOUT, check=True, timeout=100,
                               env=dict(os.environ, **merge_env(db, phase)))
                redriven = True
                continue
            if redriven and not fixture_items():
                time.sleep(.1)
                continue
            if owner > previous and (pending, dlq) == expected and (phase != 'reject' or len(items) >= 3):
                # Allow further queue scans, including after a settled restart.
                time.sleep(1.5)
                break
            time.sleep(.25)
        else:
            raise AssertionError((phase, state(db), items, log.name))


def fixture_items():
    return [item for item in items if item[0] in (good, bad, neighbor, *failures)]


def run(language, index, phase, expected, handoff=None):
    db = handoff or 'single_' + language + ('_dlq' if phase.startswith('dlq') else '')
    before = state(db)[0]
    items.clear()
    label = f'{handoff}-{language}' if handoff else f'single-{language}'
    with (results / f'{label}-{phase}.log').open('w') as log:
        if language == 'go' or (phase == 'remaining' and db.startswith('partial_active_delete_lost_live_remove_')):
            binary_owner(db, index, phase, log, before, expected, language)
        else:
            env = dict(os.environ, SINGLE_HISTORY='1', RUST_MIN_STACK='16777216')
            if handoff:
                env['HANDOFF_DB'] = handoff
            if phase in ('redrive', 'remaining'):
                env.update(REDRIVE_TASK=bad_version, REDRIVE_RUN=bad.split('~')[1])
            if phase == 'reject':
                env['MAPPING_REJECT'] = '1'
            if phase.startswith('dlq'):
                env['MAPPING_DLQ'] = '1'
            test = 'settled' if phase.endswith('settled') else 'recover'
            if phase in ('redrive', 'remaining') and db.startswith(('admin_', 'partial_')):
                env.update(merge_env(db, phase))
            subprocess.run(['cargo', 'test', '--locked', '-p', 'temporal-server', '--test', 'startup',
                            'elasticsearch_service::' + test, '--', '--exact', '--nocapture'],
                           cwd='rust', env=env, stdout=log, stderr=subprocess.STDOUT, timeout=175, check=True)
    owner, pending, dlq = state(db)
    print(label, phase, before, owner, pending, dlq, items)
    if db.startswith('admin_') and phase in ('redrive', 'settled'):
        items[:] = fixture_items()
    assert owner > before and (pending, dlq) == expected
    if db.startswith('partial_'):
        if phase == 'dlq':
            assert items.count((neighbor, 201, None)) == 1 and len(items) == 5
            for doc in failures:
                assert items.count((doc, 400, 'mapper_parsing_exception')) == 2
        elif phase == 'settled':
            assert not fixture_items()
        else:
            order = json.loads((results / f'{db}.json').read_text())
            assert set(order) == set(failures)
            expected_items = [(order[int(phase == 'remaining')], 201, None)]
            if db.startswith('partial_active_delete_lost_') and phase == 'remaining':
                expected_items.append((order[0], 200, None))
                if db.startswith('partial_active_delete_lost_live_'):
                    expected_items.append((order[0], 200, None))
                if db.startswith('partial_active_delete_lost_live_remove_'):
                    expected_items.append((order[0], 200, None))
            assert sorted(fixture_items()) == sorted(expected_items), fixture_items()
        return phase, pending, dlq
    if phase.endswith('settled'):
        assert not items
    elif phase in ('repair', 'redrive'):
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


def replace_owner(first, second, prefix='handoff'):
    # One clone before the first owner. No restore, membership reset, or database
    # edits between processes. run() waits for a successful exit on every path.
    db = f'{prefix}_{first}_{second}'
    index = 'temporal_visibility_v1_eval_' + db
    clone('history_eval', db)
    sql(db, 'TRUNCATE cluster_membership')
    es('/' + index, {'mappings': mapping(False)})
    trace = [run(first, index, 'reject', (1, 0), db)]
    peer = es(f'/{index}/_doc/{good}')
    assert str(peer['_version']) == good_version
    trace.append(run(second, index, 'dlq', (0, 1), db))
    trace.append(run(first, index, 'dlq-settled', (0, 1), db))
    es('/' + index + '/_mapping', mapping(True))
    with active_companions(db, index) if prefix == 'admin' else nullcontext():
        trace.append(run(first, index, 'redrive', (0, 0), db))
        repaired = es(f'/{index}/_doc/{bad}')
        assert repaired['_version'] > int(bad_version)
        assert repaired['_source']['VisibilityTaskKey'] == f"1~{repaired['_version']}"
        trace.append(run(second, index, 'settled', (0, 0), db))
    assert es(f'/{index}/_doc/{good}') == peer
    assert es(f'/{index}/_doc/{bad}') == repaired
    return trace


@contextmanager
def rust_frontend(db, index):
    # Use the production binary, namespace registry, public interceptors and
    # PostgreSQL cluster metadata. Only the process's own listener ports differ.
    config = tmp / 'rust-frontend.yaml'
    template = endpoints(go_config(db, index, 'remaining').read_text(), 19212)
    config.write_text(template.replace('grpcPort: 7233', 'grpcPort: 17233')
                      .replace('membershipPort: 6933', 'membershipPort: 16933')
                      .replace('httpPort: 7243', 'httpPort: 17243')
                      .replace('port: 7936', 'port: 17936')
                      .replace('127.0.0.1:8000', '127.0.0.1:18000')
                      .replace('127.0.0.1:19201', '127.0.0.1:19200'))
    with (results / f'{db}-rust-frontend.log').open('w') as log:
        proc = subprocess.Popen(['rust/target/debug/temporal-server', '--config-file', config,
                                 '--allow-no-auth', 'start', '--service', 'frontend'],
                                stdout=log, stderr=subprocess.STDOUT)
        try:
            subprocess.run([tmp / 'visibility-redrive', 'ready'], check=True, timeout=50)
            assert proc.poll() is None, log.name
            yield
            assert proc.poll() is None, log.name
        finally:
            if proc.poll() is None:
                proc.terminate()
            assert proc.wait(60) == 0, log.name


@contextmanager
def active_companions(db, index):
    # Keep the worker and its activity alive on separate diagnostics ports.
    config = tmp / 'companions.yaml'
    template = go_config(db, index, 'redrive').read_text()
    if db.startswith('partial_active_delete_lost_live_remove_'):
        template = endpoints(template, 19210)
    config.write_text(template.replace('7936', '7937').replace('127.0.0.1:8000', '127.0.0.1:8001'))
    with (results / f'{db}-companions.log').open('w') as log:
        gate = results / db if db.startswith('partial_active_') else None
        with services(config, log, 'matching', 'frontend', 'worker', gate=gate) as proc:
            yield
            assert proc.poll() is None


def dual_config(db, indexes, inline=False):
    config = go_config(db, indexes[0], 'dual')
    template = endpoints(config.read_text(), 19214).replace('pollInterval: "10s"', 'pollInterval: "5s"')
    template = template.replace('          - scheme: "https"\n            host: "127.0.0.2:19215"\n', '')
    if inline:
        template = template.replace('# secondary_visibility: temporal_visibility_v2_dev',
                                    'secondary_visibility: ' + indexes[1])
    else:
        store = template[template.index('    es-visibility:\n'):template.index('\nglobal:')]
        secondary = store.replace('es-visibility:', 'es-secondary:').replace(indexes[0], indexes[1])
        secondary = secondary.replace('127.0.0.1:19214', '127.0.0.2:19215')
        template = template.replace('\nglobal:', secondary + '\nglobal:').replace(
            '  visibilityStore:', '  secondaryVisibilityStore: es-secondary\n  visibilityStore:')
    config.write_text(template)
    return config


def set_dynamic(dynamic, settings, **changes):
    """Replace the file as a whole. Both servers poll it every five seconds."""
    settings.update({f'system.{key}': value for key, value in changes.items()})
    staging = dynamic.with_suffix('.tmp')
    staging.write_text(json.dumps(settings))
    staging.replace(dynamic)
    time.sleep(7)


def documents(indexes, doc):
    """The copies in the two independent nodes, or None."""
    copies = []
    for i, index in enumerate(indexes):
        conn = http.client.HTTPConnection('127.0.0.1', 19200 + 2*i, timeout=15)
        try:
            conn.request('GET', f'/{index}/_doc/{doc}')
            response = conn.getresponse()
            hit = json.loads(response.read())
            assert response.status in (200, 404), hit
            copies.append(hit if response.status == 200 else None)
        finally:
            conn.close()
    return copies


def helper(*args, timeout=60):
    return subprocess.check_output([tmp / 'visibility-redrive', *map(str, args)], text=True, timeout=timeout).strip()


def field_types(index, port):
    return {name: field.get('type') for name, field in es(f'/{index}/_mapping', port=port)[index]['mappings']['properties'].items()}


def register(db, config, attributes):
    """Store custom search attributes of each index before any History owner starts."""
    # The first server on a database stores the metadata row of its cluster.
    query = "SELECT encode(data,'hex') FROM cluster_metadata_info WHERE cluster_name='active'"
    with (results / f'{db}-bootstrap.log').open('w') as log:
        with services(config, log, 'matching') as proc:
            deadline = time.monotonic() + 45
            while not (row := sql(db, query)):
                assert time.monotonic() < deadline and proc.poll() is None, log.name
                time.sleep(.2)
            time.sleep(5)
    row = sql(db, query)
    sql(db, 'TRUNCATE cluster_membership')
    for index, types in attributes.items():
        row = helper('attributes', row, index, types)
    sql(db, f"UPDATE cluster_metadata_info SET data=decode('{row}','hex') WHERE cluster_name='active'")


def live_case(first, second):
    """Change the writing mode under running owners while the two indexes disagree on custom attributes.

    EvalRoute is registered and mapped for the primary only. EvalCount is an Int there and a
    Keyword in the secondary, so its values cannot be written to the secondary."""
    db = f'live_{first}_{second}'
    clone('partial_seed', db)
    sql(db, 'TRUNCATE cluster_membership')
    indexes = ['temporal_visibility_v1_eval_' + db + suffix for suffix in ('_a', '_b')]
    base = mapping(True)['properties']
    es('/' + indexes[0], {'mappings': {'properties': {
        **base, 'EvalRoute': {'type': 'keyword'}, 'EvalCount': {'type': 'long'}}}})
    es('/' + indexes[1], {'mappings': {'properties': {**base, 'EvalCount': {'type': 'keyword'}}}}, port=19202)
    config = dual_config(db, indexes)
    register(db, config, {indexes[0]: 'EvalRoute=Keyword,EvalCount=Int', indexes[1]: 'EvalCount=Keyword'})
    for i, index in enumerate(indexes):
        assert 'Keyword01' not in field_types(index, 19200 + 2*i)
    dynamic = tmp / 'single-dynamic.yaml'
    settings = json.loads(dynamic.read_text())
    settings['system.secondaryVisibilityWritingMode'] = [{'value': 'off'}]
    dynamic.write_text(json.dumps(settings))
    route = routes[19214]
    route['dual'] = True
    moving, conflicting = sorted(failures)
    trace = []

    def settled(proc, log, want=0):
        deadline = time.monotonic() + 100
        while state(db)[1:] != (want, 0):
            assert time.monotonic() < deadline and proc.poll() is None, (log.name, state(db))
            time.sleep(.2)

    for n, language in enumerate((first, second)):
        before = state(db)[0]
        with (results / f'{db}-{n}-{language}.log').open('w') as log:
            with services(config, log, 'history', rust=language == 'rust') as proc:
                deadline = time.monotonic() + 75
                while state(db)[0] <= before:
                    assert time.monotonic() < deadline and proc.poll() is None, log.name
                    time.sleep(.2)
                if n:
                    # The task that the previous owner could not finish is retained, until
                    # the mode no longer asks for the secondary.
                    time.sleep(5)
                    assert state(db)[1] > 0 and state(db)[2] == 0, state(db)
                    assert 'unable to decode search attributes' in Path(log.name).read_text()
                    set_dynamic(dynamic, settings, secondaryVisibilityWritingMode=[{'value': 'off'}])
                settled(proc, log)
                if not n:
                    assert [hit and hit['_version'] for hit in documents(indexes, moving)] == [failures[moving], None]
                for step, (mode, written) in enumerate([
                        ('off', [True, False]), ('dual', [True, True]), ('bogus', [True, False]),
                        ('on', [False, True]), ('dual', [True, True])]):
                    set_dynamic(dynamic, settings, secondaryVisibilityWritingMode=[{'value': mode}])
                    old = documents(indexes, moving)
                    value = f'{language}-{n}-{step}'
                    helper('route', moving, value)
                    settled(proc, log)
                    new = documents(indexes, moving)
                    changed = [new[i] != old[i] for i in range(2)]
                    print(db, language, mode, 'wrote', changed, 'versions', [hit and hit['_version'] for hit in new])
                    assert changed == written, (old, new)
                    versions = {new[i]['_version'] for i in range(2) if written[i]}
                    assert len(versions) == 1 and versions.pop() > max(hit['_version'] for hit in old if hit)
                    for i in range(2):
                        # A name without a registration uses the type in the payload.
                        assert not written[i] or new[i]['_source']['EvalRoute'] == value, new[i]
                    trace.append((n, mode, changed))
                # The copies match, but only the primary can search for the attribute.
                counts = []
                for i, index in enumerate(indexes):
                    es(f'/{index}/_refresh', port=19200 + 2*i)
                    counts.append(es(f'/{index}/_count?q=EvalRoute:{value}', port=19200 + 2*i)['count'])
                assert counts == [1, 0], counts
                old = documents(indexes, conflicting)
                helper('route', conflicting, 'conflict', 7 + n)
                deadline = time.monotonic() + 30
                while (documents(indexes, conflicting)[0] or {}).get('_source', {}).get('EvalCount') != 7 + n:
                    assert time.monotonic() < deadline and proc.poll() is None, log.name
                    time.sleep(.2)
                time.sleep(4)
                assert state(db)[1] > 0 and state(db)[2] == 0, state(db)
                assert documents(indexes, conflicting)[1] == old[1]
                trace.append((n, 'conflict retained'))
                if n:
                    set_dynamic(dynamic, settings, secondaryVisibilityWritingMode=[{'value': 'off'}])
                    settled(proc, log)
                types = [field_types(index, 19200 + 2*i) for i, index in enumerate(indexes)]
                assert all(t['Keyword01'] == 'keyword' and t['Double01'] == 'scaled_float' for t in types), types
                assert 'EvalRoute' not in types[1] and types[1]['EvalCount'] == 'keyword'
    trace.append(types)
    if first == 'go':
        answers = [divergent_reads(config, db, language, dynamic, settings, indexes, value) for language in ('go', 'rust')]
        assert answers[0] == answers[1], answers
    route['dual'] = False
    return trace


def divergent_reads(config, db, language, dynamic, settings, indexes, value):
    readers = f'{db}_{language}_readers'
    clone(db, readers)
    sql(readers, 'TRUNCATE cluster_membership')
    frontend = tmp / 'dual-frontend.yaml'
    frontend.write_text(config.read_text().replace(f'databaseName: "{db}"', f'databaseName: "{readers}"'))
    for i, index in enumerate(indexes):
        es(f'/{index}/_refresh', port=19200 + 2*i)
    answers = []
    with (results / f'{readers}.log').open('w') as log:
        with services(frontend, log, 'matching', 'frontend', rust=language == 'rust'):
            for secondary in (False, True):
                set_dynamic(dynamic, settings, enableReadFromSecondaryVisibility=[{'value': secondary}])
                answers.append(helper('divergent', value))
                print(db, language, 'secondary', secondary, answers[-1])
    assert '1 hit' in answers[0], answers
    set_dynamic(dynamic, settings, enableReadFromSecondaryVisibility=[{'value': False}])
    return answers


def dual_case(first, second, failed, inline=False):
    db = f'dual_{first}_{second}_{failed}_{int(inline)}'
    clone('history_eval', db)
    sql(db, 'TRUNCATE cluster_membership')
    indexes = ['temporal_visibility_v1_eval_' + db + suffix for suffix in ('_a', '_b')]
    ports = [19200, 19200 if inline else 19202]
    for i, index in enumerate(indexes):
        es('/' + index, {'mappings': mapping(i != failed)}, port=ports[i])
    config = dual_config(db, indexes, inline)
    dynamic = tmp / 'single-dynamic.yaml'
    settings = json.loads(dynamic.read_text())
    settings['system.secondaryVisibilityWritingMode'] = [{'value': 'dual'}]
    dynamic.write_text(json.dumps(settings))
    route = routes[19214]
    route['dual'] = True
    for phase, language in enumerate((first, second, first)):
        before = state(db)[0]
        items.clear()
        with (results / f'{db}-{phase}-{language}.log').open('w') as log:
            with services(config, log, 'history', rust=language == 'rust') as proc:
                deadline = time.monotonic() + 75
                while True:
                    owner, pending, depth = state(db)
                    assert time.monotonic() < deadline and proc.poll() is None, (log.name, items)
                    if owner > before and (pending, depth) == (int(phase == 0), 0):
                        if phase or items.count((bad, 400, 'mapper_parsing_exception')) >= 2:
                            break
                    time.sleep(.25)
                time.sleep(1.5)
        print(db, phase, language, state(db), items)
        assert state(db)[1:] == (int(phase == 0), 0)
        if phase == 1:
            # Replaying the same external version must preserve the healthy
            # document and create just the missing copy.
            assert sorted(items) == [(bad, 201, None), (bad, 409, 'version_conflict_engine_exception')], items
        if phase == 2:
            assert not items
        for i, index in enumerate(indexes):
            peer = es(f'/{index}/_doc/{good}', port=ports[i])
            assert str(peer['_version']) == good_version
            missing = phase == 0 and i == failed
            hit = es(f'/{index}/_doc/{bad}', missing=missing, port=ports[i])
            if not missing:
                assert str(hit['_version']) == bad_version
                assert hit['_source']['VisibilityTaskKey'] == '1~' + bad_version
        if phase == 0:
            if not inline:
                dual_reads(config, db, first, route, dynamic, settings, indexes, failed)
            es('/' + indexes[failed] + '/_mapping', mapping(True), port=ports[failed])
    route['dual'] = False


def dual_reads(config, db, language, route, dynamic, settings, indexes, failed):
    # Bootstrap a separate read-only service ring. The stopped History address
    # is still in its own membership table until the next owner takes over.
    readers = db + '_readers'
    clone(db, readers)
    sql(readers, 'TRUNCATE cluster_membership')
    frontend = tmp / 'dual-frontend.yaml'
    frontend.write_text(config.read_text().replace(f'databaseName: "{db}"', f'databaseName: "{readers}"'))
    for i, index in enumerate(indexes):
        es(f'/{index}/_refresh', port=19200 + 2*i)
    with (results / f'{db}-frontend.log').open('w') as log:
        with services(frontend, log, 'matching', 'frontend', rust=language == 'rust'):
            for secondary, shadow in [(False, False), (True, False), (True, True), (False, True)]:
                if secondary or shadow:
                    settings['system.enableReadFromSecondaryVisibility'] = [
                        {'constraints': {'namespace': 'local'}, 'value': secondary}]
                    settings['system.visibilityEnableShadowReadMode'] = [{'value': shadow}]
                    staging = dynamic.with_suffix('.tmp')
                    staging.write_text(json.dumps(settings))
                    staging.replace(dynamic)
                    time.sleep(6)
                route['paths'] = []
                subprocess.run([tmp / 'visibility-redrive', 'dual', bad, str(int(secondary != failed))],
                               check=True, timeout=35)
                expected = sorted((19214+i, f'/{indexes[i]}/{op}') for i in range(2)
                                  if shadow or i == secondary for op in ('_search', '_count'))
                deadline = time.monotonic() + 5
                while len(route['paths']) < len(expected) and time.monotonic() < deadline:
                    time.sleep(.05)
                print(db, 'secondary', secondary, 'shadow', shadow, route['paths'])
                assert sorted(route['paths']) == expected, expected
            # The reads go to the primary now and their copies to the secondary. A copy keeps the
            # deadline of its request, and has none if the request has none.
            for limit, ends in [(3000, True), (0, False)]:
                route.update(stall=19215, held=None)
                helper('shadow', limit)
                time.sleep(1)
                assert route['stall'] is None, 'no shadow read'
                assert route['held'] is None, route['held']
                deadline = time.monotonic() + 40
                while route['held'] is None:
                    assert time.monotonic() < deadline
                    time.sleep(.05)
                print(db, language, 'shadow deadline', limit, 'cancelled and seconds', route['held'])
                gone, seconds = route['held']
                assert gone == ends and (not ends or 2 < seconds < 4.5), route['held']


def matching_handoff(first, second, completer):
    db = f'matching_visibility_{first}_{second}_{completer}'
    clone('partial_seed', db)
    sql(db, 'TRUNCATE cluster_membership')
    index = 'temporal_visibility_v1_eval_' + db
    es('/' + index, {})
    config = go_config(db, index, 'matching')
    template = endpoints(config.read_text(), 19210)
    if first == second == completer == 'go':
        invalid = tmp / 'missing-key.yaml'
        invalid.write_text(template.replace(f'          keyFile: "{tmp / "client.key"}"\n', ''))
        assert 'keyFile:' not in invalid.read_text()
        for binary, message in [(tmp / 'visibility-go-server', 'cert or key is missing'),
                                ('rust/target/debug/temporal-server', 'certificate and key must be configured together')]:
            result = subprocess.run([binary, '--config-file', invalid, '--allow-no-auth', 'start',
                                     '--service', 'matching'], stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, text=True, timeout=45)
            assert result.returncode != 0 and message in result.stdout, result.stdout[-2000:]
            print('Matching rejected incomplete identity', binary)
    config.write_text(template)
    # No poller competes for this private queue. Check both durable payloads
    # after the replacement has acquired a higher queue range.
    previous = 0
    for n, owner in enumerate((first, second)):
        with (results / f'{db}-{n}-{owner}.log').open('w') as log:
            with services(config, log, 'matching', rust=owner == 'rust'):
                subprocess.run([tmp / 'visibility-redrive', 'matching', *list(failures)[n].split('~')],
                               check=True, timeout=50)
                queue = "position(convert_to('visibility-matching-probe','UTF8') IN task_queue_id)>0"
                current = int(sql(db, f"""SELECT max(range_id) FROM (
                  SELECT range_id,task_queue_id FROM task_queues UNION ALL
                  SELECT range_id,task_queue_id FROM task_queues_v2) q WHERE {queue}"""))
                assert current > previous, (owner, current, previous)
                previous = current
                rows = sql(db, f"""SELECT encode(data,'hex') FROM (
                      SELECT data,task_queue_id FROM tasks UNION ALL
                      SELECT data,task_queue_id FROM tasks_v2) t WHERE {queue}""").splitlines()
                assert len(rows) == n+1, rows
                for doc in list(failures)[:n+1]:
                    assert any(doc.split('~')[1].encode().hex() in row for row in rows)
                if n == 1:
                    history = tmp / 'probe-history.yaml'
                    history.write_text(template.replace('7936', '7938').replace('127.0.0.1:8000', '127.0.0.1:8002'))
                    with services(history, log, 'history', rust=completer == 'rust') as proc:
                        deadline = time.monotonic() + 45
                        while state(db)[1]:
                            assert time.monotonic() < deadline and proc.poll() is None
                            time.sleep(.2)
                        subprocess.run([tmp / 'visibility-redrive', 'poll', *failures], check=True, timeout=50)
                        deadline = time.monotonic() + 45
                        while state(db)[1] or any(es(f'/{index}/_doc/{doc}')['_source']['ExecutionStatus'] != 'Completed'
                                                  for doc in failures):
                            assert time.monotonic() < deadline and proc.poll() is None
                            time.sleep(.2)
                        print(db, completer, 'History completed and indexed both workflow tasks')
                        closed = [(doc, *(es(f'/{index}/_doc/{doc}')['_source'].get(name) for name in
                                          ('ExecutionStatus', 'HistoryLength', 'StateTransitionCount', 'TaskQueue')))
                                  for doc in sorted(failures)]
                        print(db, closed)
        print(db, owner, 'Matching stopped cleanly, range', current, 'tasks', len(rows))
    return closed


def audit_inserts(db, repaired, prior):
    # Trigger rows commit in the same transaction as each inserted visibility task.
    for doc in seed:
        run_id = doc.split('~')[1]
        rows = sql(db, f"""SELECT task_id FROM visibility_audit
            WHERE position(convert_to('{run_id}', 'UTF8') IN data)>0 ORDER BY task_id""").splitlines()
        expected = [str(prior[doc])] if doc in prior else []
        if doc in repaired:
            expected.append(str(repaired[doc]['_version']))
        live = db.startswith('partial_active_delete_lost_live_')
        if doc in prior and (live or db.startswith('partial_active_delete_lost_close_')):
            blobs = sql(db, f"""SELECT encode(data,'hex') FROM visibility_audit
                WHERE position(convert_to('{run_id}', 'UTF8') IN data)>0 ORDER BY task_id""").splitlines()
            types = [int(subprocess.check_output([tmp / 'visibility-redrive', 'task-type', blob])) for blob in blobs]
            if live:
                stages = ['upsert']
                if db.startswith('partial_active_delete_lost_live_remove_'):
                    stages.append('removed')
                assert types == [19] + [20] * len(stages) + [19], types
                versions = [str(json.loads((results / f'{db}.{stage}.json').read_text())['_version']) for stage in stages]
                assert rows == [expected[0], *versions, expected[1]], rows
            else:
                assert types == [19, 21, 19], types
                assert rows[:2] == expected and int(rows[2]) > int(rows[1]), rows
            print(db, 'task types', types, 'IDs', rows, 'final ES version', expected[-1])
        else:
            assert rows == expected, (doc, rows, expected)
    print(db, 'committed repairs', {doc: hit['_version'] for doc, hit in repaired.items()})


def partial_merge(first, second, active=False, before_delete=False, lose_add=False, close=False, live=False, remove=False):
    prefix = 'partial_active' if active else 'partial'
    if before_delete:
        assert active
        prefix += '_delete'
    if lose_add:
        assert before_delete
        prefix += '_lost'
    if close:
        assert lose_add
        prefix += '_close'
    if live:
        assert lose_add and not close
        prefix += '_live'
    if remove:
        assert live
        prefix += '_remove'
    db = f'{prefix}_{first}_{second}'
    index = 'temporal_visibility_v1_eval_' + db
    clone('partial_seed', db)
    if before_delete:
        sql(db, '''CREATE TABLE visibility_audit(task_id bigint, data bytea);
            CREATE FUNCTION audit_visibility() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              INSERT INTO visibility_audit VALUES (NEW.task_id, NEW.data);
              RETURN NEW;
            END;
            $$;
            CREATE TRIGGER visibility_insert AFTER INSERT ON visibility_tasks
            FOR EACH ROW EXECUTE FUNCTION audit_visibility()''')
    sql(db, 'TRUNCATE cluster_membership')
    es('/' + index, {'mappings': mapping(False)})
    trace = [run(first, index, 'dlq', (0, 2), db)]
    peer = es(f'/{index}/_doc/{neighbor}')
    assert peer['_version'] == seed[neighbor]
    es('/' + index + '/_mapping', mapping(True))
    repaired = {}
    prior = {}
    with (frontend_routes(index) if remove else nullcontext()), active_companions(db, index), ExitStack() as readers:
        for owner, phase, depth in [(first, 'redrive', 1), (second, 'remaining', 0)]:
            if remove and phase == 'remaining':
                readers.enter_context(rust_frontend(db, index))
            expected_depth = 2 if before_delete and phase == 'redrive' else depth
            trace.append(run(owner, index, phase, (0, expected_depth), db))
            order = json.loads((results / f'{db}.json').read_text())
            doc = order[1-depth]
            hit = es(f'/{index}/_doc/{doc}')
            assert hit['_version'] > failures[doc]
            assert hit['_source']['VisibilityTaskKey'] == f"1~{hit['_version']}"
            assert hit['_source']['WorkflowId'] == doc.split('~')[0]
            if lose_add and phase == 'remaining':
                replay = order[0]
                original = repaired[replay]
                updated = es(f'/{index}/_doc/{replay}')
                assert updated['_version'] > original['_version']
                assert updated['_seq_no'] > original['_seq_no']
                assert updated['_source']['VisibilityTaskKey'] == f"1~{updated['_version']}"
                if close:
                    assert original['_source']['ExecutionStatus'] == 'Running'
                    assert updated == json.loads((results / f'{db}.closed.json').read_text())
                    source = updated['_source']
                    assert source['ExecutionStatus'] == 'Terminated' and source['CloseTime']
                    assert source['HistoryLength'] > 0 and source['ExecutionDuration'] >= 0
                else:
                    assert updated['_source']['ExecutionStatus'] == original['_source']['ExecutionStatus']
                if live:
                    upsert = json.loads((results / f'{db}.upsert.json').read_text())
                    assert original['_version'] < upsert['_version'] < updated['_version']
                    assert upsert['_source']['VisibilityTaskKey'] == f"1~{upsert['_version']}"
                    assert 'TemporalChangeVersion' not in original['_source']
                    snapshots = [upsert, updated]
                    if remove:
                        cleared = json.loads((results / f'{db}.removed.json').read_text())
                        assert upsert['_version'] < cleared['_version'] < updated['_version']
                        assert cleared['_source']['VisibilityTaskKey'] == f"1~{cleared['_version']}"
                        assert upsert['_source']['TemporalScheduledById'] == 'previous-schedule'
                        for snapshot in (cleared, updated):
                            assert 'TemporalScheduledById' not in snapshot['_source']
                        snapshots.append(cleared)
                    for snapshot in snapshots:
                        assert snapshot['_source']['ExecutionStatus'] == 'Running'
                        assert snapshot['_source']['TemporalChangeVersion'] == ['handoff-2', 'routing-7']
                    subprocess.run([tmp / 'visibility-redrive', 'query', index, replay], check=True)
                for key in ('WorkflowId', 'RunId', 'NamespaceId'):
                    assert updated['_source'][key] == original['_source'][key]
                prior[replay] = original['_version']
                repaired[replay] = updated
            repaired[doc] = hit
            if before_delete:
                audit_inserts(db, repaired, prior)
            assert es(f'/{index}/_doc/{neighbor}') == peer
            if depth:
                assert not es(f'/{index}/_doc/{order[1]}', missing=True)['found']
        # Keep bootstrap members reachable through the final ownership check.
        trace.append(run(first, index, 'settled', (0, 0), db))
        if live:
            if remove:
                operation = '_search' if first == 'go' else '_count'
                for port in (19210, 19212):
                    routes[port]['target'] = operation
            subprocess.run([tmp / 'visibility-redrive', 'query', index, order[0]], check=True)
            if remove:
                control = verify_failover('go', 19210, operation)
                assert verify_failover('rust', 19212, operation) == control
                for invalid in ('wrongname', 'untrusted'):
                    for port in (19210, 19212):
                        routes[port].update(context=identity(invalid), down=None, target=None, events=[], rejected=[])
                    subprocess.run([tmp / 'visibility-redrive', 'untrusted'], check=True, timeout=60)
                    for port in (19210, 19212):
                        assert routes[port]['rejected'] and not routes[port]['events'], routes[port]
                        print('TLS rejected', invalid, port, routes[port]['rejected'])
    if before_delete:
        audit_inserts(db, repaired, prior)
        log = (results / f'{db}-companions.log').read_text().splitlines()
        adds = [line for line in log if line.startswith('visibility AddTasks')]
        deletes = [line for line in log if line.startswith('visibility delete activity')]
        assert sum(line.endswith('success=true') for line in adds) == 2 + int(lose_add), adds
        assert 'visibility delete activity id=0 attempt=1' in deletes
        if lose_add:
            assert len(deletes) == 2, deletes
            assert log.count('visibility discarded committed AddTasks response') == 1
            assert any(line.startswith('visibility replay activity attempt=') for line in log)
            assert len(prior) == 1
        else:
            assert 'visibility delete activity id=0 attempt=2' in deletes
        assert 'visibility delete activity id=1 attempt=1' in deletes
        print(db, 'AddTasks calls', adds, 'delete attempts', deletes)
    for doc, hit in {neighbor: peer, **repaired}.items():
        assert es(f'/{index}/_doc/{doc}') == hit
    return trace


seed = {doc: int(task) for doc, task in (row.split() for row in (results / 'partial.ids').read_text().splitlines())}
neighbor, = [doc for doc in seed if doc.startswith('123~')]
failures = {doc: task for doc, task in seed.items() if doc != neighbor}
assert len(failures) == 2

if __name__ == '__main__':
    good_version, bad_version = (results / 'pending.ids').read_text().splitlines()
    good, bad = sql('visibility_eval', "SELECT workflow_id || '~' || trim(run_id) FROM executions_visibility ORDER BY _version").splitlines()
    with http.server.ThreadingHTTPServer(('127.0.0.1', 19201), Recorder) as recorder:
        threading.Thread(target=recorder.serve_forever, daemon=True).start()
        try:
            with frontend_routes():
                dual_case('go', 'rust', 1)
                dual_case('rust', 'go', 0)
                dual_case('go', 'go', 1, inline=True)
                dual_case('rust', 'rust', 1, inline=True)
                # These groups share no state. Report every failure of a run, and fail it.
                broken = []

                def attempt(case, *args):
                    try:
                        return case(*args)
                    except Exception:
                        traceback.print_exc()
                        broken.append((case.__name__, args))
                        routes[19214].update(dual=False, target=None, down=None)

                live = [attempt(live_case, *pair) for pair in [('go', 'rust'), ('rust', 'go')]]
                closed = [attempt(matching_handoff, first, second, completer) for completer in ('go', 'rust')
                          for first, second in [('go', 'go'), ('go', 'rust'), ('rust', 'go'), ('rust', 'rust')]]
                assert not broken, broken
                assert live[0] == live[1], live
                print('Live writing mode and divergent mapping parity', live[0])
                assert all(rows == closed[0] for rows in closed), closed
                print('Completion of polled workflow tasks by both History languages', closed[0])
            go = compare('go')
            rust = compare('rust')
            assert go == rust
            print('Single-store History restart parity', go)
            go_rust = replace_owner('go', 'rust')
            rust_go = replace_owner('rust', 'go')
            assert go_rust == rust_go
            print('Bidirectional History handoff parity', go_rust)
            baseline = replace_owner('go', 'go', 'admin')
            for first, second in [('go', 'rust'), ('rust', 'go')]:
                assert replace_owner(first, second, 'admin') == baseline
            print('AdminService merge handoff parity', baseline)
            baseline = partial_merge('go', 'go')
            for first, second in [('go', 'rust'), ('rust', 'go')]:
                assert partial_merge(first, second) == baseline
            print('Bounded AdminService merge handoff parity', baseline)
            baseline = partial_merge('go', 'go', active=True)
            for first, second in [('go', 'rust'), ('rust', 'go')]:
                assert partial_merge(first, second, active=True) == baseline
            print('Active multi-batch AdminService handoff parity', baseline)
            baseline = partial_merge('go', 'go', active=True, before_delete=True)
            for first, second in [('go', 'rust'), ('rust', 'go')]:
                assert partial_merge(first, second, active=True, before_delete=True) == baseline
            print('Pre-delete AdminService handoff parity', baseline)
            baseline = partial_merge('go', 'go', active=True, before_delete=True, lose_add=True)
            for first, second in [('go', 'rust'), ('rust', 'go'), ('rust', 'rust')]:
                assert partial_merge(first, second, active=True, before_delete=True, lose_add=True) == baseline
            print('Lost AddTasks response handoff parity', baseline)
            close_case = dict(active=True, before_delete=True, lose_add=True, close=True)
            baseline = partial_merge('go', 'go', **close_case)
            for first, second in [('go', 'rust'), ('rust', 'go'), ('rust', 'rust')]:
                assert partial_merge(first, second, **close_case) == baseline
            print('Termination before lost AddTasks retry parity', baseline)
            live_case = dict(active=True, before_delete=True, lose_add=True, live=True)
            baseline = partial_merge('go', 'go', **live_case)
            for first, second in [('go', 'rust'), ('rust', 'go'), ('rust', 'rust')]:
                assert partial_merge(first, second, **live_case) == baseline
            print('Live upsert before lost AddTasks retry parity', baseline)
            removal_case = dict(live_case, remove=True)
            baseline = partial_merge('go', 'go', **removal_case)
            for first, second in [('go', 'rust'), ('rust', 'go'), ('rust', 'rust')]:
                assert partial_merge(first, second, **removal_case) == baseline
            print('Search attribute removal before lost AddTasks retry parity', baseline)
        finally:
            recorder.shutdown()

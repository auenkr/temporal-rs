"""Changes under running History owners: writing modes during held bulk writes, search attribute
registrations, internal errors with a DLQ, and workflow tasks through the public Frontend. Also the
concurrent first start of two services, without History.

Every case runs for pinned Go alone, both mixed orders and Rust alone. One owner follows the other on
the same rows, and the traces must be equal."""
from contextlib import contextmanager
import http.server
import json
import os
import signal
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path

import single_history as base
from single_history import Hold, clone, documents, es, failures, field_types, helper, mapping, neighbor, sql, state

PAIRS = [('go', 'go'), ('go', 'rust'), ('rust', 'go'), ('rust', 'rust')]
PRIMARY, SECONDARY = 19214, 19215
MODE = 'system.secondaryVisibilityWritingMode'
route = None


def prepare(db, **fields):
    clone('partial_seed', db)
    sql(db, 'TRUNCATE cluster_membership')
    indexes = ['temporal_visibility_v1_eval_' + db + suffix for suffix in ('_a', '_b')]
    for i, index in enumerate(indexes):
        properties = {**mapping(True)['properties'], **fields}
        es('/' + index, {'mappings': {'properties': properties}}, port=19200 + 2*i)
    return indexes, base.dual_config(db, indexes)


class Settings:
    """The dynamic configuration file. Both servers poll it every five seconds."""
    def __init__(self, **initial):
        self.path = base.tmp / 'single-dynamic.yaml'
        self.values = json.loads(self.path.read_text())
        self.write(initial)

    def write(self, changes):
        self.values.update({key: [{'value': value}] for key, value in changes.items()})
        staging = self.path.with_suffix('.tmp')
        staging.write_text(json.dumps(self.values))
        staging.replace(self.path)

    def change(self, changes):
        self.write(changes)
        time.sleep(7)


@contextmanager
def owner(db, config, n, language):
    """The only History process of this database. Yields a function that waits for a condition."""
    before = state(db)[0]
    with (base.results / f'{db}-{n}-{language}.log').open('w') as log:
        with base.services(config, log, 'history', rust=language == 'rust') as proc:
            def until(condition, limit=100):
                deadline = time.monotonic() + limit
                while not condition():
                    assert time.monotonic() < deadline and proc.poll() is None, (log.name, state(db))
                    time.sleep(.2)
            until(lambda: state(db)[0] > before, 75)
            yield until


@contextmanager
def companions(db, config, n, language):
    """Matching and Frontend, which stay while History is replaced."""
    path = base.tmp / 'transition-companions.yaml'
    path.write_text(config.read_text().replace('7936', '7937').replace('127.0.0.1:8000', '127.0.0.1:8001'))
    with (base.results / f'{db}-companions-{n}-{language}.log').open('w') as log:
        with base.services(path, log, 'matching', 'frontend', rust=language == 'rust') as proc:
            # Of two servers that create the first metadata row at once, in Go too, one exits.
            deadline = time.monotonic() + 45
            while not metadata_row(db):
                assert time.monotonic() < deadline and proc.poll() is None, log.name
                time.sleep(.2)
            yield
            assert proc.poll() is None, log.name


def values(indexes, doc, name='EvalRoute'):
    return [hit and hit['_source'].get(name) for hit in documents(indexes, doc)]


def versions(indexes, doc):
    return [hit and hit['_version'] for hit in documents(indexes, doc)]


def inflight_case(first, second):
    """A write keeps the stores that it started with. A retry reads the mode again."""
    db = f'inflight_{first}_{second}'
    indexes, config = prepare(db, EvalRoute={'type': 'keyword'})
    base.register(db, config, dict.fromkeys(indexes, 'EvalRoute=Keyword'))
    settings = Settings(**{MODE: 'off'})
    moving, untouched = sorted(failures)
    trace = []

    def settled():
        return state(db)[1:] == (0, 0)

    for n, language in enumerate((first, second)):
        with owner(db, config, n, language) as until:
            until(settled)
            if n:
                # The pending write was rejected by the secondary until its owner stopped. The mode
                # changed before this owner started, so it finishes with the primary only.
                assert values(indexes, moving)[0] == last != values(indexes, moving)[1]
                trace.append((n, 'owner replaced, dual to off', [True, False]))
            else:
                assert versions(indexes, moving) == [failures[moving], None]
            for step, (start, then, port, reject, expected) in enumerate([
                    ('dual', 'off', SECONDARY, False, [True, True]),
                    ('off', 'dual', PRIMARY, False, [True, False]),
                    ('dual', 'off', SECONDARY, True, [True, False]),
                    ('dual', 'on', PRIMARY, True, [False, True]),
                    ('on', 'dual', SECONDARY, True, [True, True])]):
                settings.change({MODE: start})
                held, other = port - PRIMARY, SECONDARY - port
                old = documents(indexes, moving)
                hold = Hold(reject)
                route['holds'] = {port: hold}
                value = f'{language}-{n}-{step}'
                helper('route', moving, value)
                until(hold.arrived.is_set, 30)
                if start == 'dual':
                    until(lambda: values(indexes, moving)[other] == value, 15)
                settings.change({MODE: then})
                pending = state(db)
                assert pending[1] > 0 and pending[2] == 0, pending
                assert documents(indexes, moving)[held] == old[held]
                hold.released.set()
                until(settled)
                route['holds'] = {}
                assert bool(hold.rejected) == reject and set(hold.rejected) <= {moving}, hold.rejected
                written = [found == value for found in values(indexes, moving)]
                print(db, language, start, 'to', then, 'held', held, 'rejected', reject, 'wrote', written,
                      versions(indexes, moving), flush=True)
                assert written == expected, (written, expected)
                trace.append((n, f'{start} to {then}', held, reject, written))
            if n:
                # Writes that were skipped do not come back with the mode, only with new tasks.
                settings.change({MODE: 'dual'})
                time.sleep(3)
                for doc in (untouched, neighbor):
                    assert versions(indexes, doc)[0] and not versions(indexes, doc)[1], doc
                helper('refresh', moving, untouched, neighbor)
                until(lambda: all(versions(indexes, doc)[1] for doc in (untouched, neighbor)))
                until(settled)
                for doc in (moving, untouched, neighbor):
                    copies = documents(indexes, doc)
                    assert copies[0]['_version'] == copies[1]['_version'], copies
                    assert copies[0]['_source'] == copies[1]['_source'], copies
                assert values(indexes, moving) == [value] * 2
                trace.append((n, 'refreshed tasks fill the secondary'))
            else:
                settings.change({MODE: 'dual'})
                hold = Hold(always=True)
                hold.released.set()
                route['holds'] = {SECONDARY: hold}
                last = f'{language}-{n}-last'
                helper('route', moving, last)
                until(lambda: hold.rejected and values(indexes, moving)[0] == last, 30)
        if not n:
            assert state(db)[1] > 0 and state(db)[2] == 0, state(db)
            settings.write({MODE: 'off'})
            route['holds'] = {}
    return trace


def metadata_row(db):
    return sql(db, "SELECT encode(data,'hex') FROM cluster_metadata_info WHERE cluster_name='active'")


def retype(db, index, types):
    """Servers ignore a row unless its version is higher than that of their cache."""
    row = helper('retype', metadata_row(db), index, types)
    sql(db, f"UPDATE cluster_metadata_info SET data=decode('{row}','hex'), version=version+1 WHERE cluster_name='active'")


def registration_case(first, second):
    """Register attributes with a live Frontend, then let the secondary disagree on one of them."""
    db = f'registration_{first}_{second}'
    indexes, config = prepare(db)
    settings = Settings(**{MODE: 'dual'})
    doc, _ = sorted(failures)
    trace = []

    def operate(*args):
        # Paced for the shared quota of the namespace.
        time.sleep(1)
        answer = helper('operator', *args)
        print(db, answer, flush=True)
        trace.append(answer)

    def stored():
        answer = helper('registered', metadata_row(db), *indexes)
        kinds = [{name: kind for name, kind in field_types(index, 19200 + 2*i).items() if name.startswith('Eval')}
                 for i, index in enumerate(indexes)]
        print(db, answer, kinds, flush=True)
        trace.append((answer, kinds))
        return kinds

    def counts():
        return values(indexes, doc, 'EvalCount')

    for n, language in enumerate((first, second)):
        with companions(db, config, n, language), owner(db, config, n, language) as until:
            if not n:
                until(lambda: state(db)[1:] == (0, 0))
                assert versions(indexes, doc) == [failures[doc]] * 2
                # History registers the preallocated fields of both indexes when it starts.
                until(lambda: metadata_row(db).count(b'Keyword01'.hex()) >= 2)
                time.sleep(3)
                operate('add', 'local', 'EvalRoute=Keyword,EvalCount=Int')
                assert stored() == [{'EvalRoute': 'keyword', 'EvalCount': 'long'}] * 2
                operate('add', 'local', 'EvalRoute=Keyword')
                operate('add', 'local', 'Keyword02=Keyword')
                operate('add', '', 'EvalExtra=Double')
                operate('add', 'missing-namespace', 'EvalMissing=Bool')
                stored()
                operate('list', 'local')
                operate('list', '')
                operate('remove', 'local', 'EvalExtra,EvalUnknown')
                operate('remove', 'local', 'StartTime')
                operate('remove', '', 'StartTime')
                stored()
                # By default, servers notice a changed registration within a minute. Until then
                # History rejects the new attributes.
                time.sleep(65)
                helper('route', doc, 'registered', 5)
                until(lambda: counts() == [5, 5] and state(db)[1:] == (0, 0))
                found = []
                for i, index in enumerate(indexes):
                    es(f'/{index}/_refresh', port=19200 + 2*i)
                    found.append(es(f'/{index}/_count?q=EvalCount:5', port=19200 + 2*i)['count'])
                assert found == [1, 1], found
                retype(db, indexes[1], 'EvalCount=Keyword')
                time.sleep(65)
                helper('route', doc, 'conflict', 6)
                until(lambda: counts()[0] == 6, 30)
                time.sleep(4)
                assert state(db)[1] > 0 and state(db)[2] == 0 and counts() == [6, 5], (state(db), counts())
                trace.append((n, 'conflict retained'))
                retype(db, indexes[1], 'EvalCount=Int')
                until(lambda: counts() == [6, 6] and state(db)[1:] == (0, 0), 260)
                trace.append((n, 'repaired registration drains the retained task'))
                settings.change({'system.forceSearchAttributesCacheRefreshOnRead': True,
                                 'history.TaskDLQInternalErrors': True})
                retype(db, indexes[1], 'EvalCount=Keyword')
                helper('route', doc, 'dead', 7)
                until(lambda: counts()[0] == 7 and state(db)[1:] == (0, 1))
                assert counts() == [7, 6]
                trace.append((n, 'conflict in DLQ', helper('dlq')))
            else:
                time.sleep(5)
                assert state(db)[1:] == (0, 1) and counts() == [7, 6], (state(db), counts())
                retype(db, indexes[1], 'EvalCount=Int')
                time.sleep(5)
                assert state(db)[1:] == (0, 1) and counts() == [7, 6], (state(db), counts())
                trace.append((n, 'repaired registration leaves the secondary stale', helper('redrive')))
                until(lambda: counts() == [7, 7] and state(db)[1:] == (0, 0))
                assert len(set(versions(indexes, doc))) == 1, versions(indexes, doc)
                trace.append((n, 'redriven'))
                retype(db, indexes[1], 'EvalCount=Keyword')
                helper('route', doc, 'dead again', 8)
                until(lambda: counts()[0] == 8 and state(db)[1:] == (0, 1))
                assert counts() == [8, 7]
                retype(db, indexes[1], 'EvalCount=Int')
                helper('route', doc, 'later write', 9)
                until(lambda: counts() == [9, 9] and state(db)[1:] == (0, 1))
                trace.append((n, 'later write supersedes the DLQ', helper('redrive')))
                until(lambda: state(db)[1:] == (0, 0))
                time.sleep(2)
                assert counts() == [9, 9]
                settings.change({'frontend.enableElasticsearchNamespaceSearchAttributeAliases': True})
                operate('add', 'local', 'EvalAlias=Keyword,EvalRoute=Keyword')
                operate('add', '', 'EvalAlias=Keyword')
                operate('add', 'local', 'Keyword02=Keyword')
                # The list reads the cache of namespaces.
                time.sleep(12)
                operate('list', 'local')
                operate('list', '')
                operate('remove', 'local', 'EvalAlias,EvalCount')
                operate('remove', 'local', 'EvalAlias')
                operate('remove', '', 'EvalCount')
                time.sleep(12)
                operate('list', 'local')
                stored()
    return trace


def public_case(edge, first, second):
    """Poll and complete through the public Frontend. One token expires while History is replaced."""
    db = f'public_{edge}_{first}_{second}'
    clone('partial_seed', db)
    sql(db, 'TRUNCATE cluster_membership')
    index = 'temporal_visibility_v1_eval_' + db
    es('/' + index, {})
    config = base.go_config(db, index, 'public')
    config.write_text(base.endpoints(config.read_text(), 19210))
    token = base.tmp / f'{db}.token'
    trace = []
    with companions(db, config, 0, edge):
        for n, language in enumerate((first, second)):
            with owner(db, config, n, language) as until:
                trace.append(helper('public-redelivery' if n else 'public-start', token, timeout=90))
                print(db, language, trace[-1], flush=True)
                until(lambda: state(db)[1:] == (0, 0))
    closed = [(doc, *(es(f'/{index}/_doc/{doc}')['_source'].get(name) for name in
                      ('ExecutionStatus', 'HistoryLength', 'StateTransitionCount', 'TaskQueue')))
              for doc in sorted([neighbor, *failures])]
    assert all(row[1] == 'Completed' for row in closed), closed
    assert 'wf redelivered attempt=2' in trace[1] and 'expired token code=NotFound' in trace[1], trace[1]
    trace.append(closed)
    return trace


@contextmanager
def metadata_locked(db):
    """Servers can read the metadata table, but wait before they write it. Yields the release."""
    holder = subprocess.Popen(['psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1', '-U', 'postgres', '-d', db],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                              env=dict(os.environ, PGPASSWORD='disposable'))

    def release():
        if holder.poll() is None:
            holder.communicate('COMMIT;\n', timeout=15)
        assert holder.returncode == 0, holder.returncode
    try:
        holder.stdin.write("BEGIN; LOCK TABLE cluster_metadata_info IN EXCLUSIVE MODE; SELECT 'locked';\n")
        holder.stdin.flush()
        assert holder.stdout.readline().strip() == 'locked'
        yield release
    finally:
        if holder.poll() is None:
            holder.kill()
            holder.wait()


def bootstrap_case(first, second):
    """Two services find no metadata row. `first` creates it before `second` can write its own.

    The second one in Go exits, and works after a restart. In Rust it goes on like that restart."""
    db = f'bootstrap_{first}_{second}'
    _, config = prepare(db)
    other = base.tmp / 'transition-bootstrap.yaml'
    text = config.read_text().replace('7936', '7937').replace('127.0.0.1:8000', '127.0.0.1:8001')
    assert text.count('numHistoryShards: 1') == 1
    other.write_text(text.replace('numHistoryShards: 1', 'numHistoryShards: 2'))
    mismatch = 'mismatches persisted cluster metadata'

    def until(condition, *procs):
        deadline = time.monotonic() + 60
        while not condition():
            assert time.monotonic() < deadline and all(proc.poll() is None for proc in procs), db
            time.sleep(.1)

    def waiting(count):
        return lambda: int(sql(db, """SELECT count(DISTINCT l.pid) FROM pg_locks l WHERE NOT l.granted
            AND l.relation='cluster_metadata_info'::regclass
            AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database())""")) == count

    def row():
        return sql(db, "SELECT version, encode(data,'hex') FROM cluster_metadata_info")

    def joined():
        return sql(db, 'SELECT count(DISTINCT role) FROM cluster_membership') == '2'

    assert not row()
    path = base.results / f'{db}-second-{second}.log'
    with (base.results / f'{db}-first-{first}.log').open('w') as log, path.open('w') as second_log:
        with metadata_locked(db) as release, base.services(config, log, 'frontend', rust=first == 'rust') as winner:
            until(waiting(1), winner)
            exited = False
            try:
                with base.services(other, second_log, 'matching', rust=second == 'rust') as loser:
                    until(waiting(2), winner, loser)
                    loser.send_signal(signal.SIGSTOP)
                    try:
                        release()
                        until(row, winner)
                        created = row()
                    finally:
                        loser.send_signal(signal.SIGCONT)
                    if second == 'go':
                        assert loser.wait(60) != 0
                        exited = True
                    else:
                        until(joined, winner, loser)
            except AssertionError:
                # The exit status of a server that lost in Go.
                if not exited:
                    raise
            answer = path.read_text()
            print(db, 'the second server', 'exited' if exited else 'continued', flush=True)
            if exited:
                assert 'Failed to apply cluster metadata.' in answer and mismatch not in answer, path
                with (base.results / f'{db}-restarted-{second}.log').open('w') as restarted_log:
                    with base.services(other, restarted_log, 'matching') as restarted:
                        until(joined, winner, restarted)
                answer = Path(restarted_log.name).read_text()
            assert mismatch in answer and 'persistence.numHistoryShards' in answer, path
            assert winner.poll() is None and row() == created, db
    return [('version', created.split('|')[0]), 'both services joined one cluster', 'other shard count reported']


def main():
    global route
    cases = {
        'inflight': [(inflight_case, pair) for pair in PAIRS],
        'registration': [(registration_case, pair) for pair in PAIRS],
        'bootstrap': [(bootstrap_case, pair) for pair in PAIRS],
        'public': [(public_case, (edge, *pair)) for pair in PAIRS for edge in ('go', 'rust')],
    }[sys.argv[1]]
    answers, broken = {}, []
    with http.server.ThreadingHTTPServer(('127.0.0.1', 19201), base.Recorder) as recorder:
        threading.Thread(target=recorder.serve_forever, daemon=True).start()
        try:
            with base.frontend_routes():
                route = base.routes[PRIMARY]
                for case, args in cases:
                    route.update(dual=True, holds={})
                    start = time.monotonic()
                    # The cases share no state. Report every failure of a run, and fail it.
                    try:
                        trace = case(*args)
                        answers.setdefault(case, []).append((args, trace))
                    except Exception:
                        traceback.print_exc()
                        broken.append((case.__name__, args))
                    print(case.__name__, *args, f'{time.monotonic() - start:.0f} s', flush=True)
        finally:
            recorder.shutdown()
    for case, results in answers.items():
        (expected_args, expected), *others = results
        for args, trace in others:
            if trace != expected:
                broken.append((case.__name__, args, 'differs from', expected_args))
                for want, got in zip(expected, trace):
                    if want != got:
                        print('want', want, '\ngot ', got)
        print(case.__name__, 'baseline', expected_args)
        for line in expected:
            print('  ', line)
    if broken:
        sys.exit(f'failed: {broken}')


if __name__ == '__main__':
    main()

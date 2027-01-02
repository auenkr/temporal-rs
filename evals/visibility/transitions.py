"""Changes under running History owners: writing modes during held bulk writes, search attribute
registrations, internal errors with a DLQ, workflow tasks through the public Frontend, closed and
deleted workflows, lost connections, refused bulks, the limits of undelivered writes, and writes that
outlive a deletion. Also the concurrent first start of two services, without History.

Every case runs for pinned Go alone, both mixed orders and Rust alone. One owner follows the other on
the same rows, and the traces must be equal."""
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
import http.server
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path

import single_history as base
from single_history import Cut, Hold, clone, documents, es, failures, field_types, helper, mapping, neighbor, sql, state

PAIRS = [('go', 'go'), ('go', 'rust'), ('rust', 'go'), ('rust', 'rust')]
PRIMARY, SECONDARY = 19214, 19215
MODE = 'system.secondaryVisibilityWritingMode'
READ = 'system.enableReadFromSecondaryVisibility'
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


def listening(port):
    with socket.socket() as client:
        return client.connect_ex(('127.0.0.1', port)) == 0


@contextmanager
def companions(db, config, n, language):
    """Matching and Frontend, which stay while History is replaced."""
    path = base.tmp / 'transition-companions.yaml'
    path.write_text(config.read_text().replace('7936', '7937').replace('127.0.0.1:8000', '127.0.0.1:8001'))
    with (base.results / f'{db}-companions-{n}-{language}.log').open('w') as log:
        with base.services(path, log, 'matching', 'frontend', rust=language == 'rust') as proc:
            # Of two servers that create or update the metadata row at once, in Go too, one exits.
            # These two listen once they are done with it.
            deadline = time.monotonic() + 45
            while not (metadata_row(db) and listening(7233) and listening(7235)):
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


def lifecycle_setup(db):
    """Two stores that know both attributes, and checkpoints that do not delay a deletion."""
    indexes, config = prepare(db, EvalRoute={'type': 'keyword'}, EvalCount={'type': 'long'})
    base.register(db, config, dict.fromkeys(indexes, 'EvalRoute=Keyword,EvalCount=Int'))
    settings = Settings(**{MODE: 'dual', READ: False, 'history.transferProcessorUpdateAckInterval': '100ms',
                           'system.forceSearchAttributesCacheRefreshOnRead': True,
                           'history.TaskDLQInternalErrors': True})
    return indexes, config, settings


def equal(indexes, doc):
    """Both stores have the same version and contents."""
    copies = documents(indexes, doc)
    return all(copies) and all(copies[0][key] == copies[1][key] for key in ('_version', '_source'))


def closed_case(first, second):
    """Backfill closed workflows after a mode change and from the DLQ. Deleted ones must stay away."""
    db = f'closed_{first}_{second}'
    indexes, config, settings = lifecycle_setup(db)
    docs, trace = {}, []

    def note(*line):
        print(db, *line, flush=True)
        trace.append(line)

    def start(*roles):
        for role in roles:
            docs[role] = helper('start', role, 'started', 1)

    def statuses(role):
        return values(indexes, docs[role], 'ExecutionStatus')

    def look():
        """Public answers from the primary, then from the secondary."""
        answers = []
        for secondary in (False, True):
            settings.change({READ: secondary})
            for i, index in enumerate(indexes):
                es(f'/{index}/_refresh', port=19200 + 2*i)
            answers.append(helper('listed', *docs))
        settings.write({READ: False})
        return answers

    for n, language in enumerate((first, second)):
        off, on, missed, orphan, stray = roles = [f'{role}-{n}' for role in ('off', 'on', 'missed', 'orphan', 'stray')]
        with companions(db, config, n, language), owner(db, config, n, language) as until:
            def reaches(role, *expected, dead=0):
                until(lambda: statuses(role) == list(expected) and state(db)[1:] == (0, dead))

            if n:
                # Left by the other owner: two closes and two upserts that the secondary refused.
                time.sleep(3)
                assert state(db)[1:] == (0, 4), state(db)
                retype(db, indexes[1], 'EvalCount=Int')
                time.sleep(5)
                helper('finish', docs['newer'])
                reaches('newer', *['Terminated'] * 2, dead=4)
                newer = documents(indexes, docs['newer'])
                helper('delete', docs['gone'])
                reaches('gone', None, None, dead=4)
                assert statuses('dead') == ['Terminated', 'Running'], statuses('dead')
                note('DLQ', helper('redrive'))
                reaches('dead', *['Terminated'] * 2)
                time.sleep(3)
                assert equal(indexes, docs['dead']) and values(indexes, docs['dead'], 'EvalCount') == [5, 5]
                assert documents(indexes, docs['newer']) == newer, 'a stale task changed a closed record'
                assert statuses('gone') == [None, None], 'a DLQ task brought a deleted record back'
                note('redriven', helper('refreshed', docs['gone']))
            start(off, on, orphan, stray)
            for role in (off, on, orphan, stray):
                reaches(role, 'Running', 'Running')
            settings.change({MODE: 'off'})
            start(missed)
            for role in (off, missed):
                helper('finish', docs[role])
            reaches(off, 'Terminated', 'Running')
            reaches(missed, 'Terminated', None)
            helper('delete', docs[orphan])
            reaches(orphan, None, 'Running')
            settings.change({MODE: 'on'})
            helper('finish', docs[on])
            reaches(on, 'Running', 'Terminated')
            helper('delete', docs[stray])
            reaches(stray, 'Running', None)
            settings.change({MODE: 'dual'})
            time.sleep(3)
            note(n, 'dual without backfill', [statuses(role) for role in roles], look())
            for role in roles:
                note(n, helper('refreshed', docs[role]))
            for role in (off, on, missed):
                reaches(role, *['Terminated'] * 2)
                assert equal(indexes, docs[role]), documents(indexes, docs[role])
            time.sleep(3)
            # A refresh needs the workflow, so it cannot remove these.
            assert statuses(orphan) == [None, 'Running'] and statuses(stray) == ['Running', None]
            for role in (orphan, stray):
                note(n, helper('purge', docs[role]))
                reaches(role, None, None)
            time.sleep(3)
            answers = look()
            assert answers[0] == answers[1], answers
            assert all(statuses(role) == [None, None] for role in (orphan, stray))
            note(n, 'converged', answers[0])
            if not n:
                start('dead', 'gone', 'newer')
                for role in ('dead', 'gone', 'newer'):
                    reaches(role, 'Running', 'Running')
                retype(db, indexes[1], 'EvalCount=Keyword')
                helper('route', docs['dead'], 'dead', 5)
                reaches('dead', 'Running', 'Running', dead=1)
                helper('finish', docs['dead'])
                reaches('dead', 'Terminated', 'Running', dead=2)
                helper('finish', docs['gone'])
                reaches('gone', 'Terminated', 'Running', dead=3)
                helper('route', docs['newer'], 'newer', 6)
                until(lambda: state(db)[1:] == (0, 4))
                assert values(indexes, docs['newer'], 'EvalCount') == [6, 1]
    return trace


def connections_case(first, second):
    """Lose the bulk connections of one store until its tasks have finished in another mode."""
    db = f'connections_{first}_{second}'
    indexes, config, settings = lifecycle_setup(db)
    moving, _ = sorted(failures)
    trace = []

    def settled():
        return state(db)[1:] == (0, 0)

    def gone(doc):
        return documents(indexes, doc) == [None, None]

    for n, language in enumerate((first, second)):
        def note(*line):
            print(db, language, *line, flush=True)
            trace.append((n, *line))

        def cut(port, deliver=False):
            lost = Cut(deliver)
            route['holds'] = {port: lost}
            return lost

        with companions(db, config, n, language), owner(db, config, n, language) as until:
            def finished(lost):
                """The tasks end while the connections are still lost."""
                until(settled, 200)
                assert lost.count and not lost.restored.is_set()

            def start(role):
                doc = helper('start', f'{role}-{n}', 'started', 1)
                until(lambda: equal(indexes, doc) and settled())
                return doc

            if n:
                # The bulk that the other owner still kept ended with it.
                time.sleep(5)
                assert values(indexes, moving) == ['last', stale], values(indexes, moving)
                settings.change({MODE: 'dual'})
                helper('refresh', moving)
            until(lambda: equal(indexes, moving) and settled())
            note('both stores are equal')

            removed, late = start('removed'), start('late')
            lost = cut(SECONDARY)
            old = documents(indexes, moving)[1]
            helper('route', moving, f'kept-{n}', 2)
            until(lambda: lost.count and values(indexes, moving)[0] == f'kept-{n}')
            helper('route', late, 'late', 2)
            until(lambda: values(indexes, late)[0] == 'late')
            helper('delete', removed)
            until(lambda: documents(indexes, removed)[0] is None)
            settings.change({MODE: 'off'})
            finished(lost)
            helper('delete', late)
            until(lambda: documents(indexes, late)[0] is None and settled())
            assert documents(indexes, moving)[1] == old and all(documents(indexes, doc)[1] for doc in (removed, late))
            lost.restored.set()
            until(lambda: equal(indexes, moving))
            note('dual to off, the kept write reaches the secondary')
            until(lambda: gone(removed))
            note('dual to off, the kept deletion reaches the secondary')
            until(lambda: values(indexes, late) == [None, 'late'])
            note('deleted in off, the kept write leaves a record in the secondary')

            lost = cut(PRIMARY)
            helper('route', moving, f'retried-{n}', 3)
            until(lambda: lost.count)
            settings.change({MODE: 'dual'})
            until(lambda: values(indexes, moving)[1] == f'retried-{n}', 200)
            assert values(indexes, moving)[0] == f'kept-{n}'
            lost.restored.set()
            until(lambda: equal(indexes, moving) and settled())
            note('off to dual, the retry uses both stores')
            note(helper('purge', late))
            until(lambda: gone(late))

            removed = start('unanswered')
            lost = cut(SECONDARY, deliver=True)
            helper('route', moving, f'unanswered-{n}', 4)
            helper('delete', removed)
            until(lambda: lost.count and equal(indexes, moving) and gone(removed))
            settings.change({MODE: 'off'})
            finished(lost)
            lost.restored.set()
            time.sleep(20)
            assert equal(indexes, moving) and gone(removed), (documents(indexes, moving), documents(indexes, removed))
            note('dual to off without responses, repeated requests change nothing')

            settings.change({MODE: 'dual'})
            lost = cut(PRIMARY)
            helper('route', moving, f'primary-{n}', 5)
            until(lambda: lost.count and values(indexes, moving)[1] == f'primary-{n}')
            settings.change({MODE: 'on'})
            finished(lost)
            assert values(indexes, moving)[0] == f'unanswered-{n}'
            lost.restored.set()
            until(lambda: equal(indexes, moving))
            note('dual to on, the kept write reaches the primary')
            assert gone(removed) and gone(late), 'a deleted record came back'

            settings.change({MODE: 'dual'})
            if not n:
                stale = f'primary-{n}'
                lost = cut(SECONDARY)
                helper('route', moving, 'last', 6)
                until(lambda: lost.count and values(indexes, moving)[0] == 'last')
                settings.change({MODE: 'off'})
                finished(lost)
        route['holds'] = {}
    return trace


DROPPED = 'Dropped delayed visibility writes'


def tombstone_case(kind, first, second):
    """A bulk worker keeps a write while another one deletes its workflow, which the store forgets.

    Go then recreates the record. Rust must never do that, and must not lose a record of a workflow
    that exists. The expectations of each language are asserted here. The traces have the rest."""
    db = f'{kind}_{first}_{second}'
    indexes, config, settings = lifecycle_setup(db)
    if kind == 'tombstone':
        settings.write({'worker.ESProcessorNumOfWorkers': 3, 'worker.ESProcessorBulkActions': 1})
    else:
        # The defaults, which the base fixture replaces.
        settings.write({'worker.ESProcessorNumOfWorkers': 2, 'worker.ESProcessorBulkActions': 500,
                        'worker.ESProcessorFlushInterval': '1s'})
    trace = []

    def settled():
        return state(db)[1:] == (0, 0)

    def gone(doc):
        return documents(indexes, doc) == [None, None]

    def remember(duration):
        es(f'/{indexes[1]}/_settings', {'index': {'gc_deletes': duration}}, port=19202)

    for n, language in enumerate((first, second)):
        def note(*line):
            print(db, language, *line, flush=True)
            trace.append((n, *line))

        def dropped():
            return (base.results / f'{db}-{n}-{language}.log').read_text().count(DROPPED)

        with companions(db, config, n, language), owner(db, config, n, language) as until:
            def closed(role):
                doc = helper('start', role, 'started', 1)
                until(lambda: equal(indexes, doc) and settled())
                helper('finish', doc)
                until(lambda: equal(indexes, doc) and settled()
                      and values(indexes, doc, 'ExecutionStatus') == ['Terminated'] * 2)
                return doc

            def retain(doc, switch=True):
                """One worker keeps a repeated close record. With `switch`, its task ends in another mode."""
                kept = []

                def match(actions):
                    found = [target['version'] for operation, target in actions
                             if operation == 'index' and target['_id'] == doc]
                    kept.extend(found[:not kept])
                    return bool(found) and kept[0] in found
                lost = Cut(status=503, match=match)
                route['holds'] = {SECONDARY: lost}
                helper('refresh', doc)
                until(lambda: lost.count)
                if switch:
                    settings.change({MODE: 'off'})
                    until(settled, 200)
                    settings.change({MODE: 'dual'})
                assert documents(indexes, doc)[1]['_version'] < kept[0]
                return lost, kept[0]

            def delete(doc, lost):
                """False if the worker with the kept write took the deletion as well."""
                seen = lost.count
                until(lambda: lost.count > seen)
                helper('delete', doc)

                def joined():
                    return any(operation == 'delete' and target['_id'] == doc
                               for actions, _ in lost.bulks for operation, target in actions)
                until(lambda: joined() or gone(doc), 150)
                return not joined()

            def outlived(role, wait, switch=True, reuse=False):
                """The kept write may go out `wait` seconds after the deletion. Checks what comes of it."""
                for attempt in range(8):
                    wid = f'{role}-{n}-{attempt}'
                    doc = closed(wid)
                    before = dropped()
                    lost, version = retain(doc, switch)
                    other = helper('start', wid, 'reused', 2) if reuse else None
                    assert other != doc
                    if attempt % 2 and reuse:
                        # Rust takes its workers in turn. With two of them, one more write in between
                        # moves the deletion to the worker without the kept write.
                        helper('start', f'{wid}-between', 'started', 1)
                    apart = delete(doc, lost)
                    print(db, language, role, 'attempt', attempt, 'deletion by another worker', apart, flush=True)
                    deadline = time.monotonic() + (wait if apart else 0)
                    while time.monotonic() < deadline:
                        assert gone(doc) and not lost.passed.is_set()
                        time.sleep(1)
                    lost.restored.set()
                    if language == 'go':
                        until(lost.passed.is_set, 60)
                        time.sleep(3)
                    else:
                        until(lambda: lost.passed.is_set() or dropped() > before, 60)
                        for _ in range(20):
                            time.sleep(.5)
                            assert not apart or gone(doc), documents(indexes, doc)
                        if apart and wait > 60:
                            assert dropped() > before and not lost.passed.is_set(), 'the old write was sent'
                    until(lambda: gone(doc) if not apart else settled(), 100)
                    if other:
                        until(lambda: equal(indexes, other) and settled())
                    if apart:
                        return doc, version, other
                raise AssertionError('the deletion always joined the kept write')

            def stale(doc, version, other=None):
                """Go has brought the record back. Rust has not. Both end without it."""
                wid = doc.split('~')[0]
                primary, secondary = documents(indexes, doc)
                assert primary is None, primary
                es(f'/{indexes[1]}/_refresh', port=19202)
                hits = es(f'/{indexes[1]}/_search?q=WorkflowId:%22{wid}%22', port=19202)['hits']['hits']
                expected = {other} - {None}
                if language == 'go':
                    assert secondary and secondary['_version'] == version, (secondary, version)
                    expected.add(doc)
                else:
                    assert secondary is None, secondary
                assert {hit['_id'] for hit in hits} == expected, (hits, expected)
                settings.change({READ: True})
                answer = helper('listed', wid)
                settings.change({READ: False})
                print(db, language, 'read from the secondary', answer, flush=True)
                assert f'Terminated={int(language == "go")}' in answer and f'Running={len(expected - {doc})}' in answer
                refreshed = helper('refreshed', doc)
                assert refreshed.endswith('code=NotFound'), refreshed
                note('the workflow itself is gone')
                if language == 'go':
                    print(db, language, helper('purge', doc), flush=True)
                until(lambda: gone(doc))
                if other:
                    time.sleep(3)
                    assert equal(indexes, other), documents(indexes, other)
                    note('the other run of the same workflow ID keeps its record')

            if kind == 'reuse':
                if n:
                    # The other owner ended with an undelivered write of a workflow that exists.
                    assert state(db)[1] and not equal(indexes, handed), state(db)
                    lost.restored.set()
                    route['holds'] = {}
                    until(lambda: equal(indexes, handed) and settled())
                    note('the next owner delivers the write of a workflow that exists')
                    helper('delete', handed)
                    until(lambda: gone(handed) and settled())
                # No mode changes at all for the first owner. Its task ends because the workflow is gone.
                stale(*outlived('reused', 75, switch=bool(n), reuse=True))
                if not n:
                    handed = closed('handed')
                    lost, _ = retain(handed, switch=False)
                    time.sleep(40)
            elif kind == 'bounded':
                # For Go, remember deletions for longer. That helps up to the new limit only.
                remember('100s')
                if not n:
                    doc, *_ = outlived('bounded', 80)
                    assert gone(doc), documents(indexes, doc)
                    note('within the longer index.gc_deletes, the deletion wins')
                else:
                    stale(*outlived('exceeded', 115))
                remember(None)
            else:
                if n:
                    # The other owner ended with the kept write.
                    lost.restored.set()
                    route['holds'] = {}
                    settings.change({MODE: 'dual'})
                    helper('delete', handed)
                    until(lambda: gone(handed) and settled())
                else:
                    doc, *_ = outlived('fresh', 0)
                    assert gone(doc), documents(indexes, doc)
                    note('within a minute, the deletion still wins')
                stale(*outlived('expired', 75))
                if n:
                    assert gone(handed), documents(indexes, handed)
                    note('a replaced owner does not bring a record back')
                    remember('10m')
                    doc, *_ = outlived('protected', 75)
                    assert gone(doc), documents(indexes, doc)
                    note('with a longer index.gc_deletes, the deletion wins')
                else:
                    handed = closed('handed')
                    lost, _ = retain(handed)
        route['holds'] = {} if n else {SECONDARY: lost} if kind != 'bounded' else {}
    return trace


@contextmanager
def undeletable(db, run):
    """The state of this run can be read, but neither changed nor deleted."""
    holder = subprocess.Popen(['psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1', '-U', 'postgres', '-d', db],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                              env=dict(os.environ, PGPASSWORD='disposable'))
    try:
        holder.stdin.write(f"BEGIN; SELECT 'locked' FROM executions WHERE run_id={run} FOR UPDATE;\n")
        holder.stdin.flush()
        assert holder.stdout.readline().strip() == 'locked'
        yield
        holder.communicate('COMMIT;\n', timeout=15)
        assert holder.returncode == 0, holder.returncode
    finally:
        if holder.poll() is None:
            holder.kill()
            holder.wait()


def unseen_case(kind, first, second):
    """Delayed writes of runs that the secondary never recorded, so that it cannot tell what became of them.

    A record of a run that exists must appear in both languages. Go also creates those of deleted runs,
    Rust never. The second owner works with a store that forgets deletions after five seconds."""
    db = f'{kind}_{first}_{second}'
    indexes, config, settings = lifecycle_setup(db)
    settings.write({'worker.ESProcessorNumOfWorkers': 10, 'worker.ESProcessorBulkActions': 500,
                    'worker.ESProcessorFlushInterval': '1s'})
    trace = []

    def settled():
        return state(db)[1:] == (0, 0)

    def secondary(doc):
        return documents(indexes, doc)[1]

    def refresh_index():
        es(f'/{indexes[1]}/_refresh', port=19202)

    for n, language in enumerate((first, second)):
        def note(*line):
            print(db, language, *line, flush=True)
            trace.append((n, *line))

        def show(*line):
            print(db, language, *line, flush=True)

        def dropped():
            return (base.results / f'{db}-{n}-{language}.log').read_text().count(DROPPED)

        with companions(db, config, n, language), owner(db, config, n, language) as until:
            def outage():
                """Answers 503 to the bulks with a write of the first run of each workflow in `cut.runs`."""
                runs = {}

                def match(actions):
                    found = False
                    for operation, target in actions:
                        wid = target['_id'].split('~')[0]
                        if operation == 'index' and wid in runs:
                            runs[wid] = runs[wid] or target['_id']
                            found |= runs[wid] == target['_id']
                    return found
                cut = Cut(status=503, match=match)
                cut.runs = runs
                route['holds'] = {SECONDARY: cut}
                return cut

            def hold(cut, *wids):
                """Start workflows whose first write stays in a bulk worker and whose task is done."""
                cut.runs.update(dict.fromkeys(wids))
                docs = [helper('start', wid, 'started', 1) for wid in wids]
                # Go flushes its workers in turn and waits for the retries of each. So do not wait here for
                # all writes: after about 20 s their tasks would put copies of them into more workers.
                until(lambda: any(cut.runs[wid] for wid in wids))
                time.sleep(2)
                settings.change({MODE: 'off'})
                until(lambda: settled() and [cut.runs[wid] for wid in wids] == docs, 200)
                assert [secondary(doc) for doc in docs] == [None] * len(docs)
                return docs

            def await_free_worker(cut, doc):
                """Wait until Go starts to retry the kept write that is not of `doc`. The next worker in turn
                has none, so it takes the next request."""
                def last():
                    bulks = [{target['_id'] for _, target in actions} for actions, _ in list(cut.bulks)[-2:]]
                    return len(bulks) == 2 and bulks[1] - {doc} and (doc in bulks[1] or not bulks[0] - {doc})
                until(last, 60)

            def deleted(cut, doc):
                """False if the deletion joined the kept write in a bulk."""
                if kind == 'unseen':
                    await_free_worker(cut, doc)
                helper('delete', doc)

                def joined():
                    return any(operation == 'delete' and target['_id'] == doc
                               for actions, _ in cut.bulks for operation, target in actions)
                until(lambda: documents(indexes, doc)[0] is None, 60)
                if kind == 'unseen':
                    until(lambda: joined() or settled(), 60)
                time.sleep(3)
                return not joined()

            def overtaken(role, *others):
                """The write of a closed run, and the deletion of it that reached the store before."""
                for attempt in range(8):
                    cut = outage()
                    wids = [f'{name}-{n}-{attempt}' for name in (role, *others)]
                    doc, *rest = hold(cut, *wids)
                    helper('finish', doc)
                    until(lambda: values(indexes, doc, 'ExecutionStatus')[0] == 'Terminated' and settled())
                    settings.change({MODE: 'dual'})
                    yield cut, doc, rest
                    if apart[0]:
                        return
                    cut.restored.set()
                    until(settled)
                raise AssertionError('the deletion always joined the kept write')

            def outlast():
                """Wait until the store has forgotten the deletion."""
                # Without the end of its task, the deletion may still wait for the retries of Go's other worker.
                deadline = time.monotonic() + (25 if n else 75) + (20 if kind == 'partial' else 0)
                while time.monotonic() < deadline:
                    refresh_index()
                    assert secondary(doc) is None and not cut.passed.is_set()
                    time.sleep(1)

            def resurrected(doc):
                """Go creates the record of the deleted run. Rust does not."""
                if language == 'rust':
                    for _ in range(20):
                        time.sleep(.5)
                        assert secondary(doc) is None, secondary(doc)
                    assert dropped(), 'nothing was dropped'
                    return False
                until(cut.passed.is_set, 60)
                time.sleep(3)
                return secondary(doc) is not None

            remember = {'index': {'gc_deletes': '5s' if n else None}}
            es(f'/{indexes[1]}/_settings', remember, port=19202)
            apart = [False]
            if kind == 'unseen':
                if n:
                    # Of two writes that the other owner kept, one still had a task.
                    lost.restored.set()
                    route['holds'] = {}
                    until(lambda: equal(indexes, pending) and settled())
                    note('the next owner delivers the write with a task')
                    time.sleep(5)
                    assert secondary(forgotten) is None, secondary(forgotten)
                    helper('refresh', forgotten)
                    until(lambda: equal(indexes, forgotten) and settled())
                    note('a refresh creates the other record')
                for cut, doc, (live,) in overtaken('deleted', 'live'):
                    apart[0] = deleted(cut, doc)
                    show('deletion by another worker', apart[0])
                    if not apart[0]:
                        continue
                    # Another run of that workflow ID. Its record is there before the old write.
                    # Rust has dropped the old write by now, and its workers do not wait for each other.
                    if language == 'go':
                        await_free_worker(cut, doc)
                    other = helper('start', doc.split('~')[0], 'reused', 2)
                    assert other != doc
                    until(lambda: secondary(other) or cut.restored.is_set(), 60)
                    outlast()
                    assert secondary(live) is None, secondary(live)
                    cut.restored.set()
                    until(lambda: equal(indexes, live), 60)
                    note('a run that exists gets its first record from the delayed write')
                    back = resurrected(doc)
                    show('record of the deleted run', back)
                    assert back == (language == 'go'), secondary(doc)
                    until(lambda: equal(indexes, other) and settled())
                    note('the other run of the same workflow ID keeps its record')
                    if back:
                        show(helper('purge', doc))
                    until(lambda: documents(indexes, doc) == [None, None])
                    note('the deleted run has no record')
                if not n:
                    lost = outage()
                    forgotten, = hold(lost, 'forgotten')
                    settings.change({MODE: 'dual'})
                    lost.runs['pending'] = None
                    pending = helper('start', 'pending', 'started', 1)
                    until(lambda: lost.runs['pending'] == pending)
                    time.sleep(2)
                    assert state(db)[1], state(db)
            else:
                for cut, doc, _ in overtaken('stuck'):
                    run = "decode('" + doc.split('~')[1].replace('-', '') + "','hex')"

                    def exists():
                        return sql(db, f'SELECT count(*) FROM executions WHERE run_id={run}') == '1'
                    with undeletable(db, run):
                        apart[0] = deleted(cut, doc)
                        show('deletion by another worker', apart[0])
                        if apart[0]:
                            outlast()
                            cut.restored.set()
                            back = resurrected(doc)
                            assert exists()
                            show('record while the deletion is stuck', back)
                            assert language == 'go' or not back
                    until(lambda: not exists() and settled(), 250)
                    if apart[0]:
                        back = secondary(doc) is not None
                        show('record after the deletion', back)
                        assert language == 'go' or not back
                        if back:
                            show(helper('purge', doc))
                        until(lambda: documents(indexes, doc) == [None, None])
                        note('a stuck deletion ends without a record')

                # The shard may have had another owner, as far as this one can tell.
                before = dropped()
                cut = outage()
                moved, = hold(cut, f'moved-{n}')
                settings.change({MODE: 'dual'})
                # An owner reads the range ID from the shard info, where it is the second field, after the
                # shard ID. Both are small, so each field has two bytes.
                before_bump = state(db)[0]
                sql(db, '''UPDATE shards SET range_id=range_id+1, data=set_byte(data, 3, range_id::int+1)
                    WHERE shard_id=1 AND range_id<127 AND substring(data for 3)=decode('080110','hex')
                    AND get_byte(data, 3)=range_id''')
                bumped = state(db)[0]
                assert bumped == before_bump + 1, (before_bump, bumped)
                try:
                    # Its next write tells the owner, which then loads the shard again.
                    helper('start', f'nudge-{n}', 'nudge', 1)
                except subprocess.CalledProcessError:
                    pass
                until(lambda: state(db)[0] > bumped)
                time.sleep(35)
                cut.restored.set()
                if language == 'go':
                    until(lambda: equal(indexes, moved), 60)
                else:
                    until(lambda: dropped() > before, 60)
                    time.sleep(3)
                    assert secondary(moved) is None and not cut.passed.is_set(), secondary(moved)
                helper('refresh', moved)
                until(lambda: equal(indexes, moved) and settled())
                note('after a change of the owner, a refresh creates the record')
        if n or kind != 'unseen':
            route['holds'] = {}
    return trace


def refused_case(status, first, second):
    """The secondary answers bulks with 400, if one document is in them, or 413, if they have several actions."""
    db = f'refused_{status}_{first}_{second}'
    indexes, config, settings = lifecycle_setup(db)
    settings.write({'worker.ESProcessorNumOfWorkers': 1, 'worker.ESProcessorBulkActions': 50,
                    'worker.ESProcessorFlushInterval': '3s'})
    trace, docs = [], []

    def settled():
        return state(db)[1:] == (0, 0)

    def converged(some):
        return all(equal(indexes, doc) for doc in some)

    def refused(actions):
        if status == 413:
            return len(actions) > 1
        return any(target['_id'] == docs[0] for _, target in actions)

    def write():
        """Update all workflows at once, until one refused bulk has several of them."""
        lost = Cut(status=status, match=refused)
        route['holds'] = {SECONDARY: lost}
        for _ in range(6):
            write.count += 1
            value = f'value-{write.count}'
            with ThreadPoolExecutor(len(docs)) as pool:
                list(pool.map(lambda doc: helper('route', doc, value, write.count), docs))
            until(lambda: all(found[0] == value for found in (values(indexes, doc) for doc in docs)), 60)
            time.sleep(4)
            if any(len({target['_id'] for _, target in actions}) > 1 for actions, _ in lost.bulks):
                return lost
        raise AssertionError('no refused bulk has several documents')
    write.count = 1

    def observe(language):
        """What the store takes while it goes on refusing."""
        old = [documents(indexes, doc)[1] for doc in docs]
        start = time.monotonic()
        if language == 'go':
            time.sleep(45)
            assert [documents(indexes, doc)[1] for doc in docs] == old and state(db)[1], state(db)
            print(db, language, 'valid neighbors blocked', flush=True)
        else:
            until(lambda: converged(docs[1:] if status == 400 else docs), 90)
            print(db, language, 'valid neighbors delivered', f'{time.monotonic() - start:.0f} s', flush=True)
            if status == 400:
                assert not equal(indexes, docs[0]) and state(db)[1], state(db)

    for n, language in enumerate((first, second)):
        with companions(db, config, n, language), owner(db, config, n, language) as until:
            if not n:
                for role in ('bad', 'valid-1', 'valid-2', 'valid-3'):
                    docs.append(helper('start', role, 'started', 1))
                until(lambda: converged(docs) and settled())
                lost = write()
                observe(language)
                settings.change({MODE: 'off'})
                until(settled, 200)
                assert not lost.restored.is_set()
                lost.restored.set()
                if language == 'go':
                    until(lambda: converged(docs))
                time.sleep(8)
                print(db, language, 'equal without a refresh', [equal(indexes, doc) for doc in docs], flush=True)
                assert converged(docs[1:] if status == 400 else docs)
                settings.change({MODE: 'dual'})
                helper('refresh', *docs)
                until(lambda: converged(docs) and settled())
                trace.append((n, 'all documents converge'))
                lost = write()
            else:
                observe(language) if state(db)[1] and language == 'rust' else time.sleep(20)
                lost.restored.set()
                until(lambda: converged(docs) and settled(), 200)
                trace.append((n, 'all documents converge after a restart'))
    route['holds'] = {}
    return trace


def limits_case(kind, first, second):
    """Fill the only bulk worker of the secondary while that store answers 503, then replace its owner."""
    db = f'limit_{kind}_{first}_{second}'
    indexes, config, settings = lifecycle_setup(db)
    actions, size = (1000, 1 << 24) if kind == 'count' else (5000, 20000)
    settings.write({'worker.ESProcessorNumOfWorkers': 1, 'worker.ESProcessorBulkActions': actions,
                    'worker.ESProcessorBulkSize': size, 'worker.ESProcessorFlushInterval': '30s',
                    'worker.ESProcessorAckTimeout': '60s', 'history.visibilityProcessorSchedulerWorkerCount': 2000})
    trace = []

    def settled():
        return state(db)[1:] == (0, 0)

    def copies():
        found = []
        for i, index in enumerate(indexes):
            es(f'/{index}/_refresh', port=19200 + 2*i)
            hits = es(f'/{index}/_search?size=9000&version=true&q=WorkflowId:{kind}*', port=19200 + 2*i)['hits']['hits']
            found.append({hit['_id']: (hit['_version'], hit['_source']) for hit in hits})
        return found

    def matching():
        primary, secondary = copies()
        return primary == secondary

    def full(lost):
        return [(len(items), length) for items, length in lost.bulks if len(items) >= actions or length >= size]

    def fill(prefix, language):
        """More writes than the limit. Returns how many were started."""
        lost = Cut(status=503)
        route['holds'] = {SECONDARY: lost}
        total = 0
        start = time.monotonic()
        while not full(lost):
            assert time.monotonic() - start < 240, lost.bulks[-1:]
            step = 5 if kind == 'bytes' else 1000 - total
            if step:
                helper('burst', prefix, total, total + step, timeout=200)
                total += step
            time.sleep(1)
        helper('burst', prefix, total, total + 6)
        total += 6
        seen = len(full(lost))
        if language == 'go':
            until(lambda: full(lost)[-1][0] > full(lost)[0][0], 200)
        else:
            until(lambda: len(full(lost)) > seen + 12, 300)
            for count, length in full(lost):
                assert count == 1000 if kind == 'count' else size <= length < size + 2000, (count, length)
        print(db, language, prefix, 'started', total, 'bulks', sorted(set(full(lost))), flush=True)
        return lost, total

    for n, language in enumerate((first, second)):
        stopping = False
        start = time.monotonic()
        try:
            with companions(db, config, n, language), owner(db, config, n, language) as until:
                if not n:
                    until(settled, 150)
                    lost, total = fill(f'{kind}-first', language)
                    assert state(db)[1]
                    settings.change({MODE: 'off'})
                    start = time.monotonic()
                    if language == 'go':
                        # Every retry before the change waits for the full worker, which takes one per bulk.
                        time.sleep(90)
                        assert state(db)[1], state(db)
                        print(db, language, 'tasks remain in off during the outage', state(db), flush=True)
                    else:
                        until(settled, 400)
                        print(db, language, 'tasks end in off after', f'{time.monotonic() - start:.0f} s', flush=True)
                    assert not lost.restored.is_set()
                    kept = {target['_id'] for _, target in lost.bulks[-1][0]}
                    lost.restored.set()
                    # Go's worker goes on taking one write per retry, and may have them all by now.
                    assert language == 'go' or len(kept) < total, (len(kept), total)
                    start = time.monotonic()
                    # Rust reads the workflows first, because the store has no record of them. That
                    # includes those of the writes that the full worker never took.
                    until(lambda: kept <= set(copies()[1]), 300)
                    print(db, language, 'kept', len(kept), 'delivered after', f'{time.monotonic() - start:.0f} s', flush=True)
                    until(lambda: settled() and matching(), 300)
                    assert len(copies()[0]) == total, (len(copies()[0]), total)
                    print(db, language, 'rejected', total - len(kept), 'delivered after', f'{time.monotonic() - start:.0f} s', flush=True)
                    trace.append((n, 'every write reaches the secondary without a refresh, still in off'))
                    settings.change({MODE: 'dual'})
                    lost, more = fill(f'{kind}-second', language)
                    total += more
                else:
                    seen = lost.count
                    until(lambda: lost.count > seen)
                    lost.restored.set()
                    until(settled, 300)
                    primary, secondary = copies()
                    assert len(primary) == total and primary == secondary, (len(primary), len(secondary), total)
                    trace.append((n, 'the next owner delivers every pending write'))
                stopping, start = True, time.monotonic()
        except subprocess.TimeoutExpired:
            # Go does not end while a task waits for the full worker. The fixture killed it.
            if n or language != 'go' or not stopping:
                raise
        print(db, language, 'stopped after', f'{time.monotonic() - start:.0f} s', flush=True)
        if not n:
            assert state(db)[1]
            settings.write({'worker.ESProcessorFlushInterval': '250ms'})
    route['holds'] = {}
    return trace


def reconcile(config, *args):
    """Runs the tool. Returns its exit status, the document IDs that it found missing and its summary."""
    done = subprocess.run(['rust/target/debug/examples/reconcile_visibility', '--config', config, '--namespace', 'local', *args],
                          text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=200)
    print('reconcile', *args, done.returncode, done.stdout[-300:], done.stderr[-600:], flush=True)
    lines = done.stdout.splitlines()
    return done.returncode, {line.split()[1] for line in lines if line.startswith('missing ')}, (lines or [''])[-1]


def recovery_case(first, second):
    """Runs that the full worker of the secondary never took, in `off` from then on.

    The process that saw them recovers them in both languages. Once it is gone, nobody does, and the
    tool has to. Runs that were deleted in the meantime stay away: in Go only after a purge."""
    db = f'recovery_{first}_{second}'
    indexes, config, settings = lifecycle_setup(db)
    settings.write({'worker.ESProcessorNumOfWorkers': 1, 'worker.ESProcessorBulkActions': 5000,
                    'worker.ESProcessorBulkSize': 20000, 'worker.ESProcessorFlushInterval': '5s',
                    'worker.ESProcessorAckTimeout': '10s', 'history.visibilityProcessorSchedulerWorkerCount': 2000})
    trace = []
    deleted = set()
    # What the secondary had when it was lost.
    earlier = set()

    def settled():
        return state(db)[1:] == (0, 0)

    def secondary(doc):
        return documents(indexes, doc)[1]

    def copies():
        found = []
        for i, index in enumerate(indexes):
            es(f'/{index}/_refresh', port=19200 + 2*i)
            hits = es(f'/{index}/_search?size=9000&version=true', port=19200 + 2*i)['hits']['hits']
            found.append({hit['_id']: (hit['_version'], hit['_source']) for hit in hits})
        return found

    def rejected(prefix, until):
        """Fills the worker. Then starts runs that it does not take, and ends the writes to that store."""
        total = 0
        for _ in range(6):
            until(settled)
            earlier.clear()
            earlier.update(copies()[1])
            lost = Cut(status=503)
            route['holds'] = {SECONDARY: lost}
            # About 40 fill the worker. A flush in between leaves it busy with the first ones, and it
            # takes hardly any more then.
            helper('burst', f'{prefix}-kept', total, total + 80)
            total += 80
            started = time.monotonic()
            while time.monotonic() - started < 30 and not any(length >= 20000 for _, length in lost.bulks):
                time.sleep(1)
            sizes = [(len(items), length) for items, length in lost.bulks]
            print(db, prefix, 'started', total, 'bulks', sorted(set(sizes)), flush=True)
            if any(length >= 20000 for _, length in sizes):
                break
            lost.restored.set()
        else:
            raise AssertionError('the worker was never full')
        helper('burst', f'{prefix}-live', 0, 20)
        docs = {role: helper('start', f'{prefix}-{role}', 'started', 1) for role in ('closed', 'gone', 'reused')}
        until(lambda: documents(indexes, docs['reused'])[0], 30)
        # Every task has tried once more than the worker could take.
        time.sleep(25)
        settings.change({MODE: 'off'})
        return lost, docs

    for n, language in enumerate((first, second)):
        def note(*line):
            print(db, language, *line, flush=True)
            trace.append((n, *line))

        def show(*line):
            print(db, language, *line, flush=True)

        def erased():
            return not any(documents(indexes, doc)[0] for doc in deleted)

        def outage(prefix, until):
            """Returns the lost bulks, the runs by role and the one that took over a workflow ID."""
            lost, docs = rejected(prefix, until)
            # Everything else goes on.
            started = time.monotonic()
            other = helper('start', f'{prefix}-unrelated', 'started', 1)
            until(lambda: documents(indexes, other)[0], 30)
            show('a write of another run took', f'{time.monotonic() - started:.1f} s', 'pending', state(db)[1])
            if language == 'rust':
                until(settled, 100)
                show('tasks end in off', state(db))
            else:
                time.sleep(45)
                assert state(db)[1], state(db)
                show('tasks remain in off', state(db))
            helper('finish', docs['closed'])
            until(lambda: values(indexes, docs['closed'], 'ExecutionStatus')[0] == 'Terminated', 30)
            for role in ('gone', 'reused'):
                deleted.add(docs[role])
                helper('finish', docs[role])
                helper('delete', docs[role])
            started = time.monotonic()
            while not erased() and time.monotonic() - started < 60:
                time.sleep(1)
            show('deleted during the outage', erased(), f'{time.monotonic() - started:.0f} s')
            assert erased() or language == 'go'
            twin = helper('start', f'{prefix}-reused', 'again', 2)
            assert twin != docs['reused']
            until(lambda: documents(indexes, twin)[0], 30)
            assert not lost.restored.is_set() and not copies_of(prefix), copies_of(prefix)
            kept = {target['_id'] for _, target in lost.bulks[-1][0]}
            show('kept', len(kept), 'of', sum(doc.startswith(prefix) for doc in copies()[0]))
            # Go's worker goes on taking one write per retry.
            assert language == 'go' or not kept & {*docs.values()} and not any('-live-' in doc for doc in kept), kept
            return lost, docs, {other, twin}

        def copies_of(prefix):
            return sorted(doc for doc in copies()[1] if doc.startswith(prefix) and doc not in earlier)

        def absent():
            """Rust never records a deleted run. Go may, from the write that was waiting."""
            back = sorted(doc for doc in deleted if secondary(doc))
            show('records of deleted runs', back)
            assert language == 'go' or not back, back
            for doc in back:
                show(helper('purge', doc))
            until(lambda: not any(secondary(doc) for doc in deleted))

        stopping = False
        try:
            with companions(db, config, n, language), owner(db, config, n, language) as until:
                if n:
                    # Its predecessor knew what the store lacks. This owner does not, in any language.
                    lost.restored.set()
                    until(lambda: settled() and erased(), 200)
                    time.sleep(70)
                    primary, other = copies()
                    missing = set(primary) - set(other)
                    assert {doc for doc in missing if doc.startswith('second-live')} and len(
                        [doc for doc in primary if doc.startswith('second-live')]) == 20, missing
                    show('missing after the restart', len(missing))
                    note('a new owner does not recover the runs', len([doc for doc in missing if doc.startswith('second-live')]))
                    code, found, _ = reconcile(config)
                    assert code == 1 and found == missing, found ^ missing
                    assert copies() == [primary, other]
                    note('the dry run finds them and writes nothing')
                    code, *_ = reconcile(config, '--apply', '--wait', '5')
                    assert code == 2 and copies()[1] == other
                    note('in off, the tool stops after a page')
                    until(settled)
                    settings.change({MODE: 'dual'})
                    code, found, summary = reconcile(config, '--apply')
                    assert code == 0 and found == missing and f'recovered {len(missing)} deleted 0' in summary, summary
                    until(settled)
                    primary, other = copies()
                    assert set(primary) == set(other), set(primary) ^ set(other)
                    stale = sorted(doc for doc in primary if primary[doc] != other[doc])
                    show('stale', stale)
                    if stale:
                        # Their first record was written, and the next ones were not meant to be.
                        helper('refresh', *stale)
                    until(lambda: settled() and len({json.dumps(copy, sort_keys=True) for copy in copies()}) == 1)
                    assert not deleted & set(copies()[1])
                    code, found, _ = reconcile(config)
                    assert code == 0 and not found
                    note('then both stores are equal, without the deleted runs')
                else:
                    until(settled, 150)
                    lost, docs, skipped = outage('first', until)
                    lost.restored.set()
                    started = time.monotonic()

                    def live():
                        primary, other = copies()
                        names = {doc for doc in primary if doc.startswith(('first-live', 'first-kept'))}
                        return names and all(other.get(doc) == primary[doc] for doc in names)
                    until(lambda: live() and settled(), 200)
                    show('recovered after', f'{time.monotonic() - started:.0f} s')
                    note('the owner recovers the runs without a refresh, still in off')
                    until(lambda: secondary(docs['closed']), 100)
                    show('closed run is equal', equal(indexes, docs['closed']))
                    assert language == 'go' or equal(indexes, docs['closed'])
                    # Longer than any retry, and than the store remembers deletions.
                    time.sleep(70)
                    assert not any(secondary(doc) for doc in skipped), skipped
                    note('runs that only ever had writes in off stay out')
                    until(erased)
                    settings.change({MODE: 'dual'})
                    absent()
                    lost, *_ = outage('second', until)
                stopping = True
        except subprocess.TimeoutExpired:
            # Go does not end while a task waits for the full worker. The fixture killed it.
            if n or language != 'go' or not stopping:
                raise
            show('killed')
        if not n:
            assert not lost.restored.is_set() and not [doc for doc in copies()[1] if doc.startswith('second') and doc not in earlier]
    route['holds'] = {}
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
        'closed': [(closed_case, pair) for pair in PAIRS],
        'connections': [(connections_case, pair) for pair in PAIRS],
        'tombstone': [(tombstone_case, ('tombstone', *pair)) for pair in PAIRS],
        'reuse': [(tombstone_case, ('reuse', *pair)) for pair in PAIRS],
        'bounded': [(tombstone_case, ('bounded', *pair)) for pair in PAIRS],
        'unseen': [(unseen_case, ('unseen', *pair)) for pair in PAIRS],
        'partial': [(unseen_case, ('partial', *pair)) for pair in PAIRS],
        'refused-400': [(refused_case, (400, *pair)) for pair in PAIRS],
        'refused-413': [(refused_case, (413, *pair)) for pair in PAIRS],
        'count': [(limits_case, ('count', *pair)) for pair in PAIRS],
        'bytes': [(limits_case, ('bytes', *pair)) for pair in PAIRS],
        'recovery': [(recovery_case, pair) for pair in PAIRS],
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

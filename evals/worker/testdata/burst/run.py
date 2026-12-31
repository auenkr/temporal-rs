"""One loopback TCP relay per Worker, cut together without scripted RPC errors."""
import asyncio
import faulthandler
import json
import os
from pathlib import Path
import random
import re
import time

HOST = '127.0.0.1'
TMP = Path(os.environ['RUNNER_TEMP']) / 'burst'
POLICIES = ('go', 'existing', 'reserve', 'stagger', 'random')
N = 12
SEEDS = (17, 43, 101, 211, 509)


def now():
    return time.time_ns() // 1_000_000


def peak(times):
    return max((sum(t <= x < t + 100 for x in times) for t in times), default=0)


class Relay:
    def __init__(self, policy, index, profile):
        self.policy = policy
        self.margin = 500 + 50 * index if policy == 'stagger' else 1000
        self.port = self.backend = 0
        self.writers = set()
        self.events = {key: [] for key in ('send', 'stored1', 'stored2', 'ready', 'fail', 'reserve', 'connect')}
        self.path = TMP / f'{profile}-{policy}-{index}.log'

    async def accept(self, reader, writer):
        self.events['connect'].append(now())
        self.writers.add(writer)
        try:
            while not self.backend:
                await asyncio.sleep(.001)
            upstream, other = await asyncio.open_connection(HOST, self.backend)
            self.writers.add(other)

            async def pipe(src, dst):
                try:
                    while data := await src.read(65536):
                        dst.write(data)
                        await dst.drain()
                finally:
                    dst.close()
                    self.writers.discard(dst)
            await asyncio.gather(pipe(reader, other), pipe(upstream, writer), return_exceptions=True)
        finally:
            writer.close()
            self.writers.discard(writer)

    async def listen(self):
        self.server = await asyncio.start_server(self.accept, HOST, self.port, reuse_address=True)
        self.port = self.server.sockets[0].getsockname()[1]

    def cut(self):
        self.server.close()
        for writer in tuple(self.writers):
            writer.transport.abort()

    async def start(self):
        await self.listen()
        cmd = [os.environ['GO_PROBE']] if self.policy == 'go' else [os.environ['RUST_PROBE'], '--exact', 'burst_probe', '--nocapture']
        self.proc = await asyncio.create_subprocess_exec(*cmd, env=dict(os.environ, RELAY=f'{HOST}:{self.port}', POLICY=self.policy, MARGIN_MS=str(self.margin)),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
        self.reader = asyncio.create_task(self.read())

    async def read(self):
        with self.path.open('wb') as log:
            async for line in self.proc.stdout:
                log.write(line)
                log.flush()
                if m := re.search(rb'listen 127\.0\.0\.1:(\d+)', line):
                    self.backend = int(m[1])
                if m := re.search(rb'\b(send|stored1|stored2|ready|fail|reserve) (\d{13})\s*$', line):
                    self.events[m[1].decode()].append(int(m[2]))


async def trial(profile, reopen, seed):
    profile = f'{profile}-{seed}'
    print('starting', profile, flush=True)
    group = [Relay(policy, i, profile) for i in range(N) for policy in POLICIES]
    # Independent draws with replacement. Only the reserve margin is seeded.
    rng = random.Random(seed)
    for r in group:
        if r.policy == 'random':
            r.margin = rng.randint(500, 1050)
    print(profile, 'random margins', [r.margin for r in group if r.policy == 'random'], flush=True)
    try:
        for r in group:
            await r.start()
        print('launched', profile, flush=True)
        async with asyncio.timeout(18):
            while not all(r.events['ready'] and r.events['stored1'] for r in group):
                for r in group:
                    if r.proc.returncode is not None:
                        raise RuntimeError(r.path.read_text()[-1500:])
                await asyncio.sleep(.02)
        await asyncio.sleep(.3)
        cut = now()
        print('cut', profile, cut, flush=True)
        for r in group:
            r.cut()
        await asyncio.sleep(10)
        for r in group:
            r.proc.stdin.write(b'fail\n')
        await asyncio.sleep(reopen)
        await asyncio.gather(*(r.listen() for r in group))
        up = now()
        print('up', profile, up, flush=True)
        await asyncio.sleep(max(0, 11.5 - reopen))
        # Observe the entire final-heartbeat deadline. The later activity
        # failure report may still be retrying through the same transport.
        for r in group:
            e = r.events
            assert len(e['ready']) == len(e['stored1']) == len(e['fail']) == 1, (r.path, e)
            assert len(e['stored2']) <= 1 and len(e['reserve']) <= 1, (r.path, e)
            for stored in e['stored2']:
                assert not profile.startswith('late') and any(cut <= t <= stored for t in e['connect']), (r.path, e)
            assert len([t for t in e['send'] if t < cut]) == 1, (r.path, e)
            assert len(e['send']) >= 2 and e['fail'][0] <= e['send'][1] < up, (r.path, e)
            if e['reserve']:
                assert r.policy in ('reserve', 'stagger', 'random') and len(e['send']) >= 3
                assert e['reserve'][0] - e['send'][1] >= 10000 - r.margin - 20, (r.path, e)
                assert e['reserve'][0] <= e['send'][-1] < e['send'][1] + 10000, (r.path, e)
            if r.proc.returncode not in (None, 0):
                raise RuntimeError(r.path.read_text()[-1500:])
        starts = [r.events['fail'][0] for r in group]
        assert max(starts) - min(starts) < 200
        print(profile, 'outage_ms', up-cut, 'failure_spread_ms', max(starts)-min(starts), flush=True)
        for policy in POLICIES:
            rows = [r.events for r in group if r.policy == policy]
            sends = [t for e in rows for t in e['send'][1:]]
            stores = [t for e in rows for t in e['stored2']]
            reserved = [t for e in rows for t in e['reserve']]
            print(profile, policy, 'workers', N, 'stored', len(stores), 'attempts', len(sends),
                  'post_initial_peak100', peak([t for e in rows for t in e['send'][2:]]),
                  'stored_after_reserve', sum(bool(e['reserve'] and e['stored2'] and e['stored2'][0] >= e['reserve'][0]) for e in rows),
                  'reserved', len(reserved), 'reserved_peak100', peak(reserved), 'store_peak100', peak(stores),
                  'reconnected', sum(any(t >= cut for t in e['connect']) for e in rows), flush=True)
        (TMP / f'{profile}.json').write_text(json.dumps(dict(seed=seed, cut=cut, up=up, workers=[dict(policy=r.policy, margin_ms=r.margin, **r.events) for r in group])))
        return group
    finally:
        print('cleanup', profile, flush=True)
        for r in group:
            if hasattr(r, 'server'):
                r.cut()
            if hasattr(r, 'proc') and r.proc.returncode is None:
                r.proc.kill()
        async with asyncio.timeout(5):
            await asyncio.gather(*(r.proc.wait() for r in group if hasattr(r, 'proc')))
            await asyncio.gather(*(r.reader for r in group if hasattr(r, 'reader')))


async def main():
    for profile, reopen in [('early', .25), ('middle', 5), ('late', 10.5)]:
        groups = [await trial(profile, reopen, seed) for seed in SEEDS]
        for policy in POLICIES:
            rows = [[r.events for r in group if r.policy == policy] for group in groups]
            flat = [e for batch in rows for e in batch]
            print('total', profile, policy, 'stores', [sum(len(e['stored2']) for e in batch) for batch in rows],
                  'attempts', sum(len(e['send']) - 1 for e in flat),
                  'reserves', sum(len(e['reserve']) for e in flat),
                  'after_reserve', sum(bool(e['reserve'] and e['stored2']) for e in flat),
                  'retry/reserve/store peaks', [[peak([t for e in batch for t in e[key][skip:]])
                      for batch in rows] for key, skip in [('send', 2), ('reserve', 0), ('stored2', 0)]], flush=True)


if os.environ.get('GITHUB_ACTIONS') == 'true':
    for name in ('GO_PROBE', 'RUST_PROBE'):
        if not os.access(os.environ[name], os.X_OK):
            raise RuntimeError(os.environ[name])
    faulthandler.dump_traceback_later(720)
    asyncio.run(main())

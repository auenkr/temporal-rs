        order = [e['stage'] for e in trace]
        require(order[:2] == ['unowned', 'client-ready'] and order[-1] == 'observed'
                and set(order[2:4]) == {'worker-send', 'client-send'}
                and set(order[4:6]) == {'worker-ok', 'client-ok'}, 'both sends before either OK')
        history = data['before.json']['history']
        log, = (root / arm).glob('*-history-' + history['impl'] + '.log')
        events = [line.split() for line in log.read_text().splitlines() if line.startswith('owner-probe ')]
        require(len(events) == 6 and len({e[2] for e in events}) == 1, 'one shard, six probe events')
        require(all(len(e) == 7 and int(e[1]) == history['pid'] and e[3] == target for e in events), 'same History process and target')
        first, second = (other, request('')) if foreign else (request(''), other)
        steps = [tuple(e[4:]) for e in events]
        expected_steps = [(first, 'enter', '-'), (first, 'acquired', '-'), (first, 'mutating', '-'),
                          (second, 'enter', '-'), (second, 'acquiring', '-'), (second, 'acquired', first)]
        require(sorted(steps) == sorted(expected_steps), 'owner events and lease winner')
        a,b,c,d,e,f = [steps.index(step) for step in expected_steps]
        require(a < b < e < c < f and d < e, 'overlapping handlers and serialized lease')
        print(arm, 'history PID', history['pid'], 'shard', events[0][2], 'owner steps', steps)

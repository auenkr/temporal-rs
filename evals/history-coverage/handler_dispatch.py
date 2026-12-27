#!/usr/bin/env python3
"""Map every HistoryService RPC to the runtime path that serves it.

Verifies the handler claim: explicit `async fn` impls versus the `workflow_methods!`
macro entries. Follows each handler's `api.<method>(` call into the WorkflowApi
impls and classifies the target as implemented, default body, unsupported, or
missing. Structure is read from Rust text with strings and comments masked and braces
matched. Runs only on a disposable Actions runner.
"""
import argparse
import csv
import json
import re
from pathlib import Path

PROTO = 'go/proto/internal/temporal/server/api/historyservice/v1/service.proto'
HANDLER = 'rust/crates/temporal-history/src/handler.rs'
MARKER = re.compile(r'notported|not ported|unimplemented|not implemented|todo!|unreachable!', re.I)
TEST_PARTS = ('/tests', 'tests.rs', '/examples/', '/benches/', 'testing.rs', '/mock')
CLAIM = {'explicit': 41, 'macro': 38}


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def camel_to_snake(name):
    return re.sub(r'(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])', '_', name).lower()


def mask(text):
    """Blank string, char and comment contents, keeping length and newlines."""
    out = list(text)
    n = len(text)

    def blank(a, b):
        for k in range(a, b):
            if out[k] != '\n':
                out[k] = ' '

    i = 0
    while i < n:
        if text.startswith('//', i):
            j = text.find('\n', i)
            j = n if j < 0 else j
            blank(i, j)
            i = j
        elif text.startswith('/*', i):
            j = text.find('*/', i + 2)
            j = n if j < 0 else j + 2
            blank(i, j)
            i = j
        elif text[i] == '"':
            j = i + 1
            while j < n and text[j] != '"':
                j += 2 if text[j] == '\\' else 1
            blank(i + 1, min(j, n))
            i = j + 1
        elif text[i] == "'" and i + 2 < n and text[i + 1] != '\\' and text[i + 2] == "'":
            blank(i + 1, i + 2)
            i += 3
        elif text[i] == "'" and i + 1 < n and text[i + 1] == '\\':
            j = text.find("'", i + 3)
            j = n - 1 if j < 0 else j
            blank(i + 1, j)
            i = j + 1
        else:
            i += 1
    return ''.join(out)


def depth_prefix(masked):
    depth = [0] * (len(masked) + 1)
    cur = 0
    for k, ch in enumerate(masked):
        if ch == '{':
            cur += 1
        elif ch == '}':
            cur -= 1
        depth[k + 1] = cur
    return depth


def match_brace(masked, open_idx):
    require(masked[open_idx] == '{', ('not an open brace', open_idx))
    level = 0
    for k in range(open_idx, len(masked)):
        if masked[k] == '{':
            level += 1
        elif masked[k] == '}':
            level -= 1
            if level == 0:
                return k
    raise ValueError(('unbalanced braces', open_idx))


def fn_extent(masked, start):
    """Return (open, close) of the body after a fn name, or None for a declaration."""
    paren = 0
    for k in range(start, len(masked)):
        ch = masked[k]
        if ch == '(':
            paren += 1
        elif ch == ')':
            paren -= 1
        elif paren == 0 and ch == ';':
            return None
        elif paren == 0 and ch == '{':
            return k, match_brace(masked, k)
    raise ValueError(('no fn extent', start))


def members(text, masked, depth, open_idx, close_idx):
    """Direct fn members of a block: name, has_body, body text (raw), body calls."""
    base = depth[open_idx + 1]
    found = []
    for m in re.finditer(r'\bfn\s+(\w+)', masked[open_idx + 1:close_idx]):
        pos = open_idx + 1 + m.start()
        if depth[pos] != base:
            continue
        extent = fn_extent(masked, open_idx + 1 + m.end())
        if extent is None:
            found.append({'name': m.group(1), 'body': False, 'markers': [], 'calls': set()})
            continue
        o, c = extent
        raw = text[o:c + 1]
        markers = []
        for line in raw.splitlines():
            if MARKER.search(line):
                markers.append(' '.join(line.split())[:140])
        calls = set(re.findall(r'\bapi\.(\w+)\(', masked[o:c + 1]))
        found.append({'name': m.group(1), 'body': True, 'markers': markers, 'calls': calls,
                      'delegates': bool(re.search(r'\bengine\b|\bapi\.', masked[o:c + 1]))})
    return found


def block_after(masked, header):
    for m in re.finditer(header, masked):
        # Headers either end at the open brace (consumed by the match) or before it.
        open_idx = m.end() - 1 if masked[m.end() - 1] == '{' else masked.find('{', m.end())
        require(open_idx >= 0, ('no block after header', header))
        yield open_idx, match_brace(masked, open_idx)


def rust_files(root):
    for path in sorted((root / 'rust').rglob('*.rs')):
        rel = path.relative_to(root).as_posix()
        if any(part in rel.split('/') for part in ('target', 'vendor', 'third_party')):
            continue
        yield rel, path.read_text(errors='replace')


def is_test(rel):
    return any(part in rel for part in TEST_PARTS)


def proto_rpcs(root):
    names = re.findall(r'^\s*rpc (\w+)\(', (root / PROTO).read_text(), re.M)
    require(len(names) == 79 and len(set(names)) == 79, ('rpc count', len(names)))
    return names


def handler_structure(root):
    text = (root / HANDLER).read_text()
    masked = mask(text)
    depth = depth_prefix(masked)
    impls = list(block_after(masked, r'impl\s+history_service_server::HistoryService\s+for\s+HistoryHandler\b'))
    require(len(impls) == 1, ('handler impl count', len(impls)))
    o, c = impls[0]
    explicit = [m for m in members(text, masked, depth, o, c) if m['body']]
    # Confirm the macro body really forwards every entry through api.$method(input).
    macro_defs = list(block_after(masked, r'macro_rules!\s+workflow_methods\b'))
    require(len(macro_defs) == 1, 'macro definition count')
    mo, mc = macro_defs[0]
    generic = '$method' in masked[mo:mc] and 'api.$method(input)' in text[mo:mc]
    invocation = list(block_after(masked, r'\bworkflow_methods!\s*\{'))
    require(len(invocation) == 1, 'macro invocation count')
    io, ic = invocation[0]
    entries = re.findall(r'^\s*([a-z][a-z0-9_]*)\s+[A-Za-z0-9]+Request\s+[A-Za-z0-9]+Response',
                         masked[io:ic], re.M)
    return {'explicit': explicit, 'macro': entries, 'macro_generic': generic, 'text': text, 'masked': masked}


NON_TYPES = {'Option', 'Arc', 'Box', 'Result', 'Send', 'Sync', 'Self', 'Rc', 'Pin', 'Vec', 'Ref', 'RefMut'}


def workflow_api(root):
    """Find what engine.workflows() returns: a dyn trait, or a concrete type."""
    all_hits = []
    for rel, text in rust_files(root):
        masked = mask(text)
        for m in re.finditer(r'\bfn\s+workflows\s*\(', masked):
            stop = [k for k in (masked.find(';', m.start()), masked.find('{', m.start())) if k >= 0]
            sig = ' '.join(masked[m.start():min(stop)].split())
            all_hits.append({'file': rel, 'test_path': is_test(rel), 'signature': sig})
    live = [h for h in all_hits if not h['test_path']]
    require(live, ('no non-test workflows() accessor found', all_hits))
    sig = live[0]['signature']
    ret = sig.split('->', 1)[1] if '->' in sig else ''
    dyn = re.search(r'dyn\s+(\w+)', ret)
    if dyn:
        return 'trait', dyn.group(1), all_hits
    names = [n for n in re.findall(r'\b([A-Z]\w*)\b', ret) if n not in NON_TYPES]
    require(names, ('cannot read workflows() return type', sig))
    return 'type', names[0], all_hits


def api_index(root, kind, name):
    """Map method name -> impl definitions, plus trait declarations and defaults when kind is trait."""
    index = {}
    trait_defs = []
    for rel, text in rust_files(root):
        if is_test(rel):
            continue
        masked = mask(text)
        depth = depth_prefix(masked)
        if kind == 'trait':
            for o, c in block_after(masked, rf'\btrait\s+{name}\b'):
                trait_defs.append((rel, members(text, masked, depth, o, c)))
        for o, c in block_after(masked, rf'\bimpl\b[^;{{]*\b{name}\b[^;{{]*'):
            for m in members(text, masked, depth, o, c):
                index.setdefault(m['name'], []).append(
                    {'file': rel, 'body': m['body'], 'markers': m['markers']})
    if kind == 'trait':
        require(trait_defs, ('trait not found', name))
    else:
        require(index, ('no impl block for type', name))
    trait_members = {}
    for rel, members_list in trait_defs:
        for m in members_list:
            trait_members.setdefault(m['name'], []).append(
                {'file': rel, 'body': m['body'], 'markers': m['markers']})
    return index, trait_members


def status_of(name, index, trait_members):
    impls = index.get(name, [])
    if any(d['body'] and not d['markers'] for d in impls):
        return 'implemented', [d['file'] for d in impls if d['body'] and not d['markers']], []
    if any(d['body'] and d['markers'] for d in impls):
        bad = [d for d in impls if d['body'] and d['markers']]
        return 'unsupported', [d['file'] for d in bad], bad[0]['markers'][:2]
    defaults = trait_members.get(name, [])
    if any(d['body'] and not d['markers'] for d in defaults):
        return 'default-body', [d['file'] for d in defaults if d['body']], []
    if any(d['body'] for d in defaults):
        bad = [d for d in defaults if d['body']]
        return 'unsupported-default', [d['file'] for d in bad], bad[0]['markers'][:2]
    if defaults or impls:
        return 'declared-only', [d['file'] for d in defaults + impls], []
    return 'missing', [], []


def build(root):
    rpcs = proto_rpcs(root)
    handler = handler_structure(root)
    kind, trait, hits = workflow_api(root)
    index, trait_members = api_index(root, kind, trait)

    explicit = {m['name']: m for m in handler['explicit']}
    macro = set(handler['macro'])
    require(handler['macro_generic'], 'macro body no longer forwards through api.$method(input)')
    require(not set(explicit) & {camel_to_snake(r) for r in rpcs if camel_to_snake(r) in macro},
            'name in both explicit and macro')

    rows = []
    for rpc in rpcs:
        snake = camel_to_snake(rpc)
        if snake in explicit:
            kind = 'explicit'
            h = explicit[snake]
            targets = sorted(h['calls'])
            handler_markers = h['markers']
            delegates = h['delegates']
        else:
            require(snake in macro, ('RPC not in handler', rpc))
            kind = 'macro'
            targets = [snake]
            handler_markers = []
            delegates = True
        if handler_markers:
            verdict, files, snippet = 'handler-unsupported', [], handler_markers[:2]
        elif not targets:
            verdict, files, snippet = 'handler-local', [], []
        else:
            statuses = {t: status_of(t, index, trait_members) for t in targets}
            if all(s[0] in ('implemented', 'default-body') for s in statuses.values()):
                verdict = 'implemented' if all(s[0] == 'implemented' for s in statuses.values()) else 'default-body'
            else:
                worst = [f'{t}:{s[0]}' for t, s in statuses.items() if s[0] not in ('implemented', 'default-body')]
                verdict = 'api-' + worst[0].split(':')[1]
            files = sorted({f for s in statuses.values() for f in s[1]})
            snippet = [marker for _t, st in statuses.items() for marker in st[2]][:2]
        rows.append({'rpc': rpc, 'snake': snake, 'handler_kind': kind,
                     'handler_delegates': str(delegates), 'api_targets': ';'.join(targets),
                     'handler_markers': ' | '.join(handler_markers[:2]), 'verdict': verdict,
                     'api_files': ';'.join(files)[:400],
                     'api_markers': ' | '.join(snippet)[:300]})
    return rpcs, rows, handler, f'{kind}:{trait}', hits


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--repo', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    rpcs, rows, handler, trait, hits = build(args.repo)
    counts = {'explicit': sum(r['handler_kind'] == 'explicit' for r in rows),
              'macro': sum(r['handler_kind'] == 'macro' for r in rows)}
    require(counts['explicit'] + counts['macro'] == 79, counts)
    require(len(handler['macro']) == counts['macro'], 'macro entry count')
    verdicts = {}
    for r in rows:
        verdicts[r['verdict']] = verdicts.get(r['verdict'], 0) + 1

    with (args.out / 'handler_dispatch.tsv').open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()), delimiter='\t')
        writer.writeheader()
        writer.writerows(rows)
    summary = {
        'rpc_count': len(rpcs), 'explicit_count': counts['explicit'], 'macro_count': counts['macro'],
        'claim': CLAIM, 'claim_matches': counts == CLAIM,
        'macro_generic_forwarding_verified': handler['macro_generic'],
        'workflow_api': trait, 'workflows_accessors_all_files': hits,
        'verdicts': verdicts,
    }
    (args.out / 'summary.json').write_text(json.dumps(summary, indent=2, sort_keys=True) + '\n')
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()

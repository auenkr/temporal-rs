#!/usr/bin/env python3
"""Map every HistoryService RPC to the runtime path that serves it.

Verifies the handler claim: explicit `async fn` impls versus the `workflow_methods!`
macro entries. Follows each handler's `api.<method>(` call into the workflow API impls.
Each body's unsupported markers are split into direct (unconditional, depth of the
body) and conditional (nested under a branch). The engine-not-configured guard is
excluded because it is a runtime wiring check, not a missing feature. Structure is read
from Rust text with strings and comments masked and braces matched. Runs only on a
disposable Actions runner.
"""
import argparse
import csv
import json
import re
from pathlib import Path

PROTO = 'go/proto/internal/temporal/server/api/historyservice/v1/service.proto'
HANDLER = 'rust/crates/temporal-history/src/handler.rs'
MARKER = re.compile(r'NotPorted|not ported|unimplemented|NOT_IMPLEMENTED|not implemented|todo!|unreachable!',
                    re.I)
GUARD = 'workflow engine not configured'
# engine.workflows().ok_or_else(...)?.method(...) reaches the workflow API without an `api` binding.
CHAINED = re.compile(r'ok_or_else\([^;]*?\)\s*\?\s*\.(\w+)\(')
TEST_PARTS = ('/tests', 'tests.rs', '/examples/', '/benches/', 'testing.rs', '/mock')
NON_TYPES = {'Option', 'Arc', 'Box', 'Result', 'Send', 'Sync', 'Self', 'Rc', 'Pin', 'Vec', 'Ref', 'RefMut'}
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


def markers_in(text, depth, o, c):
    """Unsupported markers in a body: (direct at body depth, conditional nested deeper)."""
    base = depth[o + 1]
    direct, conditional = [], []
    for m in MARKER.finditer(text[o:c + 1]):
        pos = o + m.start()
        start = text.rfind('\n', 0, pos) + 1
        end = text.find('\n', pos)
        line = ' '.join(text[start:len(text) if end < 0 else end].split())
        if GUARD in line:
            continue
        if depth[pos] == base:
            direct.append(line[:140])
        else:
            prev_start = text.rfind('\n', 0, max(start - 1, 0)) + 1
            prev = ' '.join(text[prev_start:start].split())
            conditional.append((prev[-90:] + ' >> ' + line[:110]).strip())
    return direct, conditional


def members(text, masked, depth, open_idx, close_idx):
    """Direct fn members of a block with their body facts."""
    base = depth[open_idx + 1]
    found = []
    for m in re.finditer(r'\bfn\s+(\w+)', masked[open_idx + 1:close_idx]):
        pos = open_idx + 1 + m.start()
        if depth[pos] != base:
            continue
        extent = fn_extent(masked, open_idx + 1 + m.end())
        if extent is None:
            found.append({'name': m.group(1), 'body': False, 'direct': [], 'conditional': [],
                          'calls': set(), 'delegates': False})
            continue
        o, c = extent
        direct, conditional = markers_in(text, depth, o, c)
        calls = set(re.findall(r'\bapi\.(\w+)\(', masked[o:c + 1]))
        calls |= set(CHAINED.findall(masked[o:c + 1]))
        found.append({'name': m.group(1), 'body': True, 'direct': direct, 'conditional': conditional,
                      'calls': calls, 'span': (o, c),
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
    macro_defs = list(block_after(masked, r'macro_rules!\s+workflow_methods\b'))
    require(len(macro_defs) == 1, 'macro definition count')
    mo, mc = macro_defs[0]
    generic = '$method' in masked[mo:mc] and 'api.$method(input)' in text[mo:mc]
    invocation = list(block_after(masked, r'\bworkflow_methods!\s*\{'))
    require(len(invocation) == 1, 'macro invocation count')
    io, ic = invocation[0]
    entries = re.findall(r'^\s*([a-z][a-z0-9_]*)\s+[A-Za-z0-9]+Request\s+[A-Za-z0-9]+Response',
                         masked[io:ic], re.M)
    return {'explicit': explicit, 'macro': entries, 'macro_generic': generic, 'text': text}


NON_TYPES_SET = NON_TYPES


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
    names = [n for n in re.findall(r'\b([A-Z]\w*)\b', ret) if n not in NON_TYPES_SET]
    require(names, ('cannot read workflows() return type', sig))
    return 'type', names[0], all_hits


def api_index(root, kind, name):
    """Method name -> impl definitions, plus trait declarations and defaults for dyn traits."""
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
                index.setdefault(m['name'], []).append({'file': rel, **m})
    require(trait_defs or kind == 'type', ('trait not found', name))
    require(index, ('no impl found for workflow API', name))
    trait_members = {}
    for rel, members_list in trait_defs:
        for m in members_list:
            trait_members.setdefault(m['name'], []).append({'file': rel, **m})
    return index, trait_members


def status_of(name, index, trait_members):
    """Return (status, files, marker snippets) for a workflow API method name."""
    def summarize(entries, clean_word, cond_word, direct_word):
        clean = [d for d in entries if d['body'] and not d['direct'] and not d['conditional']]
        cond = [d for d in entries if d['body'] and not d['direct'] and d['conditional']]
        direct = [d for d in entries if d['body'] and d['direct']]
        if clean:
            return clean_word, [d['file'] for d in clean], []
        if cond:
            return cond_word, [d['file'] for d in cond], cond[0]['conditional'][:2]
        if direct:
            return direct_word, [d['file'] for d in direct], direct[0]['direct'][:2]
        return None

    impl = summarize(index.get(name, []), 'implemented', 'implemented-conditional-unsupported',
                     'unsupported')
    if impl:
        return impl
    default = summarize(trait_members.get(name, []), 'default-body', 'default-conditional-unsupported',
                        'unsupported-default')
    if default:
        return default
    if trait_members.get(name) or index.get(name):
        files = [d['file'] for d in trait_members.get(name, []) + index.get(name, [])]
        return 'declared-only', files, []
    return 'missing', [], []


def build(root):
    rpcs = proto_rpcs(root)
    handler = handler_structure(root)
    require(handler['macro_generic'], 'macro body no longer forwards through api.$method(input)')
    api_kind, api_name, hits = workflow_api(root)
    index, trait_members = api_index(root, api_kind, api_name)

    explicit = {m['name']: m for m in handler['explicit']}
    macro = set(handler['macro'])
    rows = []
    dumps = {}
    for rpc in rpcs:
        snake = camel_to_snake(rpc)
        if snake in explicit:
            handler_kind = 'explicit'
            h = explicit[snake]
            targets = sorted(h['calls'])
            handler_direct = h['direct']
            handler_conditional = h['conditional']
            delegates = h['delegates']
            if handler_conditional:
                o, c = h['span']
                dumps[rpc] = ' '.join(handler['text'][o:c + 1].split())[:900]
        else:
            require(snake in macro, ('RPC not in handler', rpc))
            handler_kind = 'macro'
            targets = [snake]
            handler_direct, handler_conditional = [], []
            delegates = True
        if handler_direct:
            verdict, files, snippets = 'handler-unsupported', [], handler_direct[:2]
        elif not targets:
            verdict, files, snippets = 'handler-local', [], []
        else:
            statuses = {t: status_of(t, index, trait_members) for t in targets}
            states = [s[0] for s in statuses.values()]
            if all(s in ('implemented', 'default-body') for s in states):
                verdict = 'implemented' if all(s == 'implemented' for s in states) else 'default-body'
            elif all(s.startswith(('implemented-conditional', 'default-conditional')) or s in (
                    'implemented', 'default-body') for s in states):
                verdict = 'implemented-conditional-unsupported'
            else:
                bad = [s for s in states if s not in ('implemented', 'default-body')
                       and not s.endswith('conditional-unsupported')]
                verdict = 'api-' + (bad[0] if bad else 'conditional')
            files = sorted({f for s in statuses.values() for f in s[1]})
            snippets = [m for s in statuses.values() for m in s[2]][:2]
        rows.append({'rpc': rpc, 'snake': snake, 'handler_kind': handler_kind,
                     'handler_delegates': str(delegates), 'api_targets': ';'.join(targets),
                     'handler_conditional': ' | '.join(handler_conditional[:2])[:200],
                     'verdict': verdict, 'api_files': ';'.join(files)[:400],
                     'api_markers': ' | '.join(snippets)[:300]})
    return rpcs, rows, handler, f'{api_kind}:{api_name}', hits, dumps


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--repo', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    rpcs, rows, handler, api, hits, dumps = build(args.repo)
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
        'workflow_api': api, 'workflows_accessors_all_files': hits,
        'handler_conditional_bodies': dumps,
        'verdicts': verdicts,
    }
    (args.out / 'summary.json').write_text(json.dumps(summary, indent=2, sort_keys=True) + '\n')
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()

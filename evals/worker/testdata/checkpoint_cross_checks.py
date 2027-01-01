"""The source directory holds its prefix plus the peer's continuation."""
from checkpoint_evidence import arm, before, json, read, reader

returned = read('returned')
assert returned == read('finished') and returned['frontend']['impl'] == 'go'
assert len({stage['frontend']['pid'] for stage in (before,reader,returned)}) == 3
for role in ('worker','history','matching'):
    assert returned[role] == before[role]
for source,destination in [('go','rust'),('rust','go')]:
    folder = arm / (source+'-status')
    digest = json.loads((folder/'issued.json').read_text())
    assert len(digest) == 64 and not (arm/('.'+source+'-cursor')).exists()
    assert json.loads((folder/'consumed.json').read_text()) == {'frontend':destination,'digest':digest}
    print(source, 'continuation consumed by', destination, 'with exact original history')

expected_history = {'gggr': 'go', 'grgr': 'rust'}[arm.name]
assert before['history']['impl'] == expected_history and before['matching']['impl'] == 'go'
assert before['history']['path'] == before['worker' if expected_history == 'rust' else 'frontend']['path']
print('stable History', expected_history, before['history']['pid'], 'both token directions verified')

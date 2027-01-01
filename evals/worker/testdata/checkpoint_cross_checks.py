"""The source directory holds its prefix plus the peer's continuation."""
from checkpoint_evidence import arm, before, json, read, reader, swap_history

returned = read('returned')
assert returned == read('finished') and returned['frontend']['impl'] == 'go'
assert len({stage['frontend']['pid'] for stage in (before,reader,returned)}) == 3
for role in (('worker','matching') if swap_history else ('worker','history','matching')):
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
if swap_history:
    assert len({stage['history']['pid'] for stage in (before,reader,returned)}) == 3
    for source, prior, current in [('go',before,reader),('rust',reader,returned)]:
        takeover = read(source+'-takeover')
        assert takeover == {**prior, 'history':current['history']}
        history = current['history']
        assert {prior['history']['impl'],history['impl']} == {'go','rust'}
        assert history['path'] == before['worker' if history['impl']=='rust' else 'frontend']['path']
        print(source, 'token pending during History replacement',prior['history']['impl'],'to',history['impl'])
else:
    print('stable History', expected_history, before['history']['pid'], 'both token directions verified')

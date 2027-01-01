"""Disposable Actions-only probe of live fair counters on both sides of a handover."""
import json
import os
from pathlib import Path
import re
import sys

assert os.environ['GITHUB_ACTIONS'] == 'true' and os.environ['SQL_HOST'] == '127.0.0.1'
assert os.environ['MATCHING_SKETCH_LOAD'] == 'true'


def prepare():
    temp = Path(os.environ['RUNNER_TEMP'])
    original = Path('go/service/matching/counter/hybrid.go').resolve()
    text = original.read_text()
    assert text.count('func (h *hybridCounter) GetPass(') == 1
    text = text.replace('import (', 'import (\n\t"fmt"', 1)
    text = text.replace('func (h *hybridCounter) GetPass(', 'func (h *hybridCounter) regularPass(')
    overlay = temp / 'hybrid.go'
    overlay.write_text(text + '\n' + Path('evals/scripts/matching-sketch.go.inc').read_text())
    (temp / 'matching-sketch.json').write_text(json.dumps({'Replace': {str(original): str(overlay)}}))

    crate = Path('rust/crates/temporal-matching')
    sketch = crate / 'src/counter/sketch.rs'
    with sketch.open('a') as out:
        out.write('\nimpl CountMinSketch { pub(super) fn eval_state(&self) -> (usize, usize) { (self.params.width, self.shadow_row) } }\n')
    hybrid = crate / 'src/counter/hybrid.rs'
    text = hybrid.read_text()
    start = text.index('impl Counter for HybridCounter {')
    end = text.index('    fn estimate_distinct_keys', start)
    regular = text[start:end].replace('impl Counter for HybridCounter', 'impl HybridCounter').replace('fn get_pass(', 'fn regular_pass(')
    wrapper = '''}
impl Counter for HybridCounter {
    fn get_pass(&mut self, key: &str, base: i64, inc: i64) -> i64 {
        let pass = self.regular_pass(key, base, inc);
        if inc > 0 && matches!(key, "promoted" | "cyan") {
            self.exercise_sketch(key, base);
        }
        pass
    }
'''
    hybrid.write_text(text[:start] + regular + wrapper + text[end:] + '\n' + (crate / 'evals/sketch_load.rs').read_text())


def verify():
    results = Path(os.environ['RESULTS'])
    for label, old, new in [('baseline', 'go', 'go'), ('rust_go_1', 'go', 'rust'),
                            ('go_rust_1', 'rust', 'go'), ('rust_rust_1', 'rust', 'rust')]:
        logs = sorted((results / (label + '-logs') / 'peer').glob('*-matching-*.log'))
        assert len(logs) == 3, logs
        for path, impl, phase in zip(logs, [old, new], ['promoted', 'cyan']):
            assert path.name.endswith('-' + impl + '.log'), path
            trace = re.findall(r'sketch-load (\w+) ((?:\d+ ){6}\d+)', path.read_text(errors='replace'))
            assert len(trace) == 8, (path, trace)
            previous = None
            worst = 0
            for block, (tag, row) in enumerate(trace, 1):
                rounds, width, grows, rotations, *values = map(int, row.split())
                assert tag == phase and rounds == block * 4096, (path, row)
                assert 100 <= width <= 10000, (path, row)
                if previous:
                    for i, (value, prior) in enumerate(zip(values, previous)):
                        target = 4096 * (1000 >> i)
                        worst = max(worst, abs(value - prior - target) / target)
                previous = values
            print(label, impl, phase, 'width', width, 'growths', grows, 'rotations', rotations,
                  'max relative window error', worst, 'final', values, flush=True)
            assert width > 100 and grows > 0 and rotations >= 2 and worst <= 0.05, path


if sys.argv[1] == 'prepare':
    prepare()
else:
    verify()

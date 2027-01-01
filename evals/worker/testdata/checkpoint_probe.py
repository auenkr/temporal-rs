import os
from pathlib import Path

assert os.environ['GITHUB_ACTIONS'] == 'true' and os.environ['SQL_HOST'] == '127.0.0.1'
assert os.environ['CHECKPOINT_BYTES'] in ('1048575', '1048576', '1048577')
# These two probes only run in the disposable service build. The regular Rust
# test constructs genuine large member lists and runs without instrumentation.
crate = Path('rust/crates/temporal-worker')
def probe(file, needle, addition):
    path = crate / 'src/batcher' / file
    text = path.read_text()
    assert text.count(needle) == 1
    path.write_text(text.replace(needle, addition + needle))

probe('activity/recovery.rs', '            check_size(&details)?;',
      '            let details = include!("../../../tests/checkpoint_padding.rs.inc");\n')
probe('activity.rs', '        let list = async {', '        eprintln!("synthetic listing page={number}");\n')

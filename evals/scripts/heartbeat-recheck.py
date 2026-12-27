import json
import os
from pathlib import Path


if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("EVALS_SCENARIO") != "history_heartbeat_dispatch":
    raise SystemExit("requires the disposable heartbeat job")


def replace_once(source, anchor, replacement):
    if source.count(anchor) != 1:
        raise RuntimeError(f"expected one config hook: {anchor}")
    return source.replace(anchor, replacement)


runner = Path(os.environ["RUNNER_TEMP"])
overlay = runner / "whn.json"
mapping = json.loads(overlay.read_text())
config = Path("go/service/history/configs/config.go").resolve()
patched = runner / "whn-config.go"
source = replace_once(config.read_text(), "import (", 'import (\n "sync/atomic"')
getter = "dynamicconfig.WorkflowHeartbeatNotificationRolloutPercent.Get(dc)"
source = replace_once(source, getter, f"whnRecheck({getter})")
patched.write_text(source + '''
func whnRecheck(original dynamicconfig.IntPropertyFnWithNamespaceFilter) dynamicconfig.IntPropertyFnWithNamespaceFilter {
    var reads atomic.Uint64
    return func(namespace string) int {
        if namespace != "whn-recheck" { return original(namespace) }
        percent := 0
        if reads.Add(1) == 1 { percent = 100 }
        println("WHN_RECHECK", percent)
        return percent
    }
}
''')
mapping["Replace"][str(config)] = str(patched)
overlay.write_text(json.dumps(mapping))

setting = Path("rust/crates/temporal-dynamicconfig/src/setting.rs")
lookup = "let values = collection.client().get_value(setting.key);"
setting.write_text(replace_once(setting.read_text(), lookup, '''
                if setting.key == crate::keys::WORKFLOW_HEARTBEAT_NOTIFICATION_ROLLOUT_PERCENT.key()
                    && P::constraints(args).as_ref()[0].namespace == "whn-recheck"
                {
                    use std::sync::atomic::{AtomicBool, Ordering};
                    static FIRST: AtomicBool = AtomicBool::new(true);
                    let percent = if FIRST.swap(false, Ordering::SeqCst) { 100 } else { 0 };
                    eprintln!("WHN_RECHECK {percent}");
                    return setting.convert(&crate::Value::Int(percent)).unwrap();
                }
                ''' + lookup))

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
for owner in ("go", "rust"):
    if (runner / f"whn-{owner}-detached").exists():
        raise RuntimeError("detached marker must be absent before build")
overlay = runner / "whn.json"
mapping = json.loads(overlay.read_text())
config = Path("go/service/history/configs/config.go").resolve()
patched = runner / "whn-config.go"
source = replace_once(config.read_text(), "import (", 'import (\n "sync/atomic"; "time"; "os"')
timeout = "dynamicconfig.WorkflowHeartbeatNotificationDispatchTimeout.Get(dc)"
source = replace_once(source, timeout, f"whnDeadline({timeout})")
getter = "dynamicconfig.WorkflowHeartbeatNotificationRolloutPercent.Get(dc)"
source = replace_once(source, getter, f"whnRecheck({getter})")
source += '''
func whnDeadline(original dynamicconfig.DurationPropertyFnWithNamespaceFilter) dynamicconfig.DurationPropertyFnWithNamespaceFilter {
    return func(namespace string) time.Duration {
        if namespace == "whn-withdraw" { println("WHN_WITHDRAW_TIMEOUT") }
        if namespace != "whn-deadline" { return original(namespace) }
        seconds := 1
        if _, err := os.Stat(WHN_FILE); err == nil { seconds = 4 }
        println("WHN_DEADLINE", seconds)
        return time.Duration(seconds)*time.Second
    }
}
func whnRecheck(original dynamicconfig.IntPropertyFnWithNamespaceFilter) dynamicconfig.IntPropertyFnWithNamespaceFilter {
    var reads atomic.Uint64
    return func(namespace string) int {
        if namespace == "whn-deadline" { println("WHN_DEADLINE_ROLLOUT 100"); return 100 }
        if namespace != "whn-recheck" && namespace != "whn-withdraw" { return original(namespace) }
        percent := 0
        if reads.Add(1) == 1 { percent = 100 }
        println("WHN_RECHECK", percent)
        return percent
    }
}
'''
flag = json.dumps(str(runner / "whn-go-detached"))
patched.write_text(replace_once(source, "WHN_FILE", flag))
sender = Path("go/service/history/workflow/workflow_heartbeat_notification.go").resolve()
go = replace_once(sender.read_text(), 'import (', 'import (\n "os"')
go = replace_once(go, 'go func() {', '''go func() {
        if notification.namespaceName == "whn-deadline" {
            if err := os.WriteFile(WHN_FILE, nil, 0600); err != nil { panic(err) }
        }'''.replace("WHN_FILE", flag))
go_sender = runner / "whn-sender.go"
go_sender.write_text(go)
mapping["Replace"][str(sender)] = str(go_sender)
mapping["Replace"][str(config)] = str(patched)
overlay.write_text(json.dumps(mapping))

setting = Path("rust/crates/temporal-dynamicconfig/src/setting.rs")
sender = Path("rust/crates/temporal-server/src/services/history/heartbeat.rs")
flag = json.dumps(str(runner / "whn-rust-detached"))
sender.write_text(replace_once(sender.read_text(), 'tokio::spawn(async move {', '''tokio::spawn(async move {
            if namespace == "whn-deadline" {
                std::fs::write(WHN_FILE, b"").unwrap();
            }'''.replace("WHN_FILE", flag)))
lookup = "let values = collection.client().get_value(setting.key);"
setting.write_text(replace_once(setting.read_text(), lookup, '''
                if setting.key == crate::keys::WORKFLOW_HEARTBEAT_NOTIFICATION_DISPATCH_TIMEOUT.key() {
                    match P::constraints(args).as_ref()[0].namespace {
                        "whn-withdraw" => eprintln!("WHN_WITHDRAW_TIMEOUT"),
                        "whn-deadline" => {
                            let seconds = if std::path::Path::new(WHN_FILE).exists() { 4 } else { 1 };
                            eprintln!("WHN_DEADLINE {seconds}");
                            return setting.convert(&crate::Value::Int(seconds)).unwrap();
                        }
                        _ => {}
                    }
                }
                if setting.key == crate::keys::WORKFLOW_HEARTBEAT_NOTIFICATION_ROLLOUT_PERCENT.key()
                {
                    let constraints = P::constraints(args);
                    let namespace = constraints.as_ref()[0].namespace;
                    if namespace == "whn-deadline" {
                        eprintln!("WHN_DEADLINE_ROLLOUT 100");
                        return setting.convert(&crate::Value::Int(100)).unwrap();
                    }
                    if namespace == "whn-withdraw" || namespace == "whn-recheck" {
                    use std::sync::atomic::{AtomicBool, Ordering};
                    static FIRST: AtomicBool = AtomicBool::new(true);
                    let percent = if FIRST.swap(false, Ordering::SeqCst) { 100 } else { 0 };
                    eprintln!("WHN_RECHECK {percent}");
                    return setting.convert(&crate::Value::Int(percent)).unwrap();
                    }
                }
                '''.replace("WHN_FILE", flag) + lookup))

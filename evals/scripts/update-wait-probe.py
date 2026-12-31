"""Disposable Actions instrumentation around History's pending outcome wait."""
import json
import os
from pathlib import Path

if os.getenv("GITHUB_ACTIONS") != "true":
    raise SystemExit("Actions fixture only")
log = json.dumps(str(Path(os.environ["RUNNER_TEMP"]) / "update-waits.log"))


def patch(name, old, new):
    path = Path(name)
    source = path.read_text()
    if source.count(old) != 1:
        raise SystemExit(f"unexpected wait site in {name}")
    path.write_text(source.replace(old, new.replace("WAIT_LOG", log)))


go = "go/service/history/workflow/update/update.go"
patch(go, 'import (\n', 'import (\n\t"os"\n')
patch(go, 'var outcome *updatepb.Outcome\n\t\toutcome, err = u.outcome.Get(stCtx)', r'''var outcome *updatepb.Outcome
        probe := func(event string) {
            file, e := os.OpenFile(WAIT_LOG, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
            if e != nil { panic(e) }
            defer file.Close()
            if _, e = file.WriteString(u.id+" "+event+"\n"); e != nil { panic(e) }
        }
        pending := !u.outcome.Ready()
        if pending { probe("enter") }
        outcome, err = u.outcome.Get(stCtx)
        if pending {
            if errors.Is(err, context.Canceled) { probe("cancel") } else { probe("return") }
        }''')

patch("rust/crates/temporal-history/src/workflow/update/mod.rs",
      "match self.wait(&self.outcome, end, deadline).await? {", r'''
            struct Probe<'a>(&'a str, bool);
            impl Probe<'_> {
                fn record(&self, event: &str) {
                    use std::io::Write;
                    let mut file = std::fs::OpenOptions::new().create(true).append(true).open(WAIT_LOG).unwrap();
                    file.write_all(format!("{} {}\n", self.0, event).as_bytes()).unwrap();
                }
            }
            impl Drop for Probe<'_> {
                fn drop(&mut self) {
                    if self.1 { self.record("cancel"); }
                }
            }
            let mut probe = Probe(self.id(), !self.outcome.is_ready());
            if probe.1 { probe.record("enter"); }
            let result = self.wait(&self.outcome, end, deadline).await;
            if probe.1 { probe.1 = false; probe.record("return"); }
            match result? {''')

# Hold exactly the armed request before registry creation. The harness
# removes the arm only after reaping History. Never admit on a gate timeout.
if os.getenv("EVALS_BEFORE_ADMISSION") == "true":
    api = "go/service/history/api/updateworkflow/api.go"
    patch(api, 'import (\n', 'import (\n\t"os"\n')
    anchor = "if u.upd, alreadyExisted, err = updateReg.FindOrCreate(ctx, updateID); err != nil {"
    patch(api, anchor, r'''
        if target, e := os.ReadFile(WAIT_LOG+".arm"); e == nil && string(target) == updateID {
            if e = os.WriteFile(WAIT_LOG+".held", target, 0600); e != nil { panic(e) }
            select {
            case <-ctx.Done(): return nil, ctx.Err()
            case <-time.After(30*time.Second): panic("pre-admission gate expired")
            }
        }
        ''' + anchor)
    anchor = "let (update, existed) = registry"
    patch("rust/crates/temporal-history/src/engine/updates.rs", anchor, r'''
        if std::fs::read_to_string(concat!(WAIT_LOG, ".arm")).ok().as_deref() == Some(id) {
            std::fs::write(concat!(WAIT_LOG, ".held"), id).unwrap();
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            panic!("pre-admission gate expired");
        }
        ''' + anchor)

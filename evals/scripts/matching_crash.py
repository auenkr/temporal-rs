"""Hold the first successful AddActivityTask response inside either disposable server."""
import json
from pathlib import Path


def instrument(tmp, src, out):
    handler = Path('go/service/matching/handler.go').resolve()
    code = handler.read_text().replace('import (', 'import (\n\t"fmt"\n\t"os"', 1)
    pos = code.index('\tif syncMatch {', code.index('func (h *Handler) AddActivityTask('))
    code = code[:pos] + r'''    if phase := os.Getenv("MATCHING_PHASE"); phase != "" && err == nil && !syncMatch && request.GetStamp() == 1 && len(request.GetComponentRef()) > 0 {
        line := []byte(fmt.Sprintf("%d %s 1", os.Getpid(), request.GetTaskQueue().GetName()))
        path := os.Getenv("PICKUP_GATE")+"/transfer-"
        if e := os.WriteFile(path+phase, line, 0600); e != nil { return nil, e }
        if phase == "accepted" {
            <-ctx.Done()
            _ = os.WriteFile(path+"disconnected", line, 0600)
            return nil, ctx.Err()
        }
    }
''' + code[pos:]
    overlay = tmp / 'matching-crash.go'
    overlay.write_text(code)
    (tmp / 'pickup.json').write_text(json.dumps({'Replace': {str(src): str(out), str(handler): str(overlay)}}))

    rust = Path('rust/crates/temporal-matching/src/handler.rs')
    code = rust.read_text()
    pos = code.index('        let r = request.get_ref();', code.index('    async fn add_activity_task('))
    code = code[:pos] + '''        let input = request.get_ref();
        let gate = std::env::var("MATCHING_PHASE").ok().filter(|_| input.stamp == 1 && !input.component_ref.is_empty())
            .map(|phase| (phase, input.task_queue.as_ref().unwrap().name.clone()));
''' + code[pos:]
    pos = code.index('            Ok(Response::new(AddActivityTaskResponse', pos)
    code = code[:pos] + '''            if let Some((phase, queue)) = gate {
                let dir = std::path::PathBuf::from(std::env::var("PICKUP_GATE").unwrap());
                let line = format!("{} {queue} 1", std::process::id());
                std::fs::write(dir.join(format!("transfer-{phase}")), &line).unwrap();
                if phase == "accepted" {
                    struct Held(std::path::PathBuf);
                    impl Drop for Held {
                        fn drop(&mut self) { let _ = std::fs::write(&self.0, "canceled"); }
                    }
                    let _held = Held(dir.join("transfer-disconnected"));
                    std::future::pending::<()>().await;
                }
            }
''' + code[pos:]
    rust.write_text(code)

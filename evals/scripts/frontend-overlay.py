"""Build a temporary evals client with gRPC completion tracing, never modify servers."""
import json
from pathlib import Path
import shutil
import subprocess
import sys

root = Path(sys.argv[1]).resolve()
root.mkdir(parents=True, exist_ok=True)
module = 'google.golang.org/grpc'
source = subprocess.check_output(['go', 'list', '-m', '-f', '{{.Dir}}', module], text=True).strip()
if not source:
    raise RuntimeError('download the pinned gRPC module first')
grpc = root / 'grpc'
shutil.copytree(source, grpc)
grpc.chmod(0o755)
stream = grpc / 'stream.go'
stream.chmod(0o644)
text = stream.read_text()

def inject(anchor, replacement):
    global text
    if text.count(anchor) != 1:
        raise RuntimeError('unexpected pinned source at ' + anchor)
    text = text.replace(anchor, replacement)

inject('type clientStream struct {', 'type clientStream struct {\n evalWindow string\n evalPeer frontendPeer')
inject('cs := &clientStream{', 'cs := &clientStream{\n evalWindow: frontendWindow(),')
inject('cs.finished = true', 'cs.finished = true\n if cs.evalWindow != "" { cs.opts = combine(cs.opts, []CallOption{Peer(&cs.evalPeer)}); defer traceFrontend(cs, err) }')
stream.write_text(text)
(grpc / 'frontend_eval.go').write_text(r'''package grpc
import (
    "os"
    "strings"
    "google.golang.org/grpc/peer"
    "google.golang.org/grpc/status"
)
type frontendPeer = peer.Peer
func frontendWindow() string {
    b, err := os.ReadFile(os.Getenv("FRONTEND_TRACE_DIR") + "/window")
    if os.IsNotExist(err) { return "" }
    if err != nil { panic(err) }
    return string(b)
}
func traceFrontend(cs *clientStream, err error) {
    if cs.evalPeer.Addr == nil { return }
    file := "/calls.tsv"
    if cs.evalPeer.Addr.String() != "127.0.0.1:7233" {
        if (cs.evalWindow != "frontend_quota" && cs.evalWindow != "frontend_rejoin" && cs.evalWindow != "frontend_crash") || cs.evalPeer.Addr.String() != "127.0.0.1:7333" { return }
        file = "/peer-calls.tsv"
    }
    method := cs.callHdr.Method
    if !strings.HasPrefix(method, "/temporal.api.workflowservice.v1.WorkflowService/") &&
       !strings.HasPrefix(method, "/temporal.api.operatorservice.v1.OperatorService/") &&
       !strings.HasPrefix(method, "/temporal.server.api.adminservice.v1.AdminService/") { return }
    f, e := os.OpenFile(os.Getenv("FRONTEND_TRACE_DIR")+file, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
    if e != nil { panic(e) }
    if _, e = f.WriteString(cs.evalWindow+"\t"+method+"\t"+status.Code(err).String()+"\n"); e != nil { panic(e) }
    if e = f.Close(); e != nil { panic(e) }
}
''')
# Keep relative replacements for the pinned server and testx in the evals module.
for suffix in ('mod', 'sum'):
    shutil.copyfile('go.' + suffix, root / ('trace.' + suffix))
subprocess.run(['go', 'mod', 'edit', '-modfile=' + str(root / 'trace.mod'), '-replace=' + module + '=' + str(grpc)], check=True)
main = Path('cmd/evals/main.go').resolve()
text = main.read_text()
inject('dir := os.Getenv("MATCHING_TRACE_DIR")\n\t\twindow :=', 'dir := os.Getenv("FRONTEND_TRACE_DIR")\n\t\twindow :=')
inject('"os"', '"os"\n "os/exec"')
inject('s := runScenario(ctx, env, scenario, n)', '''proof := func() error {
    cmd := exec.Command("python3", "scripts/frontend-proof.py", dir, scenario.Name, fmt.Sprint(c.PIDs()["frontend"]))
    cmd.Stderr = os.Stderr
    return cmd.Run()
}
if err := proof(); err != nil { return err }
s := runScenario(ctx, env, scenario, n)
if s.Status == report.Passed { if err := proof(); err != nil { return err } }''')
(root / 'main.go').write_text(text)
(root / 'overlay.json').write_text(json.dumps({'Replace': {str(main): str(root / 'main.go')}}))

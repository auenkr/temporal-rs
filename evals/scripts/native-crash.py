import json
import os
from pathlib import Path

if os.environ.get("GITHUB_ACTIONS") != "true":
    raise SystemExit("only disposable Actions builds")

root = Path(os.environ["RUNNER_TEMP"])
source = Path("go/service/frontend/admin_handler.go").resolve()
body = source.read_text()
ack = "case *adminservice.StreamWorkflowReplicationMessagesRequest_SyncReplicationState:"
frame = "case *historyservice.StreamWorkflowReplicationMessagesResponse_Messages:"
for anchor in (ack, frame, 'import ('):
    if body.count(anchor) != 1:
        raise SystemExit(f"unexpected pinned frontend: {anchor}")
body = body.replace('import (', 'import (\n\t"os"')
body = body.replace(ack, ack + r'''
                if gate := os.Getenv("SOURCE_CRASH_GATE"); gate != "" && serverClusterShardID.ShardID == 1 {
                    if _, err := os.Stat(gate); err == nil {
                        id := attr.SyncReplicationState.GetInclusiveLowWatermark()
                        if err := os.WriteFile(gate+".held", []byte(fmt.Sprint(id)), 0600); err != nil {
                            return
                        }
                        continue
                    }
                }''')
body = body.replace(frame, frame + r'''
                if gate := os.Getenv("SOURCE_CRASH_GATE"); gate != "" && serverClusterShardID.ShardID == 1 {
                    for _, task := range attr.Messages.GetReplicationTasks() {
                        if attrs := task.GetHistoryTaskAttributes(); attrs != nil {
                            path := gate+".frames"
                            file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
                            if err != nil { return err }
                            fmt.Fprintln(file, attrs.GetRunId(), task.GetSourceTaskId())
                            file.Close()
                        }
                    }
                }''')
target = root / "native-crash.go"
target.write_text(body)
(root / "native-crash.json").write_text(json.dumps({"Replace": {str(source): str(target)}}))

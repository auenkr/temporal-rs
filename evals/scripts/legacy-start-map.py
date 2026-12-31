"""Actions-only old writer simulation. Leave both readers untouched."""
import os
from pathlib import Path

if os.getenv("GITHUB_ACTIONS") != "true" or os.getenv("EVALS_LEGACY_START_MAP") != "true":
    raise SystemExit("isolated legacy start fixture only")


def patch(name, old, new, count):
    path = Path(name)
    source = path.read_text()
    if source.count(old) != count:
        raise SystemExit(f"unexpected serialization sites in {name}")
    path.write_text(source.replace(old, new))


anchor = "func (t *serializerImpl) WorkflowExecutionStateToBlob(info *persistencespb.WorkflowExecutionState) (*commonpb.DataBlob, error) {"
patch("go/common/persistence/serialization/serializer.go", anchor, anchor + '''
    if strings.HasPrefix(info.GetCreateRequestId(), "eval-legacy-") {
        info = proto.CloneOf(info)
        delete(info.RequestIds, info.CreateRequestId)
    }''', 1)

patch("rust/crates/temporal-persistence/src/manager/execution.rs",
      "execution_state: self.execution_state.to_blob()?,", '''
            execution_state: {
                let mut state = self.execution_state.clone();
                let id = state.create_request_id.clone();
                if id.starts_with("eval-legacy-") {
                    state.request_ids.remove(&id);
                }
                state.to_blob()?
            },''', 2)

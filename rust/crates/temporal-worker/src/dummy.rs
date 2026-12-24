//! A workflow that only reserves its workflow ID for a while (`service/worker/dummy`). The CHASM
//! scheduler starts it, so that no other host makes a workflow for the same schedule.

use temporal_common::go::Duration;
use temporal_workflow::Registry;

pub const WORKFLOW_TYPE: &str = "temporal-sys-dummy-workflow";
/// How long hosts may differ in their dynamic configuration.
const RESERVED: Duration = Duration::from_secs(15 * 60);

pub fn register(registry: &mut Registry) {
    registry.workflow(WORKFLOW_TYPE, |context, _| async move {
        context.sleep(RESERVED).await?;
        Ok(None)
    });
}

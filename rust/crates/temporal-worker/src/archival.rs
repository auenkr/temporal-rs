//! Optional S3 upload progress for callers running inside a remote activity.

use temporal_common::payload::{ENCODING, encoding};
use temporal_persistence::archival::HistoryProgress;
use temporal_proto::temporal::api::common::v1::Payload;
use temporal_workflow::{ActivityContext, value};

/// Pass to `HistoryProvider::archive_with_progress` for one upload per activity.
/// The worker owns throttling and delivery. A crash may lose the latest update.
pub struct ArchiveHeartbeat<'a>(pub &'a ActivityContext);

impl HistoryProgress for ArchiveHeartbeat<'_> {
    fn load(&self) -> Option<Vec<u8>> {
        let payload = value::first(self.0.info.heartbeat_details.as_ref())?;
        let wire = payload.metadata.get(ENCODING)?;
        (&wire[..] == encoding::JSON.as_bytes()).then(|| payload.data.to_vec())
    }

    fn record(&self, checkpoint: &[u8]) {
        let payload = Payload {
            metadata: [(ENCODING.into(), encoding::JSON.into())].into(),
            data: checkpoint.to_vec().into(),
            ..Default::default()
        };
        self.0.heartbeat(Some(value::single(payload)));
    }
}

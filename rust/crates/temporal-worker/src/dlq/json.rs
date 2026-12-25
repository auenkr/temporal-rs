//! Tasks as the Go workflow hands them to the activity that enqueues them: a slice of messages is not
//! a message, so `encoding/json` writes the fields of the Go structs.

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use temporal_proto::temporal::{api::common::v1::DataBlob, server::api::common::v1::HistoryTask};

fn is_zero(value: &i32) -> bool {
    *value == 0
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct HistoryTaskJson {
    #[serde(skip_serializing_if = "is_zero")]
    shard_id: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    blob: Option<DataBlobJson>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct DataBlobJson {
    #[serde(skip_serializing_if = "is_zero")]
    encoding_type: i32,
    /// In Base64.
    #[serde(skip_serializing_if = "String::is_empty")]
    data: String,
}

impl From<HistoryTask> for HistoryTaskJson {
    fn from(task: HistoryTask) -> Self {
        Self {
            shard_id: task.shard_id,
            blob: task.blob.map(|blob| DataBlobJson {
                encoding_type: blob.encoding_type,
                data: STANDARD.encode(&blob.data),
            }),
        }
    }
}

impl TryFrom<HistoryTaskJson> for HistoryTask {
    type Error = base64::DecodeError;

    fn try_from(task: HistoryTaskJson) -> Result<Self, Self::Error> {
        let blob = task.blob.map(|blob| {
            Ok(DataBlob {
                encoding_type: blob.encoding_type,
                data: STANDARD.decode(blob.data)?.into(),
            })
        });
        Ok(Self {
            shard_id: task.shard_id,
            blob: blob.transpose()?,
        })
    }
}

//! Common user-data state and sliding rate window for migration parents.
use super::user_data;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
pub(super) struct UserData {
    pub(super) page_size: i64,
    #[serde(rename = "RPS", serialize_with = "user_data::rate")]
    pub(super) rps: f64,
}

#[derive(Default, Clone, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
pub(super) struct Done {
    pub(super) done: bool,
    pub(super) failure_message: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
pub(super) struct Sample {
    count: i64,
    timestamp: DateTime<Utc>,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
pub(super) struct Window {
    pub(super) max_size: usize,
    pub(super) data: Option<VecDeque<Sample>>,
}

impl Window {
    pub(super) fn sample(&mut self, timestamp: DateTime<Utc>, count: i64) -> f64 {
        let data = self.data.get_or_insert_with(VecDeque::new);
        if data.len() >= self.max_size {
            data.pop_front();
        }
        data.push_back(Sample { count, timestamp });
        let first = &data[0];
        let elapsed = (timestamp - first.timestamp).num_nanoseconds().unwrap_or(0);
        if count <= first.count || elapsed <= 0 {
            0.0
        } else {
            (count - first.count) as f64 / (elapsed as f64 / 1e9)
        }
    }
}

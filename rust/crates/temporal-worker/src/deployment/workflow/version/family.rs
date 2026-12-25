//! Failure details consumed by the Go deployment client's queue-family cache.
use murmur3::murmur3_x64_128_of_slice;
use temporal_common::payload::{ENCODING, encoding};
use temporal_persistence::serialization::json;
use temporal_proto::temporal::server::api::deployment::v1::{
    MaxTaskQueuesInVersionFailureDetails, TaskQueueFamilySummary, VersionLocalState,
};

use super::{Error, value};

pub(super) fn limit_error(state: &VersionLocalState, limit: i32) -> Error {
    // Go uses the SDK default failure converter even when workflow inputs
    // use PreferProtoDataConverter. Its failure details are protobuf JSON.
    let details = MaxTaskQueuesInVersionFailureDetails {
        task_queue_family_summary: Some(summary(state)),
    };
    let mut payload = value::message(&details);
    payload.data = match json::encode(&details) {
        Ok(data) => data.into(),
        Err(err) => return Error::application(err.to_string(), "Internal", false),
    };
    payload
        .metadata
        .insert(ENCODING.to_owned(), encoding::PROTO_JSON.into());
    Error::application(
        format!("maximum number of task queues ({limit}) have been registered in deployment"),
        "errMaxTaskQueuesInVersion",
        false,
    )
    .with_details(value::single(payload))
}

fn summary(state: &VersionLocalState) -> TaskQueueFamilySummary {
    let families = &state.task_queue_families;
    if families.is_empty() {
        return TaskQueueFamilySummary::default();
    }
    // bits-and-blooms/bloom v3.7.1, EstimateParameters at a 1% false-positive rate.
    let n = families.len() as f64;
    let ln2 = std::f64::consts::LN_2;
    let bits = (-n * 0.01_f64.ln() / (ln2 * ln2)).ceil() as u64;
    let hashes = (ln2 * bits as f64 / n).ceil() as u64;
    let mut words = vec![0_i64; bits.div_ceil(64) as usize];
    // Insertion only sets bits, so iteration order cannot affect the result.
    for name in families.keys() {
        let mut bytes = name.as_bytes().to_vec();
        let a = murmur3_x64_128_of_slice(&bytes, 0);
        bytes.push(1);
        let b = murmur3_x64_128_of_slice(&bytes, 0);
        let base = [a as u64, (a >> 64) as u64];
        let stride = [b as u64, (b >> 64) as u64];
        for i in 0..hashes {
            let delta = stride[(i.div_ceil(2) % 2) as usize];
            let bit = base[(i % 2) as usize].wrapping_add(i.wrapping_mul(delta)) % bits;
            words[(bit / 64) as usize] |= 1_i64 << (bit % 64);
        }
    }
    TaskQueueFamilySummary {
        count: families.len() as i32,
        bloom_filter_size: bits as i64,
        bloom_filter_hash_count: hashes as i32,
        bloom_filter_words: words,
    }
}

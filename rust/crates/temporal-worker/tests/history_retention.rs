use std::{fs, path::PathBuf};

use chrono::TimeDelta;
use prost::Message;
use temporal_common::{error::ServiceError, timestamp::from_proto_timestamp};
use temporal_proto::temporal::server::api::{
    adminservice::v1::DeleteWorkflowExecutionRequest,
    historyservice::v1::DescribeMutableStateResponse,
};
use temporal_worker::scanner::history::retention_proposal;

#[test]
#[ignore = "requires the pinned Go history scavenger fixtures"]
fn history_retention_matches_go() {
    let dir = PathBuf::from(std::env::var_os("RETENTION_DIR").unwrap());
    let read = |name: &str| fs::read(dir.join(name)).unwrap();
    let stamp = prost_types::Timestamp::decode(read("now").as_slice()).unwrap();
    let now = from_proto_timestamp(Some(&stamp));
    let buffer = TimeDelta::hours(2);
    let namespace = || ("fixture".to_owned(), TimeDelta::hours(24));
    let mut proposals = 0;
    for name in [
        "running",
        "cache-only",
        "buffer",
        "expired",
        "missing-time",
        "missing-ns",
        "lookup-error",
        "admin-error",
    ] {
        let bytes = read(&format!("{name}.state"));
        let response = DescribeMutableStateResponse::decode(bytes.as_slice()).unwrap();
        let mut called = false;
        let result = retention_proposal(&response, now, buffer, |id| {
            called = true;
            assert_eq!(id, "ns-id");
            match name {
                "missing-ns" => Err(ServiceError::namespace_not_found("fixture")),
                "lookup-error" => Err(ServiceError::unavailable("fixture error")),
                _ => Ok(namespace()),
            }
        });
        assert_eq!(called, !matches!(name, "running" | "cache-only"));
        if name == "lookup-error" {
            assert_eq!(result.unwrap_err().message(), "fixture error");
            continue;
        }
        let expected = dir.join(format!("{name}.request"));
        let want = expected.exists().then(|| {
            DeleteWorkflowExecutionRequest::decode(fs::read(expected).unwrap().as_slice()).unwrap()
        });
        assert_eq!(result.unwrap(), want, "{name}");
        proposals += usize::from(want.is_some());
        if name == "expired" {
            let boundary = now - TimeDelta::hours(1);
            for (offset, eligible) in [(0, false), (1, true)] {
                let at = boundary + TimeDelta::nanoseconds(offset);
                let request = retention_proposal(&response, at, buffer, |_| Ok(namespace()));
                assert_eq!(request.unwrap().is_some(), eligible);
            }
        }
    }
    assert_eq!(proposals, 3);
}

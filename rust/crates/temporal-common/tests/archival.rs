use std::{env, fs, path::PathBuf};

use temporal_common::archival::{ArchiveRequest, HistoryRequest, read_history_page, write_history};

#[test]
#[ignore = "requires pinned Go filestore fixtures"]
fn cross_read_visibility() {
    use temporal_common::archival::{read_visibility_page, write_visibility};

    let root = PathBuf::from(env::var_os("ARCHIVE_DIR").unwrap());
    let first = read_visibility_page(&root, "ns", 1, &[]).unwrap();
    let token = fs::read(root.join("go.visibility.token")).unwrap();
    assert_eq!(first.next_page_token, token);
    fs::write(root.join("rust.visibility.token"), first.next_page_token).unwrap();
    let second = read_visibility_page(&root, "ns", 1, &token).unwrap();
    let last = read_visibility_page(&root, "ns", 1, &second.next_page_token).unwrap();
    assert!(last.records.is_empty());
    assert!(last.next_page_token.is_empty());
    assert!(read_visibility_page(&root, "ns", 1, b"bad").is_err());
    let mut record = first.records[0].clone();
    assert_ne!(record.run_id, second.records[0].run_id);
    assert_eq!(record.workflow_id, "workflow/雪");
    assert_eq!(record.search_attributes["CustomKeywordField"], "雪");
    assert_eq!(record.history_length, 4);
    assert_eq!(record.close_time.unwrap().nanos, 123456789);
    let output = root.join("rust");
    for _ in 0..2 {
        write_visibility(&output, &record, 0o600, 0o700).unwrap();
        write_visibility(&output, &second.records[0], 0o600, 0o700).unwrap();
    }
    let page = read_visibility_page(&output, "ns", 3, &[]).unwrap();
    assert_eq!(page.records, [record.clone(), second.records[0].clone()]);
    record.namespace_id = "../outside".into();
    assert!(write_visibility(&output, &record, 0o600, 0o700).is_err());
}

#[test]
#[ignore = "requires pinned Go filestore fixtures"]
fn cross_read_history() {
    let directory = PathBuf::from(env::var_os("ARCHIVE_DIR").unwrap());
    let mut request = HistoryRequest {
        namespace_id: "ns",
        workflow_id: "workflow/雪",
        run_id: "run",
        close_failover_version: None,
        next_page_token: None,
        page_size: 2,
    };
    let first = read_history_page(&directory, &request).unwrap();
    assert_eq!(first.batches.len(), 2);
    assert_eq!(first.batches[1].events[1].event_id, 3);
    let token = fs::read(directory.join("go.token")).unwrap();
    let rust_token = first.next_page_token.unwrap();
    assert_eq!(rust_token, token);
    fs::write(directory.join("rust.token"), rust_token).unwrap();
    request.close_failover_version = Some(9);
    let older = read_history_page(&directory, &request).unwrap();
    assert_eq!(older.batches[0].events[0].event_id, 99);
    request.next_page_token = Some(&token);
    let last = read_history_page(&directory, &request).unwrap();
    assert_eq!(last.batches[0].events[0].event_id, 4);
    assert!(last.next_page_token.is_none());
    request.next_page_token = Some(br#"{"CloseFailoverVersion":10,"NextBatchIdx":99}"#);
    assert!(read_history_page(&directory, &request).is_err());
    let mut batches = first.batches;
    batches.extend(last.batches);
    let output = directory.join("rust");
    let mut archive = ArchiveRequest {
        namespace_id: request.namespace_id,
        workflow_id: request.workflow_id,
        run_id: request.run_id,
        close_failover_version: 10,
        next_event_id: 5,
    };
    write_history(&output, &archive, &batches).unwrap();
    archive.next_event_id = 6;
    assert!(write_history(&output, &archive, &batches).is_err());
    request.next_page_token = None;
    request.close_failover_version = None;
    request.page_size = 10;
    assert_eq!(
        read_history_page(&output, &request).unwrap().batches,
        batches
    );
}

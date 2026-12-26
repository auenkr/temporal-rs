use std::{env, fs, path::PathBuf};

use temporal_common::archival::{HistoryRequest, read_history_page};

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
    assert_eq!(first.jsonpb_batches.len(), 2);
    assert_eq!(first.jsonpb_batches[1]["events"][1]["eventId"], "3");
    let token = fs::read(directory.join("go.token")).unwrap();
    let rust_token = first.next_page_token.unwrap();
    assert_eq!(rust_token, token);
    fs::write(directory.join("rust.token"), rust_token).unwrap();
    request.close_failover_version = Some(9);
    let older = read_history_page(&directory, &request).unwrap();
    assert_eq!(older.jsonpb_batches[0]["events"][0]["eventId"], "99");
    request.next_page_token = Some(&token);
    let last = read_history_page(&directory, &request).unwrap();
    assert_eq!(last.jsonpb_batches[0]["events"][0]["eventId"], "4");
    assert!(last.next_page_token.is_none());
    request.next_page_token = Some(br#"{"CloseFailoverVersion":10,"NextBatchIdx":99}"#);
    assert!(read_history_page(&directory, &request).is_err());
}

use std::{env, fs, path::PathBuf};

use temporal_common::archival::{ArchiveRequest, HistoryRequest, read_history_page, write_history};

#[test]
#[ignore = "requires pinned Go S3 parser fixtures"]
fn s3_time_prefixes() {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct Case {
        query: String,
        prefix: String,
        error: String,
    }

    let root = PathBuf::from(env::var_os("ARCHIVE_DIR").unwrap());
    let data = fs::read(root.join("s3-time.json")).unwrap();
    let cases: Vec<Case> = serde_json::from_slice(&data).unwrap();
    assert_eq!(cases.len(), 12);
    let mut differences = Vec::new();
    for case in cases {
        let actual = temporal_common::archival::visibility_prefix(&case.query);
        let expected = if case.error.is_empty() {
            Ok(case.prefix)
        } else {
            Err(case.error)
        };
        if actual != expected {
            differences.push((case.query, expected, actual));
        }
    }
    assert!(differences.is_empty(), "{differences:#?}");

    // The shared index parser must still format GCS filters in UTC.
    let query = "CloseTime='2023-11-15T00:13:21+02:00' AND SearchPrecision='Hour'";
    let (prefix, _) = temporal_common::archival::gcs_filter(query).unwrap();
    assert_eq!(prefix, "closeTimeout_2023-11-14T22");
}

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
fn mixed_visibility_resume() {
    use temporal_common::archival::{query_visibility_page, write_visibility};

    let root = PathBuf::from(env::var_os("ARCHIVE_DIR").unwrap());
    let query = "CloseTime > 1700000001123456789 AND CloseTime <= '2023-11-14T22:13:21.123456793Z'";
    let first = query_visibility_page(&root, "mixed", 1, &[], query).unwrap();
    let saved = fs::read_to_string(root.join("mixed-go.token")).unwrap();
    assert_eq!(first.next_page_token, saved.as_bytes());
    assert_eq!(first.records[0].run_id, "go-4");
    for offset in [2, 3] {
        let mut record = first.records[0].clone();
        record.run_id = format!("rust-{offset}");
        record.close_time.as_mut().unwrap().nanos = 123_456_789 + offset;
        write_visibility(&root, &record, 0o600, 0o700).unwrap();
    }

    let resume = |token: &[u8]| query_visibility_page(&root, "mixed", 2, token, query).unwrap();
    let middle = resume(saved.as_bytes());
    assert_eq!(middle.records.len(), 2);
    assert_eq!(middle.records[0].run_id, "rust-3");
    for field in ["lastRunId", "lastRunID"] {
        let camel = saved
            .replace("LastCloseTime", "lastCloseTime")
            .replace("LastRunID", field);
        let alternate = resume(camel.as_bytes());
        assert_eq!(alternate.records, middle.records);
        assert_eq!(alternate.next_page_token, middle.next_page_token);
    }
    let last = resume(&middle.next_page_token);
    assert_eq!(last.records.len(), 2);
    assert_eq!(last.records[1].run_id, "go-1");
    let mut tied = [&middle.records[1].run_id, &last.records[0].run_id];
    tied.sort();
    assert_eq!(tied.map(String::as_str), ["go-2", "rust-2"]);
    assert!(!last.next_page_token.is_empty());
    let end = resume(&last.next_page_token);
    assert!(end.records.is_empty());
    assert!(end.next_page_token.is_empty());
    fs::write(root.join("mixed-rust.token"), middle.next_page_token).unwrap();
}

#[test]
#[ignore = "requires pinned Go filestore fixtures"]
fn cross_read_filters() {
    use temporal_common::archival::{
        query_visibility_page, read_visibility_page, write_visibility,
    };
    use temporal_common::error::ErrorKind;

    #[derive(serde::Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct Case {
        query: String,
        input: String,
        output: String,
        runs: Vec<String>,
        error: String,
    }

    let root = PathBuf::from(env::var_os("ARCHIVE_DIR").unwrap());
    let data = fs::read(root.join("go.filtered.json")).unwrap();
    let cases: Vec<Case> = serde_json::from_slice(&data).unwrap();
    let all = read_visibility_page(&root, "filters", 20, &[]).unwrap();
    assert_eq!(all.records.len(), 15);
    for record in &all.records {
        write_visibility(&root.join("rust"), record, 0o600, 0o700).unwrap();
    }
    let mut tokens = Vec::new();
    for case in cases {
        let query = &case.query;
        let result = query_visibility_page(&root, "filters", 2, case.input.as_bytes(), query);
        if !case.error.is_empty() {
            let error = result.expect_err(query);
            assert!(
                matches!(error.kind(), ErrorKind::InvalidArgument),
                "{query}"
            );
            if query != "CloseTime = 'bad'" {
                assert_eq!(error.message(), case.error, "{query}");
            }
            tokens.push(String::new());
            continue;
        }
        let page = result.expect(query);
        let token = String::from_utf8(page.next_page_token).unwrap();
        assert_eq!(token, case.output, "{query}");
        tokens.push(token);
        assert_eq!(page.records.len(), case.runs.len(), "{query}");
        for (record, run) in page.records.iter().zip(case.runs) {
            let expected = all.records.iter().find(|item| item.run_id == run).unwrap();
            assert_eq!(record, expected, "{query}");
        }
    }
    let data = serde_json::to_vec(&tokens).unwrap();
    fs::write(root.join("rust.filtered.json"), data).unwrap();
}

#[test]
#[ignore = "requires pinned Go filestore fixtures"]
fn interrupted_history_read() {
    let root = PathBuf::from(env::var_os("ARCHIVE_DIR").unwrap());
    let mut request = HistoryRequest {
        namespace_id: "ns",
        workflow_id: "workflow/雪",
        run_id: "interrupted",
        close_failover_version: None,
        next_page_token: None,
        page_size: 10,
    };
    let all = read_history_page(&root, &request).unwrap();
    assert!(all.next_page_token.is_none());
    let ids: Vec<_> = all
        .batches
        .iter()
        .flat_map(|batch| batch.events.iter().map(|event| event.event_id))
        .collect();
    assert_eq!(ids, (1..=10).collect::<Vec<_>>());

    let saved = fs::read(root.join("interrupt-go.token")).unwrap();
    request.next_page_token = Some(&saved);
    request.page_size = 3;
    let middle = read_history_page(&root, &request).unwrap();
    assert_eq!(middle.batches, all.batches[1..3]);
    let cursor = middle.next_page_token.unwrap();
    assert_eq!(cursor, fs::read(root.join("interrupt-want.token")).unwrap());
    fs::write(root.join("interrupt-rust.token"), &cursor).unwrap();
    request.next_page_token = Some(&cursor);
    request.page_size = 10;
    let tail = read_history_page(&root, &request).unwrap();
    assert_eq!(tail.batches, all.batches[3..]);
    assert!(tail.next_page_token.is_none());

    let archive = ArchiveRequest {
        namespace: "fixture",
        namespace_id: request.namespace_id,
        workflow_id: request.workflow_id,
        run_id: request.run_id,
        close_failover_version: 10,
        next_event_id: 11,
    };
    let output = root.join("rust");
    let ids = [archive.namespace_id, archive.workflow_id, archive.run_id];
    let prefix = temporal_common::archival::prefix(ids);
    let target = output.join(format!("{prefix}_10.history"));
    // A directory at the final path blocks the staged file's rename.
    fs::create_dir_all(&target).unwrap();
    assert!(write_history(&output, &archive, &all.batches).is_err());
    fs::remove_dir(&target).unwrap();
    // Retry over the same partial bytes an interrupted Go writer could leave.
    let original = fs::read(root.join(target.file_name().unwrap())).unwrap();
    fs::write(&target, &original[..original.len() / 2]).unwrap();
    request.next_page_token = None;
    assert!(read_history_page(&output, &request).is_err());
    write_history(&output, &archive, &all.batches).unwrap();
    let retried = read_history_page(&output, &request).unwrap();
    assert_eq!(retried.batches, all.batches);
    assert!(retried.next_page_token.is_none());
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
    let camel = fs::read(directory.join("camel.token")).unwrap();
    request.next_page_token = Some(&camel);
    let resumed = read_history_page(&directory, &request).unwrap();
    assert_eq!(resumed.batches, first.batches[1..]);
    assert_eq!(resumed.next_page_token.as_ref(), Some(&token));
    let null_index = fs::read(directory.join("null-index.token")).unwrap();
    request.next_page_token = Some(&null_index);
    let restarted = read_history_page(&directory, &request).unwrap();
    assert_eq!(restarted.batches, first.batches);
    assert_eq!(restarted.next_page_token.as_ref(), Some(&token));
    request.next_page_token = Some(br#"{"CloseFailoverVersion":10,"NextBatchIdx":"0"}"#);
    assert_eq!(
        read_history_page(&directory, &request).unwrap_err(),
        temporal_common::error::ServiceError::invalid_argument("next page token is corrupted")
    );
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
        namespace: "fixture",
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

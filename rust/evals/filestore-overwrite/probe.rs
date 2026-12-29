use std::{env, path::PathBuf};
use temporal_common::{archival::*, error::ErrorKind};

#[test]
fn probe() {
    let seed = PathBuf::from(env::var_os("SEED").unwrap());
    let root = PathBuf::from(env::var_os("ROOT").unwrap());
    let phase = env::var("PHASE").unwrap();
    if env::var("KIND").unwrap() == "history" {
        let req = HistoryRequest {
            namespace_id: "ns", workflow_id: "workflow/雪", run_id: "run",
            close_failover_version: Some(10), next_page_token: None, page_size: 10,
        };
        let want = read_history_page(&seed, &req).unwrap().batches;
        assert_eq!(want.len(), 3);
        if phase == "write" {
            let archive = ArchiveRequest {
                namespace_id: "ns", workflow_id: "workflow/雪", run_id: "run",
                close_failover_version: 10, next_event_id: 5,
            };
            write_history(&root, &archive, &want).unwrap();
            return;
        }
        let got = read_history_page(&root, &req);
        if phase == "removed" || phase == "empty" {
            let err = got.err().unwrap();
            println!("history {:?}", err.kind());
            assert!(matches!((phase.as_str(), err.kind()),
                ("removed", ErrorKind::NotFound(_)) | ("empty", ErrorKind::Internal)));
        } else {
            let page = got.unwrap();
            assert_eq!(page.batches, want);
            assert!(page.next_page_token.is_none());
        }
    } else {
        let want = read_visibility_page(&seed, "ns", 10, &[]).unwrap().records;
        assert_eq!(want.len(), 1);
        if phase == "write" {
            write_visibility(&root, &want[0], 0o600, 0o700).unwrap();
            return;
        }
        let got = read_visibility_page(&root, "ns", 10, &[]);
        if phase == "empty" {
            let err = got.err().unwrap();
            println!("visibility {:?}", err.kind());
            assert!(matches!(err.kind(), ErrorKind::Internal));
        } else {
            let page = got.unwrap();
            assert!(page.next_page_token.is_empty());
            if phase == "removed" {
                assert!(page.records.is_empty());
                println!("visibility returned zero records");
            } else {
                assert_eq!(page.records, want);
            }
        }
    }
}

#[test]
fn cursor() {
    use std::fs;
    let root = PathBuf::from(env::var_os("ROOT").unwrap());
    let input = fs::read(env::var_os("INPUT").unwrap()).unwrap();
    let size = env::var("SIZE").unwrap().parse().unwrap();
    let page = read_visibility_page(&root, "filters", size, &input).unwrap();
    let ids: Vec<_> = page.records.iter().map(|r| &r.run_id).collect();
    fs::write(env::var_os("IDS").unwrap(), serde_json::to_vec(&ids).unwrap()).unwrap();
    fs::write(env::var_os("OUTPUT").unwrap(), page.next_page_token).unwrap();
}

#[test]
fn version() {
    use std::fs;
    let token = fs::read(env::var_os("INPUT").unwrap()).unwrap();
    let req = HistoryRequest {
        namespace_id: "ns", workflow_id: "workflow/雪", run_id: "run",
        close_failover_version: (env::var("PIN").unwrap() == "yes").then_some(10),
        next_page_token: (!token.is_empty()).then_some(token.as_slice()), page_size: 1,
    };
    let root = PathBuf::from(env::var_os("ROOT").unwrap());
    let result = read_history_page(&root, &req);
    let path = env::var_os("RESULT").unwrap();
    if env::var("MISS").unwrap() == "yes" {
        assert!(matches!(result.err().unwrap().kind(), ErrorKind::NotFound(_)));
        fs::write(path, "missing").unwrap();
        return;
    }
    let page = result.unwrap();
    assert_eq!(page.batches.len(), 1);
    assert_eq!(page.batches[0].events.len(), 1);
    let event = &page.batches[0].events[0];
    fs::write(path, format!("{}/{}", event.version, event.event_id)).unwrap();
    fs::write(env::var_os("OUTPUT").unwrap(), page.next_page_token.unwrap_or_default()).unwrap();
}

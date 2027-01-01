use super::*;
use chrono::{TimeDelta, Utc};
use prost::Message;
use std::sync::Mutex;
use temporal_common::{error::ServiceError, go::Duration, timestamp::to_proto_timestamp};
use temporal_dynamicconfig::{MemoryClient, client::OverrideGuard};
use temporal_persistence::manager::history::{
    DeleteHistoryBranchRequest, GetAllHistoryTreeBranchesResponse, HistoryBranchDetail,
};
use temporal_proto::temporal::server::api::persistence::v1::HistoryBranch;
use temporal_workflow::{ActivityInfo, value};

use crate::scanner::history;

struct Inventory {
    settings: Arc<MemoryClient>,
    changes: Mutex<Vec<OverrideGuard>>,
    described: Mutex<Vec<String>>,
    deleted: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl history::Branches for Inventory {
    async fn page(
        &self,
        _: i32,
        token: Vec<u8>,
    ) -> Result<GetAllHistoryTreeBranchesResponse, ServiceError> {
        assert!(token.is_empty());
        let rows = [("raise", 2), ("protected", 2), ("lower", 5), ("orphan", 2)];
        let branches = rows
            .into_iter()
            .map(|(name, hours)| HistoryBranchDetail {
                info: format!("ns:{name}:run"),
                fork_time: Some(to_proto_timestamp(Utc::now() - TimeDelta::hours(hours))),
                branch_info: Some(HistoryBranch {
                    branch_id: name.into(),
                    ..Default::default()
                }),
            })
            .collect();
        Ok(GetAllHistoryTreeBranchesResponse {
            branches,
            next_page_token: vec![],
        })
    }

    async fn describe(&self, ns: &str, workflow: &str, run: &str) -> Result<(), ServiceError> {
        assert_eq!((ns, run), ("ns", "run"));
        self.described.lock().unwrap().push(workflow.into());
        let hours = match workflow {
            "raise" => 4,
            "lower" => 1,
            _ => return Err(ServiceError::not_found("missing")),
        };
        let key = &keys::HISTORY_SCANNER_DATA_MIN_AGE;
        let age = Duration::from_hours(hours);
        let guard = self.settings.override_setting(key, age);
        self.changes.lock().unwrap().push(guard);
        Ok(())
    }

    async fn delete(&self, request: DeleteHistoryBranchRequest) -> Result<(), ServiceError> {
        let branch = HistoryBranch::decode(request.branch_token.as_slice()).unwrap();
        self.deleted.lock().unwrap().push(branch.branch_id);
        Ok(())
    }
}

#[tokio::test]
async fn live_minimum_age_protects_the_next_branch_on_the_same_page() {
    let settings = MemoryClient::new();
    let inventory = Arc::new(Inventory {
        settings: settings.clone(),
        changes: Mutex::default(),
        described: Mutex::default(),
        deleted: Mutex::default(),
    });
    let namespace = "evals-history-age";
    let mut global = isolated(namespace);
    global.config = Collection::new(settings.clone());
    let shards = std::num::NonZeroU32::new(4).unwrap();
    let global = global.with_history_scanner(inventory.clone(), shards, Arc::new(Offline));
    let (_, registry) = global
        .queues(false)
        .into_iter()
        .find(|(queue, _)| *queue == history::TASK_QUEUE)
        .unwrap();
    // Change the value after queue registration and twice during one activity.
    let key = &keys::HISTORY_SCANNER_DATA_MIN_AGE;
    let _initial = settings.override_setting(key, Duration::from_hours(1));
    let context = history_context(namespace);
    let result = registry
        .dispatch_for_test(context, None)
        .await
        .unwrap()
        .unwrap();
    let counts: serde_json::Value = value::from_json(value::first(result.as_ref())).unwrap();
    assert_eq!(counts["SuccessCount"], 3);
    assert_eq!(counts["SkipCount"], 1);
    assert_eq!(counts["ErrorCount"], 0);
    let eligible = inventory.described.lock().unwrap().join(",");
    assert_eq!(eligible, "raise,lower,orphan");
    if let Ok(path) = std::env::var("SCANNER_AGE_RESULT") {
        assert_eq!(eligible, std::fs::read_to_string(path).unwrap());
    }
    assert_eq!(inventory.deleted.lock().unwrap().as_slice(), ["orphan"]);
}

fn history_context(namespace: &str) -> ActivityContext {
    let now = Utc::now();
    ActivityContext {
        info: ActivityInfo {
            activity_id: "1".into(),
            activity_type: history::ACTIVITY.into(),
            attempt: 1,
            namespace: namespace.into(),
            task_queue: history::TASK_QUEUE.into(),
            workflow_type: history::WORKFLOW_TYPE.into(),
            workflow_execution: Default::default(),
            scheduled_time: now,
            started_time: now,
            deadline: now + TimeDelta::hours(1),
            heartbeat_timeout: temporal_workflow::Duration::from_secs(300),
            is_local: false,
            heartbeat_details: None,
        },
        cancel: CancellationToken::new(),
        heartbeat: None,
    }
}

struct Blocked {
    entered: tokio::sync::mpsc::UnboundedSender<String>,
    release: tokio::sync::Semaphore,
}

#[async_trait::async_trait]
impl history::Branches for Blocked {
    async fn page(
        &self,
        size: i32,
        token: Vec<u8>,
    ) -> Result<GetAllHistoryTreeBranchesResponse, ServiceError> {
        assert_eq!(size, 100);
        assert!(token.is_empty());
        Ok(GetAllHistoryTreeBranchesResponse {
            branches: (0..11)
                .map(|i| HistoryBranchDetail {
                    info: format!("ns:row-{i}:run"),
                    fork_time: Some(to_proto_timestamp(Utc::now() - TimeDelta::hours(72))),
                    branch_info: Some(HistoryBranch::default()),
                })
                .collect(),
            next_page_token: vec![],
        })
    }

    async fn describe(&self, _: &str, workflow: &str, _: &str) -> Result<(), ServiceError> {
        self.entered.send(workflow.into()).unwrap();
        self.release.acquire().await.unwrap().forget();
        Ok(())
    }

    async fn delete(&self, _: DeleteHistoryBranchRequest) -> Result<(), ServiceError> {
        panic!("no missing executions")
    }
}

#[tokio::test]
async fn inspection_pool_drains_or_cancels_without_advancing_the_checkpoint() {
    use std::time::Duration as StdDuration;

    for cancel in [false, true] {
        let (entered, mut rows) = tokio::sync::mpsc::unbounded_channel();
        let inventory = Arc::new(Blocked {
            entered,
            release: tokio::sync::Semaphore::new(0),
        });
        let mut registry = Registry::new();
        history::register_activities(
            &mut registry,
            inventory.clone(),
            4.try_into().unwrap(),
            StdDuration::ZERO,
        );
        let mut context = history_context("evals-inspectors");
        let stop = context.cancel.clone();
        let (tx, rx) = tokio::sync::watch::channel(None);
        context.heartbeat = Some(tx);
        let task = tokio::spawn(async move { registry.dispatch_for_test(context, None).await });
        let run = async {
            let mut seen = std::collections::BTreeSet::new();
            for _ in 0..10 {
                assert!(seen.insert(rows.recv().await.unwrap()));
            }
            assert!(!seen.contains("row-10"));
            assert!(rows.try_recv().is_err());
            inventory.release.add_permits(1);
            assert_eq!(rows.recv().await.unwrap(), "row-10");
            let saved: serde_json::Value =
                value::from_json(value::first(rx.borrow().as_ref())).unwrap();
            assert_eq!(saved["CurrentPage"], 0);
            assert_eq!(saved["SuccessCount"], 0);
            if cancel {
                stop.cancel();
                assert!(task.await.unwrap().unwrap().unwrap_err().is_canceled());
            } else {
                inventory.release.add_permits(10);
                let result = task.await.unwrap().unwrap().unwrap();
                let counts: serde_json::Value =
                    value::from_json(value::first(result.as_ref())).unwrap();
                assert_eq!(counts["SuccessCount"], 11);
                assert_eq!(counts["CurrentPage"], 1);
                assert_eq!(counts["ErrorCount"], 0);
                assert_eq!(counts["SkipCount"], 0);
            }
            assert_eq!(Arc::strong_count(&inventory), 1);
        };
        tokio::time::timeout(StdDuration::from_secs(10), run)
            .await
            .unwrap();
    }
}

#[derive(PartialEq)]
enum Trial {
    Normal,
    TransientSender,
    HealthyReceiver,
}

struct Paged {
    trial: Trial,
    reads: Mutex<Vec<Vec<u8>>>,
    inspected: Mutex<Vec<usize>>,
    release: tokio::sync::Semaphore,
    second: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl history::Branches for Paged {
    fn full_pages(&self) -> bool {
        true
    }

    async fn page(
        &self,
        size: i32,
        token: Vec<u8>,
    ) -> Result<GetAllHistoryTreeBranchesResponse, ServiceError> {
        assert_eq!(size, 100);
        let start = match token.as_slice() {
            [] => 0,
            [1] => 100,
            [2] => 200,
            _ => panic!("bad cursor"),
        };
        self.reads.lock().unwrap().push(token);
        if start == 200 && self.trial == Trial::TransientSender {
            return std::future::pending().await;
        }
        let end = if self.trial == Trial::Normal {
            200
        } else {
            201
        };
        Ok(GetAllHistoryTreeBranchesResponse {
            branches: (start..(start + 100).min(end))
                .map(|i| HistoryBranchDetail {
                    info: format!("ns:row-{i}:run"),
                    fork_time: Some(to_proto_timestamp(Utc::now() - TimeDelta::hours(72))),
                    branch_info: Some(HistoryBranch::default()),
                })
                .collect(),
            next_page_token: match start {
                0 => vec![1],
                100 => vec![2],
                _ => vec![],
            },
        })
    }

    async fn describe(&self, _: &str, workflow: &str, _: &str) -> Result<(), ServiceError> {
        let row = workflow
            .strip_prefix("row-")
            .unwrap()
            .parse::<usize>()
            .unwrap();
        self.inspected.lock().unwrap().push(row);
        if row == 0 && self.trial == Trial::TransientSender {
            return Err(ServiceError::unavailable("transient"));
        }
        if row == 99 {
            self.release.acquire().await.unwrap().forget();
        }
        if row == 199 {
            self.second.notify_one();
        }
        Ok(())
    }

    async fn delete(&self, _: DeleteHistoryBranchRequest) -> Result<(), ServiceError> {
        panic!("no orphans")
    }
}

#[tokio::test]
async fn cross_page_inspection_resumes_from_the_completed_prefix() {
    use std::time::Duration as StdDuration;

    for cancel in [false, true] {
        let inventory = Arc::new(Paged {
            trial: Trial::Normal,
            reads: Mutex::default(),
            inspected: Mutex::default(),
            release: tokio::sync::Semaphore::new(0),
            second: tokio::sync::Notify::new(),
        });
        let mut registry = Registry::new();
        history::register_activities(
            &mut registry,
            inventory.clone(),
            4.try_into().unwrap(),
            StdDuration::ZERO,
        );
        let namespace = "evals-prefetch";
        let mut context = history_context(namespace);
        let stop = context.cancel.clone();
        let (tx, rx) = tokio::sync::watch::channel(None);
        context.heartbeat = Some(tx);
        let worker = registry.clone();
        let task = tokio::spawn(async move { worker.dispatch_for_test(context, None).await });
        let run = async {
            inventory.second.notified().await;
            assert_eq!(*inventory.reads.lock().unwrap(), [vec![], vec![1]]);
            assert_eq!(inventory.inspected.lock().unwrap().len(), 200);
            let saved = rx.borrow().clone();
            let prefix: serde_json::Value = value::from_json(value::first(saved.as_ref())).unwrap();
            assert_eq!(prefix["CurrentPage"], 0);
            assert_eq!(prefix["SuccessCount"], 0);
            assert!(prefix["NextPageToken"].is_null());
            let result = if cancel {
                stop.cancel();
                assert!(task.await.unwrap().unwrap().unwrap_err().is_canceled());
                inventory.reads.lock().unwrap().clear();
                inventory.inspected.lock().unwrap().clear();
                inventory.release.add_permits(1);
                let mut retry = history_context(namespace);
                retry.info.attempt = 2;
                retry.info.heartbeat_details = saved;
                registry.dispatch_for_test(retry, None).await
            } else {
                inventory.release.add_permits(1);
                task.await.unwrap()
            };
            let payload = result.unwrap().unwrap();
            let counts: serde_json::Value =
                value::from_json(value::first(payload.as_ref())).unwrap();
            assert_eq!(counts["CurrentPage"], 3);
            assert_eq!(counts["SuccessCount"], 200);
            assert_eq!(counts["ErrorCount"], 0);
            assert_eq!(counts["SkipCount"], 0);
            assert!(counts["NextPageToken"].is_null());
            assert_eq!(*inventory.reads.lock().unwrap(), [vec![], vec![1], vec![2]]);
            let mut actual = inventory.inspected.lock().unwrap().clone();
            actual.sort_unstable();
            assert_eq!(actual, (0..200).collect::<Vec<_>>());
        };
        tokio::time::timeout(StdDuration::from_secs(10), run)
            .await
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "paired with pinned Go heartbeat files on disposable Actions"]
async fn transient_handoff() {
    use std::{fs, path::PathBuf, time::Duration as StdDuration};

    if let Ok(namespace) = std::env::var("SCANNER_HANDOFF_NAMESPACE") {
        live_scanner(namespace).await;
        return;
    }
    let dir = PathBuf::from(std::env::var_os("RETENTION_DIR").unwrap());
    let namespace = "evals-transient";
    for phase in ["open", "closed"] {
        for source in ["send", "go", "rust", "stale"] {
            if source == "stale" && phase == "closed" {
                continue;
            }
            let sender = source == "send";
            let inventory = Arc::new(Paged {
                trial: if sender {
                    Trial::TransientSender
                } else {
                    Trial::HealthyReceiver
                },
                reads: Mutex::default(),
                inspected: Mutex::default(),
                release: tokio::sync::Semaphore::new(usize::from(!sender)),
                second: tokio::sync::Notify::new(),
            });
            let mut registry = Registry::new();
            history::register_activities(
                &mut registry,
                inventory.clone(),
                4.try_into().unwrap(),
                StdDuration::ZERO,
            );
            let mut context = history_context(namespace);
            let stop = context.cancel.clone();
            let (tx, mut rx) = tokio::sync::watch::channel(None);
            context.heartbeat = Some(tx);
            if !sender {
                let file = if source == "stale" {
                    "stale.json".to_owned()
                } else {
                    format!("{source}-{phase}.json")
                };
                let data = fs::read(dir.join(file)).unwrap();
                let saved: serde_json::Value = serde_json::from_slice(&data).unwrap();
                context.info.heartbeat_details = Some(value::single(value::json(&saved)));
                context.info.attempt = 2;
            }
            let task = tokio::spawn(async move { registry.dispatch_for_test(context, None).await });
            let run = async {
                let (start, end) = if sender {
                    inventory.second.notified().await;
                    if phase == "closed" {
                        inventory.release.add_permits(1);
                    }
                    let page = if phase == "closed" { 2 } else { 0 };
                    let snapshot = rx
                        .wait_for(|payload| {
                            let Some(payload) = payload else {
                                return false;
                            };
                            let saved: serde_json::Value =
                                value::from_json(value::first(Some(payload))).unwrap();
                            saved["CurrentPage"] == page
                        })
                        .await
                        .unwrap()
                        .clone();
                    let saved: serde_json::Value =
                        value::from_json(value::first(snapshot.as_ref())).unwrap();
                    if phase == "closed" {
                        assert_eq!(saved["SuccessCount"], 199);
                        assert_eq!(saved["ErrorCount"], 1);
                        assert_eq!(saved["NextPageToken"], "Ag==");
                    } else {
                        assert_eq!(saved["SuccessCount"], 0);
                        assert_eq!(saved["ErrorCount"], 0);
                        assert!(saved["NextPageToken"].is_null());
                    }
                    stop.cancel();
                    assert!(task.await.unwrap().unwrap().unwrap_err().is_canceled());
                    fs::write(dir.join(format!("rust-{phase}.json")), saved.to_string()).unwrap();
                    println!("Rust {phase} snapshot {saved}");
                    (0, 200)
                } else {
                    let payload = task.await.unwrap().unwrap().unwrap();
                    let counts: serde_json::Value =
                        value::from_json(value::first(payload.as_ref())).unwrap();
                    let start = if phase == "closed" { 200 } else { 0 };
                    assert_eq!(counts["CurrentPage"], 3);
                    assert_eq!(counts["SuccessCount"], if start == 0 { 201 } else { 200 });
                    assert_eq!(counts["ErrorCount"], i32::from(start != 0));
                    assert_eq!(counts["SkipCount"], 0);
                    assert!(counts["NextPageToken"].is_null());
                    println!("{source}-{phase} -> Rust inspected [{start},201), totals {counts}");
                    (start, 201)
                };
                let mut actual = inventory.inspected.lock().unwrap().clone();
                actual.sort_unstable();
                assert_eq!(actual, (start..end).collect::<Vec<_>>());
            };
            tokio::time::timeout(StdDuration::from_secs(10), run)
                .await
                .unwrap();
        }
    }
}

fn recovery_inventory(sender: bool) -> Arc<Paged> {
    Arc::new(Paged {
        trial: if sender {
            Trial::TransientSender
        } else {
            Trial::HealthyReceiver
        },
        reads: Mutex::default(),
        inspected: Mutex::default(),
        release: tokio::sync::Semaphore::new(1),
        second: tokio::sync::Notify::new(),
    })
}

#[tokio::test]
async fn stale_cursor_cannot_skip_unaccounted_rows() {
    // A stale page-two token with zeroed progress, and counters whose sum
    // hides a negative field, must both restart the full-page inventory.
    for (page, success, errors) in [(0, 0, 0), (2, 201, -1)] {
        let inventory = recovery_inventory(false);
        let mut registry = Registry::new();
        history::register_activities(
            &mut registry,
            inventory.clone(),
            4.try_into().unwrap(),
            std::time::Duration::ZERO,
        );
        let mut context = history_context("evals-transient");
        context.info.attempt = 2;
        context.info.heartbeat_details = Some(value::single(value::json(&serde_json::json!({
            "CurrentPage":page,"SuccessCount":success,"ErrorCount":errors,"SkipCount":0,"NextPageToken":"Ag=="
        }))));
        let result = registry
            .dispatch_for_test(context, None)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let counts: serde_json::Value = value::from_json(value::first(Some(&result))).unwrap();
        assert_eq!(counts["SuccessCount"], 201);
        assert_eq!(counts["CurrentPage"], 3);
        assert_eq!(counts["ErrorCount"], 0);
        let mut seen = inventory.inspected.lock().unwrap().clone();
        seen.sort_unstable();
        assert_eq!(seen, (0..201).collect::<Vec<_>>());
    }
}

#[cfg(feature = "batch-journal")]
mod cleanup;

// Only the ignored Actions fixture calls this. No server startup path is changed.
async fn live_scanner(namespace: String) {
    use std::{env, path::PathBuf, time::Duration as StdDuration};
    assert_eq!(env::var("GITHUB_ACTIONS").as_deref(), Ok("true"));
    let suffix = namespace.strip_prefix("evals-scanner-resume-").unwrap();
    assert_eq!(suffix.len(), 36);
    assert!(suffix.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-'));
    let role = env::var("SCANNER_ROLE").unwrap();
    assert!(matches!(role.as_str(), "sender" | "receiver" | "fresh"));
    let inventory = recovery_inventory(role == "sender");
    let branches: Arc<dyn history::Branches> = inventory.clone();
    #[cfg(feature = "batch-journal")]
    let cleanup = if env::var("SCANNER_PHASE").as_deref() == Ok("cleanup") {
        Some(Arc::new(cleanup::Inventory::new(&namespace, &role).await))
    } else {
        None
    };
    #[cfg(feature = "batch-journal")]
    let branches: Arc<dyn history::Branches> = match &cleanup {
        Some(db) => db.clone(),
        None => branches,
    };
    let mut registry = Registry::new();
    history::register_activities(
        &mut registry,
        branches,
        4.try_into().unwrap(),
        StdDuration::ZERO,
    );
    registry.run_activities_as(scanner::activity_caller());
    let mut config = scanner::worker_config(&namespace, "scanner-rust", &Collection::noop());
    config.task_queue = history::TASK_QUEUE.into();
    config.max_heartbeat_throttle_interval = StdDuration::from_millis(200);
    let frontend = Frontend::new(
        Connection::new(Target::Host("127.0.0.1:7233".into()), Options::default()).unwrap(),
    );
    let stop = CancellationToken::new();
    let task = tokio::spawn(worker::run(
        frontend,
        config,
        Arc::new(registry),
        stop.clone(),
    ));
    let done = PathBuf::from(env::var("SCANNER_DONE").unwrap());
    tokio::time::timeout(StdDuration::from_secs(60), async {
        while !done.exists() && !task.is_finished() {
            tokio::time::sleep(StdDuration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    task.await.unwrap().unwrap();
    #[cfg(feature = "batch-journal")]
    if let Some(db) = cleanup {
        let mut seen = db.seen.lock().unwrap().clone();
        seen.sort_unstable();
        match role.as_str() {
            "sender" if env::var("SCANNER_TREE").as_deref() == Ok("1") => {
                assert!(seen.contains(&100))
            }
            "receiver" => assert_eq!(seen, [100, 101]),
            "fresh" => assert_eq!(seen, (0..100).chain([101]).collect::<Vec<_>>()),
            _ => panic!("sender must be interrupted"),
        }
        return;
    }
    assert_eq!(role, "receiver");
    let mut seen = inventory.inspected.lock().unwrap().clone();
    seen.sort_unstable();
    let first = env::var("SCANNER_START").unwrap().parse::<usize>().unwrap();
    assert_eq!(seen, (first..201).collect::<Vec<_>>());
    println!("Rust scanner verified [{first},201)");
}

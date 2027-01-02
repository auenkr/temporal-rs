//! Build the combined queue topology without starting a poller.
use super::*;
use crate::restore_namespace::{Job, RestoreActivities, Stats};
use temporal_common::primitives::{
    MIGRATION_ACTIVITY_TASK_QUEUE, MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
};
use temporal_proto::temporal::{
    api::common::v1::Payloads,
    server::api::historyservice::v1::history_service_server::HistoryService,
};
use temporal_rpc::client::{Connection, Options, Target};
use temporal_workflow::{ActivityContext, Error};

struct Offline;

mod generation;
mod scanner_age;

#[tokio::test]
async fn global_queue_manifest_and_negative_controls() {
    let name = "evals-migration-manifest";
    let global = isolated(name)
        .with_migration(Arc::new(Offline), Arc::new(Offline))
        .unwrap();
    let validate = |queues: &[(&str, Registry)]| {
        queue_registration::validate(queues, global.migration.as_ref(), false)
    };
    let queues = global.queues(false);
    validate(&queues).unwrap();
    validate(&global.queues(true)).unwrap();
    let mut rows = vec![];
    for (queue, registry) in &queues {
        rows.extend(
            registry
                .workflow_names()
                .map(|n| format!("{queue} workflow {n}")),
        );
        rows.extend(
            registry
                .activity_names()
                .map(|n| format!("{queue} activity {n}")),
        );
    }
    rows.sort();
    assert_eq!(rows.len(), 72);
    if let Some(dir) = std::env::var_os("REGISTRATION_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust.txt"),
            rows.join("\n") + "\n",
        )
        .unwrap();
    }
    for i in 0..queues.len() {
        let mut changed = queues.clone();
        changed.remove(i);
        assert!(validate(&changed).is_err());
        let mut changed = queues.clone();
        changed.push(queues[i].clone());
        assert!(validate(&changed).is_err());
        let mut changed = queues.clone();
        changed[i].1 = Registry::new();
        assert!(validate(&changed).is_err());
    }
    let mut changed = queues.clone();
    changed.push(("alias", queues[1].1.clone()));
    assert!(validate(&changed).is_err());
    let mut changed = queues.clone();
    changed[0]
        .1
        .activity(dlq::WORKFLOW_TYPE, |_, _| async { Ok(None) });
    assert!(validate(&changed).is_err());
    let bare = isolated(name).queues(false);
    queue_registration::validate(&bare, None, false).unwrap();
    assert!(queue_registration::validate(&queues, None, false).is_err());
    for reads in [
        migration::Reads::Counts,
        migration::Reads::Lists,
        migration::Reads::CountsAndLists,
    ] {
        let reader = isolated(name)
            .with_migration_reads(Arc::new(Offline), reads)
            .unwrap();
        let mut limited = reader.queues(true);
        let check = |q: &[(&str, Registry)]| {
            queue_registration::validate(q, reader.migration.as_ref(), false)
        };
        check(&limited).unwrap();
        assert!(check(&queues).is_err());
        limited[0].1 = bare[0].1.clone();
        assert!(check(&limited).is_err());
        let mut limited = reader.queues(false);
        limited[0]
            .1
            .activity("ShardedReplicateBatch", |_, _| async { Ok(None) });
        assert!(check(&limited).is_err());
    }
}

#[tokio::test]
async fn restore_queue_manifest_and_negative_controls() {
    use crate::restore_namespace::{COMPLETE, REFRESH, WORKFLOW};
    let name = "evals-restore-manifest";
    let global = isolated(name).with_restore(Arc::new(Offline)).unwrap();
    let validate = |q: &[(&str, Registry)], enabled| queue_registration::validate(q, None, enabled);
    let queues = global.queues(false);
    validate(&queues, true).unwrap();
    validate(&global.queues(true), true).unwrap();
    assert!(validate(&queues, false).is_err());
    assert!(global.with_restore(Arc::new(Offline)).is_err());
    let mut rows = Vec::new();
    for (queue, registry) in &queues {
        rows.extend(
            registry
                .workflow_names()
                .map(|n| format!("{queue} workflow {n}")),
        );
        rows.extend(
            registry
                .activity_names()
                .map(|n| format!("{queue} activity {n}")),
        );
    }
    rows.sort();
    assert_eq!(rows.len(), 10);
    if let Some(dir) = std::env::var_os("REGISTRATION_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("restore-rust.txt"),
            rows.join("\n") + "\n",
        )
        .unwrap();
    }
    let bare = isolated(name).queues(false);
    let default = bare
        .iter()
        .position(|(q, _)| *q == DEFAULT_WORKER_TASK_QUEUE)
        .unwrap();
    for mask in 0..8 {
        let mut changed = bare.clone();
        let registry = &mut changed[default].1;
        if mask & 1 != 0 {
            registry.workflow(WORKFLOW, |_, _| async { Ok(None) });
        }
        if mask & 2 != 0 {
            registry.activity(REFRESH, |_, _| async { Ok(None) });
        }
        if mask & 4 != 0 {
            registry.activity(COMPLETE, |_, _| async { Ok(None) });
        }
        assert_eq!(validate(&changed, true).is_ok(), mask == 7);
        assert_eq!(validate(&changed, false).is_ok(), mask == 0);
    }
    for reserved in [WORKFLOW, REFRESH, COMPLETE] {
        let mut changed = queues.clone();
        if reserved == WORKFLOW {
            changed[default]
                .1
                .activity(reserved, |_, _| async { Ok(None) });
        } else {
            changed[default]
                .1
                .workflow(reserved, |_, _| async { Ok(None) });
        }
        assert!(validate(&changed, true).is_err());
        for enabled in [false, true] {
            let mut changed = if enabled {
                queues.clone()
            } else {
                bare.clone()
            };
            let mut other = Registry::new();
            if reserved == WORKFLOW {
                other.workflow(reserved, |_, _| async { Ok(None) });
            } else {
                other.activity(reserved, |_, _| async { Ok(None) });
            }
            changed.push(("unrelated-queue", other));
            assert!(validate(&changed, enabled).is_err());
        }
    }
    let mut shared = queues.clone();
    shared[default]
        .1
        .workflow("unrelated-workflow", |_, _| async { Ok(None) });
    shared[default]
        .1
        .activity("unrelated-activity", |_, _| async { Ok(None) });
    validate(&shared, true).unwrap();
    let dlq = shared
        .iter_mut()
        .find(|(q, _)| *q == DLQ_ACTIVITY_TASK_QUEUE)
        .unwrap();
    dlq.1.activity(REFRESH, |_, _| async { Ok(None) });
    assert!(validate(&shared, true).is_err());
}

#[tokio::test]
async fn per_host_placement_preserves_parent_registration_and_migration_queues() {
    let name = "evals-migration-hosts";
    for address in ["127.0.0.1:7239", "127.0.0.1:7249"] {
        let global = isolated_at(name, address)
            .with_migration(Arc::new(Offline), Arc::new(Offline))
            .unwrap();
        assert_eq!(global.per_host_namespace(), None);
        for (queue, _) in global.queues(false) {
            assert_eq!(global.options(queue, "ring-owner").identity, "ring-owner");
        }
        let sql = [scanner::TASK_QUEUE, scanner::history::TASK_QUEUE];
        for queue in sql {
            assert_eq!(global.options(queue, "ring-owner").identity, "ring-owner");
        }
        let global = global.with_per_host_placement();
        for queue in sql {
            let options = global.options(queue, "scanner-owner");
            assert_eq!(options.identity, format!("temporal-system@{address}"));
            assert_eq!(options.task_queue, queue);
        }
        let dry_run = global.options(scanner::executions::TASK_QUEUE, "manual");
        assert_eq!(dry_run.identity, "manual");
        assert_eq!(global.per_host_namespace(), Some(name));
        for enabled in [false, true] {
            let queues = global.queues(enabled);
            parent_registration::validate(&queues, enabled).unwrap();
            queue_registration::validate(&queues, global.migration.as_ref(), false).unwrap();
            assert!(parent_registration::validate(&queues, !enabled).is_err());
            let mut expected = vec![
                DEFAULT_WORKER_TASK_QUEUE,
                DLQ_ACTIVITY_TASK_QUEUE,
                MIGRATION_ACTIVITY_TASK_QUEUE,
                MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
            ];
            if enabled {
                expected.push(parent_close::TASK_QUEUE);
            }
            for (queue, _) in queues {
                let index = expected.iter().position(|q| *q == queue).unwrap();
                expected.swap_remove(index);
                let options = global.options(queue, "scoped-owner");
                assert_eq!(options.namespace, name);
                let hostname = gethostname::gethostname();
                let owner = if queue == parent_close::TASK_QUEUE {
                    address
                } else {
                    hostname.to_str().unwrap()
                };
                assert_eq!(options.identity, format!("temporal-system@{owner}"));
            }
            assert!(expected.is_empty());
        }
    }
}

#[tokio::test]
async fn parent_registration_tracks_enablement_and_rejects_queue_aliases() {
    let global = isolated("evals-parent-registration");
    let mut queues = global.queues(false);
    let check = parent_registration::validate;
    check(&queues, false).unwrap();
    assert!(check(&queues, true).is_err());
    queues = global.queues(true);
    check(&queues, true).unwrap();
    assert!(check(&queues, false).is_err());
    let parent = queues
        .iter()
        .find(|(name, _)| *name == parent_close::TASK_QUEUE)
        .unwrap()
        .clone();
    queues.push(parent.clone());
    assert!(check(&queues, true).is_err());
    queues.pop();
    queues.push(("another-queue", parent.1));
    assert!(check(&queues, true).is_err());
}

#[test]
fn parent_registration_requires_exact_handlers_by_poll_kind() {
    let queue = parent_close::TASK_QUEUE;
    let mut registry = Registry::new();
    let check = |r: &Registry| parent_registration::validate(&[(queue, r.clone())], true);
    assert!(check(&registry).is_err());
    parent_close::register_workflow(&mut registry);
    assert!(check(&registry).is_err());
    registry.activity(parent_close::ACTIVITY, |_, _| async { Ok(None) });
    check(&registry).unwrap();
    registry.activity("alias", |_, _| async { Ok(None) });
    assert!(check(&registry).is_err());
    let mut swapped = Registry::new();
    swapped.workflow(parent_close::ACTIVITY, |_, _| async { Ok(None) });
    swapped.activity(parent_close::WORKFLOW, |_, _| async { Ok(None) });
    assert!(check(&swapped).is_err());
}

#[async_trait]
impl temporal_worker_versioning::search_attributes::WorkflowCounter for Offline {
    async fn count_workflows(
        &self,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<i64, temporal_common::error::ServiceError> {
        panic!("topology must not query visibility")
    }
}

#[tokio::test]
async fn reclaim_reads_are_opt_in_and_namespace_bound() {
    let name = "evals-reclaim-test";
    for invalid in [
        "temporal-system",
        "evals-other",
        "evals-reclaim-",
        "evals-reclaim-a/b",
    ] {
        assert!(ReclaimVisibility::new(invalid, "id", Arc::new(Offline)).is_err());
    }
    assert!(ReclaimVisibility::new(name, "", Arc::new(Offline)).is_err());
    let reader = ReclaimVisibility::new(name, "id", Arc::new(Offline)).unwrap();
    assert!(
        isolated("evals-reclaim-other")
            .with_reclaim_visibility(reader.clone())
            .is_err()
    );
    let global = isolated(name);
    assert!(global.reclaim_visibility.is_none());
    let global = global.with_reclaim_visibility(reader.clone()).unwrap();
    assert!(global.deletion.is_none());
    assert_eq!(global.queues(false).len(), 2);
    assert!(global.with_reclaim_visibility(reader).is_err());
}

#[async_trait]
impl HistoryService for Offline {}

#[async_trait]
impl WorkflowService for Offline {}

#[tokio::test]
async fn counts_require_an_exclusive_migration_binding() {
    let mock = Arc::new(Offline);
    for name in ["evals-other", "evals-migration-", "evals-migration-a/b"] {
        assert!(isolated(name).with_migration_counts(mock.clone()).is_err());
    }
    let global = isolated("evals-migration-test")
        .with_migration_counts(mock.clone())
        .unwrap();
    assert_eq!(global.queues(false).len(), 4);
    assert!(global.with_migration(mock.clone(), mock.clone()).is_err());
    let full = isolated("evals-migration-test")
        .with_migration(mock.clone(), mock.clone())
        .unwrap();
    assert!(full.with_migration_counts(mock).is_err());
}

#[async_trait]
impl migration::Activities for Offline {
    async fn execute(
        &self,
        _: &str,
        _: ActivityContext,
        _: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        panic!("unexpected migration")
    }
}

#[async_trait]
impl RestoreActivities for Offline {
    async fn refresh(&self, _: ActivityContext, _: Job) -> Result<Stats, Error> {
        panic!("unexpected refresh")
    }

    async fn complete(&self, _: ActivityContext, _: Job) -> Result<(), Error> {
        panic!("unexpected restore")
    }
}

fn isolated(name: &str) -> Global {
    isolated_at(name, "127.0.0.1:7239")
}

#[tokio::test]
async fn parent_identity_follows_membership_only() {
    for address in ["127.0.0.1:7239", "[::1]:8240"] {
        for name in ["evals-one", "evals-two"] {
            let global = isolated_at(name, address);
            let parent = global.options(parent_close::TASK_QUEUE, "namespace-owner");
            assert_eq!(parent.identity, format!("temporal-system@{address}"));
            assert_eq!(parent.namespace, name);
            for queue in [DEFAULT_WORKER_TASK_QUEUE, DLQ_ACTIVITY_TASK_QUEUE] {
                assert_eq!(
                    global.options(queue, "namespace-owner").identity,
                    "namespace-owner"
                );
            }
        }
    }
}

fn isolated_at(name: &str, address: &str) -> Global {
    let config = Collection::noop();
    let connection =
        Connection::new(Target::Host("127.0.0.1:1".into()), Options::default()).unwrap();
    Global::isolated(
        name.into(),
        address,
        Frontend::new(connection),
        config.clone(),
        Handler::noop(),
        Arc::new(Dlq {
            history: Arc::new(Offline),
            admin: Arc::new(|_| panic!("unexpected admin")),
        }),
        parent_close::Forwarding::new("fixture".into(), config, |_| {
            panic!("unexpected forwarding")
        }),
    )
    .unwrap()
}

#[tokio::test]
async fn providers_stay_scoped_and_queue_names_are_unique() {
    let mock = Arc::new(Offline);
    let restore = isolated("evals-restore-test")
        .with_restore(mock.clone())
        .unwrap();
    assert!(restore.migration.is_none() && restore.deletion.is_none());
    assert_eq!(restore.queues(false).len(), 2);
    assert!(restore.with_migration(mock.clone(), mock.clone()).is_err());
    let mut global = isolated("evals-migration-test");
    assert!(global.restore.is_none() && global.migration.is_none() && global.deletion.is_none());
    assert_eq!(global.queues(false).len(), 2);
    global = global.with_migration(mock.clone(), mock.clone()).unwrap();
    let mut expected = vec![
        DEFAULT_WORKER_TASK_QUEUE,
        DLQ_ACTIVITY_TASK_QUEUE,
        MIGRATION_ACTIVITY_TASK_QUEUE,
        MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
        parent_close::TASK_QUEUE,
    ];
    for scanner in [
        Scanner::BuildId,
        Scanner::Executions,
        Scanner::StuckOpen,
        Scanner::OverdueNextAction,
        Scanner::UnknownState,
    ] {
        global
            .bind_scanner(scanner, |_, _| async { panic!("unexpected scan") })
            .unwrap();
        expected.push(scanner.spec().queue);
    }
    let mut actual: Vec<_> = global.queues(true).into_iter().map(|(q, _)| q).collect();
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected);
    assert!(actual.windows(2).all(|pair| pair[0] != pair[1]));
    assert!(global.with_restore(mock).is_err());
}

#[tokio::test]
async fn watermark_reads_require_one_matching_scope() {
    let name = "evals-migration-watermarks";
    let mock = Arc::new(Offline);
    let reads = || isolated(name).with_migration_counts(mock.clone()).unwrap();
    assert!(
        isolated(name)
            .with_migration_watermarks(name, mock.clone())
            .is_err()
    );
    assert!(
        reads()
            .with_migration_watermarks("evals-migration-other", mock.clone())
            .is_err()
    );
    let base = reads();
    let global = reads()
        .with_migration_watermarks(name, mock.clone())
        .unwrap();
    let validate = |queues: &[(&str, Registry)]| {
        queue_registration::validate(queues, global.migration.as_ref(), false)
    };
    validate(&global.queues(false)).unwrap();
    assert!(validate(&base.queues(false)).is_err());
    assert!(
        queue_registration::validate(&global.queues(false), base.migration.as_ref(), false)
            .is_err()
    );
    assert!(global.with_migration_watermarks(name, mock).is_err());
}

pub(super) fn wait_queues(
    name: &str,
    history: Arc<dyn HistoryService>,
) -> Vec<(&'static str, Registry)> {
    wait_queues_for(name, history, "remote")
}

pub(super) fn wait_queues_for(
    name: &str,
    history: Arc<dyn HistoryService>,
    remote: &str,
) -> Vec<(&'static str, Registry)> {
    let reads = || {
        isolated(name)
            .with_migration_counts(Arc::new(Offline))
            .unwrap()
    };
    let scoped = || {
        reads()
            .with_migration_watermarks(name, history.clone())
            .unwrap()
    };
    assert!(
        reads()
            .with_migration_waits(name, "remote", history.clone())
            .is_err()
    );
    assert!(
        scoped()
            .with_migration_waits("evals-migration-other", "remote", history.clone())
            .is_err()
    );
    assert!(
        scoped()
            .with_migration_waits(name, "", history.clone())
            .is_err()
    );
    let reader = || migration::Catchup {
        frontend: Arc::new(Offline),
        history: history.clone(),
    };
    let waits = || {
        scoped()
            .with_migration_waits(name, remote, history.clone())
            .unwrap()
    };
    assert!(
        scoped()
            .with_migration_catchup("reference", reader())
            .is_err()
    );
    assert!(waits().with_migration_catchup(remote, reader()).is_err());
    assert!(waits().with_migration_catchup("", reader()).is_err());
    let global = waits()
        .with_migration_catchup("reference", reader())
        .unwrap();
    assert!(
        waits()
            .with_migration_catchup("reference", reader())
            .unwrap()
            .with_migration_catchup("another", reader())
            .is_err()
    );
    let queues = global.queues(false);
    queue_registration::validate(&queues, global.migration.as_ref(), false).unwrap();
    assert!(
        queue_registration::validate(&scoped().queues(false), global.migration.as_ref(), false)
            .is_err()
    );
    assert!(
        global
            .with_migration_waits(name, "remote", history.clone())
            .is_err()
    );
    queues
        .into_iter()
        .filter(|(q, _)| {
            matches!(
                *q,
                DEFAULT_WORKER_TASK_QUEUE
                    | MIGRATION_ACTIVITY_TASK_QUEUE
                    | MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE
            )
        })
        .collect()
}

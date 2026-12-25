//! Read one fixture by its full key. Corrupt only the in-memory copy.
use anyhow::ensure;
use chrono::{TimeDelta, Utc};
use temporal_common::timestamp::to_proto_timestamp;
use temporal_persistence::{
    PersistenceError,
    manager::{Calls, ExecutionManager, RetryPolicy},
    sql::SqlFactory,
    store::DataStoreFactory,
    types::{PageRequest, WorkflowKeyRequest},
};
use temporal_proto::temporal::server::api::persistence::v1 as pb;
use temporal_worker::scanner::executions::validate;

pub async fn read(db: temporal_config::Sql) -> anyhow::Result<()> {
    ensure!(
        std::env::var("SCENARIO")? == "execution-read"
            && matches!(db.plugin_name.as_str(), "postgres12" | "mysql8")
            && db.connect_addr.parse::<std::net::SocketAddrV4>()?.port() != 0
    );
    let factory = SqlFactory::new(&db, "active").await?;
    let manager = ExecutionManager::new(
        factory.new_execution_store()?,
        Calls::new(RetryPolicy::default(), None),
        Default::default(),
    );
    let mut args = std::env::args().skip(2);
    let mut next = || {
        args.next()
            .ok_or_else(|| anyhow::anyhow!("missing fixture key"))
    };
    let key = WorkflowKeyRequest {
        shard_id: next()?.parse()?,
        namespace_id: next()?,
        workflow_id: next()?,
        run_id: next()?,
        archetype_id: 0,
    };
    ensure!(key.workflow_id.starts_with("execution-read-"));
    ensure!(matches!(
        manager
            .list_concrete_executions(
                key.shard_id,
                &PageRequest {
                    page_size: 3,
                    next_page_token: vec![]
                }
            )
            .await,
        Err(PersistenceError::Unimplemented(_))
    ));
    let mut s = manager.get_workflow_execution(&key).await?.state;
    ensure!(
        s.execution_state.run_id == key.run_id && s.execution_info.workflow_id == key.workflow_id
    );
    let now = Utc::now();
    let v = s.execution_info.version_histories.as_mut().unwrap();
    let current = &mut v.histories[v.current_version_history_index as usize];
    let last = current.items.last().unwrap().event_id;
    match next()?.as_str() {
        "clean" => {}
        "bounds" => {
            for id in [0, 1, last, last + 1] {
                s.activity_infos
                    .insert(id, pb::ActivityInfo::default().into());
                s.timer_infos.insert(
                    id.to_string(),
                    pb::TimerInfo {
                        started_event_id: id,
                        ..Default::default()
                    }
                    .into(),
                );
                s.child_execution_infos
                    .insert(id, pb::ChildExecutionInfo::default().into());
                s.request_cancel_infos
                    .insert(id, pb::RequestCancelInfo::default().into());
                s.signal_infos.insert(id, pb::SignalInfo::default().into());
            }
        }
        "empty" => {
            current.items.clear();
            s.signal_infos.insert(0, pb::SignalInfo::default().into());
        }
        "invalid" => v.current_version_history_index = 99,
        "missing" => s.execution_info.last_update_time = None,
        "expired" | "buffer" => {
            let hours = next()?.parse()?;
            s.execution_info.last_update_time =
                Some(to_proto_timestamp(now - TimeDelta::hours(hours)));
            s.signal_infos.insert(0, pb::SignalInfo::default().into());
        }
        _ => anyhow::bail!("unknown fixture"),
    }
    match validate(&s, now, |_| Ok(TimeDelta::hours(26))) {
        Ok(tags) => println!("{}", tags.join(",")),
        Err(error) => println!("{error}"),
    }
    Ok(())
}

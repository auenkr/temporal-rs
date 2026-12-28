use super::*;
use temporal_common::error::ServiceError;
use temporal_config::{DataStore,Sql};
use temporal_namespace::{Lookup, NamespacePage, NamespacePersistence, NamespaceRecord};
use temporal_proto::temporal::server::api::persistence::v1::{NamespaceInfo,NamespaceDetail,NamespaceReplicationConfig};

const ID:&str="11111111-1111-4111-8111-111111111111";

fn fixture()->Persistence{
    let mut p=Persistence{default_store:"default".into(),visibility_store:"visibility".into(),..Default::default()};
    for (key,db) in [("default","temporal_scanner_eval"),("visibility","temporal_scanner_visibility_eval")] {
        p.data_stores.insert(key.into(),DataStore{sql:Some(Sql{
            plugin_name:"postgres12".into(),user:"temporal".into(),password:"temporal".into(),database_name:db.into(),connect_protocol:"tcp".into(),connect_addr:"127.0.0.1:5432".into(),max_conns:2,..Default::default()
        }),..Default::default()});
    }
    p
}

#[test]
fn rejects_other_stores(){
    let p=fixture();
    assert!(target(&p,NAMESPACE).is_ok());
    assert!(target(&p,"temporal-system").is_err());
    for key in ["default","visibility"] {
        for case in 0..5 {
            let mut bad=fixture();
            let sql=bad.data_stores.get_mut(key).unwrap().sql.as_mut().unwrap();
            match case {
                0=>sql.connect_addr="192.0.2.1:5432".into(),
                1=>sql.database_name="temporal".into(),
                2=>sql.connect_addr="127.0.0.1:0".into(),
                3=>sql.plugin_name="mysql8".into(),
                _=>{sql.connect_attributes.insert("host".into(),"remote".into());}
            }
            assert!(target(&bad,NAMESPACE).is_err());
        }
    }
    let mut dual=fixture();
    dual.secondary_visibility_store="other".into();
    assert!(target(&dual,NAMESPACE).is_err());
}

fn record(state:NamespaceState)->NamespaceRecord{
    NamespaceRecord{namespace:NamespaceDetail{
        info:Some(NamespaceInfo{id:ID.into(),name:NAMESPACE.into(),state:state.into(),..Default::default()}),
        replication_config:Some(NamespaceReplicationConfig{active_cluster_name:"active".into(),clusters:vec!["active".into(),"other".into()],..Default::default()}),
        ..Default::default()
    },is_global:true,notification_version:1}
}

#[test]
fn skips_inactive_and_deleted(){
    for state in [NamespaceState::Deleted,NamespaceState::SoftDeleted,NamespaceState::Registered]{
        let ns=Namespace::new(record(state).namespace,true,1);
        assert_eq!(eligible(&ns,"active"),state==NamespaceState::Registered);
        assert!(!eligible(&ns,"other"));
    }
    assert!(eligible(&Namespace::new(record(NamespaceState::Registered).namespace,false,1),"other"));
}

struct Inventory;
#[async_trait]
impl NamespacePersistence for Inventory {
    async fn get_namespace(&self,_:Lookup<'_>)->Result<NamespaceRecord,ServiceError>{Ok(record(NamespaceState::Registered))}
    async fn list_namespaces(&self,_:i32,_:Vec<u8>)->Result<NamespacePage,ServiceError>{
        Ok(NamespacePage{namespaces:vec![record(NamespaceState::Registered)],..Default::default()})
    }
}

#[tokio::test]
#[ignore="disposable Actions PostgreSQL and pinned Go oracle"]
async fn read_only_count(){
    let p=fixture();
    target(&p,NAMESPACE).unwrap();
    let config=Collection::noop();
    assert!(!keys::SCHEDULE_INVARIANTS_SCANNER_OPTIONS.get(&config).get().unknown_state_enabled);
    let metrics=Handler::noop();
    let namespaces=Registry::new(Arc::new(Inventory),"active",keys::NAMESPACE_CACHE_REFRESH_INTERVAL.get(&config),keys::FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ.get(&config),&metrics);
    namespaces.start().await.unwrap();
    let visibility=store(&p,&config,namespaces.clone(),metrics.clone()).await.unwrap();
    let mut scan=UnknownState{config,namespaces,cluster:"active".into(),visibility,metrics,limiter:DynamicRateLimiter::outgoing(||100.0)};
    let oracle=std::fs::read_to_string(std::env::var("SCAN_ORACLE").unwrap()).unwrap();
    let count=scan.pass().await.unwrap().unwrap();
    assert_eq!(count,2);
    assert_eq!(oracle,format!("{}\n{}\n{}\n{}\n{}",scheduler_archetype_id(),NAMESPACE,ID,QUERY,count));
    scan.cluster="other".into();
    assert_eq!(scan.pass().await.unwrap(),None);
    scan.namespaces.stop();
    scan.visibility.close().await;
    println!("Go and Rust matched {oracle}");
}

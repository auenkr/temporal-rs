use std::sync::Arc;

use scylla::client::session_builder::SessionBuilder;
use temporal_common::{error::ErrorKind, go::Duration, metrics::Handler};
use temporal_dynamicconfig::Property;
use temporal_matching_cassandra::metadata::CassandraMetadata;
use temporal_namespace::{Lookup, Registry};
use temporal_namespace_store::Namespaces;
use temporal_persistence::PersistenceError;
use temporal_persistence::manager::{Calls, MetadataManager};
use temporal_persistence::store::MetadataStore;
use temporal_persistence::types::{
    GetNamespaceRequest, RenameNamespaceRequest, UpdateNamespaceRequest,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let [mode, id, old, new]: [String; 4] = std::env::args()
        .skip(1)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let session = SessionBuilder::new()
        .known_node("127.0.0.1:9042")
        .build()
        .await?;
    session.use_keyspace("matching_test", false).await?;
    let store = Arc::new(CassandraMetadata::new(Arc::new(session)));
    let manager = MetadataManager::new(store.clone(), Calls::default(), "active".into());
    let named = |name: &str| GetNamespaceRequest {
        name: name.into(),
        ..Default::default()
    };
    match mode.as_str() {
        "occupied" => {
            assert!(matches!(
                manager.rename_namespace(&old, &new).await,
                Err(PersistenceError::Unavailable(_))
            ));
            return Ok(());
        }
        "mismatch" => {
            let request = GetNamespaceRequest {
                id,
                ..Default::default()
            };
            assert!(matches!(
                manager.get_namespace(&request).await,
                Err(PersistenceError::Unavailable(_))
            ));
            return Ok(());
        }
        "interrupt" => {
            let mut row = manager.get_namespace(&named(&old)).await?;
            row.detail.info.as_mut().unwrap().name = new.clone();
            let request = RenameNamespaceRequest {
                previous_name: old,
                update: UpdateNamespaceRequest {
                    id,
                    name: new,
                    namespace: row.detail.to_blob()?,
                    is_global: row.is_global,
                    notification_version: manager.get_metadata().await? - 1,
                },
            };
            assert!(matches!(
                store.rename_namespace(&request).await,
                Err(PersistenceError::Unavailable(_))
            ));
            return Ok(());
        }
        "retry" => return Ok(manager.rename_namespace(&old, &new).await?),
        "split" | "complete" => (),
        _ => panic!("unknown mode"),
    }
    let complete = mode == "complete";
    let (present, missing) = if complete { (&new, &old) } else { (&old, &new) };
    let found = manager.get_namespace(&named(present)).await?;
    assert_eq!(found.detail.info.as_ref().unwrap().id, id);
    assert!(matches!(
        manager.get_namespace(&named(missing)).await,
        Err(PersistenceError::NamespaceNotFound(_))
    ));
    let direct = manager
        .get_namespace(&GetNamespaceRequest {
            id: id.clone(),
            ..Default::default()
        })
        .await;
    if complete {
        assert_eq!(direct?.detail.info.as_ref().unwrap().name, new);
        assert!(matches!(
            manager.rename_namespace(&old, &new).await,
            Err(PersistenceError::NamespaceNotFound(_))
        ));
    } else {
        assert!(matches!(direct, Err(PersistenceError::Unavailable(_))));
    }
    let registry = Registry::new(
        Arc::new(Namespaces(manager)),
        "active",
        Property::fixed(Duration::HOUR),
        Property::fixed(false),
        &Handler::noop(),
    );
    registry.start().await?;
    assert_eq!(registry.cached(Lookup::Id(&id)).unwrap().name(), present);
    assert_eq!(registry.by_id(&id).await?.name(), present);
    assert_eq!(registry.by_name(present).await?.id(), id);
    assert!(
        matches!(registry.by_name(missing).await, Err(e) if matches!(e.kind(), ErrorKind::NamespaceNotFound(_)))
    );
    let refreshed = registry.refresh_by_id(&id).await;
    if complete {
        assert_eq!(refreshed?.name(), present);
    } else {
        // History must not interpret a storage failure as a deleted namespace.
        let error = refreshed.unwrap_err();
        assert!(matches!(error.kind(), ErrorKind::Unavailable));
    }
    assert_eq!(registry.by_id(&id).await?.name(), present);
    registry.stop();
    Ok(())
}

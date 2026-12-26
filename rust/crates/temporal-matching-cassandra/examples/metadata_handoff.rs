use std::sync::Arc;

use scylla::client::session_builder::SessionBuilder;
use temporal_matching_cassandra::metadata::CassandraMetadata;
use temporal_persistence::PersistenceError;
use temporal_persistence::manager::{
    Calls,
    metadata::{MetadataManager, SYSTEM_NAMESPACE_ID},
};
use temporal_persistence::types::{GetNamespaceRequest, PageRequest};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let session = SessionBuilder::new()
        .known_node("127.0.0.1:9042")
        .build()
        .await?;
    session.use_keyspace("matching_test", false).await?;
    let manager = MetadataManager::new(
        Arc::new(CassandraMetadata::new(Arc::new(session))),
        Calls::default(),
        "active".into(),
    );
    let mut args = std::env::args().skip(1);
    let mode = args.next().unwrap();
    if mode == "init" {
        assert_eq!(manager.get_metadata().await?, 0);
        manager.initialize_system_namespaces("active").await?;
        manager.initialize_system_namespaces("active").await?;
        assert_eq!(manager.get_metadata().await?, 1);
        return Ok(());
    }
    let id = args.next().unwrap();
    let req = GetNamespaceRequest {
        id: id.clone(),
        ..Default::default()
    };
    if mode == "finish" {
        manager.rename_namespace("alpha", "bravo").await?;
        assert_eq!(
            manager
                .get_namespace(&req)
                .await?
                .detail
                .info
                .as_ref()
                .unwrap()
                .name,
            "bravo"
        );
        manager.delete_namespace_by_name("zz-deleted").await?;
        manager.delete_namespace(&args.next().unwrap()).await?;
        assert_eq!(manager.get_metadata().await?, 6);
        return Ok(());
    }
    let mut ns = manager.get_namespace(&req).await?;
    assert!(ns.is_global);
    assert_eq!(ns.notification_version, 1);
    assert_eq!(ns.detail.info.as_ref().unwrap().name, "alpha");
    assert_eq!(ns.detail.config_version, 43);
    assert_eq!(manager.get_metadata().await?, 4);
    ns.detail.config_version = 44;
    assert!(matches!(
        manager.update_namespace(&ns).await,
        Err(PersistenceError::Unavailable(_))
    ));
    assert_eq!(manager.get_namespace(&req).await?.detail.config_version, 43);
    ns.notification_version = 4;
    manager.update_namespace(&ns).await?;
    assert_eq!(manager.get_metadata().await?, 5);
    let mut conflict = ns.detail.clone();
    conflict.info.as_mut().unwrap().id = args.next().unwrap();
    assert!(matches!(
        manager.create_namespace(&conflict, true).await,
        Err(PersistenceError::NamespaceAlreadyExists(_))
    ));
    assert!(matches!(
        manager
            .get_namespace(&GetNamespaceRequest {
                id: conflict.info.as_ref().unwrap().id.clone(),
                ..Default::default()
            })
            .await,
        Err(PersistenceError::NamespaceNotFound(_))
    ));
    conflict.info.as_mut().unwrap().id = id;
    conflict.info.as_mut().unwrap().name = "other".into();
    assert!(matches!(
        manager.create_namespace(&conflict, true).await,
        Err(PersistenceError::NamespaceAlreadyExists(_))
    ));
    assert_eq!(manager.get_metadata().await?, 5);
    let token = args.next().unwrap();
    let token = (0..token.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&token[i..i + 2], 16))
        .collect::<Result<Vec<_>, _>>()?;
    let page = manager
        .list_namespaces(
            &PageRequest {
                page_size: 1,
                next_page_token: token,
            },
            true,
        )
        .await?;
    assert_eq!(page.namespaces.len(), 1);
    assert_eq!(
        page.namespaces[0].detail.info.as_ref().unwrap().name,
        "temporal-system"
    );
    assert_eq!(
        page.namespaces[0].detail.info.as_ref().unwrap().id,
        SYSTEM_NAMESPACE_ID
    );
    assert!(!page.next_page_token.is_empty());
    std::fs::write(args.next().unwrap(), page.next_page_token)?;
    for include_deleted in [false, true] {
        let mut request = PageRequest {
            page_size: 1,
            ..Default::default()
        };
        let mut names = Vec::new();
        loop {
            let page = manager.list_namespaces(&request, include_deleted).await?;
            assert!(page.namespaces.len() <= 1);
            for ns in page.namespaces {
                names.push(ns.detail.info.as_ref().unwrap().name.clone());
            }
            if page.next_page_token.is_empty() {
                break;
            }
            assert_ne!(request.next_page_token, page.next_page_token);
            request.next_page_token = page.next_page_token;
        }
        let mut want = vec!["alpha", "temporal-system", "zeta"];
        if include_deleted {
            want.push("zz-deleted");
        }
        assert_eq!(names, want);
    }
    Ok(())
}

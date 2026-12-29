use super::*;
use async_trait::async_trait;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use temporal_persistence::{
    DataBlob, Result, Stored,
    manager::{Calls, RetryPolicy},
    store::MetadataStore,
    types::{self, PageRequest},
};
use temporal_proto::temporal::server::api::persistence::v1::{NamespaceDetail, NamespaceInfo};
struct FixedStore(Result<types::GetNamespaceResponse>, Arc<AtomicUsize>);
#[async_trait]
impl MetadataStore for FixedStore {
    fn name(&self) -> &str {
        "fixed"
    }
    async fn get_namespace(
        &self,
        request: &GetNamespaceRequest,
    ) -> Result<types::GetNamespaceResponse> {
        assert_eq!(request.name, "temporal-system");
        assert!(request.id.is_empty());
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.clone()
    }
    async fn create_namespace(&self, _: &types::CreateNamespaceRequest) -> Result<()> {
        unreachable!()
    }
    async fn update_namespace(&self, _: &types::UpdateNamespaceRequest) -> Result<()> {
        unreachable!()
    }
    async fn rename_namespace(&self, _: &types::RenameNamespaceRequest) -> Result<()> {
        unreachable!()
    }
    async fn delete_namespace(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    async fn delete_namespace_by_name(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    async fn list_namespaces(&self, _: &PageRequest) -> Result<types::ListNamespacesResponse> {
        unreachable!()
    }
    async fn get_metadata(&self) -> Result<i64> {
        unreachable!()
    }
}

#[tokio::test]
async fn startup_lookup() {
    let detail = Stored::new(NamespaceDetail {
        info: Some(NamespaceInfo {
            name: SYSTEM_LOCAL_NAMESPACE.into(),
            ..Default::default()
        }),
        ..Default::default()
    });
    let row = |namespace| {
        Ok(types::GetNamespaceResponse {
            namespace,
            is_global: false,
            notification_version: 1,
        })
    };
    let mut rows = vec![];
    for (case, response, want) in [
        ("present", row(detail.to_blob().unwrap()), "ok"),
        (
            "missing",
            Err(PersistenceError::NamespaceNotFound(
                SYSTEM_LOCAL_NAMESPACE.into(),
            )),
            MISSING,
        ),
        (
            "unavailable",
            Err(PersistenceError::Unavailable("offline".into())),
            FAILED,
        ),
        (
            "deadline",
            Err(PersistenceError::DeadlineExceeded("timeout".into())),
            FAILED,
        ),
        ("invalid", row(DataBlob::proto3(&[0xff])), FAILED),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let manager = MetadataManager::new(
            Arc::new(FixedStore(response, calls.clone())),
            Calls::new(RetryPolicy::NEVER, None),
            "active".into(),
        );
        let outcome = verify(Ok(manager))
            .await
            .err()
            .unwrap_or_else(|| "ok".to_owned());
        let reason = outcome.split(':').next().unwrap();
        assert_eq!(reason, want);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        rows.push([case.to_owned(), reason.to_owned()]);
    }
    assert!(
        verify(Err(PersistenceError::Internal("factory".into())))
            .await
            .unwrap_err()
            .starts_with(FAILED)
    );
    if let Some(dir) = std::env::var_os("PREFLIGHT_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust.json"),
            serde_json::to_vec(&rows).unwrap(),
        )
        .unwrap();
    }
}

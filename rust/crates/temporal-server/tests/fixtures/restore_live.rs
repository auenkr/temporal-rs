//! Copied into the server only by the disposable restore visibility job.
use super::{GLOBAL_NAMESPACE, Shared, restore_visibility::RestoreVisibility, schedule_invariants};
use async_trait::async_trait;
use std::{path::PathBuf, sync::Arc};
use temporal_common::{error::ServiceError, primitives::SYSTEM_NAMESPACE_ID};
use temporal_namespace::Namespace;
use temporal_proto::temporal::server::api::adminservice::v1::{
    CloseNamespaceRestoreRequest, CloseNamespaceRestoreResponse, RefreshWorkflowTasksRequest,
    RefreshWorkflowTasksResponse, admin_service_server::AdminService,
};
use temporal_worker::restore_namespace::{Page, Provider, RestoreActivities, Visibility};
use tonic::{Request, Response, Status};

const TARGET: &str = "evals-restore-target";

struct Barrier {
    inner: RestoreVisibility,
    dir: PathBuf,
    resume: bool,
}

#[async_trait]
impl Visibility for Barrier {
    async fn count(&self, ns: &Namespace, query: &str) -> Result<i64, ServiceError> {
        assert!(!self.resume, "unexpected recount");
        let count = self.inner.count(ns, query).await?;
        assert_eq!(count, 3);
        Ok(count)
    }

    async fn list(
        &self,
        ns: &Namespace,
        query: &str,
        size: i32,
        token: &[u8],
    ) -> Result<Page, ServiceError> {
        assert_eq!(size, 1000);
        if !self.resume && !token.is_empty() {
            std::fs::write(self.dir.join("blocked.token"), token).unwrap();
            std::future::pending::<()>().await;
        }
        if self.resume {
            assert!(!token.is_empty(), "restarted at the beginning");
            let path = self.dir.join("resumed.token");
            if !path.exists() {
                std::fs::write(path, token).unwrap();
            }
        }
        // Exercise the real store continuation with a tiny target namespace.
        self.inner.list(ns, query, 1, token).await
    }
}

struct Admin {
    inner: Arc<dyn AdminService>,
    target: String,
    dir: PathBuf,
}

#[async_trait]
impl AdminService for Admin {
    async fn refresh_workflow_tasks(
        &self,
        request: Request<RefreshWorkflowTasksRequest>,
    ) -> Result<Response<RefreshWorkflowTasksResponse>, Status> {
        assert_eq!(request.get_ref().namespace_id, self.target);
        let ex = request.get_ref().execution.as_ref().unwrap().clone();
        let response = self.inner.refresh_workflow_tasks(request).await?;
        let file = self.dir.join(format!(
            "refresh-{}",
            uuid::Uuid::parse_str(&ex.run_id).unwrap()
        ));
        std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&file)
            .unwrap();
        std::fs::write(file, format!("{} {}", std::process::id(), ex.workflow_id)).unwrap();
        Ok(response)
    }

    async fn close_namespace_restore(
        &self,
        request: Request<CloseNamespaceRestoreRequest>,
    ) -> Result<Response<CloseNamespaceRestoreResponse>, Status> {
        assert_eq!(request.get_ref().namespace_id, self.target);
        self.inner.close_namespace_restore(request).await
    }
}

pub(super) async fn provider(
    shared: &Shared,
) -> Result<Option<Arc<dyn RestoreActivities>>, String> {
    for (name, expected) in [
        ("GITHUB_ACTIONS", "true"),
        (GLOBAL_NAMESPACE, "evals-restore-control"),
        ("POSTGRES_SEEDS", "127.0.0.1"),
        ("DB_PORT", "5432"),
        ("DBNAME", "temporal_restore_live"),
        ("VISIBILITY_DBNAME", "temporal_restore_live_visibility"),
    ] {
        if std::env::var(name).as_deref() != Ok(expected) {
            return Err(format!("unexpected {name}"));
        }
    }
    let dir = PathBuf::from(std::env::var("RESTORE_DIR").map_err(|e| e.to_string())?);
    let id = std::fs::read_to_string(dir.join("target.id")).map_err(|e| e.to_string())?;
    let manager = schedule_invariants::store(
        &shared.config.persistence,
        &shared.dynamic_config,
        shared.namespaces.clone(),
        shared.metrics.clone(),
    )
    .await?;
    assert!(
        RestoreVisibility::new(manager.clone(), SYSTEM_NAMESPACE_ID.into(), TARGET.into()).is_err()
    );
    assert!(RestoreVisibility::new(manager.clone(), id.clone(), "temporal-system".into()).is_err());
    let visibility = Barrier {
        inner: RestoreVisibility::new(manager, id.clone(), TARGET.into())?,
        resume: dir.join("resume").exists(),
        dir: dir.clone(),
    };
    let clients = shared.clients.clone();
    let current = shared.cluster.current_cluster_name().to_owned();
    let target = id.clone();
    let expected = current.clone();
    let provider = Provider::for_namespace(
        id,
        shared.namespaces.clone(),
        Arc::new(move |cluster| {
            assert_eq!(cluster, expected);
            Ok(Arc::new(Admin {
                inner: clients.admin(cluster)?,
                target: target.clone(),
                dir: dir.clone(),
            }))
        }),
        current,
        Arc::new(visibility),
        shared.dynamic_config.clone(),
        shared.metrics.clone(),
    );
    Ok(Some(Arc::new(provider)))
}

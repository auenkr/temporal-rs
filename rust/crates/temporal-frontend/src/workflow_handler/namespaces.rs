use super::*;
use crate::namespace_handler::NamespaceHandler;

impl WorkflowHandler {
    /// Installs the namespace operations shared with OperatorService.
    pub fn with_namespaces(mut self, handler: Arc<NamespaceHandler>) -> Self {
        self.namespaces = Some(handler);
        self
    }

    fn namespaces(&self) -> Result<&NamespaceHandler, Status> {
        self.namespaces
            .as_deref()
            .ok_or_else(|| Status::unimplemented("namespace handler unavailable"))
    }

    pub(super) async fn register_namespace(
        &self,
        _: Context,
        request: RegisterNamespaceRequest,
    ) -> Result<RegisterNamespaceResponse, Status> {
        if self.is_too_long(&request.namespace) {
            return Err(ServiceError::invalid_argument("Namespace length exceeds limit.").into());
        }
        self.namespaces()?.register(request).await?;
        Ok(RegisterNamespaceResponse::default())
    }

    pub(super) async fn list_namespaces(
        &self,
        _: Context,
        request: ListNamespacesRequest,
    ) -> Result<ListNamespacesResponse, Status> {
        Ok(self.namespaces()?.list(request).await?)
    }

    pub(super) async fn describe_namespace(
        &self,
        _: Context,
        request: DescribeNamespaceRequest,
    ) -> Result<DescribeNamespaceResponse, Status> {
        Ok(self.namespaces()?.describe(request).await?)
    }

    pub(super) async fn update_namespace(
        &self,
        _: Context,
        request: UpdateNamespaceRequest,
    ) -> Result<UpdateNamespaceResponse, Status> {
        Ok(self.namespaces()?.update(request).await?)
    }

    pub(super) async fn deprecate_namespace(
        &self,
        _: Context,
        request: DeprecateNamespaceRequest,
    ) -> Result<DeprecateNamespaceResponse, Status> {
        self.namespaces()?.deprecate(&request.namespace).await?;
        Ok(DeprecateNamespaceResponse::default())
    }
}

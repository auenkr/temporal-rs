//! Nexus HTTP admission shares authorization and quota budgets with gRPC.
use super::*;

struct NexusRequest(String);

impl ApiRequest for NexusRequest {
    fn namespace(&self) -> Option<&str> {
        Some(&self.0)
    }
}

/// Keep the concurrency permit until the downstream call finishes.
pub struct NexusAdmission {
    pub metadata: MetadataMap,
    _permit: Option<limits::Slot>,
}

impl Chain {
    pub async fn admit_nexus(
        &self,
        method: &'static str,
        namespace: &str,
        endpoint: &str,
        mut metadata: MetadataMap,
        certificate: Option<&[u8]>,
    ) -> Result<NexusAdmission, Status> {
        let mut request = NexusRequest(namespace.to_owned());
        self.namespaces.fill_in(&mut request).await?;
        self.gate
            .check(
                &mut metadata,
                certificate,
                &CallTarget {
                    api: method,
                    namespace,
                    nexus_endpoint: endpoint,
                    request: None,
                },
            )
            .await?;
        self.namespaces.check(method, &request).await?;
        // Only trusted metadata may affect service quotas or propagate to peers.
        let mut output = MetadataMap::new();
        headers::set_principal(&mut output, headers::get_principal(&metadata).as_ref());
        headers::set(&mut output, headers::CALLER_NAME, namespace);
        headers::set(&mut output, headers::CALLER_TYPE, caller_type::API);
        headers::set(&mut output, headers::CALL_ORIGIN, api::method_name(method));
        let permit = self
            .concurrency
            .enter(method, &request, namespace, &self.metrics)?;
        self.namespace_rate
            .check(method, &request, namespace, &output, None)
            .await?;
        self.host_rate.check(method, &request, &output)?;
        Ok(NexusAdmission {
            metadata: output,
            _permit: permit,
        })
    }
}

//! Startup registration and dispatch for History HSM remote methods.
//! The host shares definitions across shards. Each invocation borrows the
//! engine selected by the handler, so registrations never retain shard leases.
use std::collections::{HashMap, hash_map::Entry};

use async_trait::async_trait;
use bytes::Bytes;
use temporal_proto::temporal::server::api::historyservice::v1::{
    InvokeStateMachineMethodRequest, InvokeStateMachineMethodResponse,
};
use temporal_proto::temporal::server::api::persistence::v1::StateMachineRef;
use tonic::Status;

use crate::shard::Engine;
use crate::tasks::WorkflowKey;

#[async_trait]
pub trait RemoteMethod: Send + Sync {
    type Input: Send;
    type Output;

    fn name(&self) -> &str;
    fn deserialize_input(&self, bytes: &[u8]) -> Result<Self::Input, String>;
    async fn execute(
        &self,
        engine: &dyn Engine,
        key: WorkflowKey,
        reference: Option<StateMachineRef>,
        input: Self::Input,
    ) -> Result<Self::Output, Status>;
    fn serialize_output(&self, output: Self::Output) -> Result<Bytes, String>;
}

// Erase only the complete method, keeping its codecs and executor type-checked.
#[async_trait]
trait Dispatch: Send + Sync {
    async fn invoke(
        &self,
        engine: &dyn Engine,
        request: InvokeStateMachineMethodRequest,
    ) -> Result<Bytes, Status>;
}

#[async_trait]
impl<M: RemoteMethod> Dispatch for M {
    async fn invoke(
        &self,
        engine: &dyn Engine,
        request: InvokeStateMachineMethodRequest,
    ) -> Result<Bytes, Status> {
        let name = request.method_name;
        let input = self.deserialize_input(&request.input).map_err(|err| {
            Status::unknown(format!(
                "executor for remote method {name} failed to deserialize input: {err}"
            ))
        })?;
        let key = WorkflowKey::new(request.namespace_id, request.workflow_id, request.run_id);
        let output = self.execute(engine, key, request.r#ref, input).await?;
        self.serialize_output(output).map_err(|err| {
            Status::unknown(format!(
                "executor for remote method {name} failed to serialize output: {err}"
            ))
        })
    }
}

#[derive(Default)]
pub struct Registry {
    methods: HashMap<String, Box<dyn Dispatch>>,
}

#[derive(Debug, thiserror::Error)]
#[error("duplicate registration: executor already registered for method {0}")]
pub struct DuplicateRegistration(String);

impl Registry {
    pub fn register(
        &mut self,
        method: impl RemoteMethod + 'static,
    ) -> Result<(), DuplicateRegistration> {
        match self.methods.entry(method.name().to_owned()) {
            Entry::Occupied(entry) => Err(DuplicateRegistration(entry.key().clone())),
            Entry::Vacant(entry) => {
                entry.insert(Box::new(method));
                Ok(())
            }
        }
    }

    pub async fn execute(
        &self,
        engine: &dyn Engine,
        request: InvokeStateMachineMethodRequest,
    ) -> Result<InvokeStateMachineMethodResponse, Status> {
        let method = self.methods.get(&request.method_name).ok_or_else(|| {
            Status::unknown(format!(
                "executor for remote method {}: not registered",
                request.method_name
            ))
        })?;
        let output = method.invoke(engine, request).await?;
        Ok(InvokeStateMachineMethodResponse { output })
    }
}

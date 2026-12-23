//! The JSON argument scheme.

use std::{future::Future, marker::PhantomData, time::Duration};

use async_trait::async_trait;
use serde::{Serialize, de::DeserializeOwned};

use crate::{Channel, Error, ErrorCode, Handler, InboundCall, Response, SystemError};

#[derive(Debug, thiserror::Error)]
pub enum JsonError {
    #[error(transparent)]
    Call(#[from] Error),
    /// The remote handler returned an error.
    #[error("JSON call failed: {0}")]
    Application(String),
    #[error("invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
}

struct JsonHandler<F, Req> {
    handler: F,
    request: PhantomData<fn(Req)>,
}

#[async_trait]
impl<F, Req, Res, Fut> Handler for JsonHandler<F, Req>
where
    F: Fn(Req) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Res, String>> + Send,
    Req: DeserializeOwned + Send + 'static,
    Res: Serialize + Send,
{
    async fn handle(&self, call: InboundCall) -> Result<Response, SystemError> {
        // Go logs a decoding failure and leaves the caller waiting; an error is more useful.
        let request = serde_json::from_slice(&call.arg3).map_err(|err| {
            tracing::warn!(remote = %call.remote, method = %call.method, %err, "invalid request");
            SystemError::new(ErrorCode::BadRequest, format!("invalid JSON body: {err}"))
        })?;
        let (application_error, body) = match (self.handler)(request).await {
            Ok(response) => (false, encode(&response)),
            Err(message) => {
                let body = serde_json::json!({"type": "error", "message": message});
                (true, encode(&body))
            }
        };
        Ok(Response {
            application_error,
            arg2: b"null\n".to_vec(),
            arg3: body.map_err(|err| SystemError::new(ErrorCode::Unexpected, err.to_string()))?,
        })
    }
}

fn encode(value: &impl Serialize) -> serde_json::Result<Vec<u8>> {
    let mut out = serde_json::to_vec(value)?;
    out.push(b'\n');
    Ok(out)
}

impl Channel {
    /// Handles calls to a method with a function from request to response. An `Err` reaches the caller as an
    /// application error.
    pub fn register_json<F, Req, Res, Fut>(&self, service: &str, method: &str, handler: F)
    where
        F: Fn(Req) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Res, String>> + Send + 'static,
        Req: DeserializeOwned + Send + 'static,
        Res: Serialize + Send + 'static,
    {
        let handler = JsonHandler {
            handler,
            request: PhantomData,
        };
        self.register(service, method, handler);
    }

    /// Calls a method. The timeout covers connecting as well.
    pub async fn call_json<Res: DeserializeOwned>(
        &self,
        host_port: &str,
        service: &str,
        method: &str,
        request: &impl Serialize,
        limit: Duration,
    ) -> Result<Res, JsonError> {
        let body = encode(request)?;
        let args: [&[u8]; 2] = [b"null\n", &body];
        let response = self.call(host_port, service, method, args, limit).await?;
        if response.application_error {
            let body: serde_json::Value = serde_json::from_slice(&response.arg3)?;
            let message = body.get("message").and_then(|message| message.as_str());
            return Err(JsonError::Application(
                message.map_or_else(|| body.to_string(), str::to_owned),
            ));
        }
        Ok(serde_json::from_slice(&response.arg3)?)
    }
}

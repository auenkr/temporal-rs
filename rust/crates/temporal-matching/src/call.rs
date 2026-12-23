//! What a request hands to the calls that are made for it.

use std::sync::Arc;

use temporal_common::headers;
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;
use tonic::metadata::MetadataMap;

use crate::error::Error;

/// The deadline, cancellation and headers of a request.
#[derive(Debug, Clone)]
pub struct CallContext {
    pub deadline: Option<Instant>,
    pub canceled: CancellationToken,
    /// Say for which caller to act.
    pub headers: Arc<MetadataMap>,
}

impl CallContext {
    /// For the request that the current task handles.
    pub fn new(deadline: Option<Instant>, canceled: CancellationToken) -> Self {
        Self {
            deadline,
            canceled,
            headers: headers::current(),
        }
    }

    /// Waits until the request is canceled or its deadline passes, and returns the error for it.
    pub async fn ended(&self) -> Error {
        let expired = async {
            match self.deadline {
                Some(deadline) => sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = self.canceled.cancelled() => Error::cancelled("context canceled"),
            () = expired => Error::deadline_exceeded("context deadline exceeded"),
        }
    }
}

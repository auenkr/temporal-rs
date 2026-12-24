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

    /// The error of a request that is canceled or has passed its deadline.
    pub fn error(&self) -> Option<Error> {
        if self.canceled.is_cancelled() {
            return Some(canceled());
        }
        self.deadline
            .is_some_and(|deadline| deadline <= Instant::now())
            .then(expired)
    }

    /// Waits until the request is canceled or its deadline passes, and returns the error for it.
    pub async fn ended(&self) -> Error {
        let deadline = async {
            match self.deadline {
                Some(deadline) => sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = self.canceled.cancelled() => canceled(),
            () = deadline => expired(),
        }
    }
}

/// The error of a request that was given up.
pub fn canceled() -> Error {
    Error::cancelled("context canceled")
}

pub fn expired() -> Error {
    Error::deadline_exceeded("context deadline exceeded")
}

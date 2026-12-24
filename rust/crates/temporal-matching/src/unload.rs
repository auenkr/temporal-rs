//! Why a task queue is unloaded.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnloadCause {
    Unspecified,
    InitError,
    /// Nobody used the queue for a while.
    Idle,
    /// Another node owns the partition according to membership.
    Membership,
    /// Another node has taken the lease in the database.
    Conflict,
    ShuttingDown,
    /// An operator or another partition asked for it.
    Force,
    ConfigChange,
    OtherError,
    NamespaceStateChange,
    SessionWorkerQueueDrained,
}

impl UnloadCause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unspecified => "Unspecified",
            Self::InitError => "InitError",
            Self::Idle => "Idle",
            Self::Membership => "Membership",
            Self::Conflict => "Conflict",
            Self::ShuttingDown => "ShuttingDown",
            Self::Force => "Force",
            Self::ConfigChange => "ConfigChange",
            Self::OtherError => "OtherError",
            Self::NamespaceStateChange => "NamespaceStateChange",
            Self::SessionWorkerQueueDrained => "SessionWorkerQueueDrained",
        }
    }
}

//! Shared constants (`go/common/constants.go`). Several are persisted.

pub const FIRST_EVENT_ID: i64 = 1;
pub const EMPTY_EVENT_ID: i64 = 0;
pub const EMPTY_VERSION: i64 = 0;
pub const END_EVENT_ID: i64 = i64::MAX;
/// ID of an event that waits in the buffer for the current workflow task to finish.
pub const BUFFERED_EVENT_ID: i64 = -123;
pub const EMPTY_EVENT_TASK_ID: i64 = 0;
/// ID of an event that is sent to a worker but not written to history.
pub const TRANSIENT_EVENT_ID: i64 = -124;

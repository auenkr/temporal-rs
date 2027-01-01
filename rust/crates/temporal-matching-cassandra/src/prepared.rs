//! Reuses prepared statements through the driver's [`CachingSession`].
use super::*;
use scylla::client::caching_session::{CachingSession, CachingSessionBuilder};
use scylla::client::session::Session;
use scylla::errors::BadQuery;
use scylla::serialize::{batch::BatchValues, row::SerializeRow};
use std::sync::{PoisonError, RwLock};

/// What gocql keeps if `MaxPreparedStmts` is not set. The stores have far fewer texts, because they bind all
/// values.
const CAPACITY: usize = 1000;

/// A session that prepares each statement once. All stores of a factory share it.
///
/// If a server forgot a statement, the driver prepares it again on that connection and repeats the request.
/// That is safe for writes too: the server did not run what it did not know. Nothing here repeats a request
/// by itself.
#[derive(Clone)]
pub struct Prepared(Arc<Inner>);

struct Inner {
    session: Arc<Session>,
    capacity: usize,
    cache: RwLock<Arc<CachingSession>>,
}

impl From<Arc<Session>> for Prepared {
    fn from(session: Arc<Session>) -> Self {
        Self::new(session, CAPACITY)
    }
}

// The stores convert the driver's errors, which are as large as the driver makes them.
#[allow(clippy::result_large_err)]
impl Prepared {
    /// Keeps at most `capacity` statements, which must not be 0.
    pub fn new(session: Arc<Session>, capacity: usize) -> Self {
        let cache = RwLock::new(empty(&session, capacity));
        Self(Arc::new(Inner {
            session,
            capacity,
            cache,
        }))
    }

    pub(super) fn keyspace(&self) -> Option<Arc<String>> {
        self.0.session.get_keyspace()
    }

    fn cache(&self) -> Arc<CachingSession> {
        let cache = self.0.cache.read();
        cache.unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Starts over if the error says that a statement is not what it was. The next call prepares it again.
    fn check<T>(
        &self,
        used: &Arc<CachingSession>,
        result: std::result::Result<T, ExecutionError>,
    ) -> std::result::Result<T, ExecutionError> {
        if let Err(error) = &result
            && outdated(error)
        {
            let cache = self.0.cache.write();
            let mut cache = cache.unwrap_or_else(PoisonError::into_inner);
            // Others may have seen the same error, and filled the new cache since.
            if Arc::ptr_eq(&cache, used) {
                tracing::warn!(%error, "preparing all Cassandra statements again");
                *cache = empty(&self.0.session, self.0.capacity);
            }
        }
        result
    }

    pub(super) async fn query_unpaged(
        &self,
        statement: impl Into<Statement>,
        values: impl SerializeRow,
    ) -> std::result::Result<QueryResult, ExecutionError> {
        let cache = self.cache();
        let result = cache.execute_unpaged(statement, values).await;
        self.check(&cache, result)
    }

    pub(super) async fn query_single_page(
        &self,
        statement: impl Into<Statement>,
        values: impl SerializeRow,
        state: PagingState,
    ) -> std::result::Result<(QueryResult, PagingStateResponse), ExecutionError> {
        let cache = self.cache();
        let result = cache.execute_single_page(statement, values, state).await;
        self.check(&cache, result)
    }

    pub(super) async fn batch(
        &self,
        batch: &Batch,
        values: impl BatchValues,
    ) -> std::result::Result<QueryResult, ExecutionError> {
        let cache = self.cache();
        let result = cache.batch(batch, values).await;
        self.check(&cache, result)
    }
}

fn empty(session: &Arc<Session>, capacity: usize) -> Arc<CachingSession> {
    let builder = CachingSessionBuilder::new_shared(session.clone());
    Arc::new(builder.max_capacity(capacity).build())
}

/// The driver keeps the ID and the types of a statement for as long as it is cached. Servers change the ID in
/// some upgrades, and the types if a table is replaced. All of these errors come before the request runs.
fn outdated(error: &ExecutionError) -> bool {
    matches!(
        error,
        ExecutionError::BadQuery(BadQuery::SerializationError(_))
            | ExecutionError::LastAttemptError(
                RequestAttemptError::SerializationError(_)
                    | RequestAttemptError::RepreparedIdChanged { .. }
                    | RequestAttemptError::RepreparedIdMissingInBatch
            )
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_errors_about_the_statement_empty_the_cache() {
        let attempt = ExecutionError::LastAttemptError;
        assert!(outdated(&attempt(
            RequestAttemptError::RepreparedIdChanged {
                statement: "SELECT".into(),
                expected_id: vec![1],
                reprepared_id: vec![2],
            }
        )));
        assert!(outdated(&attempt(
            RequestAttemptError::RepreparedIdMissingInBatch
        )));
        for db in [DbError::Overloaded, DbError::Invalid] {
            assert!(!outdated(&attempt(RequestAttemptError::DbError(
                db,
                String::new()
            ))));
        }
        assert!(!outdated(&ExecutionError::EmptyPlan));
    }
}

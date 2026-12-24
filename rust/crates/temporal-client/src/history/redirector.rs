//! Finds the owner of a shard, and follows it when it moves.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use temporal_common::error::{ErrorKind, ServiceError};
use temporal_common::go;
use temporal_common::log::tags;
use temporal_dynamicconfig::{Global, Property};
use temporal_membership::ServiceResolver;
use temporal_rpc::client::Connection;
use tokio::time::Instant;
use tonic::Status;

use crate::call::check_deadline;
use crate::pool::{ConnectionPool, Listener};

pub(super) struct Redirector {
    pub pool: ConnectionPool,
    resolver: Arc<dyn ServiceResolver>,
    cache: Option<(Arc<Cache>, Listener)>,
}

#[derive(Clone)]
pub(super) struct Owner {
    pub address: String,
    pub connection: Connection,
    /// When the cache forgets it, because it does not seem to be the owner anymore.
    stale_at: Option<Instant>,
}

/// Remembers owners until a request fails in a way that suggests a change.
struct Cache {
    resolver: Arc<dyn ServiceResolver>,
    stale_ttl: Property<go::Duration, Global>,
    owners: Mutex<HashMap<i32, Owner>>,
}

impl Redirector {
    /// With `stale_ttl`, owners are cached instead of asking the membership for each request.
    pub fn new(
        pool: ConnectionPool,
        resolver: Arc<dyn ServiceResolver>,
        stale_ttl: Option<Property<go::Duration, Global>>,
    ) -> Self {
        let cache = stale_ttl.map(|stale_ttl| {
            let cache = Arc::new(Cache {
                resolver: resolver.clone(),
                stale_ttl,
                owners: Mutex::default(),
            });
            let listener = Listener::new("cachingRedirectorListener", resolver.clone(), {
                let cache = cache.clone();
                |mut events| async move {
                    while events.recv().await.is_some() {
                        cache.check_owners();
                    }
                }
            });
            (cache, listener)
        });
        Self {
            pool,
            resolver,
            cache,
        }
    }

    pub fn close(&self) {
        if let Some((_, listener)) = &self.cache {
            listener.stop();
        }
        self.pool.close();
    }

    /// Repeats `call` with the new owner for as long as hosts answer that the shard has moved there.
    pub async fn execute<T, F>(
        &self,
        shard: i32,
        deadline: Option<Instant>,
        call: impl Fn(Connection) -> F,
    ) -> Result<T, Status>
    where
        F: Future<Output = Result<T, Status>>,
    {
        let mut owner = self.owner(shard)?;
        loop {
            check_deadline(deadline)?;
            let status = match call(owner.connection.clone()).await {
                Ok(value) => return Ok(value),
                Err(status) => status,
            };
            match self.next_owner(shard, &owner, &status)? {
                Some(next) => owner = next,
                None => return Err(status),
            }
        }
    }

    pub fn owner(&self, shard: i32) -> Result<Owner, Status> {
        if shard <= 0 {
            let message = format!("Invalid ShardID: {shard}");
            return Err(ServiceError::invalid_argument(message).into());
        }
        let Some((cache, _)) = &self.cache else {
            return self.connect(lookup(&*self.resolver, shard)?);
        };
        let mut owners = cache.lock();
        if let Some(owner) = owners.get(&shard)
            && owner.stale_at.is_none_or(|time| Instant::now() < time)
        {
            return Ok(owner.clone());
        }
        owners.remove(&shard);
        let address = lookup(&*self.resolver, shard)?;
        self.remember(&mut owners, shard, address)
    }

    fn connect(&self, address: String) -> Result<Owner, Status> {
        Ok(Owner {
            connection: self.pool.get(&address)?,
            address,
            stale_at: None,
        })
    }

    fn remember(
        &self,
        owners: &mut HashMap<i32, Owner>,
        shard: i32,
        address: String,
    ) -> Result<Owner, Status> {
        let owner = self.connect(address)?;
        // Another process may have taken over the address since the last attempt to connect.
        owner.connection.reset_connect_backoff();
        owners.insert(shard, owner.clone());
        Ok(owner)
    }

    /// Where to send a request that has failed, if it makes sense to repeat it.
    fn next_owner(
        &self,
        shard: i32,
        owner: &Owner,
        status: &Status,
    ) -> Result<Option<Owner>, Status> {
        let error = ServiceError::from(status.clone());
        let new_address = match error.kind() {
            ErrorKind::ShardOwnershipLost(detail) => Some(detail.owner_host.as_str()),
            _ => None,
        };
        let Some((cache, _)) = &self.cache else {
            return match new_address {
                None | Some("") => Ok(None),
                Some(address) => self.connect(address.to_owned()).map(Some),
            };
        };
        let host_is_down = matches!(
            error.kind(),
            ErrorKind::Unavailable | ErrorKind::DeadlineExceeded
        );
        let mut owners = cache.lock();
        if owner.connection.is_closed() || host_is_down {
            owners.retain(|_, other| other.address != owner.address);
            return Ok(None);
        }
        let Some(new_address) = new_address else {
            return Ok(None);
        };
        if owners
            .get(&shard)
            .is_some_and(|cached| cached.address == owner.address)
        {
            owners.remove(&shard);
        }
        if new_address.is_empty() || new_address == owner.address {
            return Ok(None);
        }
        tracing::info!(
            { tags::SHARD_ID } = shard,
            oldAddress = owner.address,
            newAddress = new_address,
            "historyClient: updating cache from shard ownership lost error"
        );
        self.remember(&mut owners, shard, new_address.to_owned())
            .map(Some)
    }
}

impl Cache {
    fn lock(&self) -> MutexGuard<'_, HashMap<i32, Owner>> {
        self.owners.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Hosts often go on serving a shard for a while after another one has become responsible, so owners
    /// are not forgotten at once.
    fn check_owners(&self) {
        let ttl = self.stale_ttl.get();
        let now = Instant::now();
        self.lock().retain(|shard, owner| {
            if let Some(stale_at) = owner.stale_at {
                return now <= stale_at;
            }
            if ttl > go::Duration::ZERO
                && lookup(&*self.resolver, *shard).ok().as_ref() != Some(&owner.address)
            {
                owner.stale_at = Some(now + ttl.to_std());
            }
            true
        });
    }
}

fn lookup(resolver: &dyn ServiceResolver, shard: i32) -> Result<String, Status> {
    match resolver.lookup(&shard.to_string()) {
        Ok(host) => Ok(host.address().to_owned()),
        Err(error) => Err(ServiceError::unavailable(error.to_string()).into()),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::time::Duration;

    use temporal_rpc::client::{Options, Target};

    use super::*;
    use crate::pool::Connect;
    use crate::testing::Hosts;

    fn redirector(hosts: &Arc<Hosts>, stale_ttl: Option<i64>) -> Redirector {
        let connect: Connect = Arc::new(|address: &str| {
            Connection::new(Target::Host(address.to_owned()), Options::default())
        });
        let delay = Property::fixed(go::Duration::MINUTE);
        let pool = ConnectionPool::new(connect, hosts.clone(), delay);
        let ttl = stale_ttl.map(|seconds| Property::fixed(go::Duration::from_secs(seconds)));
        Redirector::new(pool, hosts.clone(), ttl)
    }

    /// Runs a request that gets these answers.
    async fn execute(
        redirector: &Redirector,
        answers: Vec<Result<(), Status>>,
    ) -> Result<(), Status> {
        let count = answers.len();
        let mut answers = answers.into_iter();
        let answers = RefCell::new(&mut answers);
        let result = redirector
            .execute(1, None, |_| {
                let answer = answers.borrow_mut().next().expect("too many calls");
                async move { answer }
            })
            .await;
        assert_eq!(answers.borrow().len(), 0, "of {count} answers");
        result
    }

    fn lost(owner: &str) -> Result<(), Status> {
        Err(ServiceError::shard_ownership_lost(owner, "current").into())
    }

    fn lost_owner(result: Result<(), Status>) -> String {
        let error = ServiceError::from(result.unwrap_err());
        match error.kind() {
            ErrorKind::ShardOwnershipLost(detail) => detail.owner_host.clone(),
            kind => panic!("{kind:?}"),
        }
    }

    #[tokio::test]
    async fn invalid_shards() {
        let hosts = Hosts::new(&["a:1"]);
        for ttl in [None, Some(0)] {
            let redirector = redirector(&hosts, ttl);
            for shard in [0, -1] {
                let status = redirector.owner(shard).err().unwrap();
                assert_eq!(status.code(), tonic::Code::InvalidArgument);
                assert_eq!(status.message(), format!("Invalid ShardID: {shard}"));
            }
        }
        assert_eq!(hosts.lookups(), 0);
    }

    #[tokio::test]
    async fn no_hosts() {
        let hosts = Hosts::new(&[]);
        for ttl in [None, Some(0)] {
            let status = execute(&redirector(&hosts, ttl), vec![]).await.unwrap_err();
            assert_eq!(status.code(), tonic::Code::Unavailable);
            assert_eq!(status.message(), "Not enough hosts to serve the request");
        }
    }

    #[tokio::test]
    async fn without_cache() {
        let hosts = Hosts::new(&["a:1"]);
        let redirector = redirector(&hosts, None);
        execute(&redirector, vec![Ok(())]).await.unwrap();
        execute(&redirector, vec![lost("b:1"), lost("c:1"), Ok(())])
            .await
            .unwrap();
        let result = execute(&redirector, vec![lost("b:1"), lost("")]).await;
        assert_eq!(lost_owner(result), "");
        assert_eq!(hosts.lookups(), 3);
    }

    #[tokio::test]
    async fn stops_at_the_deadline() {
        let hosts = Hosts::new(&["a:1"]);
        let redirector = redirector(&hosts, None);
        let deadline = Instant::now() + Duration::from_millis(50);
        let result: Result<(), _> = redirector
            .execute(1, Some(deadline), |_| async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                lost("a:1")
            })
            .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::DeadlineExceeded);
    }

    #[tokio::test]
    async fn keeps_owners() {
        let hosts = Hosts::new(&["a:1"]);
        let redirector = redirector(&hosts, Some(0));
        for _ in 0..3 {
            execute(&redirector, vec![Ok(())]).await.unwrap();
            let not_found = execute(&redirector, vec![Err(Status::not_found("x"))]).await;
            assert_eq!(not_found.unwrap_err().code(), tonic::Code::NotFound);
        }
        assert_eq!(hosts.lookups(), 1);
    }

    #[tokio::test]
    async fn forgets_hosts_that_are_down() {
        let hosts = Hosts::new(&["a:1"]);
        let redirector = redirector(&hosts, Some(0));
        redirector.owner(2).unwrap();
        for status in [
            Status::unavailable("x"),
            Status::deadline_exceeded("context deadline exceeded"),
        ] {
            let before = hosts.lookups();
            let code = status.code();
            let result = execute(&redirector, vec![Err(status)]).await;
            assert_eq!(result.unwrap_err().code(), code);
            // Also for other shards.
            redirector.owner(2).unwrap();
            redirector.owner(1).unwrap();
            assert!(hosts.lookups() >= before + 2);
        }
    }

    #[tokio::test]
    async fn replaces_closed_connections() {
        let hosts = Hosts::new(&["a:1"]);
        let redirector = redirector(&hosts, Some(0));
        redirector.owner(1).unwrap().connection.close();
        let closing = Status::cancelled("grpc: the client connection is closing");
        execute(&redirector, vec![Err(closing)]).await.unwrap_err();
        assert!(!redirector.owner(1).unwrap().connection.is_closed());
        assert_eq!(hosts.lookups(), 2);
    }

    #[tokio::test]
    async fn follows_owners() {
        let hosts = Hosts::new(&["a:1"]);
        let redirector = redirector(&hosts, Some(0));
        let result = execute(&redirector, vec![lost("a:1")]).await;
        assert_eq!(lost_owner(result), "a:1");
        assert_eq!(hosts.lookups(), 1);
        let result = execute(&redirector, vec![lost("")]).await;
        assert_eq!(lost_owner(result), "");
        assert_eq!(hosts.lookups(), 2);
        execute(&redirector, vec![lost("b:1"), Ok(())])
            .await
            .unwrap();
        assert_eq!(hosts.lookups(), 3);
        assert_eq!(redirector.owner(1).unwrap().address, "b:1");
        assert_eq!(hosts.lookups(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn owners_become_stale() {
        let hosts = Hosts::new(&["a:1"]);
        let redirector = redirector(&hosts, Some(10));
        assert_eq!(redirector.owner(1).unwrap().address, "a:1");
        hosts.set(&["b:1"]);
        tokio::time::sleep(Duration::from_secs(9)).await;
        assert_eq!(redirector.owner(1).unwrap().address, "a:1");
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(redirector.owner(1).unwrap().address, "b:1");
        redirector.close();
        assert_eq!(hosts.listeners(), 0);
    }
}

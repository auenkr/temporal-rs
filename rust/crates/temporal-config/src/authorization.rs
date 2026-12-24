//! Turns the settings for authorization into what [`temporal_common::authorization`] needs.

use std::{sync::Arc, time::Duration};

use temporal_common::authorization::{
    Authorizer, ClaimMapper, DefaultAuthorizer, JwtClaimMapper, KeyOptions, KeySet, NoopAuthorizer,
    NoopClaimMapper,
};
use temporal_common::go;

use crate::{Authorization, Error};

/// Go treats negative values like zero.
fn positive(duration: go::Duration) -> Duration {
    Duration::from_nanos(u64::try_from(duration.0).unwrap_or_default())
}

impl Authorization {
    /// `GetAuthorizerFromConfig`.
    pub fn new_authorizer(&self) -> Result<Arc<dyn Authorizer>, Error> {
        match &*self.authorizer.to_lowercase() {
            "" => Ok(Arc::new(NoopAuthorizer)),
            "default" => Ok(Arc::new(DefaultAuthorizer)),
            _ => Err(Error::new(format!(
                "unknown authorizer: {}",
                self.authorizer
            ))),
        }
    }

    /// `GetClaimMapperFromConfig`. Reads the keys once, and then as often as configured.
    pub async fn new_claim_mapper(&self) -> Result<Arc<dyn ClaimMapper>, Error> {
        match &*self.claim_mapper.to_lowercase() {
            "" => Ok(Arc::new(NoopClaimMapper)),
            "default" => {
                let provider = &self.jwt_key_provider;
                let keys = KeySet::load(KeyOptions {
                    uris: provider.key_source_uris.clone(),
                    refresh_interval: positive(provider.refresh_interval),
                    fetch_timeout: positive(provider.fetch_timeout),
                })
                .await;
                Ok(Arc::new(JwtClaimMapper::new(
                    keys,
                    &self.permissions_claim_name,
                    &self.permissions_regex,
                )))
            }
            _ => Err(Error::new(format!(
                "unknown claim mapper: {}",
                self.claim_mapper
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn names() {
        for (name, valid) in [("", true), ("Default", true), ("Other", false)] {
            let config = Authorization {
                authorizer: name.into(),
                claim_mapper: name.into(),
                ..Default::default()
            };
            let authorizer = config.new_authorizer().err().map(|e| e.to_string());
            let mapper = config.new_claim_mapper().await.err().map(|e| e.to_string());
            if valid {
                assert_eq!((authorizer, mapper), (None, None));
            } else {
                assert_eq!(authorizer.unwrap(), "unknown authorizer: Other");
                assert_eq!(mapper.unwrap(), "unknown claim mapper: Other");
            }
        }
    }
}
